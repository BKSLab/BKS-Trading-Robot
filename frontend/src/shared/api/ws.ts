import { notifyManager, type QueryClient, type QueryKey } from "@tanstack/react-query";
import { API_BASE_URL } from "@/shared/config/env";
import type { ConnectionState } from "@/shared/config/ui-store";
import {
  streamMessageSchema,
  type EventChannel,
  type PlatformEvent,
  type SnapshotBegin,
  type StreamControl,
  type StreamEnvironment,
} from "@/shared/api/ws-protocol";

export type { EventChannel, PlatformEvent, StreamEnvironment } from "@/shared/api/ws-protocol";

/** REST-ключи для потребителей: WS инвалидирует только затронутые ресурсы. */
export const apiQueryKeys = {
  market: (symbol: string, resource?: "ticker" | "candles" | "orderbook" | "trades", interval?: string) =>
    ["market", symbol, ...(resource ? [resource] : []), ...(interval ? [interval] : [])] as const,
  exchange: ["exchange", "status"] as const,
  orders: ["orders"] as const,
  executions: ["executions"] as const,
  account: ["account"] as const,
  risk: ["risk"] as const,
  system: ["system"] as const,
  news: ["news"] as const,
  context: ["context"] as const,
  decisions: ["decisions"] as const,
};

export const streamKeys = {
  events: ["stream", "event"] as const,
  event: (channel: EventChannel, scope = "", interval = "") =>
    ["stream", "event", channel, scope, interval] as const,
};

export interface StreamValue {
  event: PlatformEvent;
  environment: StreamEnvironment;
  /** Local receive time, source time and publication time have distinct roles. */
  receivedAt: number;
  sourceTime: string;
  publishedAt: number;
  isStale: boolean;
}

export interface StreamStatus {
  phase: "stopped" | "connecting" | "snapshot" | "live" | "reconnecting";
  connection: ConnectionState;
  isStale: boolean;
  environment: StreamEnvironment | null;
  lastEventAt: number | null;
  lastMarketUpdateAt: number | null;
  reconnectAttempt: number;
  error: { code: string; message: string } | null;
}

export interface StreamSocket {
  readyState: number;
  onopen: ((event: Event) => void) | null;
  onmessage: ((event: MessageEvent) => void) | null;
  onerror: ((event: Event) => void) | null;
  onclose: ((event: CloseEvent) => void) | null;
  send(data: string): void;
  close(code?: number, reason?: string): void;
}

interface StreamOptions {
  queryClient: QueryClient;
  url?: string;
  symbols?: readonly string[];
  channels?: readonly EventChannel[];
  socketFactory?: (url: string) => StreamSocket;
  onStatus?: (status: Readonly<StreamStatus>) => void;
  onUnauthorized?: () => void;
  /** Batched accepted events; quote snapshots are coalesced before delivery. */
  onBatch?: (events: readonly PlatformEvent[]) => void;
  staleAfterMs?: number;
  heartbeatIntervalMs?: number;
  heartbeatTimeoutMs?: number;
  connectionTimeoutMs?: number;
  reconnectBaseMs?: number;
  reconnectMaxMs?: number;
  maxBufferedEvents?: number;
  maxSeenEventIds?: number;
  maxCachedEvents?: number;
  maxMessageBytes?: number;
  random?: () => number;
}

interface BufferedEvent {
  event: PlatformEvent;
  receivedAt: number;
  dueAt: number;
}

const INITIAL_STATUS: StreamStatus = {
  phase: "stopped", connection: "disconnected", isStale: true,
  environment: null, lastEventAt: null, lastMarketUpdateAt: null,
  reconnectAttempt: 0, error: null,
};

export function streamUrl(baseUrl = API_BASE_URL): string {
  const url = new URL(`${baseUrl.replace(/\/+$/, "")}/api/v1/stream`, window.location.href);
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new Error("Backend URL must use HTTP or HTTPS");
  }
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  return url.toString();
}

function isMarket(event: PlatformEvent): boolean {
  return event.type.startsWith("market.");
}

function eventScope(event: PlatformEvent): string {
  if (event.type === "system.status") return event.payload.component;
  if (event.type === "account.balance") return event.payload.asset;
  if (event.type === "order.updated") return event.payload.order_link_id;
  if (event.type === "execution.created") return event.payload.order_link_id ?? event.payload.symbol;
  return typeof event.payload.symbol === "string" ? event.payload.symbol : "";
}

export function streamEventKey(event: PlatformEvent): ReturnType<typeof streamKeys.event> {
  return streamKeys.event(event.type, eventScope(event), event.type === "market.kline" ? event.payload.interval : "");
}

function sourceTime(event: PlatformEvent): string {
  switch (event.type) {
    case "market.ticker": return event.payload.observed_at;
    case "market.orderbook": return event.payload.exchange_time ?? event.payload.received_at;
    case "market.trade":
    case "execution.created": return event.payload.exchange_time;
    default: return event.timestamp_utc;
  }
}

function isOlder(event: PlatformEvent, previous: PlatformEvent): boolean {
  if (event.type === "market.kline" && previous.type === "market.kline") {
    const candleOrder = Date.parse(event.payload.open_time) - Date.parse(previous.payload.open_time);
    if (candleOrder !== 0) return candleOrder < 0;
  }
  return Date.parse(sourceTime(event)) < Date.parse(sourceTime(previous));
}

function invalidationKeys(event: PlatformEvent): readonly QueryKey[] {
  switch (event.type) {
    case "market.ticker": return [apiQueryKeys.market(event.payload.symbol, "ticker")];
    case "market.kline": return [apiQueryKeys.market(event.payload.symbol, "candles", event.payload.interval)];
    case "market.orderbook": return [apiQueryKeys.market(event.payload.symbol, "orderbook")];
    case "market.trade": return [apiQueryKeys.market(event.payload.symbol, "trades")];
    case "account.balance": return [apiQueryKeys.account];
    case "order.updated": return [apiQueryKeys.orders];
    case "execution.created": return [apiQueryKeys.executions, apiQueryKeys.orders, apiQueryKeys.account];
    case "risk.alert": return [apiQueryKeys.risk, apiQueryKeys.system];
    case "news.item": return [apiQueryKeys.news];
    case "context.updated": return [apiQueryKeys.context];
    case "decision.created": return [apiQueryKeys.decisions];
    case "system.status": return [apiQueryKeys.system, apiQueryKeys.exchange];
  }
}

/**
 * WS-first reconciliation with the server's begin/events/end snapshot framing.
 * A gap, invalid frame or overflow discards pending deltas and requests a fresh
 * snapshot by reconnecting. No partial snapshot becomes visible to React.
 */
export class StreamClient {
  private readonly options;
  private socket: StreamSocket | null = null;
  private running = false;
  private status: StreamStatus = { ...INITIAL_STATUS };
  private snapshot: SnapshotBegin | null = null;
  private readonly pending = new Map<string, BufferedEvent>();
  private readonly seen = new Set<string>();
  private readonly unresolvedSymbols = new Set<string>();
  private upstreamState: ConnectionState | null = null;
  private sequence = 0;
  private connectionStartedAt = 0;
  private lastMessageAt = 0;
  private lastNotifiedStatus = "";
  private flushDueAt = 0;
  private flushTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private healthTimer: ReturnType<typeof setInterval> | null = null;

  constructor(options: StreamOptions) {
    this.options = {
      staleAfterMs: 15_000, heartbeatIntervalMs: 15_000, heartbeatTimeoutMs: 45_000,
      connectionTimeoutMs: 30_000, reconnectBaseMs: 500, reconnectMaxMs: 30_000,
      maxBufferedEvents: 256, maxSeenEventIds: 4096, maxCachedEvents: 256,
      maxMessageBytes: 1_048_576, random: Math.random,
      socketFactory: (url: string): StreamSocket => new WebSocket(url),
      ...options,
    };
    for (const key of [
      "staleAfterMs", "heartbeatIntervalMs", "heartbeatTimeoutMs", "connectionTimeoutMs",
      "reconnectBaseMs", "reconnectMaxMs", "maxBufferedEvents", "maxSeenEventIds",
      "maxCachedEvents", "maxMessageBytes",
    ] as const) {
      if (!Number.isFinite(this.options[key]) || this.options[key] < 1) {
        throw new Error(`Invalid stream option: ${key}`);
      }
    }
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.markStale();
    this.heartbeatTimer = setInterval(() => this.sendPing(), this.options.heartbeatIntervalMs);
    this.healthTimer = setInterval(
      () => this.checkHealth(),
      Math.min(1000, this.options.staleAfterMs, this.options.heartbeatIntervalMs),
    );
    this.connect();
  }

  stop(): void {
    if (!this.running) return;
    this.running = false;
    this.detachSocket();
    this.clearPending();
    if (this.reconnectTimer !== null) clearTimeout(this.reconnectTimer);
    if (this.heartbeatTimer !== null) clearInterval(this.heartbeatTimer);
    if (this.healthTimer !== null) clearInterval(this.healthTimer);
    this.reconnectTimer = this.heartbeatTimer = this.healthTimer = null;
    this.snapshot = null;
    this.markStale();
    this.updateStatus({ phase: "stopped", connection: "disconnected", isStale: true });
  }

  getStatus(): Readonly<StreamStatus> {
    return { ...this.status };
  }

  getDiagnostics() {
    return { bufferedEvents: this.pending.size, seenEventIds: this.seen.size };
  }

  private connect(): void {
    if (!this.running) return;
    this.reconnectTimer = null;
    this.connectionStartedAt = this.lastMessageAt = Date.now();
    this.sequence = 0;
    this.upstreamState = null;
    this.snapshot = null;
    this.updateStatus({ phase: "connecting", connection: this.hasData() ? "stale" : "disconnected", isStale: true });
    try {
      const socket = this.options.socketFactory(this.options.url ?? streamUrl());
      this.socket = socket;
      const current = () => this.running && this.socket === socket;
      socket.onopen = () => {
        if (!current()) return;
        if (this.options.symbols !== undefined || this.options.channels !== undefined) {
          this.send({ op: "subscribe", symbols: this.options.symbols, channels: this.options.channels });
        }
        this.sendPing();
      };
      socket.onmessage = (message) => { if (current()) this.receive(message.data); };
      socket.onerror = () => { if (current()) this.recover("connection_lost", "Соединение с потоком потеряно"); };
      socket.onclose = (event) => {
        if (!current()) return;
        if (event.code === 4401) {
          this.stop();
          this.options.onUnauthorized?.();
          return;
        }
        this.recover("connection_lost", "Соединение с потоком закрыто");
      };
    } catch {
      this.recover("connection_lost", "Не удалось подключиться к потоку");
    }
  }

  private receive(raw: unknown): void {
    if (typeof raw !== "string" || raw.length > this.options.maxMessageBytes) {
      this.recover("invalid_message", "Некорректное сообщение потока");
      return;
    }
    let json: unknown;
    try { json = JSON.parse(raw); } catch {
      this.recover("invalid_message", "Некорректное сообщение потока");
      return;
    }
    const parsed = streamMessageSchema.safeParse(json);
    if (!parsed.success) {
      this.recover("invalid_message", "Неподдерживаемый формат или версия сообщения потока");
      return;
    }
    this.lastMessageAt = Date.now();
    if ("msg" in parsed.data) this.control(parsed.data);
    else this.receiveEvent(parsed.data);
  }

  private control(message: StreamControl): void {
    switch (message.msg) {
      case "heartbeat":
      case "subscribed": return;
      case "error":
        this.recover("server_error", message.detail);
        return;
      case "snapshot_begin":
        if (this.snapshot !== null || this.status.phase === "live") {
          this.recover("invalid_message", "Нарушен порядок snapshot");
          return;
        }
        this.clearPending();
        this.snapshot = message;
        this.updateStatus({ phase: "snapshot", connection: this.hasData() ? "stale" : "degraded", isStale: true });
        return;
      case "snapshot_end":
        if (this.snapshot === null) {
          this.recover("snapshot_required", "Поток ожидает полный snapshot");
          return;
        }
        this.commitSnapshot();
    }
  }

  private receiveEvent(event: PlatformEvent): void {
    if (this.snapshot === null && this.status.phase !== "live") {
      this.recover("snapshot_required", "Данные получены до snapshot");
      return;
    }
    if (this.snapshot === null) {
      if (event.sequence === null || event.sequence === undefined) {
        this.recover("sequence_gap", "У события отсутствует sequence");
        return;
      }
      if (event.sequence <= this.sequence && this.seen.has(event.event_id)) return;
      if (event.sequence !== this.sequence + 1) {
        this.recover("sequence_gap", "Нарушена последовательность событий; требуется snapshot");
        return;
      }
      this.sequence = event.sequence;
    }
    if (this.seen.has(event.event_id)) return;
    this.seen.add(event.event_id);
    if (this.seen.size > this.options.maxSeenEventIds) this.seen.delete(this.seen.values().next().value!);
    if (!this.allows(event)) return;
    const environment = this.snapshot?.environment ?? this.status.environment;
    const payloadEnvironment = event.payload.environment;
    if ((event.environment && event.environment !== environment) ||
        (typeof payloadEnvironment === "string" && payloadEnvironment !== environment)) {
      this.recover("invalid_message", "Окружение события не совпадает с snapshot");
      return;
    }
    const key = JSON.stringify(streamEventKey(event));
    const previous = this.options.queryClient.getQueryData<StreamValue>(streamEventKey(event));
    const queued = this.pending.get(key);
    if ((previous?.environment === environment && isOlder(event, previous.event)) ||
        (queued && isOlder(event, queued.event))) return;

    const item: BufferedEvent = { event, receivedAt: Date.now(), dueAt: Date.now() };
    if (this.snapshot === null && !isMarket(event)) {
      this.publish([item]);
      return;
    }
    const coalesced = event.type !== "market.trade";
    const bufferKey = coalesced ? key : event.event_id;
    if (!this.pending.has(bufferKey) && this.pending.size >= this.options.maxBufferedEvents) {
      this.recover("backpressure", "Буфер потока переполнен; требуется snapshot");
      return;
    }
    const interval = event.type === "market.ticker" || event.type === "market.kline" ? 500 : 200;
    item.dueAt = Math.max(Date.now(), (previous?.publishedAt ?? Date.now()) + interval);
    this.pending.set(bufferKey, item);
    if (this.snapshot === null) this.scheduleFlush();
  }

  private allows(event: PlatformEvent): boolean {
    return (this.options.channels === undefined || this.options.channels.includes(event.type)) &&
      (!isMarket(event) || this.options.symbols === undefined || this.options.symbols.includes(eventScope(event)));
  }

  private commitSnapshot(): void {
    const snapshot = this.snapshot!;
    const queryClient = this.options.queryClient;
    const previousValues = queryClient.getQueriesData<StreamValue>({ queryKey: streamKeys.events });
    const resyncKeys = previousValues.flatMap(([, value]) => value && this.allows(value.event) ? invalidationKeys(value.event) : []);
    if ((this.status.environment !== null && this.status.environment !== snapshot.environment) ||
        previousValues.some(([, value]) => value && value.environment !== snapshot.environment)) {
      queryClient.removeQueries({ queryKey: streamKeys.events });
      this.status = { ...this.status, lastEventAt: null, lastMarketUpdateAt: null };
    }
    this.unresolvedSymbols.clear();
    for (const symbol of snapshot.symbols) {
      if (this.options.channels !== undefined && !this.options.channels.some((channel) => channel.startsWith("market."))) continue;
      if (this.options.symbols !== undefined && !this.options.symbols.includes(symbol.symbol)) continue;
      if (symbol.is_stale || symbol.source_time === null || Date.now() - Date.parse(symbol.source_time) >= this.options.staleAfterMs) {
        this.unresolvedSymbols.add(symbol.symbol);
      }
    }
    const items = [...this.pending.values()];
    this.clearPending();
    this.snapshot = null;
    this.sequence = 0;
    this.updateStatus({ phase: "live", environment: snapshot.environment, reconnectAttempt: 0, error: null }, false);
    this.publish(items, true, resyncKeys);
    this.refreshStatus();
  }

  private scheduleFlush(): void {
    if (this.pending.size === 0) return;
    const dueAt = Math.min(...[...this.pending.values()].map((item) => item.dueAt));
    if (this.flushTimer !== null) {
      if (this.flushDueAt <= dueAt) return;
      clearTimeout(this.flushTimer);
    }
    this.flushDueAt = dueAt;
    this.flushTimer = setTimeout(() => {
      this.flushTimer = null;
      const ready: BufferedEvent[] = [];
      for (const [key, item] of this.pending) {
        if (item.dueAt <= Date.now()) { ready.push(item); this.pending.delete(key); }
      }
      this.publish(ready);
      this.scheduleFlush();
    }, Math.max(0, dueAt - Date.now()));
  }

  private publish(items: readonly BufferedEvent[], fromSnapshot = false, resyncKeys: readonly QueryKey[] = []): void {
    const environment = this.status.environment;
    if (!environment) return;
    const queryClient = this.options.queryClient;
    const accepted: PlatformEvent[] = [];
    const invalidations = new Map<string, QueryKey>(resyncKeys.map((key) => [JSON.stringify(key), key]));
    notifyManager.batch(() => {
      for (const item of items) {
        const event = item.event;
        const key = streamEventKey(event);
        const previous = queryClient.getQueryData<StreamValue>(key);
        if (previous?.environment === environment && isOlder(event, previous.event)) continue;
        const source = sourceTime(event);
        const isStale = isMarket(event) && (
          Date.now() - item.receivedAt >= this.options.staleAfterMs ||
          Date.now() - Date.parse(source) >= this.options.staleAfterMs ||
          (this.upstreamState !== null && this.upstreamState !== "connected") ||
          (fromSnapshot && this.unresolvedSymbols.has(eventScope(event)))
        );
        if (isMarket(event) && !isStale && !fromSnapshot) this.unresolvedSymbols.delete(eventScope(event));
        queryClient.setQueryData<StreamValue>(key, {
          event, environment, receivedAt: item.receivedAt, sourceTime: source,
          publishedAt: Date.now(), isStale,
        });
        if (event.type === "system.status" && event.payload.component === "bybit.ws.public") {
          this.upstreamState = event.payload.state.toLowerCase() as ConnectionState;
          if (this.upstreamState !== "connected") { this.clearPending(); this.markStale(); }
        }
        this.status = { ...this.status, lastEventAt: item.receivedAt };
        if (isMarket(event)) {
          this.status = { ...this.status, lastMarketUpdateAt: Math.max(this.status.lastMarketUpdateAt ?? 0, Date.parse(source)) };
        }
        accepted.push(event);
        for (const invalidation of invalidationKeys(event)) invalidations.set(JSON.stringify(invalidation), invalidation);
      }
      const cached = queryClient.getQueryCache().findAll({ queryKey: streamKeys.events });
      for (const query of cached.slice(0, Math.max(0, cached.length - this.options.maxCachedEvents))) {
        queryClient.removeQueries({ queryKey: query.queryKey, exact: true });
      }
      for (const queryKey of invalidations.values()) {
        // Quotes already carry current values; refetching every 200 ms would
        // turn the WS feed into REST polling. Reconnect snapshots resync REST.
        void queryClient.invalidateQueries({ queryKey, refetchType: !fromSnapshot && queryKey[0] === "market" ? "none" : "active" });
      }
    });
    if (accepted.length > 0) this.options.onBatch?.(accepted);
    this.refreshStatus();
  }

  private send(message: object): void {
    if (this.socket?.readyState !== 1) return;
    try { this.socket.send(JSON.stringify(message)); } catch {
      this.recover("connection_lost", "Не удалось отправить heartbeat");
    }
  }

  private sendPing(): void {
    this.send({ op: "ping" });
  }

  private checkHealth(): void {
    if (!this.running || this.reconnectTimer !== null) return;
    if (this.status.phase !== "live" && Date.now() - this.connectionStartedAt >= this.options.connectionTimeoutMs) {
      this.recover("connection_timeout", "Не удалось получить snapshot вовремя");
      return;
    }
    if (Date.now() - this.lastMessageAt >= this.options.heartbeatTimeoutMs) {
      this.recover("heartbeat_timeout", "Поток не отвечает на heartbeat");
      return;
    }
    this.options.queryClient.setQueriesData<StreamValue>({ queryKey: streamKeys.events }, (value) => {
      if (!value || value.isStale || !isMarket(value.event)) return value;
      return Date.now() - value.receivedAt >= this.options.staleAfterMs || Date.now() - Date.parse(value.sourceTime) >= this.options.staleAfterMs
        ? { ...value, isStale: true } : value;
    });
    this.refreshStatus();
  }

  private recover(code: string, message: string): void {
    if (!this.running || this.reconnectTimer !== null) return;
    this.detachSocket();
    this.clearPending();
    this.snapshot = null;
    this.markStale();
    const attempt = this.status.reconnectAttempt;
    const delay = Math.min(this.options.reconnectMaxMs,
      this.options.reconnectBaseMs * 2 ** Math.min(attempt, 30) * (0.8 + this.options.random() * 0.4));
    this.updateStatus({
      phase: "reconnecting", connection: this.hasData() ? "stale" : "disconnected",
      isStale: true, reconnectAttempt: attempt + 1, error: { code, message },
    });
    this.reconnectTimer = setTimeout(() => this.connect(), delay);
  }

  private markStale(): void {
    this.options.queryClient.setQueriesData<StreamValue>({ queryKey: streamKeys.events },
      (value) => value && !value.isStale ? { ...value, isStale: true } : value);
  }

  private hasData(): boolean {
    return this.options.queryClient.getQueriesData<StreamValue>({ queryKey: streamKeys.events }).some(([, value]) => value !== undefined);
  }

  private refreshStatus(): void {
    if (this.status.phase !== "live") return;
    const values = this.options.queryClient.getQueriesData<StreamValue>({ queryKey: streamKeys.events });
    const stale = this.unresolvedSymbols.size > 0 ||
      (this.upstreamState !== null && this.upstreamState !== "connected") ||
      values.some(([, value]) => value && isMarket(value.event) && this.allows(value.event) && value.isStale);
    this.updateStatus({ connection: stale ? "stale" : "connected", isStale: stale });
  }

  private updateStatus(patch: Partial<StreamStatus>, emit = true): void {
    const previous = this.status;
    this.status = { ...previous, ...patch };
    const signature = JSON.stringify(this.status);
    if (emit && signature !== this.lastNotifiedStatus) {
      this.lastNotifiedStatus = signature;
      this.options.onStatus?.({ ...this.status });
    }
  }

  private clearPending(): void {
    if (this.flushTimer !== null) clearTimeout(this.flushTimer);
    this.flushTimer = null;
    this.pending.clear();
  }

  private detachSocket(): void {
    const socket = this.socket;
    this.socket = null;
    if (!socket) return;
    socket.onopen = socket.onmessage = socket.onerror = socket.onclose = null;
    if (socket.readyState < 2) socket.close(1000, "snapshot resync");
  }
}
