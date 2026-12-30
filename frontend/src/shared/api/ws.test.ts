import { QueryClient } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  apiQueryKeys, StreamClient, streamEventKey, streamKeys, streamUrl,
  type PlatformEvent, type StreamValue,
} from "@/shared/api/ws";
import {
  FakeStreamSocket, sendSnapshot, snapshotBegin, snapshotEnd, tickerEvent, tradeEvent,
} from "@/test/stream";
import orderUpdatedFixture from "@/test/fixtures/order-updated.json";

const INITIAL_TIME = new Date("2026-10-15T10:00:00Z");
const clients: StreamClient[] = [];
const queryClients: QueryClient[] = [];
type Options = ConstructorParameters<typeof StreamClient>[0];

function setup(options: Partial<Options> = {}) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: Infinity } } });
  const sockets: FakeStreamSocket[] = [];
  const factory = vi.fn(() => {
    const socket = new FakeStreamSocket();
    sockets.push(socket);
    return socket;
  });
  const onBatch = vi.fn();
  const onStatus = vi.fn();
  const client = new StreamClient({
    queryClient, socketFactory: factory, onBatch, onStatus, random: () => 0.5,
    url: "ws://localhost:8000/api/v1/stream", ...options,
  });
  clients.push(client);
  queryClients.push(queryClient);
  client.start();
  const socket = sockets[0];
  socket.open();
  const value = (channel: Parameters<typeof streamKeys.event>[0] = "market.ticker", scope = "BTCUSDT") =>
    queryClient.getQueryData<StreamValue>(streamKeys.event(channel, scope));
  return { client, queryClient, socket, sockets, factory, onBatch, onStatus, value };
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(INITIAL_TIME);
});

afterEach(() => {
  for (const client of clients.splice(0)) client.stop();
  for (const client of queryClients.splice(0)) client.clear();
  vi.clearAllTimers();
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe("StreamClient snapshot/delta contract", () => {
  it("accepts explicitly synthetic preview snapshots and deltas without relabeling their source", () => {
    const { socket, client, value } = setup();
    sendSnapshot(socket, [{ ...tickerEvent(), source: "preview.synthetic" }]);
    expect(value()?.event.source).toBe("preview.synthetic");
    expect(client.getStatus()).toMatchObject({ connection: "connected", environment: "paper" });

    socket.receive({
      ...tickerEvent("preview-delta", 1, { price: "65001.123456789" }),
      source: "preview.synthetic",
    });
    vi.advanceTimersByTime(500);
    expect(value()?.event).toMatchObject({
      event_id: "preview-delta", source: "preview.synthetic", payload: { last_price: "65001.123456789" },
    });
    expect(client.getStatus().phase).toBe("live");
  });

  it("publishes a complete snapshot atomically and preserves Decimal strings", () => {
    const { client, queryClient, socket, onBatch, value } = setup();
    queryClient.setQueryData(apiQueryKeys.market("BTCUSDT", "ticker"), { fromRest: true });
    queryClient.setQueryData(apiQueryKeys.market("ETHUSDT", "ticker"), { fromRest: true });
    expect(client.getStatus()).toMatchObject({ connection: "disconnected", environment: null });
    snapshotBegin(socket, { environment: "demo" });
    socket.receive(tickerEvent());
    expect(value()).toBeUndefined();
    expect(onBatch).not.toHaveBeenCalled();
    expect(client.getStatus()).toMatchObject({ phase: "snapshot", isStale: true, environment: null });

    snapshotEnd(socket);

    expect(value()).toMatchObject({ environment: "demo", isStale: false });
    expect(value()?.event.payload.last_price).toBe("65000.120000000000000001");
    expect(client.getStatus()).toMatchObject({ connection: "connected", environment: "demo" });
    expect(onBatch).toHaveBeenCalledOnce();
    expect(queryClient.getQueryState(apiQueryKeys.market("BTCUSDT", "ticker"))?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(apiQueryKeys.market("ETHUSDT", "ticker"))?.isInvalidated).toBe(false);
  });

  it("deduplicates event ids while advancing the per-connection delivery sequence", () => {
    const { client, socket, onBatch, value } = setup();
    sendSnapshot(socket);
    onBatch.mockClear();
    const first = tickerEvent("live-1", 1, { price: "65001" });
    socket.receive(first);
    vi.advanceTimersByTime(500);
    socket.receive(first);
    socket.receive({ ...first, sequence: 2 });
    socket.receive(tickerEvent("live-2", 3, { price: "65002" }));
    vi.advanceTimersByTime(500);

    expect(value()?.event.event_id).toBe("live-2");
    expect(onBatch.mock.calls.flatMap(([events]) => events.map((event: PlatformEvent) => event.event_id))).toEqual(["live-1", "live-2"]);
    expect(client.getStatus().connection).toBe("connected");
  });

  it("drops queued deltas on a gap, marks the old value stale and reconciles a new snapshot", () => {
    const { client, socket, sockets, factory, value, onBatch } = setup();
    sendSnapshot(socket);
    socket.receive(tickerEvent("queued", 1, { price: "1" }));
    socket.receive(tickerEvent("gap", 3, { price: "2" }));

    expect(client.getStatus()).toMatchObject({ phase: "reconnecting", isStale: true, error: { code: "sequence_gap" } });
    expect(value()).toMatchObject({ isStale: true, event: { event_id: "snapshot-ticker" } });
    expect(client.getDiagnostics().bufferedEvents).toBe(0);
    vi.advanceTimersByTime(499);
    expect(factory).toHaveBeenCalledOnce();
    vi.advanceTimersByTime(1);
    const reconnected = sockets[1];
    reconnected.open();
    sendSnapshot(reconnected, [tickerEvent("snapshot-2", undefined, { price: "65003" })]);
    reconnected.receive(tickerEvent("queued", 1));
    reconnected.receive(tickerEvent("new-live", 2, { price: "65004" }));
    vi.advanceTimersByTime(500);

    expect(value()).toMatchObject({ isStale: false, event: { event_id: "new-live" } });
    expect(client.getStatus()).toMatchObject({ connection: "connected", reconnectAttempt: 0, error: null });
    expect(onBatch.mock.calls.flatMap(([events]) => events.map((event: PlatformEvent) => event.event_id))).toEqual(["snapshot-ticker", "snapshot-2", "new-live"]);
  });

  it("resets the sequence after reconnect and rejects duplicate events from the preceding connection", () => {
    const { socket, sockets, value, onBatch } = setup();
    sendSnapshot(socket);
    socket.receive(tickerEvent("old-live", 1));
    vi.advanceTimersByTime(500);
    socket.disconnect();
    expect(value()?.isStale).toBe(true);
    vi.advanceTimersByTime(500);
    const next = sockets[1];
    next.open();
    sendSnapshot(next, [tickerEvent("fresh-snapshot")]);
    onBatch.mockClear();
    next.receive(tickerEvent("old-live", 1));
    next.receive(tickerEvent("new-live", 2));
    vi.advanceTimersByTime(500);
    expect(value()?.event.event_id).toBe("new-live");
    expect(onBatch).toHaveBeenCalledOnce();
  });

  it("never rolls back a newer price when the reconnect snapshot or a queued delta is older", () => {
    const { client, socket, sockets, value } = setup();
    sendSnapshot(socket, [tickerEvent("current", undefined, { price: "70000" })]);
    socket.disconnect();
    vi.advanceTimersByTime(500);
    const next = sockets[1];
    next.open();
    const older = new Date(INITIAL_TIME.getTime() - 2000).toISOString();
    sendSnapshot(next, [tickerEvent("old-snapshot", undefined, { price: "60000", observedAt: older })]);
    next.receive(tickerEvent("old-delta", 1, { price: "60001", observedAt: older }));
    vi.advanceTimersByTime(0);
    expect(value()).toMatchObject({ isStale: true, event: { event_id: "current" } });
    expect(client.getStatus().connection).toBe("stale");
    next.receive(tickerEvent("fresh", 2, { price: "70001" }));
    vi.advanceTimersByTime(0);
    expect(value()).toMatchObject({ isStale: false, event: { event_id: "fresh" } });
  });

  it("uses source time and keeps upstream orderbook sequence separate from delivery sequence", () => {
    const { socket, client, value } = setup();
    const book: PlatformEvent = {
      type: "market.orderbook", schema_version: "1", event_id: "book-snapshot", source: "bybit",
      timestamp_utc: new Date().toISOString(), payload: {
        symbol: "BTCUSDT", bids: [{ price: "65000.1", qty: "0.1" }], asks: [{ price: "65000.2", qty: "0.2" }],
        sequence: 1_000_000, update_id: 300, received_at: new Date().toISOString(), exchange_time: new Date().toISOString(),
      },
    };
    sendSnapshot(socket, [book]);
    socket.receive({ ...book, event_id: "late-book", sequence: 1, payload: {
      ...book.payload, received_at: new Date().toISOString(), exchange_time: new Date(INITIAL_TIME.getTime() - 1000).toISOString(),
    } });
    socket.receive(tickerEvent("delivery-2", 2));
    vi.advanceTimersByTime(500);
    expect(value("market.orderbook")?.event.event_id).toBe("book-snapshot");
    expect(value()?.event.event_id).toBe("delivery-2");
    expect(client.getStatus().connection).toBe("connected");
  });

  it("filters initial all-symbol snapshots and sends the requested subscription", () => {
    const { socket, queryClient, value } = setup({ symbols: ["BTCUSDT"], channels: ["market.ticker"] });
    expect(socket.sent.map((message) => JSON.parse(message))).toContainEqual({ op: "subscribe", symbols: ["BTCUSDT"], channels: ["market.ticker"] });
    sendSnapshot(socket, [tickerEvent(), tickerEvent("eth", undefined, { symbol: "ETHUSDT" }), tradeEvent("trade", 1)]);
    expect(value()).toBeDefined();
    expect(queryClient.getQueryData(streamKeys.event("market.ticker", "ETHUSDT"))).toBeUndefined();
    expect(value("market.trade")).toBeUndefined();
  });
});

describe("freshness, heartbeat and cleanup", () => {
  it("heartbeats keep the transport alive without refreshing old prices or the last source timestamp", () => {
    const { client, socket, value } = setup({ staleAfterMs: 1000, heartbeatIntervalMs: 200, heartbeatTimeoutMs: 5000 });
    sendSnapshot(socket);
    for (let i = 0; i < 4; i++) {
      vi.advanceTimersByTime(250);
      socket.receive({ msg: "heartbeat", ts: new Date().toISOString() });
    }
    expect(socket.sent.map((message) => JSON.parse(message)).filter((message) => message.op === "ping").length).toBeGreaterThan(1);
    expect(value()?.isStale).toBe(true);
    expect(client.getStatus()).toMatchObject({ connection: "stale", lastMarketUpdateAt: INITIAL_TIME.getTime() });
    socket.receive(tickerEvent("fresh", 1));
    vi.advanceTimersByTime(0);
    expect(value()?.isStale).toBe(false);
    expect(client.getStatus().connection).toBe("connected");
  });

  it("honors stale snapshot metadata and old payload timestamps", () => {
    const { client, socket, value } = setup({ staleAfterMs: 1000 });
    snapshotBegin(socket, { symbols: [{ symbol: "BTCUSDT", is_stale: true, source_time: null }] });
    socket.receive(tickerEvent());
    snapshotEnd(socket);
    expect(value()?.isStale).toBe(true);
    expect(client.getStatus().connection).toBe("stale");
    socket.receive(tickerEvent("fresh", 1));
    vi.advanceTimersByTime(500);
    expect(client.getStatus().connection).toBe("connected");

    socket.receive(tickerEvent("late", 2, { observedAt: new Date(INITIAL_TIME.getTime() - 10_000).toISOString() }));
    vi.advanceTimersByTime(500);
    expect(value()?.event.event_id).toBe("fresh");
    expect(value()?.isStale).toBe(true);
  });

  it("marks an upstream disconnection stale immediately and waits for fresh data after upstream reconnect", () => {
    const { client, socket, value } = setup();
    sendSnapshot(socket);
    const status = (state: "CONNECTED" | "DISCONNECTED", sequence: number) => ({
      type: "system.status", schema_version: "1", event_id: `status-${sequence}`,
      timestamp_utc: new Date().toISOString(), source: "system", sequence,
      payload: { component: "bybit.ws.public", state, last_message_at: null, detail: null },
    });
    socket.receive(tickerEvent("queued-before-loss", 1));
    socket.receive(status("DISCONNECTED", 2));
    expect(value()?.isStale).toBe(true);
    expect(client.getDiagnostics().bufferedEvents).toBe(0);
    expect(client.getStatus().connection).toBe("stale");
    socket.receive(status("CONNECTED", 3));
    expect(value()?.isStale).toBe(true);
    socket.receive(tickerEvent("after-recovery", 4));
    vi.advanceTimersByTime(500);
    expect(value()).toMatchObject({ isStale: false, event: { event_id: "after-recovery" } });
    expect(client.getStatus().connection).toBe("connected");
  });

  it("restores market freshness independently of historical trading events after reconnect", () => {
    const { client, socket, sockets, queryClient, value } = setup();
    sendSnapshot(socket);
    socket.receive(orderUpdatedFixture);
    queryClient.setQueryData(apiQueryKeys.orders, { orders: ["from-rest-before-disconnect"] });
    expect(queryClient.getQueryState(apiQueryKeys.orders)?.isInvalidated).toBe(false);
    socket.disconnect();
    vi.advanceTimersByTime(500);
    sockets[1].open();
    sendSnapshot(sockets[1], [tickerEvent("restored-market")]);
    // The market snapshot cannot verify an account/order state; it remains stale
    // until its own server update while the recovered market feed is live.
    expect(queryClient.getQueryData<StreamValue>(streamKeys.event("order.updated", "link-1"))?.isStale).toBe(true);
    expect(value()?.isStale).toBe(false);
    expect(client.getStatus().connection).toBe("connected");
    expect(queryClient.getQueryState(apiQueryKeys.orders)?.isInvalidated).toBe(true);
  });

  it("reconnects a silent socket and uses capped exponential backoff until a complete snapshot", () => {
    const { client, socket, sockets, factory } = setup({ heartbeatIntervalMs: 100, heartbeatTimeoutMs: 300, reconnectBaseMs: 100, reconnectMaxMs: 250 });
    sendSnapshot(socket);
    vi.advanceTimersByTime(300);
    expect(client.getStatus().error?.code).toBe("heartbeat_timeout");
    vi.advanceTimersByTime(100);
    expect(factory).toHaveBeenCalledTimes(2);
    sockets[1].disconnect();
    vi.advanceTimersByTime(199);
    expect(factory).toHaveBeenCalledTimes(2);
    vi.advanceTimersByTime(1);
    expect(factory).toHaveBeenCalledTimes(3);
    sockets[2].disconnect();
    vi.advanceTimersByTime(249);
    expect(factory).toHaveBeenCalledTimes(3);
    vi.advanceTimersByTime(1);
    expect(factory).toHaveBeenCalledTimes(4);
    sockets[3].open();
    sendSnapshot(sockets[3], [tickerEvent("restored")]);
    expect(client.getStatus().reconnectAttempt).toBe(0);
  });

  it("ends a revoked session on 4401 without reconnecting or accepting late messages", () => {
    const onUnauthorized = vi.fn();
    const { client, socket, factory, onBatch } = setup({ onUnauthorized });
    sendSnapshot(socket);
    socket.receive(tickerEvent("queued", 1));
    onBatch.mockClear();
    const lateMessage = socket.onmessage;
    socket.onclose?.(new CloseEvent("close", { code: 4401 }));
    lateMessage?.(new MessageEvent("message", { data: JSON.stringify(tickerEvent("late", 2)) }));
    vi.advanceTimersByTime(60_000);
    expect(onUnauthorized).toHaveBeenCalledOnce();
    expect(factory).toHaveBeenCalledOnce();
    expect(onBatch).not.toHaveBeenCalled();
    expect(client.getStatus().phase).toBe("stopped");
    expect(vi.getTimerCount()).toBe(0);
  });

  it("bounds an unfinished snapshot and closes it on timeout", () => {
    const { client, socket, value } = setup({ connectionTimeoutMs: 1000 });
    snapshotBegin(socket);
    socket.receive(tickerEvent());
    vi.advanceTimersByTime(1000);
    expect(value()).toBeUndefined();
    expect(client.getStatus()).toMatchObject({ phase: "reconnecting", error: { code: "connection_timeout" } });
    expect(client.getDiagnostics().bufferedEvents).toBe(0);
  });

  it("cleans up pending batches, retry timers, heartbeat timers and late socket callbacks", () => {
    const { client, socket, factory, onBatch, onStatus, value } = setup();
    sendSnapshot(socket);
    socket.receive(tickerEvent("queued", 1));
    const lateMessage = socket.onmessage;
    socket.disconnect();
    client.stop();
    onBatch.mockClear();
    onStatus.mockClear();
    lateMessage?.(new MessageEvent("message", { data: JSON.stringify(tickerEvent("late", 2)) }));
    vi.advanceTimersByTime(60_000);
    expect(factory).toHaveBeenCalledOnce();
    expect(onBatch).not.toHaveBeenCalled();
    expect(onStatus).not.toHaveBeenCalled();
    expect(client.getDiagnostics().bufferedEvents).toBe(0);
    expect(value()?.isStale).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
  });
});

describe("backpressure and validation", () => {
  it("publishes ticker at most twice and orderbook at most five times per second", () => {
    const { socket, onBatch } = setup();
    const book = {
      type: "market.orderbook", schema_version: "1", event_id: "book-snapshot", source: "bybit",
      timestamp_utc: new Date().toISOString(), payload: {
        symbol: "BTCUSDT", bids: [{ price: "65000.1", qty: "0.1" }], asks: [{ price: "65000.2", qty: "0.2" }],
        received_at: new Date().toISOString(), exchange_time: new Date().toISOString(),
      },
    };
    snapshotBegin(socket);
    socket.receive(tickerEvent());
    socket.receive(book);
    snapshotEnd(socket);
    onBatch.mockClear();
    for (let i = 1; i <= 20; i++) {
      vi.advanceTimersByTime(50);
      socket.receive(tickerEvent(`ticker-${i}`, i * 2 - 1));
      socket.receive({ ...book, event_id: `book-${i}`, sequence: i * 2, timestamp_utc: new Date().toISOString(),
        payload: { ...book.payload, exchange_time: new Date().toISOString(), received_at: new Date().toISOString() },
      });
    }
    const published = onBatch.mock.calls.flatMap(([events]) => events as PlatformEvent[]);
    expect(published.filter((event) => event.type === "market.ticker")).toHaveLength(2);
    expect(published.filter((event) => event.type === "market.orderbook")).toHaveLength(5);
  });

  it("coalesces a quote burst and bounds the deduplication set before publishing to React", () => {
    const { client, socket, onBatch, value } = setup({ maxBufferedEvents: 3, maxSeenEventIds: 64 });
    sendSnapshot(socket);
    onBatch.mockClear();
    for (let i = 1; i <= 2000; i++) socket.receive(tickerEvent(`burst-${i}`, i, { price: String(65000 + i) }));
    expect(client.getDiagnostics()).toEqual({ bufferedEvents: 1, seenEventIds: 64 });
    expect(onBatch).not.toHaveBeenCalled();
    vi.advanceTimersByTime(499);
    expect(onBatch).not.toHaveBeenCalled();
    vi.advanceTimersByTime(1);
    expect(onBatch).toHaveBeenCalledOnce();
    expect(onBatch.mock.calls[0][0]).toHaveLength(1);
    expect(value()?.event.payload.last_price).toBe("67000");
  });

  it("resynchronizes instead of silently losing non-coalescible events on overflow", () => {
    const { client, socket, onBatch, value } = setup({ maxBufferedEvents: 3 });
    sendSnapshot(socket);
    onBatch.mockClear();
    for (let i = 1; i <= 4; i++) socket.receive(tradeEvent(`trade-${i}`, i));
    expect(client.getStatus()).toMatchObject({ isStale: true, error: { code: "backpressure" } });
    expect(client.getDiagnostics().bufferedEvents).toBe(0);
    expect(value()?.isStale).toBe(true);
    expect(onBatch).not.toHaveBeenCalled();
  });

  it("caps the number of cached stream scopes", () => {
    const { queryClient, socket } = setup({ maxCachedEvents: 3 });
    sendSnapshot(socket);
    for (let i = 1; i <= 10; i++) {
      socket.receive(tickerEvent(`symbol-${i}`, i, { symbol: `COIN${i}USDT` }));
      vi.advanceTimersByTime(500);
    }
    expect(queryClient.getQueryCache().findAll({ queryKey: streamKeys.events })).toHaveLength(3);
  });

  it.each([
    ["JSON", "{"],
    ["binary", new ArrayBuffer(2)],
    ["version", JSON.stringify({ ...tickerEvent("bad", 1), schema_version: "2" })],
    ["price", JSON.stringify({ ...tickerEvent("bad", 1), payload: { ...tickerEvent().payload, last_price: 65000 } })],
    ["control", JSON.stringify({ msg: "heartbeat", ts: "yesterday" })],
  ])("rejects invalid %s input and keeps the previous price stale", (_name, raw) => {
    const { client, socket, value } = setup();
    sendSnapshot(socket);
    socket.receiveRaw(raw);
    expect(client.getStatus()).toMatchObject({ phase: "reconnecting", error: { code: "invalid_message" } });
    expect(value()).toMatchObject({ isStale: true, event: { event_id: "snapshot-ticker" } });
  });

  it("rejects live data before the initial snapshot and an event from a different environment", () => {
    const first = setup();
    first.socket.receive(tickerEvent("premature", 1));
    expect(first.client.getStatus().error?.code).toBe("snapshot_required");
    const second = setup();
    sendSnapshot(second.socket);
    second.socket.receive({ ...tickerEvent("wrong-mode", 1), environment: "live" });
    expect(second.client.getStatus().error?.code).toBe("invalid_message");
    expect(second.value()?.isStale).toBe(true);
  });

  it("accepts the actual backend OrderUpdatedPayload without a symbol and invalidates orders immediately", () => {
    // Fixture serialized by backend OrderStateTransition/build_order_updated_event,
    // not the ExchangeOrder example in platform_event.schema.json.
    const { client, socket, queryClient, onBatch } = setup();
    queryClient.setQueryData(apiQueryKeys.orders, { orders: [] });
    sendSnapshot(socket);
    onBatch.mockClear();
    socket.receive(orderUpdatedFixture);
    const result = queryClient.getQueryData<StreamValue>(streamKeys.event("order.updated", "link-1"));
    expect(result?.event.payload).toMatchObject({ to_status: "FILLED", filled_qty: "0.001", avg_fill_price: "65000.25" });
    expect(result?.sourceTime).toBe(orderUpdatedFixture.timestamp_utc);
    expect(queryClient.getQueryState(apiQueryKeys.orders)?.isInvalidated).toBe(true);
    expect(onBatch).toHaveBeenCalledOnce();
    expect(client.getStatus().connection).toBe("connected");
  });

  it("maps secure and relative backend URLs to the implemented stream endpoint", () => {
    expect(streamUrl("")).toBe(`${window.location.origin.replace(/^http/, "ws")}/api/v1/stream`);
    expect(streamUrl("https://robot.example/")).toBe("wss://robot.example/api/v1/stream");
    expect(streamUrl("/backend")).toBe(`${window.location.origin.replace(/^http/, "ws")}/backend/api/v1/stream`);
  });

  it("includes candle intervals in stream keys", () => {
    const event: PlatformEvent = {
      type: "market.kline", schema_version: "1", event_id: "candle", source: "bybit", timestamp_utc: new Date().toISOString(),
      payload: { symbol: "BTCUSDT", interval: "1", open_time: new Date().toISOString(), open: "1", high: "2", low: "1", close: "2", volume: "0.1", is_closed: false },
    };
    expect(streamEventKey(event)).toEqual(streamKeys.event("market.kline", "BTCUSDT", "1"));
  });
});
