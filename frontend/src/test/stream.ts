import type { PlatformEvent, StreamEnvironment, StreamSocket } from "@/shared/api/ws";

export class FakeStreamSocket implements StreamSocket {
  readyState = 0;
  onopen: StreamSocket["onopen"] = null;
  onmessage: StreamSocket["onmessage"] = null;
  onerror: StreamSocket["onerror"] = null;
  onclose: StreamSocket["onclose"] = null;
  readonly sent: string[] = [];
  readonly closes: { code?: number; reason?: string }[] = [];

  open() {
    this.readyState = 1;
    this.onopen?.(new Event("open"));
  }

  send(data: string) {
    if (this.readyState !== 1) throw new Error("Socket is not open");
    this.sent.push(data);
  }

  close(code?: number, reason?: string) {
    this.closes.push({ code, reason });
    this.readyState = 3;
  }

  receive(message: unknown) {
    this.receiveRaw(JSON.stringify(message));
  }

  receiveRaw(data: unknown) {
    this.onmessage?.(new MessageEvent("message", { data }));
  }

  disconnect() {
    this.readyState = 3;
    this.onclose?.(new CloseEvent("close", { code: 1006 }));
  }
}

export function tickerEvent(
  eventId = "snapshot-ticker", sequence?: number,
  options: { price?: string; symbol?: string; observedAt?: string } = {},
): PlatformEvent {
  return {
    type: "market.ticker", schema_version: "1", event_id: eventId,
    timestamp_utc: new Date().toISOString(), source: "bybit", sequence,
    payload: {
      symbol: options.symbol ?? "BTCUSDT", last_price: options.price ?? "65000.120000000000000001",
      bid1_price: "65000.11", ask1_price: "65000.13", high_price_24h: "66000",
      low_price_24h: "64000", volume_24h: "10.01", turnover_24h: "650651.2",
      price_change_24h: "0.001", observed_at: options.observedAt ?? new Date().toISOString(),
    },
  };
}

export function tradeEvent(eventId: string, sequence: number): PlatformEvent {
  return {
    type: "market.trade", schema_version: "1", event_id: eventId,
    timestamp_utc: new Date().toISOString(), source: "bybit", sequence,
    payload: {
      symbol: "BTCUSDT", trade_id: eventId, price: "65000.1", qty: "0.001",
      side: "Buy", exchange_time: new Date().toISOString(), observed_at: new Date().toISOString(),
    },
  };
}

export function snapshotBegin(socket: FakeStreamSocket, options: {
  environment?: StreamEnvironment;
  symbols?: { symbol: string; is_stale: boolean; source_time: string | null }[];
} = {}) {
  socket.receive({
    msg: "snapshot_begin", environment: options.environment ?? "paper", ts: new Date().toISOString(),
    symbols: options.symbols ?? [{ symbol: "BTCUSDT", is_stale: false, source_time: new Date().toISOString() }],
  });
}

export function snapshotEnd(socket: FakeStreamSocket) {
  socket.receive({ msg: "snapshot_end", ts: new Date().toISOString() });
}

export function sendSnapshot(socket: FakeStreamSocket, events = [tickerEvent()], environment: StreamEnvironment = "paper") {
  snapshotBegin(socket, { environment });
  for (const event of events) socket.receive(event);
  snapshotEnd(socket);
}
