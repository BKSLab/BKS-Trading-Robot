import { addDecimal } from "@/shared/lib/decimal";
import type { Candle, MarketSymbol, PublicTrade, Timeframe } from "@/shared/api/market";
import { tickerEvent } from "@/test/stream";

export function candleFixture(symbol: MarketSymbol = "BTCUSDT", interval: Timeframe = "1", offset = 0): Candle {
  const ms = interval === "D" ? 86_400_000 : Number(interval) * 60_000;
  const price = symbol === "BTCUSDT" ? "65000.120000000000000001" : "3500.120000000000000001";
  return { symbol, interval, open_time: new Date(Math.floor(Date.now() / ms) * ms + offset * ms).toISOString(),
    open: price, high: addDecimal(price, "2"), low: addDecimal(price, "-1"), close: addDecimal(price, "1"),
    volume: "0.123456789012345678", turnover: "8000.1", is_closed: true };
}

export function tradeFixture(id: string, symbol: MarketSymbol = "BTCUSDT", offset = 0): PublicTrade {
  return { symbol, trade_id: id, side: "Buy", price: "65000.1", qty: "0.001",
    exchange_time: new Date(Date.now() + offset).toISOString(), observed_at: new Date().toISOString() };
}

export function marketFixture(symbol: MarketSymbol = "BTCUSDT", interval: Timeframe = "1") {
  const ticker = tickerEvent("fixture", undefined, { symbol, price: symbol === "BTCUSDT" ? "65000.120000000000000001" : "3500.2" });
  if (ticker.type !== "market.ticker") throw new Error("Invalid fixture");
  const metadata = { environment: "paper" as const, source_time: new Date().toISOString(), received_at: new Date().toISOString(), is_stale: false };
  const bestBid = symbol === "BTCUSDT" ? "65000.10" : "3500.10";
  const bestAsk = addDecimal(bestBid, "0.10");
  return {
    ticker: { ...metadata, ticker: ticker.payload },
    candles: { ...metadata, interval, candles: Array.from({ length: 30 }, (_, index) => candleFixture(symbol, interval, index - 30)) },
    orderbook: { ...metadata, orderbook: {
      symbol, bids: [{ price: bestBid, qty: "0.100000000000000001" }, { price: addDecimal(bestBid, "-1"), qty: "0.2" }],
      asks: [{ price: bestAsk, qty: "0.3" }, { price: addDecimal(bestAsk, "1"), qty: "0.4" }],
      received_at: metadata.received_at, exchange_time: metadata.source_time,
    } },
    trades: { ...metadata, trades: [
      { ...tradeFixture("at-threshold", symbol), price: "10000", qty: "1" },
      { ...tradeFixture("below-threshold", symbol, -1), price: "9999.999999999999999999", qty: "1", side: "Sell" as const },
      tradeFixture("small", symbol, -2),
    ] },
  };
}

export function mockResponse(body: unknown, status = 200): Response {
  return { ok: status >= 200 && status < 300, status, json: async () => body } as Response;
}

export function routeMarketRequest(input: string | URL | Request): Response {
  const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url, window.location.href);
  const [, symbol, resource] = /\/market\/(BTCUSDT|ETHUSDT)\/(ticker|candles|orderbook|trades)$/.exec(url.pathname) ?? [];
  if (!symbol || !resource) return mockResponse({ message: "Unknown fixture endpoint" }, 404);
  const fixture = marketFixture(symbol as MarketSymbol, (url.searchParams.get("interval") ?? "1") as Timeframe);
  return mockResponse(fixture[resource as keyof typeof fixture]);
}
