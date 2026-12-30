import { QueryClient } from "@tanstack/react-query";
import { describe, expect, it } from "vitest";
import { CANDLE_LIMIT, TRADE_LIMIT } from "@/shared/api/market";
import { marketStreamKeys, mergeCandles, mergeTrades, projectMarketBatch, type CandleSeries, type TradeSeries } from "@/shared/api/market-stream";
import { streamEventKey, type PlatformEvent, type StreamValue } from "@/shared/api/ws";
import { candleFixture, tradeFixture } from "@/test/market";

describe("bounded market projection", () => {
  it("reconciles HTTP history and WS revisions by UTC instant and never reopens a closed candle", () => {
    const closed = candleFixture();
    const open = { ...closed, open_time: closed.open_time.replace("Z", "+00:00"), close: "1", is_closed: false };
    expect(mergeCandles([closed], [open])).toEqual([closed]);
    const updated = { ...open, close: "65002", is_closed: true };
    expect(mergeCandles([closed], [updated])).toEqual([updated]);
  });

  it("caps candles and preserves ascending order", () => {
    const incoming = Array.from({ length: 500 }, (_, i) => candleFixture("BTCUSDT", "1", i - 500));
    const result = mergeCandles([], incoming.reverse());
    expect(result).toHaveLength(CANDLE_LIMIT);
    expect(Date.parse(result[0].open_time)).toBeLessThan(Date.parse(result.at(-1)!.open_time));
  });

  it("deduplicates REST and WS trades by exchange trade_id and keeps the newest bounded window", () => {
    const history = Array.from({ length: 500 }, (_, i) => tradeFixture(String(i), "BTCUSDT", i));
    const duplicate = { ...history[499], qty: "0.2" };
    const result = mergeTrades(history, [duplicate]);
    expect(result).toHaveLength(TRADE_LIMIT);
    expect(result[0]).toEqual(duplicate);
    expect(new Set(result.map((trade) => trade.trade_id)).size).toBe(TRADE_LIMIT);
  });

  it("projects every trade in a batch and isolates symbols, timeframes and environments", () => {
    const queryClient = new QueryClient({ defaultOptions: { queries: { gcTime: Infinity } } });
    const events: PlatformEvent[] = [
      ...["BTCUSDT", "ETHUSDT"].flatMap((symbol) => ["1", "3"].map((interval) => ({
        type: "market.kline" as const, schema_version: "1" as const, event_id: `${symbol}-${interval}`, source: "bybit" as const,
        timestamp_utc: new Date().toISOString(), payload: candleFixture(symbol as "BTCUSDT", interval as "1"),
      }))),
      ...Array.from({ length: 20 }, (_, i) => ({ type: "market.trade" as const, schema_version: "1" as const,
        event_id: `trade-${i}`, source: "bybit" as const, timestamp_utc: new Date().toISOString(), payload: tradeFixture(String(i), "BTCUSDT", i) })),
    ];
    for (const event of events) queryClient.setQueryData<StreamValue>(streamEventKey(event), {
      event, environment: "paper", sourceTime: event.timestamp_utc, receivedAt: Date.now(), publishedAt: Date.now(), isStale: false,
    });
    projectMarketBatch(queryClient, events);
    expect(queryClient.getQueryData<TradeSeries>(marketStreamKeys.trades("BTCUSDT"))?.trades).toHaveLength(20);
    expect(queryClient.getQueryData<CandleSeries>(marketStreamKeys.candles("ETHUSDT", "3"))?.candles[0]).toMatchObject({ symbol: "ETHUSDT", interval: "3" });
    const newTrade = { ...events.at(-1)!, event_id: "demo", payload: tradeFixture("demo") } as PlatformEvent;
    queryClient.setQueryData<StreamValue>(streamEventKey(newTrade), { event: newTrade, environment: "demo", sourceTime: newTrade.timestamp_utc, receivedAt: Date.now(), publishedAt: Date.now(), isStale: false });
    projectMarketBatch(queryClient, [newTrade]);
    expect(queryClient.getQueryData<TradeSeries>(marketStreamKeys.trades("BTCUSDT"))).toMatchObject({ environment: "demo", trades: [{ trade_id: "demo" }] });
    queryClient.clear();
  });
});
