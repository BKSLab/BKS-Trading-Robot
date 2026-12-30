import { notifyManager, type QueryClient } from "@tanstack/react-query";
import { CANDLE_LIMIT, MARKET_SYMBOLS, TIMEFRAMES, TRADE_LIMIT, type Candle, type PublicTrade } from "@/shared/api/market";
import { streamEventKey, type PlatformEvent, type StreamEnvironment, type StreamValue } from "@/shared/api/ws";

export const marketStreamKeys = {
  candles: (symbol: string, interval: string) => ["market-stream", "candles", symbol, interval] as const,
  trades: (symbol: string) => ["market-stream", "trades", symbol] as const,
};
export interface CandleSeries { environment: StreamEnvironment; candles: Candle[] }
export interface TradeSeries { environment: StreamEnvironment; trades: PublicTrade[] }

export function mergeCandles(history: readonly Candle[], incoming: readonly Candle[]): Candle[] {
  const byTime = new Map(history.map((candle) => [Date.parse(candle.open_time), candle]));
  for (const candle of incoming) {
    const key = Date.parse(candle.open_time);
    const previous = byTime.get(key);
    if (!previous?.is_closed || candle.is_closed) byTime.set(key, candle);
  }
  return [...byTime.values()].sort((a, b) => Date.parse(a.open_time) - Date.parse(b.open_time)).slice(-CANDLE_LIMIT);
}

export function mergeTrades(history: readonly PublicTrade[], incoming: readonly PublicTrade[]): PublicTrade[] {
  const byId = new Map(history.map((trade) => [trade.trade_id, trade]));
  for (const trade of incoming) byId.set(trade.trade_id, trade);
  return [...byId.values()].sort((a, b) => Date.parse(b.exchange_time) - Date.parse(a.exchange_time) || a.trade_id.localeCompare(b.trade_id)).slice(0, TRADE_LIMIT);
}

/** Project all accepted trades, not just the final trade cached in each batch. */
export function projectMarketBatch(queryClient: QueryClient, events: readonly PlatformEvent[]): void {
  const candles = new Map<string, { symbol: string; interval: string; environment: StreamEnvironment; items: Candle[] }>();
  const trades = new Map<string, { environment: StreamEnvironment; items: PublicTrade[] }>();
  for (const event of events) {
    if (event.type !== "market.kline" && event.type !== "market.trade") continue;
    if (!MARKET_SYMBOLS.some((symbol) => symbol === event.payload.symbol)) continue;
    const value = queryClient.getQueryData<StreamValue>(streamEventKey(event));
    if (!value) continue;
    if (event.type === "market.kline") {
      if (!TIMEFRAMES.some((interval) => interval.value === event.payload.interval)) continue;
      const key = `${event.payload.symbol}:${event.payload.interval}`;
      const group = candles.get(key) ?? { symbol: event.payload.symbol, interval: event.payload.interval, environment: value.environment, items: [] };
      group.items.push(event.payload);
      candles.set(key, group);
    } else {
      const group = trades.get(event.payload.symbol) ?? { environment: value.environment, items: [] };
      group.items.push(event.payload);
      trades.set(event.payload.symbol, group);
    }
  }
  notifyManager.batch(() => {
    for (const group of candles.values()) {
      queryClient.setQueryData<CandleSeries>(marketStreamKeys.candles(group.symbol, group.interval), (previous) => ({
        environment: group.environment,
        candles: mergeCandles(previous?.environment === group.environment ? previous.candles : [], group.items),
      }));
    }
    for (const [symbol, group] of trades) {
      queryClient.setQueryData<TradeSeries>(marketStreamKeys.trades(symbol), (previous) => ({
        environment: group.environment,
        trades: mergeTrades(previous?.environment === group.environment ? previous.trades : [], group.items),
      }));
    }
  });
}
