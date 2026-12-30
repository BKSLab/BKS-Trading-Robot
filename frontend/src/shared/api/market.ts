import { z } from "zod";
import { api } from "@/shared/api/client";
import { candleSchema, orderBookSchema, publicTradeSchema, streamEnvironmentSchema, tickerSchema } from "@/shared/api/ws-protocol";

export const MARKET_SYMBOLS = ["BTCUSDT", "ETHUSDT"] as const;
export type MarketSymbol = typeof MARKET_SYMBOLS[number];
export const TIMEFRAMES = [
  { value: "1", label: "1m" }, { value: "3", label: "3m" },
  { value: "5", label: "5m" }, { value: "15", label: "15m" },
  { value: "60", label: "1h" }, { value: "240", label: "4h" }, { value: "D", label: "1d" },
] as const;
export type Timeframe = typeof TIMEFRAMES[number]["value"];
export const CANDLE_LIMIT = 200;
export const TRADE_LIMIT = 100;
export const MARKET_STALE_MS = 15_000;
export type Ticker = z.infer<typeof tickerSchema>;
export type Candle = z.infer<typeof candleSchema>;
export type OrderBookData = z.infer<typeof orderBookSchema>;
export type PublicTrade = z.infer<typeof publicTradeSchema>;

const metadata = z.object({
  source_time: z.string().datetime({ offset: true }).nullable(),
  received_at: z.string().datetime({ offset: true }),
  is_stale: z.boolean(),
  environment: streamEnvironmentSchema,
});
const tickerResponse = metadata.extend({ ticker: tickerSchema });
const candlesResponse = metadata.extend({ interval: z.string(), candles: z.array(candleSchema).max(1000) });
const orderBookResponse = metadata.extend({ orderbook: orderBookSchema });
const tradesResponse = metadata.extend({ trades: z.array(publicTradeSchema).max(200) });
export type MarketMetadata = z.infer<typeof metadata>;
export type TickerResponse = z.infer<typeof tickerResponse>;
export type CandlesResponse = z.infer<typeof candlesResponse>;
export type OrderBookResponse = z.infer<typeof orderBookResponse>;
export type TradesResponse = z.infer<typeof tradesResponse>;

async function read<T>(path: string, schema: z.ZodType<T>, signal?: AbortSignal): Promise<T> {
  const parsed = schema.safeParse(await api.get<unknown>(path, { signal }));
  if (!parsed.success) throw new Error("Backend вернул некорректные рыночные данные");
  return parsed.data;
}

function assertSymbol(actual: string, expected: MarketSymbol) {
  if (actual !== expected) throw new Error("Ответ backend относится к другому инструменту");
}

export const marketApi = {
  async ticker(symbol: MarketSymbol, signal?: AbortSignal) {
    const response = await read(`/api/v1/market/${symbol}/ticker`, tickerResponse, signal);
    assertSymbol(response.ticker.symbol, symbol);
    return response;
  },
  async candles(symbol: MarketSymbol, interval: Timeframe, signal?: AbortSignal) {
    const response = await read(`/api/v1/market/${symbol}/candles?interval=${interval}&limit=${CANDLE_LIMIT}`, candlesResponse, signal);
    if (response.interval !== interval) throw new Error("Ответ backend относится к другому таймфрейму");
    for (const candle of response.candles) {
      assertSymbol(candle.symbol, symbol);
      if (candle.interval !== interval) throw new Error("Свеча относится к другому таймфрейму");
    }
    return response;
  },
  async orderbook(symbol: MarketSymbol, depth: number, signal?: AbortSignal) {
    const response = await read(`/api/v1/market/${symbol}/orderbook?depth=${depth}`, orderBookResponse, signal);
    assertSymbol(response.orderbook.symbol, symbol);
    return response;
  },
  async trades(symbol: MarketSymbol, signal?: AbortSignal) {
    const response = await read(`/api/v1/market/${symbol}/trades?limit=${TRADE_LIMIT}`, tradesResponse, signal);
    for (const trade of response.trades) assertSymbol(trade.symbol, symbol);
    return response;
  },
};
