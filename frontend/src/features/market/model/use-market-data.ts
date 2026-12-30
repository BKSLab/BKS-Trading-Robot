import { useCallback, useEffect, useMemo, useState, useSyncExternalStore } from "react";
import { skipToken, useQuery } from "@tanstack/react-query";
import {
  marketApi, MARKET_STALE_MS, type Candle, type MarketMetadata, type MarketSymbol,
  type OrderBookData, type PublicTrade, type Ticker, type Timeframe,
} from "@/shared/api/market";
import { marketStreamKeys, mergeCandles, mergeTrades, type CandleSeries, type TradeSeries } from "@/shared/api/market-stream";
import { apiQueryKeys, streamKeys, type EventChannel, type StreamEnvironment, type StreamValue } from "@/shared/api/ws";
import { useUiStore } from "@/shared/config/ui-store";

export interface MarketFeed {
  source: "REST" | "WS";
  sourceTime: string | null;
  receivedAt: string;
  environment: StreamEnvironment;
  isStale: boolean;
}
export interface MarketResource<T> {
  data: T | undefined;
  feed: MarketFeed | null;
  loading: boolean;
  error: Error | null;
}
const EMPTY_CANDLES: Candle[] = [];
const EMPTY_TRADES: PublicTrade[] = [];
const VISIBLE_PROPS = ["data", "error", "status", "fetchStatus"] as const;

function subscribeVisibility(callback: () => void) {
  document.addEventListener("visibilitychange", callback);
  return () => document.removeEventListener("visibilitychange", callback);
}
function isVisible() { return document.visibilityState !== "hidden"; }

function restFeed(value: MarketMetadata | undefined): MarketFeed | null {
  return value ? {
    source: "REST", sourceTime: value.source_time, receivedAt: value.received_at,
    environment: value.environment, isStale: value.is_stale,
  } : null;
}
function wsFeed(value: StreamValue | undefined): MarketFeed | null {
  return value ? {
    source: "WS", sourceTime: value.sourceTime, receivedAt: new Date(value.receivedAt).toISOString(),
    environment: value.environment, isStale: value.isStale,
  } : null;
}
function expired(feed: MarketFeed | null) {
  return feed !== null && (feed.isStale || feed.sourceTime === null || Date.now() - Date.parse(feed.sourceTime) >= MARKET_STALE_MS);
}
function useResource<T>(value: { data: T | undefined; feed: MarketFeed | null }, fetching: boolean, error: Error | null, recovering: boolean): MarketResource<T> {
  const isStale = expired(value.feed) || recovering;
  return useMemo(() => ({
    ...value, feed: value.feed ? { ...value.feed, isStale } : null,
    loading: value.data === undefined && fetching, error,
  }), [value, fetching, error, isStale]);
}

function useStream(channel: EventChannel, symbol: string, interval: string, visible: boolean) {
  return useQuery<StreamValue>({
    queryKey: streamKeys.event(channel, symbol, interval), queryFn: skipToken, staleTime: Infinity,
    notifyOnChangeProps: visible ? ["data"] : [],
  }).data;
}

function choose<T>(rest: T | undefined, restMetadata: MarketMetadata | undefined, stream: T | undefined, value: StreamValue | undefined) {
  if (stream !== undefined && value && (rest === undefined || !restMetadata?.source_time || Date.parse(value.sourceTime) >= Date.parse(restMetadata.source_time))) {
    return { data: stream, feed: wsFeed(value) };
  }
  return { data: rest, feed: restFeed(restMetadata) };
}

export function useMarketData(symbol: MarketSymbol, interval: Timeframe, depth: number, { includeTrades = true } = {}) {
  const visible = useSyncExternalStore(subscribeVisibility, isVisible, () => true);
  const tradingMode = useUiStore((state) => state.tradingMode);
  const wsPhase = useUiStore((state) => state.wsPhase);
  const [ageRevision, updateAge] = useState(0);
  const notifyOnChangeProps = visible ? [...VISIBLE_PROPS] : [];
  const options = { staleTime: Infinity, refetchOnMount: "always" as const, notifyOnChangeProps };
  const tickerQuery = useQuery({ ...options, queryKey: apiQueryKeys.market(symbol, "ticker"), queryFn: ({ signal }) => marketApi.ticker(symbol, signal) });
  const candlesQuery = useQuery({ ...options, queryKey: apiQueryKeys.market(symbol, "candles", interval), queryFn: ({ signal }) => marketApi.candles(symbol, interval, signal) });
  const bookQuery = useQuery({ ...options, queryKey: [...apiQueryKeys.market(symbol, "orderbook"), depth], queryFn: ({ signal }) => marketApi.orderbook(symbol, depth, signal) });
  const tradesQuery = useQuery({ ...options, enabled: includeTrades, queryKey: apiQueryKeys.market(symbol, "trades"), queryFn: ({ signal }) => marketApi.trades(symbol, signal) });
  const tickerEvent = useStream("market.ticker", symbol, "", visible);
  const candleEvent = useStream("market.kline", symbol, interval, visible);
  const bookEvent = useStream("market.orderbook", symbol, "", visible);
  const tradeEvent = useStream("market.trade", symbol, "", visible && includeTrades);
  const candleSeries = useQuery<CandleSeries>({ queryKey: marketStreamKeys.candles(symbol, interval), queryFn: skipToken, staleTime: Infinity, notifyOnChangeProps: visible ? ["data"] : [] }).data;
  const tradeSeries = useQuery<TradeSeries>({ queryKey: marketStreamKeys.trades(symbol), queryFn: skipToken, staleTime: Infinity, notifyOnChangeProps: visible && includeTrades ? ["data"] : [] }).data;
  const matches = useCallback((data: { environment: string } | undefined) => data !== undefined && (tradingMode === null || data.environment === tradingMode), [tradingMode]);
  const tickerRest = matches(tickerQuery.data) ? tickerQuery.data : undefined;
  const candlesRest = matches(candlesQuery.data) ? candlesQuery.data : undefined;
  const bookRest = matches(bookQuery.data) ? bookQuery.data : undefined;
  const tradesRest = matches(tradesQuery.data) ? tradesQuery.data : undefined;
  const tickerWs = matches(tickerEvent) && tickerEvent?.event.type === "market.ticker" ? tickerEvent : undefined;
  const candleWs = matches(candleEvent) && candleEvent?.event.type === "market.kline" ? candleEvent : undefined;
  const bookWs = matches(bookEvent) && bookEvent?.event.type === "market.orderbook" ? bookEvent : undefined;
  const tradeWs = matches(tradeEvent) && tradeEvent?.event.type === "market.trade" ? tradeEvent : undefined;

  const tickerData = useMemo(() => choose<Ticker>(tickerRest?.ticker, tickerRest,
    tickerWs?.event.type === "market.ticker" ? tickerWs.event.payload : undefined, tickerWs), [tickerRest, tickerWs]);
  const bookData = useMemo(() => choose<OrderBookData>(bookRest?.orderbook, bookRest,
    bookWs?.event.type === "market.orderbook" ? bookWs.event.payload : undefined, bookWs), [bookRest, bookWs]);
  const candleData = useMemo(() => {
    const incoming = matches(candleSeries) ? candleSeries!.candles : EMPTY_CANDLES;
    const candles = mergeCandles(candlesRest?.candles ?? EMPTY_CANDLES, incoming);
    const lastWs = incoming.at(-1);
    const feed = candleWs && lastWs && lastWs.open_time === candles.at(-1)?.open_time ? wsFeed(candleWs) : restFeed(candlesRest);
    return { data: candlesRest || incoming.length > 0 ? candles : undefined, feed };
  }, [candleSeries, candleWs, candlesRest, matches]);
  const tradeData = useMemo(() => {
    const incoming = matches(tradeSeries) ? tradeSeries!.trades : EMPTY_TRADES;
    const trades = mergeTrades(tradesRest?.trades ?? EMPTY_TRADES, incoming);
    const feed = tradeWs && (!tradesRest?.source_time || Date.parse(tradeWs.sourceTime) >= Date.parse(tradesRest.source_time)) ? wsFeed(tradeWs) : restFeed(tradesRest);
    return { data: tradesRest || incoming.length > 0 ? trades : undefined, feed };
  }, [tradeSeries, tradeWs, tradesRest, matches]);

  const deadlines = [tickerData, bookData, candleData, tradeData].map(({ feed }) => feed?.sourceTime ? Date.parse(feed.sourceTime) + MARKET_STALE_MS : 0);
  const deadlinesKey = deadlines.join(",");
  useEffect(() => {
    if (!visible) {
      const timer = setInterval(() => updateAge((age) => age + 1), 1000);
      return () => clearInterval(timer);
    }
    const upcoming = deadlinesKey.split(",").map(Number).filter((deadline) => deadline > Date.now());
    if (upcoming.length === 0) return;
    const timer = setTimeout(() => updateAge((age) => age + 1), Math.min(...upcoming) - Date.now() + 1);
    return () => clearTimeout(timer);
  }, [deadlinesKey, visible, ageRevision]);

  const recovering = wsPhase === "connecting" || wsPhase === "snapshot" || wsPhase === "reconnecting";
  const requireSnapshot = recovering && Boolean(tickerWs || candleWs || bookWs || tradeWs);
  const ticker = useResource(tickerData, tickerQuery.isFetching, tickerQuery.error, requireSnapshot);
  const candles = useResource(candleData, candlesQuery.isFetching, candlesQuery.error, requireSnapshot);
  const orderbook = useResource(bookData, bookQuery.isFetching, bookQuery.error, requireSnapshot);
  const trades = useResource(tradeData, tradesQuery.isFetching, tradesQuery.error, requireSnapshot);
  const { refetch: refetchTicker } = tickerQuery;
  const { refetch: refetchCandles } = candlesQuery;
  const { refetch: refetchBook } = bookQuery;
  const { refetch: refetchTrades } = tradesQuery;
  const refresh = useCallback(() => {
    void Promise.allSettled([refetchTicker(), refetchCandles(), refetchBook(), ...(includeTrades ? [refetchTrades()] : [])]);
  }, [refetchTicker, refetchCandles, refetchBook, refetchTrades, includeTrades]);
  const refreshBook = useCallback(() => { void refetchBook(); }, [refetchBook]);
  const refreshTrades = useCallback(() => { void refetchTrades(); }, [refetchTrades]);
  const feeds = [ticker.feed, candles.feed, orderbook.feed];
  const liveFeeds = [wsFeed(tickerWs), candleData.feed?.source === "WS" ? wsFeed(candleWs) : null, wsFeed(bookWs)];
  const mode: "recovery" | "live" | "delayed" | "disconnected" = recovering ? "recovery"
    : liveFeeds.every((feed) => feed !== null && !expired(feed)) && wsPhase === "live" ? "live"
    : feeds.some(Boolean) ? "delayed" : "disconnected";
  return { ticker, candles, orderbook, trades, mode, refresh, refreshBook, refreshTrades,
    refreshing: tickerQuery.isFetching || candlesQuery.isFetching || bookQuery.isFetching || tradesQuery.isFetching };
}
