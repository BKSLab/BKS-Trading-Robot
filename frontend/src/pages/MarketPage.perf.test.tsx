/// <reference types="node" />
import { Profiler } from "react";
import { writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { act, render, screen, within } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, describe, expect, it, vi } from "vitest";
import MarketPage from "@/pages/MarketPage";
import { MARKET_SYMBOLS, type MarketSymbol } from "@/shared/api/market";
import { marketStreamKeys, projectMarketBatch, type CandleSeries, type TradeSeries } from "@/shared/api/market-stream";
import { StreamClient, type PlatformEvent } from "@/shared/api/ws";
import { useUiStore } from "@/shared/config/ui-store";
import { addDecimal } from "@/shared/lib/decimal";
import { candleFixture, marketFixture, mockResponse, routeMarketRequest, tradeFixture } from "@/test/market";
import { FakeStreamSocket, snapshotBegin, snapshotEnd, tickerEvent } from "@/test/stream";

vi.mock("lightweight-charts", async () => (await import("@/test/chart-mock")).lightweightChartsMock);

afterEach(() => { vi.clearAllTimers(); vi.useRealTimers(); vi.restoreAllMocks(); vi.unstubAllGlobals(); });

describe("bounded market rendering", () => {
  it("profiles two pairs, full books, candles, prints and executions while keeping background rendering at 1 Hz", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "setInterval", "clearInterval", "Date"] });
    vi.setSystemTime(new Date("2026-10-15T10:00:00Z"));
    useUiStore.setState({ tradingMode: null, wsPhase: "stopped", wsConnection: "disconnected", lastMarketUpdateAt: null, wsError: null });
    const fetchMock = vi.fn(async (input: string | URL | Request) => {
      if (String(input).includes("/candles")) return mockResponse({ ...marketFixture().candles, candles: Array.from({ length: 200 }, (_, i) => candleFixture("BTCUSDT", "1", i - 200)) });
      return routeMarketRequest(input);
    });
    vi.stubGlobal("fetch", fetchMock);
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: Infinity } } });
    const socket = new FakeStreamSocket();
    const client = new StreamClient({ queryClient, socketFactory: () => socket, url: "ws://localhost/stream", random: () => 0.5,
      onStatus: (status) => useUiStore.getState().setStreamStatus(status), onBatch: (events) => projectMarketBatch(queryClient, events) });
    const commits: number[] = [];
    let measuring = false;
    const { unmount } = render(<QueryClientProvider client={queryClient}>
      <Profiler id="market" onRender={(_id, _phase, duration) => { if (measuring) commits.push(duration); }}><MarketPage /></Profiler>
    </QueryClientProvider>);

    let sequence = 0;
    const scene = (symbol: MarketSymbol, index: number, snapshot = false): PlatformEvent[] => {
      const base = symbol === "BTCUSDT" ? "65000" : "3500";
      const price = addDecimal(base, String(index));
      const now = new Date().toISOString();
      const next = () => snapshot ? undefined : ++sequence;
      return [
        tickerEvent(`${symbol}-ticker-${index}`, next(), { symbol, price }),
        { type: "market.orderbook", schema_version: "1", event_id: `${symbol}-book-${index}`, source: "bybit", timestamp_utc: now, sequence: next(),
          payload: { symbol, bids: Array.from({ length: 20 }, (_, i) => ({ price: addDecimal(price, String(-i - 1)), qty: "0.1" })),
            asks: Array.from({ length: 20 }, (_, i) => ({ price: addDecimal(price, String(i + 1)), qty: "0.2" })), received_at: now, exchange_time: now } },
        { type: "market.kline", schema_version: "1", event_id: `${symbol}-candle-${index}`, source: "bybit", timestamp_utc: now, sequence: next(),
          payload: { ...candleFixture(symbol), open: base, close: price, high: addDecimal(price, "2"), low: addDecimal(base, "-1"), volume: String(index + 1), is_closed: false } },
        { type: "market.trade", schema_version: "1", event_id: `${symbol}-trade-${index}`, source: "bybit", timestamp_utc: now, sequence: next(), payload: tradeFixture(`${symbol}-${index}`, symbol) },
      ];
    };
    try {
      await act(async () => { await vi.advanceTimersByTimeAsync(10); });
      await act(async () => {
        client.start(); socket.open();
        snapshotBegin(socket, { symbols: MARKET_SYMBOLS.map((symbol) => ({ symbol, is_stale: false, source_time: new Date().toISOString() })) });
        for (const symbol of MARKET_SYMBOLS) for (const event of scene(symbol, 0, true)) socket.receive(event);
        snapshotEnd(socket);
        await vi.advanceTimersByTimeAsync(10);
      });
      const initialRequests = fetchMock.mock.calls.length;
      measuring = true;
      const feed = async (first: number, count: number) => {
        for (let i = first; i < first + count; i++) {
          await act(async () => {
            await vi.advanceTimersByTimeAsync(50);
            for (const symbol of MARKET_SYMBOLS) for (const event of scene(symbol, i)) socket.receive(event);
            socket.receive({ type: "execution.created", schema_version: "1", event_id: `execution-${i}`, source: "paper", timestamp_utc: new Date().toISOString(), sequence: ++sequence,
              payload: { exec_id: `execution-${i}`, order_link_id: "perf-order", symbol: "BTCUSDT", side: "Buy", price: "65000", qty: "0.001", fee: "0.01", fee_asset: "USDT", exchange_time: new Date().toISOString(), observed_at: new Date().toISOString() } });
            await vi.advanceTimersByTimeAsync(0);
          });
        }
      };
      await feed(1, 200);
      const foregroundCommits = commits.length;
      const foregroundDurationMs = commits.reduce((total, duration) => total + duration, 0);
      expect(foregroundCommits).toBeLessThanOrEqual(100);
      expect(client.getStatus().error).toBeNull();
      expect(fetchMock).toHaveBeenCalledTimes(initialRequests);
      for (const symbol of MARKET_SYMBOLS) {
        expect(queryClient.getQueryData<TradeSeries>(marketStreamKeys.trades(symbol))?.trades).toHaveLength(100);
        expect(queryClient.getQueryData<CandleSeries>(marketStreamKeys.candles(symbol, "1"))!.candles.length).toBeLessThanOrEqual(200);
      }
      expect(within(screen.getByRole("table", { name: /Свечи BTCUSDT/ })).getAllByRole("row")).toHaveLength(26);
      expect(within(screen.getByRole("region", { name: "Лента публичных сделок" })).getAllByRole("row")).toHaveLength(101);
      const visibility = vi.spyOn(document, "visibilityState", "get").mockReturnValue("hidden");
      await act(async () => { document.dispatchEvent(new Event("visibilitychange")); await vi.advanceTimersByTimeAsync(0); });
      const beforeBackground = commits.length;
      await feed(201, 60);
      const backgroundCommits = commits.length - beforeBackground;
      expect(backgroundCommits).toBeLessThanOrEqual(4);
      expect(client.getDiagnostics().bufferedEvents).toBeLessThanOrEqual(256);
      visibility.mockRestore();
      writeFileSync(join(tmpdir(), "bks-trading-robot-market-perf.json"), JSON.stringify({ environment: "Vitest/jsdom; chart adapter mocked; not browser FPS", inputFrames: 260 * 9, foregroundSeconds: 10,
        foregroundCommits, foregroundDurationMs: Math.round(foregroundDurationMs), backgroundSeconds: 3, backgroundCommits,
        restRequestsDuringTicks: fetchMock.mock.calls.length - initialRequests, maxVisibleTrades: 100, candleTableRows: 25 }, null, 2) + "\n", "utf8");
    } finally {
      measuring = false;
      unmount(); client.stop(); queryClient.clear();
    }
  }, 20_000);
});
