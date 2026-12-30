import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "jest-axe";
import MarketPage from "@/pages/MarketPage";
import { projectMarketBatch } from "@/shared/api/market-stream";
import { apiQueryKeys, StreamClient, streamKeys, type PlatformEvent, type StreamValue } from "@/shared/api/ws";
import { useUiStore } from "@/shared/config/ui-store";
import { candleFixture, marketFixture, mockResponse, routeMarketRequest } from "@/test/market";
import { FakeStreamSocket, sendSnapshot, tickerEvent } from "@/test/stream";

vi.mock("lightweight-charts", async () => (await import("@/test/chart-mock")).lightweightChartsMock);
const queryClients: QueryClient[] = [];
const streams: StreamClient[] = [];

beforeEach(() => {
  vi.stubGlobal("fetch", vi.fn(async (input: string | URL | Request) => routeMarketRequest(input)));
  useUiStore.setState({ tradingMode: null, wsPhase: "stopped", wsConnection: "disconnected", wsError: null, lastMarketUpdateAt: null });
});
afterEach(() => {
  for (const stream of streams.splice(0)) stream.stop();
  for (const client of queryClients.splice(0)) client.clear();
  vi.unstubAllGlobals();
});

function renderMarket() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: Infinity } } });
  queryClients.push(queryClient);
  const rendered = render(<QueryClientProvider client={queryClient}><main><MarketPage /></main></QueryClientProvider>);
  return { ...rendered, queryClient };
}

function createStream(queryClient: QueryClient) {
  const socket = new FakeStreamSocket();
  const client = new StreamClient({ queryClient, socketFactory: () => socket, url: "ws://localhost/stream",
    onStatus: (status) => useUiStore.getState().setStreamStatus(status),
    onBatch: (events) => projectMarketBatch(queryClient, events),
  });
  streams.push(client);
  const fixture = marketFixture();
  const events: PlatformEvent[] = [
    tickerEvent("fresh-ticker"),
    { type: "market.orderbook", schema_version: "1", event_id: "fresh-book", source: "bybit", timestamp_utc: new Date().toISOString(), payload: fixture.orderbook.orderbook },
    { type: "market.kline", schema_version: "1", event_id: "fresh-candle", source: "bybit", timestamp_utc: new Date().toISOString(), payload: { ...candleFixture(), is_closed: false } },
  ];
  act(() => { client.start(); socket.open(); sendSnapshot(socket, events); });
  return { client, socket };
}

describe("Market page", () => {
  it("shows loading before data and supplies precise OHLCV beside the candle/volume chart", async () => {
    renderMarket();
    expect(screen.getByRole("heading", { name: "Рынок" })).toBeInTheDocument();
    expect(screen.getAllByRole("status").some((status) => status.textContent?.includes("Загрузка"))).toBe(true);
    const table = await screen.findByRole("table", { name: /Свечи BTCUSDT, 1m/ });
    await waitFor(() => expect(within(table).getAllByRole("row")).toHaveLength(26));
    expect(within(table).getAllByText("65\u202f000.120000000000000001", { normalizer: (text) => text }).length).toBeGreaterThan(0);
    expect(screen.getByRole("figure", { name: "Свечной график BTCUSDT, 1m" })).toBeInTheDocument();
    expect(screen.getByText("Задержка", { exact: true })).toBeInTheDocument();
    expect(screen.queryByText("Live", { exact: true })).not.toBeInTheDocument();
    expect(screen.getByRole("region", { name: /Таблица свечей/ })).toHaveAttribute("tabindex", "0");
  });

  it("keeps selectors, manual snapshots and candle pagination keyboard accessible", async () => {
    const user = userEvent.setup();
    renderMarket();
    await screen.findByRole("figure", { name: "Свечной график BTCUSDT, 1m" });
    await user.tab();
    expect(screen.getByRole("combobox", { name: "Инструмент" })).toHaveFocus();
    await user.tab();
    expect(screen.getByRole("combobox", { name: "Таймфрейм" })).toHaveFocus();
    const older = screen.getByRole("button", { name: "Более старые свечи" });
    await user.click(older);
    expect(screen.getByText("26–30 из 30")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Более новые свечи" })).toBeEnabled();
    await user.selectOptions(screen.getByRole("combobox", { name: "Глубина" }), "50");
    await waitFor(() => expect(vi.mocked(fetch).mock.calls.some(([url]) => String(url).includes("orderbook?depth=50"))).toBe(true));
    await user.click(screen.getByRole("button", { name: "Обновить снимок стакана" }));
    expect(screen.getByRole("button", { name: "Обновить снимок публичных сделок" })).toBeEnabled();
  });

  it("calculates spread/depth and filters a print just below the exact notional threshold", async () => {
    const user = userEvent.setup();
    renderMarket();
    await screen.findByText("Спред:", { exact: false });
    expect(screen.getByText("0.1 USDT", { exact: true })).toBeInTheDocument();
    expect(screen.getByText("0.300000000000000001", { exact: true })).toBeInTheDocument();
    const region = screen.getByRole("region", { name: "Лента публичных сделок" });
    await waitFor(() => expect(within(region).getAllByRole("row")).toHaveLength(4));
    await user.click(screen.getByRole("checkbox", { name: "Только крупные принты" }));
    expect(within(region).getAllByRole("row")).toHaveLength(2);
    expect(within(region).getByText("↑ Покупка")).toBeInTheDocument();
    expect(within(region).queryByText("↓ Продажа")).not.toBeInTheDocument();
    await user.clear(screen.getByRole("textbox", { name: "Минимальный объём, USDT" }));
    await user.type(screen.getByRole("textbox", { name: "Минимальный объём, USDT" }), "-1");
    expect(screen.getByRole("alert")).toHaveTextContent("Введите число от 0");
  });

  it("switches pair/timeframe without applying a late previous-pair response", async () => {
    const user = userEvent.setup();
    let resolveOld: (response: Response) => void = () => undefined;
    let oldSignal: AbortSignal | null | undefined;
    const oldResponse = new Promise<Response>((resolve) => { resolveOld = resolve; });
    vi.stubGlobal("fetch", vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      if (String(input).includes("/BTCUSDT/ticker")) { oldSignal = init?.signal; return oldResponse; }
      return routeMarketRequest(input);
    }));
    renderMarket();
    await user.selectOptions(screen.getByRole("combobox", { name: "Инструмент" }), "ETHUSDT");
    const ticker = await screen.findByRole("region", { name: "Котировка ETH/USDT" });
    await waitFor(() => expect(ticker).toHaveTextContent(/3\s500\.2/));
    expect(oldSignal?.aborted).toBe(true);
    await act(async () => { resolveOld(mockResponse(marketFixture().ticker)); await oldResponse; });
    expect(ticker).not.toHaveTextContent(/65\s000\.120000000000000001/);
    await user.selectOptions(screen.getByRole("combobox", { name: "Таймфрейм" }), "240");
    await screen.findByRole("table", { name: /Свечи ETHUSDT, 4h/ });
    await waitFor(() => expect(vi.mocked(fetch).mock.calls.some(([url]) => String(url).includes("ETHUSDT/candles?interval=240"))).toBe(true));
    expect(screen.queryByRole("table", { name: /Свечи BTCUSDT/ })).not.toBeInTheDocument();
  });

  it("keeps old prices marked stale through a real transport disconnect and isolates another pair's stale flag", async () => {
    const { queryClient } = renderMarket();
    await screen.findByRole("figure", { name: "Свечной график BTCUSDT, 1m" });
    const { socket } = createStream(queryClient);
    await screen.findByText("Live", { exact: true });
    const btc = queryClient.getQueryData<StreamValue>(streamKeys.event("market.ticker", "BTCUSDT"))!;
    act(() => queryClient.setQueryData<StreamValue>(streamKeys.event("market.ticker", "ETHUSDT"), { ...btc, event: tickerEvent("eth-stale", undefined, { symbol: "ETHUSDT" }), isStale: true }));
    expect(screen.getByText("Live", { exact: true })).toBeInTheDocument();
    act(() => socket.disconnect());
    await screen.findByText("Восстановление", { exact: true });
    await waitFor(() => expect(screen.getAllByText("Неактуально", { exact: true }).length).toBeGreaterThanOrEqual(3));
    expect(screen.getByRole("region", { name: "Котировка BTC/USDT" })).toHaveTextContent(/65\s000\.120000000000000001/);
    expect(screen.queryByText("Live", { exact: true })).not.toBeInTheDocument();
    expect(queryClient.getQueryState(apiQueryKeys.market("BTCUSDT", "ticker"))?.data).toBeDefined();
  });

  it("keeps empty intervals and public-trade history explicit", async () => {
    vi.stubGlobal("fetch", vi.fn(async (input: string | URL | Request) => {
      const url = String(input);
      if (url.includes("/candles")) return mockResponse({ ...marketFixture().candles, candles: [], source_time: null, is_stale: true });
      if (url.includes("/trades")) return mockResponse({ ...marketFixture().trades, trades: [], source_time: null, is_stale: true });
      return routeMarketRequest(input);
    }));
    renderMarket();
    await screen.findByText("Нет свечей за выбранный интервал. История ещё не загружена в backend.");
    expect(screen.getByRole("table", { name: /Свечи BTCUSDT/ })).toHaveTextContent("Нет свечей за выбранный интервал.");
    expect(await screen.findByText("Публичных сделок пока нет.")).toBeInTheDocument();
    expect(screen.queryByRole("figure")).not.toBeInTheDocument();
  });

  it("shows backend errors and trace id without fabricating fallback prices", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse({ code: "forbidden", message: "Недостаточно прав для этого действия", trace_id: "trace-market-1" }, 403)));
    renderMarket();
    const errors = await screen.findAllByRole("alert");
    expect(errors).toHaveLength(4);
    for (const error of errors) expect(error).toHaveTextContent("Код обращения: trace-market-1");
    expect(screen.queryByRole("figure")).not.toBeInTheDocument();
    expect(screen.queryByText("Live", { exact: true })).not.toBeInTheDocument();
  });

  it("marks old REST values stale using their source time even when backend is_stale is false", async () => {
    vi.stubGlobal("fetch", vi.fn(async (input: string | URL | Request) => {
      const response = routeMarketRequest(input);
      return mockResponse({ ...await response.json(), source_time: new Date(Date.now() - 60_000).toISOString(), is_stale: false });
    }));
    renderMarket();
    await waitFor(() => expect(screen.getAllByText("Неактуально", { exact: true })).toHaveLength(4));
    expect(screen.getByText("Задержка", { exact: true })).toBeInTheDocument();
  });

  it("has no axe violations with charts, tables, filters and loading-complete states", async () => {
    const { container } = renderMarket();
    await screen.findByRole("figure", { name: "Свечной график BTCUSDT, 1m" });
    expect((await axe(container)).violations).toEqual([]);
    expect(screen.getByRole("region", { name: "Лента публичных сделок" })).toHaveAttribute("aria-live", "off");
  });
});
