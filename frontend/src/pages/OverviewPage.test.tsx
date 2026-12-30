import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "jest-axe";
import OverviewPage from "@/pages/OverviewPage";
import { useUiStore } from "@/shared/config/ui-store";
import { useAuthStore } from "@/shared/config/auth-store";
import { chartInstances, lightweightChartsMock } from "@/test/chart-mock";
import { mockResponse, routeMarketRequest } from "@/test/market";
import { overviewFixture, routeOverviewRequest } from "@/test/overview";
import { routeAnalysis } from "@/test/analysis";
import { routeOperations } from "@/test/operations";
import portfolioFixture from "@/test/fixtures/portfolio.json";

vi.mock(
  "lightweight-charts",
  async () => (await import("@/test/chart-mock")).lightweightChartsMock,
);
const queryClients: QueryClient[] = [];

beforeEach(() => {
  useAuthStore.getState().authorize({
    username: "test",
    csrf_token: "test-csrf",
    expires_at: new Date(Date.now() + 60_000).toISOString(),
  });
  chartInstances.length = 0;
  vi.clearAllMocks();
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: string | URL | Request) => routeOverviewRequest(input)),
  );
  useUiStore.setState({
    tradingMode: null,
    tradingStatus: "unknown",
    wsPhase: "stopped",
    wsConnection: "disconnected",
    wsError: null,
    lastMarketUpdateAt: null,
  });
});
afterEach(() => {
  for (const queryClient of queryClients.splice(0)) queryClient.clear();
  vi.clearAllTimers();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

function renderOverview() {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false, retryDelay: 0, gcTime: Infinity },
    },
  });
  queryClients.push(queryClient);
  return {
    ...render(
      <QueryClientProvider client={queryClient}>
        <main>
          <OverviewPage />
        </main>
      </QueryClientProvider>,
    ),
    queryClient,
  };
}

describe("Overview dashboard", () => {
  it("connects real portfolio totals, context and NO_TRADE history as contracts become available", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request) => {
        const path = new URL(String(input), location.href).pathname;
        if (path === "/api/v1/account/summary")
          return mockResponse({
            ...portfolioFixture,
            received_at: new Date().toISOString(),
            source_time: new Date().toISOString(),
          });
        if (path.startsWith("/api/v1/context/")) return routeOperations(input);
        if (path.startsWith("/api/v1/decisions")) return routeAnalysis(input);
        return routeOverviewRequest(input);
      }),
    );
    renderOverview();
    const robot = within(
      screen.getByRole("region", { name: "Что делает робот сейчас" }),
    );
    await robot.findByText(/Последняя запись: NO_TRADE/);
    expect(
      robot.getByRole("link", { name: /Открыть решение/ }),
    ).toHaveAttribute("href", expect.stringContaining("/decisions?id="));
    expect(
      screen.getByRole("region", { name: "Новостная сводка" }),
    ).toHaveTextContent("Deterministic context, no LLM.");
    expect(
      screen.getByRole("region", { name: "Показатели счёта" }),
    ).toHaveTextContent("1.000000000001 USDT");
    expect(
      screen.getByRole("list", { name: "Фактические события журнала" }),
    ).toHaveTextContent("Решение NO_TRADE");
  });
  it("keeps a logical heading order and public market data while private panels are loading", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request) =>
        String(input).includes("/market/")
          ? routeMarketRequest(input)
          : new Promise<Response>(() => undefined),
      ),
    );
    const { unmount } = renderOverview();
    expect(
      screen
        .getAllByRole("status")
        .some((status) => status.textContent?.includes("Загрузка")),
    ).toBe(true);
    await screen.findByRole("figure", { name: "Свечной график BTCUSDT, 1m" });
    expect(
      screen
        .getAllByRole("heading", { level: 2 })
        .map((heading) => heading.textContent),
    ).toEqual([
      "Показатели счёта",
      "График выбранной пары",
      "Рыночная панель · BTC/USDT",
      "Что делает робот сейчас",
      "Активные ордера по журналу",
      "Защита и риски",
      "Новостная сводка",
      "Лента событий",
    ]);
    expect(
      screen.getByRole("region", { name: "Что делает робот сейчас" }),
    ).toHaveTextContent("Торговый статус неизвестен");
    expect(screen.queryByText("HOLD", { exact: true })).not.toBeInTheDocument();
    unmount();
  });

  it("shows 401 explicitly without fabricating KPI, robot, protection or private events", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request) =>
        String(input).includes("/market/")
          ? routeMarketRequest(input)
          : mockResponse({ message: "Administrator session required" }, 401),
      ),
    );
    renderOverview();
    await waitFor(() =>
      expect(
        screen.getAllByText(/Не подключено: требуется вход администратора/)
          .length,
      ).toBeGreaterThanOrEqual(5),
    );
    const kpi = screen.getByRole("region", { name: "Показатели счёта" });
    expect(kpi).not.toHaveTextContent(/2\s000\.000000000001/);
    expect(
      screen.queryByRole("list", { name: "Фактические события журнала" }),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByText("Исполнен", { exact: true }),
    ).not.toBeInTheDocument();
    expect(
      screen.getByRole("region", { name: "Защита и риски" }),
    ).not.toHaveTextContent("Защищено");
    expect(chartInstances[0].candles.createPriceLine).not.toHaveBeenCalled();
    expect(lightweightChartsMock.createSeriesMarkers).not.toHaveBeenCalled();
  });

  it("renders exact free USDT, canonical pending reconciliation and confirmed journal facts", async () => {
    const user = userEvent.setup();
    renderOverview();
    const kpi = screen.getByRole("region", { name: "Показатели счёта" });
    await waitFor(() =>
      expect(kpi).toHaveTextContent(/2\s000\.000000000001 USDT/),
    );
    expect(
      within(kpi).getAllByText("Не подключено", { exact: true }),
    ).toHaveLength(6);
    const active = screen.getByRole("region", {
      name: "Активные ордера по журналу",
    });
    expect(active).toHaveTextContent("Ожидается сверка");
    expect(active).toHaveTextContent("Журнал исполнений неполон");
    expect(
      within(active).queryByText("Исполнен", { exact: true }),
    ).not.toBeInTheDocument();
    expect(
      screen.getByRole("region", { name: "Защита и риски" }),
    ).toHaveTextContent("Не защищено: 1");
    expect(
      screen.getByRole("list", { name: "Фактические события журнала" }),
    ).toHaveTextContent("Подтверждено исполнение");
    expect(
      screen.getByRole("list", { name: "Фактические события журнала" }),
    ).toHaveTextContent("PnL по журналу 0.28 USDT");
    await user.click(
      screen.getByText("Исполнения и уровни на графике", { exact: true }),
    );
    expect(
      screen.getByRole("table", {
        name: "Подтверждённые исполнения на графике, UTC",
      }),
    ).toHaveTextContent("exec-buy");
    expect(
      screen.getByRole("list", { name: "Уровни на графике" }),
    ).toHaveTextContent("TP запрошен: 66\u202f000 USDT".replace("\u202f", " "));
    expect(
      screen.getByText("Запрошенные TP/SL не означают подтверждённую защиту."),
    ).toBeInTheDocument();
  });

  it("keeps zero USDT as a confirmed zero while an absent asset stays unknown", async () => {
    const fixture = overviewFixture();
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request) =>
        String(input).includes("/account/balances")
          ? mockResponse({
              ...fixture.balances,
              items: [{ ...fixture.balances.items[0], free: "0" }],
            })
          : routeOverviewRequest(input),
      ),
    );
    renderOverview();
    await waitFor(() =>
      expect(
        screen.getByRole("region", { name: "Показатели счёта" }),
      ).toHaveTextContent("0 USDT"),
    );
    expect(
      screen.getByRole("region", { name: "Показатели счёта" }),
    ).not.toHaveTextContent("Equity0");
  });

  it("marks stale account/journal snapshots and removes stale active price levels", async () => {
    const fixture = overviewFixture();
    fixture.orders.is_stale = true;
    fixture.balances.source_time = new Date(Date.now() - 600_000).toISOString();
    fixture.balances.last_sync = fixture.balances.source_time;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request) => {
        const url = String(input);
        if (url.includes("/account/balances"))
          return mockResponse(fixture.balances);
        if (url.includes("/orders?")) return mockResponse(fixture.orders);
        return routeOverviewRequest(input);
      }),
    );
    renderOverview();
    await waitFor(() =>
      expect(
        screen.getByRole("region", { name: "Показатели счёта" }),
      ).toHaveTextContent("Неактуальный остаток"),
    );
    expect(
      screen.getByRole("region", { name: "Активные ордера по журналу" }),
    ).toHaveTextContent("Неактуально");
    expect(chartInstances[0].candles.createPriceLine).not.toHaveBeenCalled();
    expect(
      screen.queryByRole("list", { name: "Уровни на графике" }),
    ).not.toBeInTheDocument();
  });

  it("withdraws cached private values and chart overlays after the session becomes unauthorized", async () => {
    const user = userEvent.setup();
    let authorized = true;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request) =>
        !String(input).includes("/market/") && !authorized
          ? mockResponse({ message: "Session expired" }, 401)
          : routeOverviewRequest(input),
      ),
    );
    renderOverview();
    await waitFor(() =>
      expect(
        screen.getByRole("region", { name: "Показатели счёта" }),
      ).toHaveTextContent(/2\s000\.000000000001/),
    );
    expect(
      screen.getByRole("list", { name: "Фактические события журнала" }),
    ).toBeInTheDocument();
    authorized = false;
    await user.click(screen.getByRole("button", { name: "Обновить обзор" }));
    await waitFor(() =>
      expect(
        screen.queryByRole("list", { name: "Фактические события журнала" }),
      ).not.toBeInTheDocument(),
    );
    expect(
      screen.getByRole("region", { name: "Показатели счёта" }),
    ).not.toHaveTextContent(/2\s000\.000000000001/);
    expect(
      screen.queryByRole("list", { name: "Уровни на графике" }),
    ).not.toBeInTheDocument();
    expect(chartInstances[0].candles.removePriceLine).toHaveBeenCalled();
    const plugins = lightweightChartsMock.createSeriesMarkers.mock.results;
    if (plugins.length > 0)
      expect(plugins[0].value.setMarkers).toHaveBeenLastCalledWith([]);
    expect(
      screen.getByRole("figure", { name: "Свечной график BTCUSDT, 1m" }),
    ).toBeInTheDocument();
  });

  it("keeps empty private journals and errors distinct without filling analytics with zeros", async () => {
    const fixture = overviewFixture();
    fixture.orders.items = [];
    fixture.executions.items = [];
    fixture.trades.items = [];
    fixture.balances.items = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request) => {
        const url = new URL(String(input), location.href);
        if (url.pathname.includes("/market/")) return routeMarketRequest(input);
        if (url.pathname === "/api/v1/orders")
          return mockResponse(fixture.orders);
        if (url.pathname === "/api/v1/executions")
          return mockResponse(fixture.executions);
        if (url.pathname === "/api/v1/trades")
          return mockResponse(fixture.trades);
        return mockResponse(
          {
            message: "Account temporarily unavailable",
            trace_id: "trace-overview",
          },
          503,
        );
      }),
    );
    renderOverview();
    await screen.findByText("Журнал ордеров пуст.");
    await waitFor(() =>
      expect(
        screen.getByRole("region", { name: "Показатели счёта" }),
      ).toHaveTextContent("Код обращения: trace-overview"),
    );
    expect(
      screen.queryByRole("list", { name: "Фактические события журнала" }),
    ).not.toBeInTheDocument();
    expect(
      screen.getByRole("region", { name: "Показатели счёта" }),
    ).toHaveTextContent("Не подключено");
  });

  it("changes pair/timeframe using the public chart and sends only bounded reads to existing endpoints", async () => {
    const user = userEvent.setup();
    renderOverview();
    await screen.findByRole("figure", { name: "Свечной график BTCUSDT, 1m" });
    await user.selectOptions(
      screen.getByRole("combobox", { name: "Инструмент" }),
      "ETHUSDT",
    );
    await user.selectOptions(
      screen.getByRole("combobox", { name: "Таймфрейм" }),
      "60",
    );
    await screen.findByRole("table", { name: /Свечи ETHUSDT, 1h/ });
    for (const [url, init] of vi.mocked(fetch).mock.calls) {
      expect(init?.method ?? "GET").toBe("GET");
      expect(String(url)).not.toMatch(/\/news|\/trading\/|\/auth/);
      expect(String(url)).not.toMatch(/\/market\/[^/]+\/trades/);
    }
  });

  it("does not poll unauthorized private endpoints", async () => {
    vi.useFakeTimers();
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request) =>
        String(input).includes("/market/")
          ? routeMarketRequest(input)
          : mockResponse({ message: "Login required" }, 401),
      ),
    );
    const { unmount } = renderOverview();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10);
    });
    const privateCount = () =>
      vi
        .mocked(fetch)
        .mock.calls.filter(([url]) => !String(url).includes("/market/")).length;
    expect(privateCount()).toBe(7);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(60_000);
    });
    expect(privateCount()).toBe(7);
    unmount();
  });

  it("passes axe with KPI, chart alternatives, journal tables and risks", async () => {
    const { container } = renderOverview();
    await screen.findByRole("list", { name: "Фактические события журнала" });
    expect((await axe(container)).violations).toEqual([]);
    expect(
      screen.getByRole("region", { name: "Активные ордера" }),
    ).toHaveAttribute("aria-live", "off");
  });
});
