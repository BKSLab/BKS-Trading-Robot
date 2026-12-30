import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "jest-axe";
import { AutopilotPanel } from "@/features/autopilot/AutopilotPanel";
import { autopilotKey } from "@/shared/api/autopilot";
import { purgePrivateQueries } from "@/shared/api/private-cache";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { autopilotFixture, autopilotIterationFixture, runningAutopilotFixture } from "@/test/autopilot";
import { mockResponse } from "@/test/market";

const clients: QueryClient[] = [];
beforeEach(() => {
  useAuthStore.getState().authorize({ username: "test", csrf_token: "test-csrf", expires_at: new Date(Date.now() + 3_600_000).toISOString() });
  useUiStore.setState({ tradingMode: "demo" });
  vi.stubGlobal("fetch", vi.fn(async () => mockResponse(autopilotFixture())));
});
afterEach(() => {
  clients.splice(0).forEach((client) => client.clear());
  vi.useRealTimers();
  vi.unstubAllGlobals();
  useAuthStore.getState().clear();
});
function mount() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: Infinity } } });
  clients.push(client);
  return { ...render(<QueryClientProvider client={client}><main><AutopilotPanel /></main></QueryClientProvider>), client };
}

describe("DEMO autopilot operator panel", () => {
  it("keeps all four selections visible and labels the strategy in the execution journal", async () => {
    const fixture = runningAutopilotFixture();
    const windows = ["impulse", "rebound", "range_breakout", "vwap_reversion"].map((strategy, window_index) => ({
      window_index, window_status: "resolved", reason: "selected", picks: [{ symbol: "ETHUSDT", strategy }],
    }));
    fixture.control!.configuration = {
      ...fixture.policy, signal_mode: "scalp_demo", selection_mode: "llm", max_run_seconds: 7200,
      selection_review_seconds: 1800, selection_windows: windows, hour_selection: windows[3],
    };
    fixture.selector_ready = false;
    fixture.iterations = [autopilotIterationFixture({ metadata: { source: "scalp_v1", strategy: "vwap_reversion" } })];
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(fixture)));
    const user = userEvent.setup();
    mount();
    expect(await screen.findByText("Выбор на старте")).toBeVisible();
    for (const minutes of [30, 60, 90]) expect(screen.getByText(`Пересмотр через ${minutes} минут`)).toBeVisible();
    expect(screen.getByText("ETH/USDT · пробой диапазона")).toBeVisible();
    expect(screen.getByText("ETH/USDT · возврат к VWAP")).toBeVisible();
    expect(screen.getByText("Разрешены пилотом")).toBeVisible();
    await waitFor(() => expect(screen.getByRole("button", { name: "Остановить автопилот" })).toBeEnabled());
    await user.click(screen.getByText("Лимиты и журнал автопилота"));
    await user.click(screen.getByText(/UTC · ETH\/USDT · Без сделки/));
    expect(screen.getByText("Рыночный сигнал · Возврат к VWAP")).toBeVisible();
  });

  it("blocks a new start when the server reports an unavailable selector", async () => {
    const fixture = autopilotFixture({ selector_ready: false });
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(fixture)));
    mount();
    expect(await screen.findByRole("button", { name: "Запустить DEMO-автопилот" })).toBeDisabled();
  });

  it("shows six observed pairs and the frozen model strategies", async () => {
    const fixture = runningAutopilotFixture();
    fixture.control!.configuration = {
      ...fixture.policy,
      signal_mode: "scalp_demo",
      selection_mode: "llm",
      watch_symbols: ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "LINKUSDT"],
      hour_selection: {
        model: "deepseek/deepseek-v4.1-flash-1214",
        reason: "selected",
        picks: [{ symbol: "SOLUSDT", strategy: "rebound" }, { symbol: "XRPUSDT", strategy: "impulse" }],
      },
    };
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(fixture)));
    mount();
    expect(await screen.findByText(/DEMO · BTC\/USDT · ETH\/USDT · SOL\/USDT · XRP\/USDT · ADA\/USDT · LINK\/USDT/)).toBeVisible();
    expect(screen.getByText("SOL/USDT · отскок, XRP/USDT · импульс")).toBeVisible();
    expect(screen.getByText("Разрешены пилотом")).toBeVisible();
  });

  it("shows the effective ranking picks after the model skips the hour", async () => {
    const fixture = runningAutopilotFixture();
    fixture.control!.configuration = {
      ...fixture.policy,
      signal_mode: "scalp_demo",
      selection_mode: "llm",
      rank_fallback_on_abstain: true,
      rank_by_recent_signals: true,
      scalp: { impulse_breakout_bars: 3 },
      watch_symbols: ["BTCUSDT", "XRPUSDT"],
      hour_selection: {
        reason: "abstain",
        picks: [],
        trade_source: "ranking",
        trade_strategy_mode: "both",
        rank_method: "recent_raw_buy_minutes",
        trade_picks: [{ symbol: "XRPUSDT", strategy: "impulse" }],
      },
    };
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(fixture)));
    mount();
    expect(await screen.findByText("Резервный выбор по рейтингу")).toBeVisible();
    expect(screen.getByText("Рейтинг по недавним сигналам")).toBeVisible();
    expect(screen.getByText("XRP/USDT · импульс и отскок")).toBeVisible();
    expect(screen.getByText("Разрешены пилотом")).toBeVisible();
  });

  it("keeps the initial strategy visible while the next selection is pending", async () => {
    const fixture = runningAutopilotFixture();
    const first = { window_index: 0, window_status: "resolved", reason: "selected",
      picks: [{ symbol: "SOLUSDT", strategy: "impulse" }] };
    const pending = { window_index: 1, window_status: "pending", reason: "review_pending", picks: [] };
    fixture.control!.configuration = {
      ...fixture.policy, signal_mode: "scalp_demo", selection_mode: "llm",
      selection_review_seconds: 1800, selection_windows: [first, pending], hour_selection: pending,
    };
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(fixture)));
    mount();
    expect(await screen.findByText("Пересмотр через 30 минут")).toBeVisible();
    expect(screen.getByText("SOL/USDT · импульс")).toBeVisible();
    expect(screen.getByText("DeepSeek пересматривает пары и стратегии")).toBeVisible();
    expect(screen.getByText("Наблюдение без заявок")).toBeVisible();
  });

  it("shows both pairs and the independent ten-USDT entry limits", async () => {
    const fixture = autopilotFixture();
    fixture.policy = {
      ...fixture.policy, symbols: ["BTCUSDT", "ETHUSDT"], signal_mode: "scalp_demo",
      target_notional: "10", max_positions: 2, max_completed_cycles: 2,
    };
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(fixture)));
    const user = userEvent.setup();
    mount();
    expect(await screen.findByText("DEMO · BTC/USDT · ETH/USDT")).toBeVisible();
    expect(screen.getByText("10 USDT на каждую пару · максимум 10 USDT")).toBeVisible();
    const start = await screen.findByRole("button", { name: "Запустить DEMO-автопилот" });
    await waitFor(() => expect(start).toBeEnabled());
    await user.click(start);
    expect(screen.getByRole("dialog")).toHaveTextContent("BTC/USDT, ETH/USDT");
    expect(screen.getByRole("dialog")).toHaveTextContent("2 позиции, по одной на пару");
  });
  it("labels shadow mode and confirms observation without promising order creation", async () => {
    const fixture = autopilotFixture();
    fixture.policy.signal_mode = "scalp_shadow";
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(fixture)));
    const user = userEvent.setup();
    mount();
    await screen.findByText("Скальпинг · наблюдение без заявок");
    const start = screen.getByRole("button", { name: "Запустить DEMO-автопилот" });
    await waitFor(() => expect(start).toBeEnabled());
    await user.click(start);
    const dialog = screen.getByRole("dialog");
    expect(dialog).toHaveTextContent("без создания заявок");
    expect(dialog).not.toHaveTextContent("Сервер сможет автоматически открывать DEMO-сделки");
  });

  it("keeps a running shadow observation separate from trading permission", async () => {
    const fixture = runningAutopilotFixture();
    fixture.policy.signal_mode = "scalp_shadow";
    fixture.control!.configuration = fixture.policy;
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(fixture)));
    mount();
    await screen.findByText("Скальпинг · наблюдение без заявок");
    expect(screen.getByText("Наблюдение без заявок")).toBeInTheDocument();
    expect(screen.queryByText("Разрешены пилотом")).not.toBeInTheDocument();
  });

  it("confirms bounded DEMO entry and sends exactly one authenticated command", async () => {
    let fixture = autopilotFixture();
    const fetch = vi.fn(async (_url: string, init?: RequestInit) => {
      if (init?.method === "POST") fixture = runningAutopilotFixture();
      return mockResponse(fixture);
    });
    vi.stubGlobal("fetch", fetch);
    const user = userEvent.setup();
    const view = mount();
    const start = await screen.findByRole("button", { name: "Запустить DEMO-автопилот" });
    await waitFor(() => expect(start).toBeEnabled());
    expect(screen.getByText("8 USDT · максимум 10 USDT")).toBeInTheDocument();
    expect(screen.getByText(/SL на Bybit, TP приложением/)).toBeInTheDocument();
    await user.click(start);
    const dialog = screen.getByRole("dialog");
    expect(dialog).toHaveTextContent("8 USDT на вход, максимум 10 USDT");
    expect(dialog).toHaveTextContent("1 позиция");
    expect(dialog).toHaveTextContent("Лимит завершённых циклов за пилот: 1");
    await user.click(within(dialog).getByRole("button", { name: "Подтвердить действие" }));
    await screen.findByText("DEMO-пилот запущен сервером.");
    await waitFor(() => expect(screen.getByRole("button", { name: "Пауза автопилота" })).toBeEnabled());
    const posts = fetch.mock.calls.filter(([, init]) => init?.method === "POST");
    expect(posts).toHaveLength(1);
    expect(posts[0][0]).toContain("/api/v1/autopilot/start");
    expect(posts[0][1]).toMatchObject({ body: "{}", credentials: "include", headers: { "X-CSRF-Token": "test-csrf" } });
    expect(await axe(view.container)).toHaveNoViolations();
  });

  it("confirms that stop blocks new entries and keeps position supervision", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(runningAutopilotFixture())));
    const user = userEvent.setup();
    mount();
    const stop = await screen.findByRole("button", { name: "Остановить автопилот" });
    await waitFor(() => expect(stop).toBeEnabled());
    await user.click(stop);
    const dialog = screen.getByRole("dialog");
    expect(dialog).toHaveTextContent("Открытые позиции и защитные заявки сохраняются");
    expect(dialog).toHaveTextContent("сопровождение продолжается");
    await user.click(within(dialog).getByRole("button", { name: "Назад" }));
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
  });

  it("confirms a new run using current server policy instead of the old stopped run", async () => {
    const fixture = runningAutopilotFixture("stopped");
    fixture.policy = { ...fixture.policy, target_notional: "6", max_entry_notional: "9", max_completed_cycles: 2 };
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(fixture)));
    const user = userEvent.setup();
    mount();
    const start = await screen.findByRole("button", { name: "Запустить DEMO-автопилот" });
    await waitFor(() => expect(start).toBeEnabled());
    await user.click(start);
    expect(screen.getByRole("dialog")).toHaveTextContent("6 USDT на вход, максимум 9 USDT");
    expect(screen.getByRole("dialog")).toHaveTextContent("Лимит завершённых циклов за пилот: 2");
  });

  it("keeps proposal and implementation identities in expandable details and shows NO_TRADE reasons", async () => {
    const item = autopilotIterationFixture({ proposal: { qty: "0.002000000000001", price: "4000", stop_loss: "3960" } });
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse({ ...runningAutopilotFixture(), iterations: [item] })));
    const user = userEvent.setup();
    const view = mount();
    const latest = await screen.findByText(/Последний анализ: Без сделки · NO_TRADE/);
    expect(within(latest.parentElement!).getByText("Причины: Подходящего сигнала на покупку нет")).toBeVisible();
    expect(screen.queryByText("private-iteration")).not.toBeVisible();
    await user.click(screen.getByText("Лимиты и журнал автопилота"));
    await user.click(screen.getByText(/UTC · ETH\/USDT · Без сделки/));
    expect(screen.getByText("private-iteration")).toBeVisible();
    expect(screen.getByText("private-llm-run")).toBeVisible();
    expect(screen.getByText("real_llm")).toBeVisible();
    await user.click(screen.getByText("Предложение для исполнения"));
    expect(screen.getByText(/0.002000000000001/)).toBeVisible();
    expect(await axe(view.container)).toHaveNoViolations();
  });

  it.each([
    { configured: false }, { runtime_ready: false },
    { received_at: new Date(Date.now() - 60_000).toISOString() },
  ])("blocks commands when configuration, runtime or freshness is missing", async (changes) => {
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(autopilotFixture(changes))));
    mount();
    await screen.findByText("Не запускался");
    expect(screen.getByRole("button", { name: "Запустить DEMO-автопилот" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Продолжить автопилот" })).toBeDisabled();
  });

  it("does not mount or request this resource outside DEMO or before login", async () => {
    useUiStore.setState({ tradingMode: "paper" });
    const view = mount();
    expect(screen.queryByRole("region", { name: "DEMO-автопилот" })).not.toBeInTheDocument();
    expect(fetch).not.toHaveBeenCalled();
    act(() => { useUiStore.setState({ tradingMode: "demo" }); useAuthStore.getState().clear(); });
    await screen.findByText(/Не подключено: требуется вход/);
    expect(fetch).not.toHaveBeenCalled();
    view.unmount();
  });

  it("stops polling and removes private run details after logout", async () => {
    vi.useFakeTimers();
    const fixture = runningAutopilotFixture();
    fixture.iterations = [autopilotIterationFixture()];
    const fetch = vi.fn(async () => mockResponse(fixture));
    vi.stubGlobal("fetch", fetch);
    const { client } = mount();
    await act(async () => { await vi.advanceTimersByTimeAsync(1); });
    expect(screen.getByText(/Последний анализ: Без сделки/)).toBeInTheDocument();
    await act(async () => { await vi.advanceTimersByTimeAsync(5_000); });
    expect(fetch.mock.calls.length).toBeGreaterThan(1);
    act(() => { useAuthStore.getState().clear(); purgePrivateQueries(client); });
    const calls = fetch.mock.calls.length;
    await act(async () => { await vi.advanceTimersByTimeAsync(30_000); });
    expect(fetch).toHaveBeenCalledTimes(calls);
    expect(screen.queryByText(/Последний анализ/)).not.toBeInTheDocument();
    expect(screen.queryByText("private-llm-run")).not.toBeInTheDocument();
    expect(client.getQueryData([...autopilotKey, "demo"])).toBeUndefined();
  });

  it("hides cross-environment replies", async () => {
    const fixture = autopilotFixture({ configured: false, environment: "paper" });
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(fixture)));
    mount();
    await screen.findByRole("alert");
    expect(screen.queryByRole("button", { name: "Запустить DEMO-автопилот" })).not.toBeInTheDocument();
  });

  it("rechecks freshness after the operator opens confirmation", async () => {
    const user = userEvent.setup();
    const { client } = mount();
    const start = await screen.findByRole("button", { name: "Запустить DEMO-автопилот" });
    await waitFor(() => expect(start).toBeEnabled());
    await user.click(start);
    act(() => client.setQueryData([...autopilotKey, "demo"], autopilotFixture({ received_at: new Date(Date.now() - 60_000).toISOString() })));
    await user.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Подтвердить действие" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Команда недоступна");
    expect(vi.mocked(fetch).mock.calls.some(([, init]) => init?.method === "POST")).toBe(false);
  });
});
