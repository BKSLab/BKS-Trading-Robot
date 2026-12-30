import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "jest-axe";
import { AccountObservationPanel } from "@/features/portfolio/AccountObservationPanel";
import { accountObservationKey } from "@/shared/api/account-observation";
import { purgePrivateQueries } from "@/shared/api/private-cache";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { accountObservationFixture, disabledAccountObservationFixture, observedExecutionFixture, observedOrderFixture } from "@/test/account-observation";
import { mockResponse } from "@/test/market";

const clients: QueryClient[] = [];
beforeEach(() => {
  useAuthStore.getState().authorize({ username: "test", csrf_token: "csrf", expires_at: new Date(Date.now() + 3600_000).toISOString() });
  useUiStore.setState({ tradingMode: "paper" });
  vi.stubGlobal("fetch", vi.fn(async () => mockResponse(accountObservationFixture())));
});
afterEach(() => {
  clients.splice(0).forEach((client) => client.clear());
  vi.useRealTimers();
  vi.unstubAllGlobals();
  useAuthStore.getState().clear();
});

function mount() {
  const client = new QueryClient({ defaultOptions: { queries: { retryDelay: 0, gcTime: Infinity } } });
  clients.push(client);
  return {
    ...render(<QueryClientProvider client={client}><main><AccountObservationPanel /></main></QueryClientProvider>),
    client,
  };
}

describe("real Bybit account panel", () => {
  it("shows successful empty wallet, fees and private heartbeat independently of paper", async () => {
    const view = mount();
    await screen.findByText("Ненулевых остатков в торговом кошельке нет.");
    expect(screen.getByRole("region", { name: "Реальный аккаунт Bybit · только чтение" })).toHaveTextContent("Отправка заявок отключена");
    expect(screen.getByText("REST: актуально")).toBeInTheDocument();
    expect(screen.getByText("Приватный WS: подключён")).toBeInTheDocument();
    expect(screen.getByText("Событий аккаунта ещё нет")).toBeInTheDocument();
    const fees = screen.getByRole("region", { name: "Комиссии реального аккаунта" });
    expect(within(fees).getByRole("row", { name: "BTCUSDT 0.1% 0.16%" })).toBeInTheDocument();
    expect(within(fees).getByRole("row", { name: "ETHUSDT 0.12% 0.2%" })).toBeInTheDocument();
    expect(useUiStore.getState().tradingMode).toBe("paper");
    expect(await axe(view.container)).toHaveNoViolations();
  });

  it("renders exact balances, exchange orders and fills without trading commands", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(accountObservationFixture({
      balances: [{ environment: "live", asset: "USDT", free: "123.000000000001", locked: "2.000001" }],
      open_orders: [observedOrderFixture()], recent_orders: [observedOrderFixture({ status: "CANCELED" })],
      executions: [observedExecutionFixture()],
    }))));
    const user = userEvent.setup();
    const view = mount();
    await screen.findByRole("region", { name: "Балансы реального аккаунта" });
    expect(screen.getByText("123.000000000001")).toBeInTheDocument();
    await user.click(screen.getByText("Активные заявки Bybit · 1"));
    expect(screen.getByRole("region", { name: "Активные заявки Bybit" })).toHaveTextContent("Частично исполнен");
    await user.click(screen.getByText("Недавние заявки Bybit · 1"));
    expect(screen.getByRole("region", { name: "Недавние заявки Bybit" })).toHaveTextContent("Отменён");
    await user.click(screen.getByText("Исполнения Bybit · 1"));
    expect(screen.getByRole("region", { name: "Исполнения реального аккаунта" })).toHaveTextContent("0.000001000001 BTC");
    expect(screen.queryByRole("button", { name: /Купить|Продать|Отменить/ })).not.toBeInTheDocument();
    expect(await axe(view.container)).toHaveNoViolations();
  });

  it("keeps loading and disabled distinct from an empty wallet", async () => {
    let resolve!: (value: Response) => void;
    vi.stubGlobal("fetch", vi.fn(() => new Promise<Response>((done) => { resolve = done; })));
    mount();
    expect(screen.getByRole("status")).toHaveTextContent("Загрузка данных");
    expect(screen.queryByText(/Ненулевых остатков/)).not.toBeInTheDocument();
    await act(async () => resolve(mockResponse(disabledAccountObservationFixture())));
    await screen.findByText(/Наблюдение за реальным аккаунтом выключено/);
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    expect(screen.queryByText(/Ненулевых остатков/)).not.toBeInTheDocument();
    expect(screen.queryByText("REST: актуально")).not.toBeInTheDocument();
  });

  it.each(["starting", "unavailable"] as const)("keeps %s without a snapshot unknown", async (status) => {
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(accountObservationFixture({ status, last_sync: null, is_stale: true }))));
    mount();
    await screen.findByText(status === "starting" ? /Баланс ещё не получен/ : /Баланс неизвестен/);
    expect(screen.queryByText(/Ненулевых остатков/)).not.toBeInTheDocument();
    expect(screen.queryByRole("region", { name: "Комиссии реального аккаунта" })).not.toBeInTheDocument();
  });

  it("marks stale/degraded results and incomplete history without claiming a zero account", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(accountObservationFixture({
      status: "degraded", is_stale: true, history_complete: false, executions_complete: false,
      private_stream: { state: "disconnected", last_message_at: null, last_event_at: null, last_resync_at: null, reconnects: 2 },
    }))));
    const user = userEvent.setup();
    mount();
    await screen.findByText(/Отсутствие средств не подтверждено/);
    expect(screen.getByText(/Неактуально · последний доступный снимок/)).toBeInTheDocument();
    expect(screen.getByText("Приватный WS: отключён")).toBeInTheDocument();
    expect(screen.getByText(/История получена частично/)).toBeInTheDocument();
    await user.click(screen.getByText("Недавние заявки Bybit · 0"));
    expect(screen.getAllByText("Актуальное отсутствие заявок не подтверждено.")).toHaveLength(2);
    expect(screen.queryByText(/Ненулевых остатков/)).not.toBeInTheDocument();
  });

  it("retains old data as stale on refresh failure and removes it on revoked authorization", async () => {
    const user = userEvent.setup();
    const { client } = mount();
    await screen.findByText(/Ненулевых остатков/);
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse({}, 503)));
    await user.click(screen.getByRole("button", { name: "Обновить аккаунт" }));
    await screen.findByText(/Отсутствие средств не подтверждено/);
    expect(screen.queryByText("REST: актуально")).not.toBeInTheDocument();
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse({}, 403)));
    await act(async () => { await client.invalidateQueries({ queryKey: accountObservationKey }); });
    await screen.findByText(/Не подключено: требуется вход/);
    expect(screen.queryByRole("region", { name: "Комиссии реального аккаунта" })).not.toBeInTheDocument();
    act(() => {
      useAuthStore.getState().clear();
      purgePrivateQueries(client);
    });
    expect(client.getQueryData(accountObservationKey)).toBeUndefined();
  });

  it("reports HTTP failure as unavailable data rather than an empty wallet", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse({}, 503)));
    mount();
    expect(await screen.findByRole("alert")).toHaveTextContent("Сервис временно недоступен");
    expect(screen.queryByText(/Ненулевых остатков/)).not.toBeInTheDocument();
  });

  it("does not poll when disabled and cancels outstanding reads when page unmounts", async () => {
    vi.useFakeTimers();
    const fetchMock = vi.fn(async () => mockResponse(disabledAccountObservationFixture()));
    vi.stubGlobal("fetch", fetchMock);
    const view = mount();
    await act(async () => { await vi.advanceTimersByTimeAsync(1); });
    expect(screen.getByText(/Наблюдение за реальным аккаунтом выключено/)).toBeInTheDocument();
    await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
    expect(fetchMock).toHaveBeenCalledTimes(1);
    view.unmount();

    let signal: AbortSignal | undefined;
    vi.stubGlobal("fetch", vi.fn((_url: unknown, init?: RequestInit) => {
      signal = init?.signal ?? undefined;
      return new Promise<Response>(() => undefined);
    }));
    const pending = mount();
    expect(signal?.aborted).toBe(false);
    pending.unmount();
    expect(signal?.aborted).toBe(true);
  });

  it("ages an initially healthy snapshot and stops polling after leaving the page", async () => {
    vi.useFakeTimers();
    const fixture = accountObservationFixture();
    const fetchMock = vi.fn(async () => mockResponse(fixture));
    vi.stubGlobal("fetch", fetchMock);
    const view = mount();
    await act(async () => { await vi.advanceTimersByTimeAsync(1); });
    expect(screen.getByText("REST: актуально")).toBeInTheDocument();
    await act(async () => { await vi.advanceTimersByTimeAsync(95_000); });
    expect(screen.getByText(/Отсутствие средств не подтверждено/)).toBeInTheDocument();
    expect(fetchMock.mock.calls.length).toBeGreaterThan(1);
    view.unmount();
    const calls = fetchMock.mock.calls.length;
    await vi.advanceTimersByTimeAsync(60_000);
    expect(fetchMock).toHaveBeenCalledTimes(calls);
  });

  it("does not request private account data before authorization", async () => {
    useAuthStore.getState().clear();
    mount();
    await waitFor(() => expect(screen.getByText(/Не подключено: требуется вход/)).toBeInTheDocument());
    expect(fetch).not.toHaveBeenCalled();
  });
});
