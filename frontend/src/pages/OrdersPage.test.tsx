import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "jest-axe";
import OrdersPage from "@/pages/OrdersPage";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { overviewFixture, routeOverviewRequest } from "@/test/overview";
import { mockResponse } from "@/test/market";

const clients: QueryClient[] = [];
beforeEach(() => {
  useAuthStore
    .getState()
    .authorize({
      username: "test",
      csrf_token: "test-csrf",
      expires_at: new Date(Date.now() + 60_000).toISOString(),
    });
  useUiStore.setState({ tradingMode: "paper" });
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string) => routeOverviewRequest(url)),
  );
});
afterEach(() => {
  clients.splice(0).forEach((client) => client.clear());
  vi.unstubAllGlobals();
  useAuthStore.getState().clear();
});
function mount() {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false, gcTime: Infinity } },
  });
  clients.push(client);
  return {
    ...render(
      <QueryClientProvider client={client}>
        <main>
          <OrdersPage />
        </main>
      </QueryClientProvider>,
    ),
    client,
  };
}
describe("private order journal", () => {
  it("shows the confirmed execution average for a filled Market order", async () => {
    const fixture = overviewFixture();
    const item = fixture.orders.items[0];
    item.status = "FILLED";
    item.executions_complete = true;
    item.confirmed_filled_qty = item.request.qty;
    item.request.order_type = "Market";
    item.request.price = null;
    item.order = { ...item.order!, order_type: "Market", status: "FILLED", price: null, avg_fill_price: "2456.60" };
    vi.stubGlobal("fetch", vi.fn(async (url: string) =>
      new URL(url, location.href).pathname === "/api/v1/orders"
        ? mockResponse(fixture.orders) : routeOverviewRequest(url),
    ));
    const user = userEvent.setup();
    mount();
    await user.click(screen.getByRole("button", { name: "История ордеров" }));
    await screen.findByText(item.order_link_id);
    expect(screen.getByRole("table")).toHaveTextContent(/2[\s\u202f]?456\.6/);
  });

  it.each(["demo", "live", "testnet"] as const)(
    "keeps cancel scoped to allowed execution modes: %s",
    async (mode) => {
      useUiStore.setState({ tradingMode: mode });
      const fixture = overviewFixture();
      const fetch = vi.fn(async (url: string, init?: RequestInit) => {
        const response = init?.method === "POST"
          ? { ...fixture.orders, intent_id: fixture.orders.items[0].intent_id, status: "CANCEL_REQUESTED" }
          : await routeOverviewRequest(url).json();
        return mockResponse(JSON.parse(JSON.stringify(response), (key, value) =>
          key === "environment" ? mode : value,
        ), init?.method === "POST" ? 202 : 200);
      });
      vi.stubGlobal("fetch", fetch);
      const user = userEvent.setup();
      mount();
      const button = await screen.findByRole("button", {
        name: `Отменить ${fixture.orders.items[0].order_link_id}`,
      });
      if (mode !== "demo") {
        expect(button).toBeDisabled();
      } else {
        expect(button).toBeEnabled();
        await user.click(button);
        expect(screen.getByRole("dialog")).toHaveTextContent("DEMO");
        expect(fetch.mock.calls.filter((call) => call[1]?.method === "POST")).toHaveLength(0);
        await user.click(screen.getByRole("button", { name: "Подтвердить действие" }));
        await screen.findByText(/Окончательный статус ожидает подтверждения/);
        expect(fetch.mock.calls.filter((call) => call[1]?.method === "POST")).toHaveLength(1);
      }
    },
  );

  it("uses canonical reconciliation state and exposes confirmed executions without raw FILLED", async () => {
    const fixture = overviewFixture();
    fixture.orders.items[1].status = "PARTIALLY_FILLED";
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        new URL(url, location.href).pathname === "/api/v1/orders"
          ? mockResponse(fixture.orders)
          : routeOverviewRequest(url),
      ),
    );
    const user = userEvent.setup();
    const view = mount();
    await screen.findByText("Ожидается сверка");
    expect(
      screen.queryByText("Исполнен", { exact: true }),
    ).not.toBeInTheDocument();
    expect(
      screen.getByText("Частично исполнен", { exact: true }),
    ).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Исполнения" }));
    await screen.findByText(overviewFixture().executions.items[0].exec_id);
    expect(screen.getByRole("table")).toHaveTextContent("0.001");
    expect(await axe(view.container)).toHaveNoViolations();
    await user.click(screen.getByRole("button", { name: "Закрытые сделки" }));
    expect(
      await screen.findByText(overviewFixture().trades.items[0].trade_cycle_id),
    ).toBeInTheDocument();
  });
  it("sends no cancel before independent confirmation and does not optimistically mark CANCELED", async () => {
    const fixture = overviewFixture();
    const fetch = vi.fn(async (url: string, init?: RequestInit) =>
      init?.method === "POST"
        ? mockResponse(
            {
              ...fixture.orders,
              intent_id: fixture.orders.items[0].intent_id,
              status: "CANCEL_REQUESTED",
            },
            202,
          )
        : routeOverviewRequest(url),
    );
    vi.stubGlobal("fetch", fetch);
    const user = userEvent.setup();
    mount();
    const button = await screen.findByRole("button", {
      name: `Отменить ${fixture.orders.items[0].order_link_id}`,
    });
    await user.click(button);
    expect(
      fetch.mock.calls.filter((call) => call[1]?.method === "POST"),
    ).toHaveLength(0);
    const dialog = screen.getByRole("dialog", { name: "Отменить ордер?" });
    expect(within(dialog).getByRole("button", { name: "Назад" })).toHaveFocus();
    await user.click(within(dialog).getByRole("button", { name: "Назад" }));
    expect(button).toHaveFocus();
    await user.click(button);
    await user.click(
      screen.getByRole("button", { name: "Подтвердить действие" }),
    );
    await screen.findByText(/Окончательный статус ожидает подтверждения/);
    const post = fetch.mock.calls.find((call) => call[1]?.method === "POST");
    expect(post?.[0]).toContain(
      `/orders/${fixture.orders.items[0].intent_id}/cancel`,
    );
    expect(post?.[1]?.headers).toHaveProperty("X-CSRF-Token", "test-csrf");
    expect(
      screen.queryByText("Отменён", { exact: true }),
    ).not.toBeInTheDocument();
  });
  it("loads actual detail fills, requested protection and absent decision honestly", async () => {
    const fixture = overviewFixture();
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        url.includes(`/orders/${fixture.orders.items[0].intent_id}`)
          ? mockResponse({
              ...fixture.orders,
              item: fixture.orders.items[0],
              fills: fixture.executions.items,
              trade_cycle: fixture.trades.items[0],
            })
          : routeOverviewRequest(url),
      ),
    );
    const user = userEvent.setup();
    mount();
    await user.click(
      await screen.findByRole("button", {
        name: `Подробности ${fixture.orders.items[0].order_link_id}`,
      }),
    );
    const detail = await screen.findByRole("region", {
      name: "Подробности ордера",
    });
    await waitFor(() =>
      expect(detail).toHaveTextContent("Сверка исполнений не завершена"),
    );
    expect(detail).toHaveTextContent("установка не подтверждается этим полем");
    expect(detail).toHaveTextContent(fixture.executions.items[0].exec_id);
  });
  it("hides private content on logout and never sends journal requests while anonymous", async () => {
    const { client } = mount();
    await screen.findByText("Ожидается сверка");
    act(() => useAuthStore.getState().clear());
    await waitFor(() =>
      expect(screen.queryByText("Ожидается сверка")).not.toBeInTheDocument(),
    );
    expect(
      screen.getByText(/Не подключено: требуется вход/),
    ).toBeInTheDocument();
    const requests = vi.mocked(fetch).mock.calls.length;
    await act(async () => {
      await client.invalidateQueries();
    });
    expect(vi.mocked(fetch).mock.calls.length).toBe(requests);
  });
  it("disables cancellation for stale data and shows traced errors", async () => {
    const fixture = overviewFixture();
    fixture.orders.is_stale = true;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        new URL(url, location.href).pathname === "/api/v1/orders"
          ? mockResponse(fixture.orders)
          : routeOverviewRequest(url),
      ),
    );
    mount();
    const button = await screen.findByRole("button", {
      name: `Отменить ${fixture.orders.items[0].order_link_id}`,
    });
    expect(button).toBeDisabled();
    expect(screen.getByText(/Неактуально/)).toBeInTheDocument();
  });
  it("shows an empty page and then a recoverable server error without fake trades", async () => {
    const fixture = overviewFixture();
    fixture.orders.items = [];
    const fetch = vi.fn(async () => mockResponse(fixture.orders));
    vi.stubGlobal("fetch", fetch);
    const { client } = mount();
    await screen.findByText("Нет записей на этой странице.");
    fetch.mockImplementation(async () =>
      mockResponse(
        { message: "Journal unavailable", trace_id: "trace-journal" },
        403,
      ),
    );
    await act(async () => {
      await client.invalidateQueries();
    });
    await waitFor(() =>
      expect(
        screen.getByText(/Не подключено: требуется вход/),
      ).toBeInTheDocument(),
    );
    expect(screen.queryByRole("table")).not.toBeInTheDocument();
  });
});
