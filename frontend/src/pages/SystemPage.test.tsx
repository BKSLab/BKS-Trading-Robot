import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "jest-axe";
import SystemPage from "@/pages/SystemPage";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { mockResponse } from "@/test/market";
import { operationsFixture, routeOperations } from "@/test/operations";
import closeFixture from "@/test/fixtures/close-positions.json";
const clients: QueryClient[] = [];
beforeEach(() => {
  useAuthStore.getState().authorize({
    username: "test",
    csrf_token: "csrf",
    expires_at: new Date(Date.now() + 60_000).toISOString(),
  });
  useUiStore.setState({ tradingMode: "paper" });
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string) => routeOperations(url)),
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
          <SystemPage />
        </main>
      </QueryClientProvider>,
    ),
    client,
  };
}
describe("operator controls", () => {
  it("labels DEMO close commands, keeps protection guards and accepts a DEMO receipt", async () => {
    const fixture = operationsFixture();
    fixture.system.environment = "demo";
    Object.assign(fixture.system.trading, {
      entries_paused: true, can_close_positions: true, manual_orders_enabled: true, runtime_ready: true,
    });
    useUiStore.setState({ tradingMode: "demo" });
    const fetch = vi.fn(async (url: string, init?: RequestInit) => {
      if (init?.method === "POST") return mockResponse({ ...closeFixture, environment: "demo", mode: "demo", received_at: new Date().toISOString() }, 202);
      if (url.includes("/system/status")) return mockResponse(fixture.system);
      const response = routeOperations(url);
      return mockResponse({ ...await response.json(), environment: "demo" });
    });
    vi.stubGlobal("fetch", fetch);
    const user = userEvent.setup();
    mount();
    const close = await screen.findByRole("button", { name: "Закрыть позиции (DEMO)" });
    await waitFor(() => expect(close).toBeEnabled());
    await user.click(close);
    const dialog = screen.getByRole("dialog");
    expect(dialog).toHaveTextContent("PROTECTION_CONFLICT");
    expect(dialog).toHaveTextContent("0,5%");
    expect(dialog).toHaveTextContent("OPEN");
    await user.click(within(dialog).getByRole("button", { name: "Подтвердить действие" }));
    await screen.findByText(/DEMO: запросов выхода 1; ошибок 1/);
    expect(fetch.mock.calls.filter(([, init]) => init?.method === "POST")).toHaveLength(1);
  });

  it("rejects a close receipt from another active environment", async () => {
    const fixture = operationsFixture();
    fixture.system.trading.entries_paused = true;
    fixture.system.trading.can_close_positions = true;
    vi.stubGlobal("fetch", vi.fn(async (url: string, init?: RequestInit) => init?.method === "POST"
      ? mockResponse({ ...closeFixture, environment: "demo", mode: "demo" }, 202)
      : url.includes("/system/status") ? mockResponse(fixture.system) : routeOperations(url)));
    const user = userEvent.setup();
    mount();
    const close = await screen.findByRole("button", { name: "Закрыть позиции (PAPER)" });
    await waitFor(() => expect(close).toBeEnabled());
    await user.click(close);
    await user.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Подтвердить действие" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Режим ответа команды отличается");
    expect(screen.queryByText(/DEMO: запросов выхода/)).not.toBeInTheDocument();
  });
  it("confirms paper exits separately, preserves protection conflicts and reuses the idempotency key after an uncertain response", async () => {
    const fixture = operationsFixture();
    fixture.system.trading.entries_paused = true;
    fixture.system.trading.can_close_positions = true;
    let attempts = 0;
    const fetch = vi.fn(async (url: string, init?: RequestInit) => {
      if (init?.method === "POST") {
        attempts++;
        return attempts === 1
          ? mockResponse(
              { message: "Unknown command result", trace_id: "trace-close" },
              503,
            )
          : mockResponse(
              { ...closeFixture, received_at: new Date().toISOString() },
              202,
            );
      }
      return url.includes("/system/status")
        ? mockResponse(fixture.system)
        : routeOperations(url);
    });
    vi.stubGlobal("fetch", fetch);
    const user = userEvent.setup();
    mount();
    const close = await screen.findByRole("button", {
      name: "Закрыть позиции (PAPER)",
    });
    await waitFor(() => expect(close).toBeEnabled());
    await user.click(close);
    const dialog = screen.getByRole("dialog");
    expect(dialog).toHaveTextContent("Защитные заявки не отменяются");
    expect(dialog).toHaveTextContent("PROTECTION_CONFLICT");
    expect(attempts).toBe(0);
    await user.dblClick(
      within(dialog).getByRole("button", { name: "Подтвердить действие" }),
    );
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "trace-close",
    );
    expect(attempts).toBe(1);
    await user.click(
      within(dialog).getByRole("button", { name: "Подтвердить действие" }),
    );
    await screen.findByText(/PAPER: запросов выхода 1; ошибок 1/);
    const commands = fetch.mock.calls.filter(
      (call) => call[1]?.method === "POST",
    );
    expect(commands).toHaveLength(2);
    expect(
      commands.every(([url]) => url.endsWith("/trading/close-positions")),
    ).toBe(true);
    const firstHeaders = commands[0][1]?.headers as Record<string, string>;
    const retryHeaders = commands[1][1]?.headers as Record<string, string>;
    expect(firstHeaders["Idempotency-Key"]).toMatch(/^[a-f0-9-]{36}$/);
    expect(retryHeaders["Idempotency-Key"]).toBe(
      firstHeaders["Idempotency-Key"],
    );
    expect(firstHeaders["X-CSRF-Token"]).toBe("csrf");
    expect(screen.getByText(/PAPER: запросов выхода/)).toHaveTextContent(
      "cycle-protected: PROTECTION_CONFLICT",
    );
    expect(screen.getByText(/PAPER: запросов выхода/)).toHaveTextContent(
      "PENDING_SUBMISSION",
    );
  });
  it("blocks all trading commands in LIVE even if a response reports close capability", async () => {
    const fixture = operationsFixture();
    fixture.system.environment = "live";
    fixture.system.trading.entries_paused = true;
    fixture.system.trading.can_close_positions = true;
    useUiStore.setState({ tradingMode: "live" });
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        url.includes("/system/status")
          ? mockResponse(fixture.system)
          : routeOperations(url),
      ),
    );
    mount();
    await screen.findByText("LIVE");
    expect(
      screen.getByRole("button", { name: "Закрыть позиции (LIVE)" }),
    ).toBeDisabled();
    expect(
      screen.getByRole("button", { name: "Возобновить входы" }),
    ).toBeDisabled();
  });
  it("shows actual capabilities, limits and trace IDs with accessible content", async () => {
    const view = mount();
    await screen.findByText("No autonomous strategy approved.");
    expect(screen.getByText(/trace-operator/)).toBeInTheDocument();
    expect(
      screen.getByRole("region", { name: "Метрики backend" }),
    ).toHaveTextContent("18.5");
    expect(
      screen.getByRole("region", { name: "Метрики backend" }),
    ).toHaveTextContent("Не наблюдалось");
    expect(
      screen.getByRole("button", { name: "Возобновить входы" }),
    ).toBeDisabled();
    expect(
      screen.getByRole("button", { name: "Закрыть позиции (PAPER)" }),
    ).toBeDisabled();
    expect(await axe(view.container)).toHaveNoViolations();
  });
  it("requires a distinct confirmation for pause and sends only its CSRF command", async () => {
    const fixture = operationsFixture();
    const fetch = vi.fn(async (url: string, init?: RequestInit) =>
      init?.method === "POST"
        ? mockResponse({
            ...fixture.system,
            entries_paused: true,
            updated_at: fixture.system.received_at,
          })
        : routeOperations(url),
    );
    vi.stubGlobal("fetch", fetch);
    const user = userEvent.setup();
    mount();
    await waitFor(() =>
      expect(
        screen.getByRole("button", { name: "Пауза новых сделок" }),
      ).toBeEnabled(),
    );
    await user.click(
      screen.getByRole("button", { name: "Пауза новых сделок" }),
    );
    const dialog = screen.getByRole("dialog");
    expect(dialog).toHaveTextContent(
      "Защитные заявки сохраняются, позиции не закрываются",
    );
    expect(
      fetch.mock.calls.filter((call) => call[1]?.method === "POST"),
    ).toHaveLength(0);
    await user.click(
      within(dialog).getByRole("button", { name: "Подтвердить действие" }),
    );
    await screen.findByText(/Пауза новых входов подтверждена/);
    const post = fetch.mock.calls.find((call) => call[1]?.method === "POST");
    expect(post?.[0]).toContain("/trading/pause");
    expect(post?.[1]?.body).toBe('{"confirmed":true}');
    expect(post?.[1]?.headers).toHaveProperty("X-CSRF-Token", "csrf");
    expect(
      fetch.mock.calls.some(
        ([url]) =>
          url.includes("close-positions") || url.includes("cancel-entries"),
      ),
    ).toBe(false);
  });
  it("reports partial bulk cancellation without treating every order as canceled", async () => {
    const fixture = operationsFixture();
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) =>
        init?.method === "POST"
          ? mockResponse({
              ...fixture.system,
              items: [{ intent_id: "entry-1", status: "CANCEL_REQUESTED" }],
              errors: [{ intent_id: "entry-2", reason: "Conflict" }],
            })
          : routeOperations(url),
      ),
    );
    const user = userEvent.setup();
    mount();
    await waitFor(() =>
      expect(
        screen.getByRole("button", { name: "Отменить заявки на вход" }),
      ).toBeEnabled(),
    );
    await user.click(
      screen.getByRole("button", { name: "Отменить заявки на вход" }),
    );
    expect(screen.getByRole("dialog")).toHaveTextContent(
      "Продажи и защитные заявки сохраняются",
    );
    await user.click(
      screen.getByRole("button", { name: "Подтвердить действие" }),
    );
    expect(await screen.findByText(/ошибок: 1/)).toHaveTextContent(
      "entry-2: Conflict",
    );
  });
  it("disables commands for stale or mismatched LIVE data and conceals private details on 401", async () => {
    const fixture = operationsFixture();
    fixture.system.is_stale = true;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        url.includes("system/status")
          ? mockResponse(fixture.system)
          : routeOperations(url),
      ),
    );
    const { client } = mount();
    await screen.findByText("No autonomous strategy approved.");
    expect(
      screen.getByRole("button", { name: "Пауза новых сделок" }),
    ).toBeDisabled();
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => mockResponse({}, 401)),
    );
    await act(async () => {
      await client.invalidateQueries();
    });
    await waitFor(() =>
      expect(
        screen.queryByText("No autonomous strategy approved."),
      ).not.toBeInTheDocument(),
    );
  });
});
