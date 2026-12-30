import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "jest-axe";
import DecisionsPage from "@/pages/DecisionsPage";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { mockResponse } from "@/test/market";
import { analysisFixture, routeAnalysis } from "@/test/analysis";
import { operationsFixture } from "@/test/operations";
const clients: QueryClient[] = [];
beforeEach(() => {
  useAuthStore
    .getState()
    .authorize({
      username: "test",
      csrf_token: "csrf",
      expires_at: new Date(Date.now() + 60_000).toISOString(),
    });
  useUiStore.setState({ tradingMode: "paper" });
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string) => routeAnalysis(url)),
  );
});
afterEach(() => {
  clients.splice(0).forEach((client) => client.clear());
  vi.unstubAllGlobals();
  useAuthStore.getState().clear();
});
function mount(path = "/decisions") {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false, gcTime: Infinity } },
  });
  clients.push(client);
  return {
    ...render(
      <QueryClientProvider client={client}>
        <MemoryRouter initialEntries={[path]}>
          <main>
            <DecisionsPage />
          </main>
        </MemoryRouter>
      </QueryClientProvider>,
    ),
    client,
  };
}
describe("decision audit", () => {
  it("labels mock/stub refusals and opens complete observation provenance without fills or PnL", async () => {
    const user = userEvent.setup();
    const view = mount();
    const fixture = analysisFixture();
    await user.click(
      await screen.findByRole("button", {
        name: `Открыть решение ${fixture.decision.decision.decision_id}`,
      }),
    );
    const detail = screen.getByRole("region", { name: "Трасса решения" });
    await waitFor(() =>
      expect(detail).toHaveTextContent("исполнение запрещено"),
    );
    await waitFor(() => expect(detail).toHaveTextContent("provider=mock"));
    expect(detail).toHaveTextContent("Нет исполнений");
    expect(detail).toHaveTextContent("Не рассчитывался");
    expect(detail).toHaveTextContent("trace-mock");
    expect(detail).toHaveTextContent("Вероятность дохода не рассчитывается");
    expect(await axe(view.container)).toHaveNoViolations();
  });
  it("uses the exact linked snapshot, keeping a newer current narrative out of decision details", async () => {
    const current = operationsFixture().snapshot;
    current.snapshot.id = 999;
    current.snapshot.payload.narrative = "FUTURE NEWS NOT KNOWN AT DECISION";
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        new URL(url, location.href).pathname === "/api/v1/context/snapshot"
          ? mockResponse(current)
          : routeAnalysis(url),
      ),
    );
    const id = analysisFixture().decision.decision.decision_id;
    mount(`/decisions?id=${id}`);
    const detail = await screen.findByRole("region", {
      name: "Контекст принятого решения",
    });
    await waitFor(() =>
      expect(detail).toHaveTextContent("Deterministic context, no LLM."),
    );
    expect(detail).not.toHaveTextContent("FUTURE NEWS");
    expect(
      vi
        .mocked(fetch)
        .mock.calls.some(([url]) =>
          String(url).endsWith("/context/snapshots/5"),
        ),
    ).toBe(true);
  });
  it("records explicit mock only with a current snapshot and CSRF, with no order command", async () => {
    const fetch = vi.fn(async (url: string, init?: RequestInit) => {
      void init;
      return routeAnalysis(url);
    });
    vi.stubGlobal("fetch", fetch);
    const user = userEvent.setup();
    mount();
    const button = screen.getByRole("button", {
      name: "Записать MOCK-анализ без торговли",
    });
    await waitFor(() => expect(button).toBeEnabled());
    await user.click(button);
    await screen.findByText(
      "MOCK-наблюдение и NO_TRADE сохранены. Исполнение запрещено.",
    );
    const post = fetch.mock.calls.filter((call) => call[1]?.method === "POST");
    expect(post).toHaveLength(1);
    expect(post[0][0]).toContain("/api/v1/analysis/mock");
    expect(post[0][1]?.body).toBe('{"snapshot_id":5,"symbol":"BTCUSDT"}');
    expect(post[0][1]?.headers).toHaveProperty("X-CSRF-Token", "csrf");
    expect(fetch.mock.calls.some(([url]) => /orders|trading\//.test(url))).toBe(
      false,
    );
  });
  it("disables mock for missing/stale context and filters the bounded decision page", async () => {
    const current = operationsFixture().snapshot;
    current.status = "stale";
    current.is_stale = true;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        url.includes("/context/snapshot?")
          ? mockResponse(current)
          : routeAnalysis(url),
      ),
    );
    const user = userEvent.setup();
    mount();
    await screen.findByRole("button", { name: /Открыть решение/ });
    expect(
      screen.getByRole("button", { name: "Записать MOCK-анализ без торговли" }),
    ).toBeDisabled();
    await user.selectOptions(screen.getByLabelText("Инструмент"), "ETHUSDT");
    expect(
      await screen.findByText(/Решений по фильтрам на этой странице нет/),
    ).toBeInTheDocument();
  });
  it("hides cached analysis and exact context when private access fails", async () => {
    const fixture = analysisFixture();
    const { client } = mount(
      `/decisions?id=${fixture.decision.decision.decision_id}`,
    );
    await screen.findByText(/provider=mock/);
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => mockResponse({}, 403)),
    );
    await act(async () => {
      await client.invalidateQueries();
    });
    await waitFor(() =>
      expect(screen.queryByText(/provider=mock/)).not.toBeInTheDocument(),
    );
    expect(
      within(screen.getByRole("region", { name: "Журнал решений" })).getByText(
        /Не подключено: требуется вход/,
      ),
    ).toBeInTheDocument();
  });
});
