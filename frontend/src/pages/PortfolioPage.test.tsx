import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "jest-axe";
import PortfolioPage from "@/pages/PortfolioPage";
import { portfolioSchema } from "@/shared/api/portfolio";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { mockResponse } from "@/test/market";
import backendFixture from "@/test/fixtures/portfolio.json";
import * as csv from "@/shared/lib/csv";
import { disabledAccountObservationFixture } from "@/test/account-observation";

const clients: QueryClient[] = [];
const fixture = () => ({
  ...structuredClone(backendFixture),
  received_at: new Date().toISOString(),
  source_time: new Date().toISOString(),
});
function portfolioResponse(input: string | URL | Request, data: unknown) {
  return mockResponse(String(input).includes("/account/observation") ? disabledAccountObservationFixture() : data);
}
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
    vi.fn(async (input: string | URL | Request) => portfolioResponse(input, fixture())),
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
          <PortfolioPage />
        </main>
      </QueryClientProvider>,
    ),
    client,
  };
}
describe("portfolio facts", () => {
  it("matches backend DTO Decimal values, fees and metrics without re-aggregation", async () => {
    expect(portfolioSchema.parse(backendFixture).realized_pnl).toBe(
      "1.000000000001",
    );
    const view = mount();
    const results = await screen.findByRole("region", {
      name: "Результаты периода",
    });
    await waitFor(() => expect(results).toHaveTextContent("1.000000000001"));
    expect(results).toHaveTextContent("50%");
    expect(results).toHaveTextContent("2.000000000001");
    expect(results).toHaveTextContent("0.03");
    expect(screen.getByRole("region", { name: "Балансы" })).toHaveTextContent(
      "990.000000000001",
    );
    expect(
      screen.getByRole("figure", { name: "Динамика стоимости счёта" }),
    ).toBeInTheDocument();
    expect(await axe(view.container)).toHaveNoViolations();
  });
  it("shows unknown fees/performance and empty observed history without a fake curve", async () => {
    const data = fixture();
    data.equity_curve = [];
    data.closed_trades = 0;
    Object.assign(data, {
      fees_complete: false,
      fees_paid_usdt: null,
      win_rate: null,
      average_win: null,
      average_loss: null,
      profit_factor: null,
      max_drawdown_pct: null,
      equity_usdt: null,
      history_complete: false,
    });
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request) => portfolioResponse(input, data)),
    );
    mount();
    await screen.findByText(/История equity ещё не записана/);
    expect(screen.queryByRole("figure")).not.toBeInTheDocument();
    expect(screen.getAllByText("Не определено").length).toBeGreaterThan(4);
    expect(screen.getByText(/Комиссии в USDT неполны/)).toBeInTheDocument();
    expect(
      screen.getByText(/Закрытых сделок за период нет/),
    ).toBeInTheDocument();
  });
  it("keeps chart details open when polling advances the server period end", async () => {
    const user = userEvent.setup();
    mount();
    const chart = await screen.findByRole("figure", {
      name: "Динамика стоимости счёта",
    });
    const toggle = screen.getByText("Подробности");
    await user.click(toggle);
    const details = toggle.closest("details");
    expect(details).toHaveAttribute("open");

    const refreshed = fixture();
    refreshed.end = "2026-10-15T10:01:00Z";
    vi.stubGlobal("fetch", vi.fn(async (input: string | URL | Request) => portfolioResponse(input, refreshed)));
    await user.click(screen.getByRole("button", { name: "Обновить портфель" }));
    await waitFor(() =>
      expect(
        screen.getByRole("region", { name: "Результаты периода" }),
      ).toHaveTextContent("10:01:00 UTC"),
    );
    expect(
      screen.getByRole("figure", { name: "Динамика стоимости счёта" }),
    ).toBe(chart);
    expect(details).toHaveAttribute("open");
  });
  it("exports the exact backend summary and observations rather than formatted UI numbers", async () => {
    const download = vi
      .spyOn(csv, "downloadCsv")
      .mockImplementation(() => undefined);
    const user = userEvent.setup();
    mount();
    await screen.findByRole("figure");
    await user.click(screen.getByRole("button", { name: "Экспорт CSV" }));
    const content = download.mock.calls[0][1];
    expect(content).toContain('"1.000000000001"');
    expect(content).toContain('"990.000000000001"');
    expect(content).toContain('"average_loss_usdt","\'-1"');
    expect(content).toContain('"closed_cycles_v1"');
    download.mockRestore();
  });
  it("requests server periods and validates custom UTC bounds before fetching", async () => {
    const user = userEvent.setup();
    mount();
    await screen.findByRole("figure");
    await user.selectOptions(screen.getByLabelText("Период"), "7d");
    await waitFor(() =>
      expect(
        vi
          .mocked(fetch)
          .mock.calls.some(([url]) => String(url).includes("period=7d")),
      ).toBe(true),
    );
    await user.selectOptions(screen.getByLabelText("Период"), "custom");
    await user.type(screen.getByLabelText("Начало UTC"), "2026-10-15T10:00");
    await user.type(
      screen.getByLabelText("Конец UTC, не включительно"),
      "2026-10-14T10:00",
    );
    await user.click(screen.getByRole("button", { name: "Применить период" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("до 90 дней");
    expect(
      vi
        .mocked(fetch)
        .mock.calls.some(([url]) => String(url).includes("period=custom")),
    ).toBe(false);
    await user.clear(screen.getByLabelText("Конец UTC, не включительно"));
    await user.type(
      screen.getByLabelText("Конец UTC, не включительно"),
      "2026-10-16T10:00",
    );
    await user.click(screen.getByRole("button", { name: "Применить период" }));
    await waitFor(() =>
      expect(
        vi
          .mocked(fetch)
          .mock.calls.some(
            ([url]) =>
              String(url).includes("period=custom") &&
              String(url).includes("start=2026-10-15T10%3A00%3A00.000Z"),
          ),
      ).toBe(true),
    );
  });
  it("marks old results stale on failed refresh and hides them when authorization is lost", async () => {
    const { client } = mount();
    await screen.findByRole("figure");
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => mockResponse({}, 403)),
    );
    await act(async () => {
      await client.invalidateQueries();
    });
    await waitFor(() =>
      expect(screen.queryByRole("figure")).not.toBeInTheDocument(),
    );
    expect(screen.getAllByText(/Не подключено: требуется вход/)).toHaveLength(
      4,
    );
    expect(
      within(
        screen.getByRole("region", { name: "Результаты периода" }),
      ).queryByText("1.000000000001"),
    ).not.toBeInTheDocument();
  });
});
