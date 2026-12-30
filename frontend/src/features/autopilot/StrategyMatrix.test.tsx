import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { axe } from "jest-axe";
import { afterEach, expect, it, vi } from "vitest";
import { StrategyMatrix } from "@/features/autopilot/StrategyMatrix";
import { researchStrategyIds } from "@/shared/api/strategies";
import { useAuthStore } from "@/shared/config/auth-store";
import { mockResponse } from "@/test/market";

const symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "LINKUSDT"];
const ids = ["impulse", "rebound", ...researchStrategyIds];

afterEach(() => {
  useAuthStore.getState().clear();
  vi.unstubAllGlobals();
});

it("keeps the legacy columns and opens a filterable read-only shadow journal", { timeout: 10_000 }, async () => {
  const now = new Date().toISOString();
  const envelope = { received_at: now, is_stale: false };
  useAuthStore.getState().authorize({ username: "admin", csrf_token: "token", expires_at: now });
  vi.stubGlobal("WebSocket", class {
    close() { /* No network connection in the component test. */ }
  });
  const response = vi.fn(async (url: string) => {
    if (url.includes("/evaluations?")) {
      const legacy = url.includes("strategy_id=impulse");
      return mockResponse({
        ...envelope, next_before_id: null, items: [{
          id: 1, strategy_id: legacy ? "impulse" : "microtrend", symbol: "ETHUSDT", version: "1.0", status: "rejected",
          evaluated_at: now, reason_codes: [legacy ? "LEGACY_NO_SIGNAL" : "spread_too_wide"], features: { spread_bps: "8.125" },
          proposed_entry: null, proposed_stop: null, proposed_target: null, setup_id: null,
          expires_at: null, shadow_all_pairs: true, data_source: "bybit-v1", provenance: { data_asof: now },
        }],
      });
    }
    if (url.includes("/metrics?")) {
      const legacy = url.includes("strategy_id=impulse");
      return mockResponse({
        ...envelope, sample_truncated: !legacy, sample_since: now,
        rows: [{
          strategy_id: legacy ? "impulse" : "microtrend", symbol: "ETHUSDT",
          evaluation_count: 21_600, sample_evaluation_count: 10_000, candidate_count: 2,
          ready_count: 1, signal_count: 1, trades_count: 0, p95_feature_latency: 4,
          p95_signal_latency: null, blocked_by_reason: { spread_too_wide: 1 }, stages: {},
        }],
      });
    }
    return mockResponse({
      ...envelope, symbols, shadow_all_pairs: true,
      strategies: ids.map((strategy_id) => ({
        strategy_id, version: "1.0", enabled: strategy_id === "microtrend",
        mode: strategy_id === "impulse" || strategy_id === "rebound" ? "legacy" : "shadow",
        parameters: {},
      })),
      cells: symbols.flatMap((symbol) => ids.map((strategy_id) => {
        const blocked = symbol === "ETHUSDT" && strategy_id === "microtrend";
        return {
          symbol, strategy_id, status: blocked ? "BLOCKED" : strategy_id === "impulse" ? null : "OFF",
          reason_codes: blocked ? ["spread_too_wide"] : [], evaluated_at: now, expires_at: null,
          shadow_all_pairs: blocked,
        };
      })),
    });
  });
  vi.stubGlobal("fetch", response);
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const user = userEvent.setup();
  const { container, unmount } = render(
    <QueryClientProvider client={queryClient}><main><StrategyMatrix /></main></QueryClientProvider>,
  );
  const table = await screen.findByRole("table");
  expect(within(table).getAllByRole("rowheader")).toHaveLength(6);
  expect(within(table).getAllByRole("columnheader")).toHaveLength(9);
  expect(within(table).getAllByText("Нет данных")).toHaveLength(6);
  const cell = within(table).getByRole("button", { name: "ETH/USDT · Микротренд · BLOCKED" });
  expect(cell).toHaveTextContent("Все пары");
  await user.click(cell);
  const journal = await screen.findByRole("list", { name: "Журнал оценок" });
  expect(journal).toHaveTextContent("spread_too_wide");
  await user.click(await screen.findByText("Диагностика за 24 часа"));
  expect(screen.getByText(/Оценок 21600.*готовых 1/)).toBeVisible();
  expect(screen.getByText(/Для статистики задержек учтено 10000 оценок/)).toBeVisible();
  await user.click(screen.getByRole("checkbox", { name: "Только отказы" }));
  await screen.findByRole("list", { name: "Журнал оценок" });
  expect(response.mock.calls.some(([url]) => url.includes("status=rejected"))).toBe(true);
  await user.click(within(table).getByRole("button", { name: "ETH/USDT · Импульс · Нет данных" }));
  expect(await screen.findByRole("list", { name: "Журнал оценок" })).toHaveTextContent("LEGACY_NO_SIGNAL");
  expect(await axe(container)).toHaveNoViolations();
  unmount();
  queryClient.clear();
});
