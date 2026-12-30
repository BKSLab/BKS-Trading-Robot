import backendFixture from "@/test/fixtures/trading-overview.json";
import type { BalancesResponse, ExecutionsResponse, OrdersResponse, TradeCyclesResponse } from "@/shared/api/trading";
import { mockResponse, routeMarketRequest } from "@/test/market";

interface OverviewFixture { orders: OrdersResponse; executions: ExecutionsResponse; trades: TradeCyclesResponse; balances: BalancesResponse }

/** Actual backend DTO serialization; shift only timestamps for deterministic freshness. */
export function overviewFixture(): OverviewFixture {
  const offset = Date.now() - Date.parse("2026-10-15T10:00:00Z");
  function shifted(value: unknown): unknown {
    if (typeof value === "string" && /^2026-10-15T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$/.test(value)) return new Date(Date.parse(value) + offset).toISOString();
    if (Array.isArray(value)) return value.map(shifted);
    if (value !== null && typeof value === "object") return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, shifted(item)]));
    return value;
  }
  return shifted(backendFixture) as OverviewFixture;
}

export function routeOverviewRequest(input: string | URL | Request): Response {
  const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url, window.location.href);
  if (url.pathname.includes("/market/")) return routeMarketRequest(input);
  const fixture = overviewFixture();
  const paths: Record<string, keyof OverviewFixture> = { "/api/v1/orders": "orders", "/api/v1/executions": "executions", "/api/v1/trades": "trades", "/api/v1/account/balances": "balances" };
  return paths[url.pathname] ? mockResponse(fixture[paths[url.pathname]]) : mockResponse({ message: "Unknown fixture endpoint" }, 404);
}
