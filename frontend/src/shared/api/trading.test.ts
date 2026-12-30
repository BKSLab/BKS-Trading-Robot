import { afterEach, describe, expect, it, vi } from "vitest";
import { orderSnapshotSchema, tradingApi } from "@/shared/api/trading";
import { overviewFixture, routeOverviewRequest } from "@/test/overview";
import { mockResponse } from "@/test/market";

afterEach(() => vi.unstubAllGlobals());

describe("dashboard private read contracts", () => {
  it("preserves native protection prices and an empty exchange child link", () => {
    const order = overviewFixture().orders.items[0].order;
    const child = orderSnapshotSchema.parse({
      ...order,
      order_link_id: "",
      tp_limit_price: "61000.12",
      sl_limit_price: "59000.34",
      order_filter: "tpslOrder",
      exchange_updated_at: "2026-10-16T14:00:00Z",
    });
    expect(child).toMatchObject({
      order_link_id: "",
      tp_limit_price: "61000.12",
      sl_limit_price: "59000.34",
      order_filter: "tpslOrder",
      exchange_updated_at: "2026-10-16T14:00:00Z",
    });
    expect(orderSnapshotSchema.safeParse({ ...child, tp_limit_price: 61000 }).success).toBe(false);
    expect(orderSnapshotSchema.safeParse({ ...child, exchange_updated_at: "2026-10-16" }).success).toBe(false);
  });

  it("accepts real backend DTOs including reconciled status independent of raw exchange FILLED", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request) =>
        routeOverviewRequest(input),
      ),
    );
    const orders = await tradingApi.orders();
    expect(orders.items[0]).toMatchObject({
      status: "PENDING_RECONCILIATION",
      confirmed_filled_qty: "0.001",
      executions_complete: false,
      order: { status: "FILLED" },
    });
    expect((await tradingApi.executions()).items[0].exec_id).toBe("exec-buy");
    expect((await tradingApi.trades()).items[0].status).toBe("CLOSED");
    expect((await tradingApi.balances()).items[0].free).toBe(
      "2000.000000000001",
    );
  });

  it("uses bounded GET routes with httpOnly session cookies and AbortSignal", async () => {
    const fetchMock = vi.fn(async (input: string | URL | Request) =>
      routeOverviewRequest(input),
    );
    vi.stubGlobal("fetch", fetchMock);
    const controller = new AbortController();
    await tradingApi.orders(controller.signal);
    await tradingApi.executions(controller.signal);
    await tradingApi.trades(controller.signal);
    await tradingApi.balances(controller.signal);
    expect(
      fetchMock.mock.calls.map(([url]) => new URL(String(url), location.href).pathname),
    ).toEqual([
      "/api/v1/orders",
      "/api/v1/executions",
      "/api/v1/trades",
      "/api/v1/account/balances",
    ]);
    expect(fetchMock).toHaveBeenCalledWith(
      expect.stringContaining("limit=50&offset=0"),
      expect.objectContaining({
        credentials: "include",
        signal: controller.signal,
      }),
    );
  });

  it("rejects an impossible FILLED read state and non-string balances", async () => {
    const fixture = overviewFixture();
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(
        mockResponse({
          ...fixture.orders,
          items: [{ ...fixture.orders.items[0], status: "FILLED" }],
        }),
      )
      .mockResolvedValueOnce(
        mockResponse({
          ...fixture.balances,
          items: [{ ...fixture.balances.items[0], free: 2000 }],
        }),
      );
    vi.stubGlobal("fetch", fetchMock);
    await expect(tradingApi.orders()).rejects.toThrow("некорректные");
    await expect(tradingApi.balances()).rejects.toThrow("некорректные");
  });

  it("rejects records from another environment inside a valid response envelope", async () => {
    const fixture = overviewFixture();
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        mockResponse({
          ...fixture.executions,
          items: [{ ...fixture.executions.items[0], environment: "live" }],
        }),
      ),
    );
    await expect(tradingApi.executions()).rejects.toThrow(
      "другого торгового режима",
    );
  });
});
