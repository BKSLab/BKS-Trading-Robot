import { afterEach, describe, expect, it, vi } from "vitest";
import { accountObservationApi, accountObservationKey, accountObservationSchema } from "@/shared/api/account-observation";
import { isPrivateQuery } from "@/shared/api/private-cache";
import { accountObservationFixture, disabledAccountObservationFixture, observedExecutionFixture, observedOrderFixture } from "@/test/account-observation";
import { mockResponse } from "@/test/market";

afterEach(() => vi.unstubAllGlobals());

describe("real account observation contract", () => {
  it("uses an authenticated cancellable GET and preserves exact domain decimals", async () => {
    const fixture = accountObservationFixture({
      balances: [{ environment: "live", asset: "USDT", free: "123.000000000001", locked: "0.000001" }],
      open_orders: [observedOrderFixture({ order_link_id: "" })], executions: [observedExecutionFixture()],
    });
    const fetchMock = vi.fn(async () => mockResponse(fixture));
    vi.stubGlobal("fetch", fetchMock);
    const controller = new AbortController();
    const data = await accountObservationApi.get(controller.signal);
    expect(data.balances[0].free).toBe("123.000000000001");
    expect(data.open_orders[0].filled_qty).toBe("0.001");
    expect(data.open_orders[0].order_link_id).toBe("");
    expect(data.executions[0].fee).toBe("0.000001000001");
    expect(fetchMock).toHaveBeenCalledWith(expect.stringContaining("/api/v1/account/observation"), expect.objectContaining({
      credentials: "include", cache: "no-store", signal: controller.signal,
    }));
    expect(isPrivateQuery({ queryKey: accountObservationKey })).toBe(true);
  });

  it("accepts disabled without inventing wallet or connection data", () => {
    expect(accountObservationSchema.parse(disabledAccountObservationFixture())).toMatchObject({
      enabled: false, status: "disabled", last_sync: null, balances: [], private_stream: { state: "disconnected" },
    });
  });

  it.each([
    ["execution permission", { execution_allowed: true }],
    ["paper environment", { environment: "paper" }],
    ["numeric money", { balances: [{ environment: "live", asset: "USDT", free: 12, locked: "0" }] }],
    ["foreign balance", { balances: [{ environment: "paper", asset: "USDT", free: "12", locked: "0" }] }],
    ["foreign order", { open_orders: [{ ...observedOrderFixture(), environment: "demo" }] }],
    ["foreign fill", { executions: [{ ...observedExecutionFixture(), environment: "paper" }] }],
    ["unbounded response", { open_orders: Array.from({ length: 501 }, () => observedOrderFixture()) }],
  ])("rejects %s", async (_label, invalid) => {
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse({ ...accountObservationFixture(), ...invalid })));
    await expect(accountObservationApi.get()).rejects.toThrow("некорректные данные реального аккаунта");
  });
});
