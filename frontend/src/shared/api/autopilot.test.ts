import { afterEach, describe, expect, it, vi } from "vitest";
import { autopilotApi, autopilotKey, autopilotSchema, hourSelectionSchema } from "@/shared/api/autopilot";
import { researchStrategyIds } from "@/shared/api/strategies";
import { setCsrfToken } from "@/shared/api/client";
import { isPrivateQuery } from "@/shared/api/private-cache";
import { autopilotFixture, autopilotIterationFixture } from "@/test/autopilot";
import { mockResponse } from "@/test/market";

afterEach(() => { vi.unstubAllGlobals(); setCsrfToken(null); });

describe("DEMO autopilot contract", () => {
  it("accepts the eight strategies and only four half-hour windows", () => {
    const pick = (strategy: string, window_index: number) => hourSelectionSchema.safeParse({
      reason: "selected", window_index, picks: [{ symbol: "SOLUSDT", strategy }],
    }).success;
    for (const strategy of ["impulse", "rebound", ...researchStrategyIds]) expect(pick(strategy, 3)).toBe(true);
    expect(pick("other", 2)).toBe(false);
    expect(pick("pullback", 4)).toBe(false);
    expect(pick("pullback", 1.5)).toBe(false);
  });

  it("keeps money exact, attaches the abort signal and uses an existing private query family", async () => {
    const fixture = autopilotFixture();
    fixture.policy.target_notional = "8.000000000000000001";
    const fetch = vi.fn(async () => mockResponse(fixture));
    vi.stubGlobal("fetch", fetch);
    const controller = new AbortController();
    expect((await autopilotApi.status(controller.signal)).policy.target_notional).toBe("8.000000000000000001");
    expect(fetch).toHaveBeenCalledWith(expect.stringContaining("/api/v1/autopilot"), expect.objectContaining({ credentials: "include", signal: controller.signal, cache: "no-store" }));
    expect(isPrivateQuery({ queryKey: autopilotKey })).toBe(true);
  });

  it.each(["start", "pause", "resume", "stop"] as const)("posts %s with session and CSRF and an empty JSON body", async (command) => {
    setCsrfToken("test-csrf");
    const fetch = vi.fn(async () => mockResponse(autopilotFixture()));
    vi.stubGlobal("fetch", fetch);
    await autopilotApi.command(command);
    expect(fetch).toHaveBeenCalledWith(expect.stringContaining(`/api/v1/autopilot/${command}`), expect.objectContaining({
      method: "POST", body: "{}", credentials: "include", headers: expect.objectContaining({ "X-CSRF-Token": "test-csrf" }),
    }));
  });

  it.each([
    { environment: "live" }, { iterations: Array.from({ length: 31 }, () => autopilotIterationFixture()) },
    { policy: { ...autopilotFixture().policy, target_notional: 8 } },
    { policy: { ...autopilotFixture().policy, max_entry_notional: "NaN" } },
    { policy: { ...autopilotFixture().policy, max_entry_notional: "1e999" } },
    { iterations: [{ ...autopilotIterationFixture(), environment: "live" }] },
    { iterations: [{ ...autopilotIterationFixture(), status: "executing_live" }] },
  ])("rejects malformed or unsafe responses", (changes) => {
    expect(autopilotSchema.safeParse({ ...autopilotFixture(), ...changes }).success).toBe(false);
  });

  it("accepts an explicitly unconfigured non-DEMO read but rejects its command receipt", async () => {
    const fixture = autopilotFixture({ environment: "paper", configured: false });
    expect(autopilotSchema.safeParse(fixture).success).toBe(true);
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(fixture)));
    await expect(autopilotApi.command("start")).rejects.toThrow("отличается от DEMO");
  });
});
