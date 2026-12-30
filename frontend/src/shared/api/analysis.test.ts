import { afterEach, describe, expect, it, vi } from "vitest";
import {
  analysisApi,
  analysisRunSchema,
  decisionSchema,
  mockResponseSchema,
} from "@/shared/api/analysis";
import { contextApi } from "@/shared/api/context";
import backendFixture from "@/test/fixtures/analysis-decisions.json";
import { operationsFixture } from "@/test/operations";
import { mockResponse } from "@/test/market";
afterEach(() => vi.unstubAllGlobals());
describe("mock and no-trade wire contracts", () => {
  it("accepts real Pydantic/StrategyEngine output and rejects trading permission or a production provider", () => {
    expect(mockResponseSchema.parse(backendFixture.mock).decision.action).toBe(
      "no_trade",
    );
    expect(
      decisionSchema.safeParse({
        ...backendFixture.decision.decision,
        action: "buy",
        execution_allowed: true,
      }).success,
    ).toBe(false);
    expect(
      analysisRunSchema.safeParse({
        ...backendFixture.run.analysis,
        provider: "production-provider",
        mode: "live",
      }).success,
    ).toBe(false);
  });
  it("rejects another snapshot or decision instead of silently showing newer context", async () => {
    const snapshot = operationsFixture().snapshot;
    if (snapshot.snapshot) snapshot.snapshot.id = 999;
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => mockResponse(snapshot)),
    );
    await expect(contextApi.snapshotById(5)).rejects.toThrow("другой снимок");
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => mockResponse(backendFixture.decision)),
    );
    await expect(analysisApi.decision("wrong-id")).rejects.toThrow(
      "другое решение",
    );
  });
});
