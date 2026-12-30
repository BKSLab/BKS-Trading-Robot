import { afterEach, describe, expect, it, vi } from "vitest";
import { llmApi, llmConfigSchema, llmRunSchema } from "@/shared/api/llm";
import { setCsrfToken } from "@/shared/api/client";
import { isPrivateQuery } from "@/shared/api/private-cache";
import { llmFixture } from "@/test/llm";
import { mockResponse } from "@/test/market";

afterEach(() => { vi.unstubAllGlobals(); setCsrfToken(null); });
describe("LLM wire contracts", () => {
  it("accepts six structured outputs, RUB costs and independent budget reservations", () => {
    const fixture = llmFixture();
    const run = llmRunSchema.parse(fixture.run);
    expect(run.stages[0].cost_currency).toBe("RUB");
    expect(run.stages[2].cost_amount).toBeNull();
    expect(run.stages[2].reserved_amount).toBe("0.25");
    expect(llmConfigSchema.parse(fixture.config).limits.budget_currency).toBe("RUB");
    expect(isPrivateQuery({ queryKey: ["llm", "run", run.run_id] })).toBe(true);
  });
  it("rejects execution permission, mixed provenance, duplicate stages and unvalidated output", () => {
    const run = llmFixture().run;
    expect(llmRunSchema.safeParse({ ...run, execution_allowed: true }).success).toBe(false);
    expect(llmRunSchema.safeParse({ ...run, input_payload: { ...run.input_payload, snapshot_id: 99 } }).success).toBe(false);
    expect(llmRunSchema.safeParse({ ...run, stages: [run.stages[0], run.stages[0]] }).success).toBe(false);
    expect(llmRunSchema.safeParse({ ...run, stages: [{ ...run.stages[0], output_payload: { summary: "unvalidated" } }] }).success).toBe(false);
    expect(llmRunSchema.safeParse({ ...run, decision: { ...run.decision, confidence: 3 } }).success).toBe(false);
  });
  it("posts only the snapshot and symbol with CSRF and an abort signal; verifies the response identity", async () => {
    const fixture = llmFixture();
    const fetch = vi.fn(async () => mockResponse({ run: fixture.run, is_replay: false, received_at: fixture.received_at }, 202));
    vi.stubGlobal("fetch", fetch);
    setCsrfToken("test-csrf");
    const controller = new AbortController();
    await llmApi.create(5, "BTCUSDT", controller.signal);
    expect(fetch).toHaveBeenCalledWith(expect.stringContaining("/api/v1/llm/runs"), expect.objectContaining({ method: "POST", body: '{"snapshot_id":5,"symbol":"BTCUSDT"}', signal: controller.signal, credentials: "include", headers: expect.objectContaining({ "X-CSRF-Token": "test-csrf" }) }));
    await expect(llmApi.create(6, "BTCUSDT")).rejects.toThrow("другими входами");
    await expect(llmApi.run("another-run")).rejects.toThrow("другой LLM-запуск");
  });
  it("rejects a list from mixed environments", async () => {
    const fixture = llmFixture();
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse({ items: [fixture.run], environment: "live", limit: 20, offset: 0, received_at: fixture.received_at })));
    await expect(llmApi.runs(0)).rejects.toThrow();
  });
});
