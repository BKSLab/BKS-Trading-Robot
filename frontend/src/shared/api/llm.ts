import { z } from "zod";
import { api } from "@/shared/api/client";
import { streamEnvironmentSchema } from "@/shared/api/ws-protocol";

const time = z.string().datetime({ offset: true });
const decimal = z.string().max(128).regex(/^\d+(?:\.\d+)?(?:[eE][+-]?\d+)?$/);
const evidenceIds = z.array(z.number().int().positive()).max(200);
const symbol = z.enum(["BTCUSDT", "ETHUSDT"]);
const payload = z.record(z.unknown());
export const llmPromptKeys = [
  "news_extract", "news_match", "news_summary", "situation", "decision", "explanation",
] as const;
const promptKey = z.enum(llmPromptKeys);
const action = z.enum(["buy", "sell", "hold", "no_trade"]);
const metadata = z.object({
  prompt_key: promptKey,
  title: z.string().min(1).max(300),
  model_id: z.string().min(1).max(300),
  prompt_version: z.string().min(1).max(200),
});
const outputFacts = z.object({
  as_of: time, valid_until: time, evidence_ids: evidenceIds,
  limitations: z.array(z.string()).max(50),
});
const trade = z.object({
  quote_notional: decimal,
  base_quantity: decimal.nullable(),
  entry_price: decimal,
  stop_loss: decimal,
  take_profit: decimal,
});
export const llmDecisionSchema = z.object({
  action,
  confidence: z.number().min(0).max(1),
  reason: z.string().min(1).max(2000),
  evidence_ids: evidenceIds,
  valid_until: time,
  proposed_trade: trade.nullable(),
}).refine((value) =>
  ["buy", "sell"].includes(value.action) === (value.proposed_trade !== null),
  "Action and trade proposal disagree",
);
export const llmOutputs = {
  news_extract: outputFacts.extend({ items: z.array(z.object({
    title: z.string(), summary: z.string(), evidence_ids: evidenceIds,
    assets: z.array(z.enum(["BTC", "ETH"])),
    sentiment: z.enum(["positive", "negative", "mixed", "neutral"]),
  })).max(200) }),
  news_match: outputFacts.extend({ matches: z.array(z.object({
    evidence_ids: evidenceIds, symbol,
    relevance: z.number().min(0).max(1), reason: z.string(),
  })).max(200) }),
  news_summary: outputFacts.extend({ summary: z.string() }),
  situation: outputFacts.extend({
    summary: z.string(), market_bias: z.enum(["bullish", "bearish", "neutral", "uncertain"]),
    confidence: z.number().min(0).max(1), risks: z.array(z.string()).max(50),
  }),
  decision: llmDecisionSchema,
  explanation: outputFacts.extend({ summary: z.string() }),
};
export const llmValidationSchema = z.object({
  accepted_action: action,
  reason_codes: z.array(z.string().max(100)).max(50),
  checks: z.array(z.object({
    code: z.string().max(100), label: z.string().max(300), passed: z.boolean(),
  })).max(100),
  execution_allowed: z.literal(false),
});
export const llmStageSchema = metadata.extend({
  status: z.enum(["pending", "running", "completed", "cached", "failed", "skipped"]),
  started_at: time.nullable(),
  finished_at: time.nullable(),
  latency_ms: z.number().int().nonnegative().nullable(),
  input_payload: payload.nullable(),
  output_payload: payload.nullable(),
  error_code: z.string().max(100).nullable(),
  tokens_input: z.number().int().nonnegative().nullable(),
  tokens_output: z.number().int().nonnegative().nullable(),
  cost_amount: decimal.nullish(),
  cost_currency: z.enum(["RUB", "USD"]).nullish(),
  reserved_amount: decimal.nullish(),
  reserved_currency: z.enum(["RUB", "USD"]).nullish(),
  cost_usd: decimal.nullish(),
  cost_estimated: z.boolean(),
  attempts: z.number().int().nonnegative(),
}).superRefine((stage, context) => {
  if (stage.output_payload !== null &&
    !llmOutputs[stage.prompt_key].safeParse(stage.output_payload).success)
    context.addIssue({ code: "custom", path: ["output_payload"], message: "Invalid structured stage output" });
});
const inputSchema = z.object({
  schema_version: z.literal("1"),
  snapshot_id: z.number().int().positive(),
  symbol,
  environment: streamEnvironmentSchema,
  as_of: time,
  valid_until: time,
  market_source: z.enum(["preview_synthetic", "bybit_public", "unavailable"]),
  context: payload,
  market: payload,
  portfolio: payload,
  limits: payload,
  limitations: z.array(z.string()).max(50),
  evidence_ids: evidenceIds,
});
export const llmRunSchema = z.object({
  run_id: z.string().min(1).max(64),
  environment: streamEnvironmentSchema,
  snapshot_id: z.number().int().positive(),
  symbol,
  status: z.enum(["queued", "running", "completed", "failed"]),
  requested_at: time,
  started_at: time.nullable(),
  finished_at: time.nullable(),
  as_of: time,
  valid_until: time,
  input_hash: z.string().regex(/^[a-f0-9]{64}$/),
  configuration_hash: z.string().regex(/^[a-f0-9]{64}$/),
  input_payload: inputSchema,
  stages: z.array(llmStageSchema).max(6),
  decision: llmDecisionSchema.nullable(),
  validation: llmValidationSchema.nullable(),
  error_code: z.string().max(100).nullable(),
  execution_allowed: z.literal(false),
}).refine((run) =>
  run.snapshot_id === run.input_payload.snapshot_id &&
  run.symbol === run.input_payload.symbol &&
  run.environment === run.input_payload.environment &&
  run.as_of === run.input_payload.as_of &&
  run.valid_until === run.input_payload.valid_until &&
  new Set(run.stages.map((stage) => stage.prompt_key)).size === run.stages.length,
  "Inconsistent LLM run provenance",
);
const runResponse = z.object({ run: llmRunSchema, received_at: time });
const createResponse = runResponse.extend({ is_replay: z.boolean() });
const listResponse = z.object({
  items: z.array(llmRunSchema).max(50),
  limit: z.number().int().positive(),
  offset: z.number().int().nonnegative(),
  environment: streamEnvironmentSchema,
  received_at: time,
}).refine((value) => value.items.every((item) => item.environment === value.environment),
  "Mixed LLM environments",
);
export const llmConfigSchema = z.object({
  enabled: z.boolean(),
  configured: z.boolean(),
  provider: z.string().max(100),
  prompts: z.array(metadata).max(6),
  limits: z.object({
    timeout_seconds: z.number().positive(),
    run_timeout_seconds: z.number().positive(),
    max_output_tokens: z.number().int().positive(),
    max_concurrency: z.number().int().positive(),
    daily_budget: decimal,
    run_budget: decimal,
    budget_currency: z.enum(["RUB", "USD"]),
    max_daily_requests: z.number().int().positive(),
  }),
  received_at: time,
});
export type LlmRun = z.infer<typeof llmRunSchema>;
export type LlmStage = z.infer<typeof llmStageSchema>;
export type LlmDecision = z.infer<typeof llmDecisionSchema>;
export type LlmConfig = z.infer<typeof llmConfigSchema>;
export type LlmPromptKey = typeof llmPromptKeys[number];

export const llmApi = {
  config: async (signal?: AbortSignal) => ({
    ...llmConfigSchema.parse(await api.get<unknown>("/api/v1/llm/config", { signal })),
    is_stale: false,
  }),
  runs: async (offset: number, signal?: AbortSignal) => ({
    ...listResponse.parse(await api.get<unknown>(`/api/v1/llm/runs?limit=20&offset=${offset}`, { signal })),
    is_stale: false,
  }),
  run: async (runId: string, signal?: AbortSignal) => {
    const result = runResponse.parse(await api.get<unknown>(
      `/api/v1/llm/runs/${encodeURIComponent(runId)}`, { signal },
    ));
    if (result.run.run_id !== runId) throw new Error("Backend вернул другой LLM-запуск");
    return { ...result, environment: result.run.environment, is_stale: false };
  },
  create: async (snapshotId: number, selectedSymbol: "BTCUSDT" | "ETHUSDT", signal?: AbortSignal) => {
    const result = createResponse.parse(await api.post<unknown>("/api/v1/llm/runs", {
      snapshot_id: snapshotId, symbol: selectedSymbol,
    }, { signal }));
    if (result.run.snapshot_id !== snapshotId || result.run.symbol !== selectedSymbol)
      throw new Error("Backend вернул запуск с другими входами");
    return { ...result, environment: result.run.environment, is_stale: false };
  },
};
