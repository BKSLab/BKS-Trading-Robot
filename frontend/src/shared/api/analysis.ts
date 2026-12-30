import { z } from "zod";
import { api } from "@/shared/api/client";
import { contextPayloadSchema } from "@/shared/api/context";
import { streamEnvironmentSchema } from "@/shared/api/ws-protocol";
const time = z.string().datetime({ offset: true });
const text = z.string().min(1).max(200);
const id = z.number().int().positive();
const symbol = z.enum(["BTCUSDT", "ETHUSDT"]);
const decimal = z
  .string()
  .max(128)
  .regex(/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/);
const status = z.enum([
  "mock_observation",
  "insufficient_data",
  "stale",
  "invalid",
  "failed",
]);
const signalSchema = z.object({
  signal_id: text,
  environment: streamEnvironmentSchema,
  symbol,
  snapshot_id: id,
  analysis_run_id: text,
  input_hash: z.string(),
  observed_at: time,
  kind: z.literal("context_observation"),
  analysis_status: status,
  execution_allowed: z.literal(false),
});
export const decisionSchema = z.object({
  decision_id: text,
  signal_id: text,
  snapshot_id: id,
  analysis_run_id: text,
  environment: streamEnvironmentSchema,
  symbol,
  created_at: time,
  action: z.literal("no_trade"),
  outcome: z.literal("not_executed"),
  engine_mode: z.literal("stub"),
  strategy_version: z.literal("no-trade-stub-v1"),
  execution_allowed: z.literal(false),
  reason_codes: z.array(z.string().max(4000)).min(1).max(20),
  input_hash: z.string(),
  correlation_id: z.string().nullable(),
  trace: z.object({
    risk_check_id: z.number().int().nullable(),
    order_intent_id: z.string().nullable(),
    order_link_id: z.string().nullable(),
    exchange_order_id: z.string().nullable(),
    fill_exec_ids: z.array(z.string()).max(1000),
    trade_cycle_id: z.string().nullable(),
    realized_pnl: decimal.nullable(),
  }),
});
export const analysisRunSchema = z.object({
  analysis_run_id: text,
  snapshot_id: id,
  environment: streamEnvironmentSchema,
  symbol,
  mode: z.literal("mock"),
  provider: z.literal("mock"),
  model_id: z.null(),
  prompt_version: z.null(),
  analysis_version: z.literal("mock-1"),
  input_hash: z.string().regex(/^[a-f0-9]{64}$/),
  generated_at: time,
  input: z.object({
    schema_version: z.literal("1"),
    snapshot_id: id,
    symbol,
    as_of: time,
    valid_until: time,
    source_input_hash: z.string(),
    context: contextPayloadSchema.nullable(),
    limitations: z.array(z.string()).max(20),
  }),
  result: z.object({
    schema_version: z.literal("1"),
    status,
    as_of: time,
    valid_until: time,
    summary: z.string().min(1).max(4000),
    evidence_ids: z.array(z.number().int()).max(200),
    limitations: z.array(z.string()).max(20),
    execution_allowed: z.literal(false),
  }),
  latency_ms: z.number().int().nonnegative().nullable(),
  prompt_tokens: z.number().int().nonnegative().nullable(),
  completion_tokens: z.number().int().nonnegative().nullable(),
  cost_usd: decimal.nullable(),
  error_code: z.string().nullable(),
  correlation_id: z.string().nullable(),
  execution_allowed: z.literal(false),
});
const listMetadata = z.object({
  limit: z.number().int(),
  offset: z.number().int(),
  environment: streamEnvironmentSchema,
  received_at: time,
  is_stale: z.boolean().default(false),
});
const decisionsSchema = listMetadata
  .extend({ items: z.array(decisionSchema).max(100) })
  .refine(
    (value) =>
      value.items.every((item) => item.environment === value.environment),
    "Mixed decision environments",
  );
const runsSchema = listMetadata
  .extend({ items: z.array(analysisRunSchema).max(50) })
  .refine(
    (value) =>
      value.items.every((item) => item.environment === value.environment),
    "Mixed analysis environments",
  );
const decisionResponse = z
  .object({ decision: decisionSchema, signal: signalSchema, received_at: time })
  .refine(
    ({ decision, signal }) =>
      decision.signal_id === signal.signal_id &&
      decision.snapshot_id === signal.snapshot_id &&
      decision.analysis_run_id === signal.analysis_run_id &&
      decision.environment === signal.environment &&
      decision.symbol === signal.symbol &&
      decision.input_hash === signal.input_hash,
    "Inconsistent decision provenance",
  );
const runResponse = z.object({
  analysis: analysisRunSchema,
  received_at: time,
  is_stale: z.boolean(),
});
export const mockResponseSchema = z.object({
  mode: z.literal("mock"),
  execution_allowed: z.literal(false),
  analysis: analysisRunSchema,
  signal: signalSchema,
  decision: decisionSchema,
  is_replay: z.boolean(),
  is_stale: z.boolean(),
  received_at: time,
});
export type Decision = z.infer<typeof decisionSchema>;
export type AnalysisRun = z.infer<typeof analysisRunSchema>;
export const analysisApi = {
  decisions: async (offset: number, signal?: AbortSignal) =>
    decisionsSchema.parse(
      await api.get<unknown>(`/api/v1/decisions?limit=50&offset=${offset}`, {
        signal,
      }),
    ),
  decision: async (decisionId: string, signal?: AbortSignal) => {
    const result = decisionResponse.parse(
      await api.get<unknown>(
        `/api/v1/decisions/${encodeURIComponent(decisionId)}`,
        { signal },
      ),
    );
    if (result.decision.decision_id !== decisionId)
      throw new Error("Backend вернул другое решение");
    return {
      ...result,
      environment: result.decision.environment,
      is_stale: false,
    };
  },
  runs: async (offset: number, signal?: AbortSignal) =>
    runsSchema.parse(
      await api.get<unknown>(
        `/api/v1/analysis/runs?limit=20&offset=${offset}`,
        { signal },
      ),
    ),
  run: async (runId: string, signal?: AbortSignal) => {
    const result = runResponse.parse(
      await api.get<unknown>(
        `/api/v1/analysis/runs/${encodeURIComponent(runId)}`,
        { signal },
      ),
    );
    if (result.analysis.analysis_run_id !== runId)
      throw new Error("Backend вернул другой запуск анализа");
    return { ...result, environment: result.analysis.environment };
  },
  mock: async (snapshotId: number, symbol: "BTCUSDT" | "ETHUSDT") =>
    mockResponseSchema.parse(
      await api.post<unknown>("/api/v1/analysis/mock", {
        snapshot_id: snapshotId,
        symbol,
      }),
    ),
};
