import { z } from "zod";
import { api, apiUrl } from "@/shared/api/client";

const root = "/api/v1/strategies";
const timestamp = z.string().datetime({ offset: true });
const statuses = z.enum(["ENABLED", "OBSERVING", "CANDIDATE", "READY", "BLOCKED", "OFF"]);
const evaluationStatuses = z.enum(["warmup", "not_applicable", "candidate", "ready", "rejected", "expired"]);
export const researchStrategyIds = [
  "microtrend", "pullback", "range_breakout", "breakout_retest", "vwap_reversion", "orderbook_imbalance",
] as const;
const strategyId = z.enum(["impulse", "rebound", ...researchStrategyIds]);
const marketSymbol = z.string().regex(/^[A-Z0-9]{2,20}$/);

const definition = z.object({
  strategy_id: strategyId,
  version: z.string(),
  mode: z.enum(["shadow", "shadow_only", "legacy", "demo"]),
  enabled: z.boolean(),
  shadow_enabled: z.boolean().optional(),
  parameters: z.record(z.unknown()),
});

const cell = z.object({
  symbol: marketSymbol,
  strategy_id: strategyId,
  status: statuses.nullable(),
  reason_codes: z.array(z.string()),
  evaluated_at: timestamp.nullable(),
  expires_at: timestamp.nullable(),
  shadow: z.boolean().optional(),
  shadow_all_pairs: z.boolean(),
});

const matrix = z.object({
  symbols: z.array(marketSymbol),
  strategies: z.array(definition).max(8),
  cells: z.array(cell),
  shadow_all_pairs: z.boolean(),
  received_at: timestamp,
  is_stale: z.boolean(),
});

const evaluation = z.object({
  id: z.number().int().positive(),
  strategy_id: strategyId,
  symbol: marketSymbol,
  version: z.string(),
  status: evaluationStatuses,
  evaluated_at: timestamp,
  reason_codes: z.array(z.string()),
  features: z.record(z.union([z.string(), z.number(), z.boolean(), z.null()])),
  proposed_entry: z.string().nullable(),
  proposed_stop: z.string().nullable(),
  proposed_target: z.string().nullable(),
  setup_id: z.string().nullable(),
  expires_at: timestamp.nullable(),
  shadow_all_pairs: z.boolean(),
  data_source: z.string(),
  provenance: z.object({
    data_asof: timestamp.nullable(),
    replay: z.object({
      replayable: z.boolean(),
      archive: z.string().nullable(),
      sha256: z.string().nullable(),
      reason: z.string().nullable(),
    }).nullish(),
  }),
});

const history = z.object({
  items: z.array(evaluation).max(100),
  next_before_id: z.number().int().positive().nullable(),
  received_at: timestamp,
  is_stale: z.boolean(),
});

const stage = z.object({
  observed: z.number().int().nonnegative(),
  passed: z.number().int().nonnegative(),
  main_reason: z.string().nullable(),
});
const metrics = z.object({
  rows: z.array(z.object({
    strategy_id: strategyId,
    symbol: marketSymbol,
    evaluation_count: z.number().int().nonnegative(),
    sample_evaluation_count: z.number().int().nonnegative(),
    candidate_count: z.number().int().nonnegative(),
    ready_count: z.number().int().nonnegative(),
    signal_count: z.number().int().nonnegative(),
    trades_count: z.number().int().nonnegative(),
    p95_feature_latency: z.number().nonnegative().nullable(),
    p95_signal_latency: z.number().nonnegative().nullable(),
    p95_delivery_latency: z.number().nonnegative().nullish(),
    blocked_by_reason: z.record(z.number().int().nonnegative()),
    stages: z.record(stage),
  })),
  sample_since: timestamp,
  sample_truncated: z.boolean(),
  received_at: timestamp,
  is_stale: z.boolean(),
});

export type Evaluation = z.infer<typeof evaluation>;
export type StrategyDefinition = z.infer<typeof definition>;
export type StrategyCell = z.infer<typeof cell>;
export type StrategyId = z.infer<typeof strategyId>;
export type StrategySymbol = z.infer<typeof marketSymbol>;

const updateEvent = z.object({
  type: z.literal("strategy.evaluation.v1"),
  data: evaluation.pick({ symbol: true, strategy_id: true }),
});

export function connectStrategyUpdates(
  received: (symbol: StrategySymbol, id: StrategyId) => void,
): WebSocket {
  const url = new URL(apiUrl("/ws/strategies"), window.location.href);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  const socket = new WebSocket(url);
  socket.onmessage = ({ data }: MessageEvent<unknown>) => {
    if (typeof data !== "string") return;
    try {
      const event = updateEvent.safeParse(JSON.parse(data));
      if (event.success) received(event.data.data.symbol, event.data.data.strategy_id);
    } catch (error) {
      if (!(error instanceof SyntaxError)) throw error;
    }
  };
  return socket;
}

export const strategiesApi = {
  matrix: async (signal?: AbortSignal) => matrix.parse(await api.get(root, { signal })),
  history: async (
    symbol: StrategySymbol,
    id: StrategyId,
    rejected: boolean,
    before: number | null,
    signal?: AbortSignal,
  ) => {
    const query = new URLSearchParams({ symbol, strategy_id: id, limit: "15" });
    if (rejected) query.set("status", "rejected");
    if (before !== null) query.set("before_id", String(before));
    return history.parse(await api.get(`${root}/evaluations?${query}`, { signal }));
  },
  metrics: async (symbol: StrategySymbol, id: StrategyId, signal?: AbortSignal) => {
    const query = new URLSearchParams({ symbol, strategy_id: id, window: "24h" });
    return metrics.parse(await api.get(`${root}/metrics?${query}`, { signal }));
  },
};
