import { z } from "zod";
import { researchStrategyIds } from "@/shared/api/strategies";
import { api } from "@/shared/api/client";
import { formatDecimal } from "@/shared/lib/decimal";

const time = z.string().datetime({ offset: true });
const identity = z.string().min(1).max(128);
const scalpSymbol = z.enum(["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "LINKUSDT"]);
const hourPick = z.object({ symbol: scalpSymbol, strategy: z.enum(["impulse", "rebound", ...researchStrategyIds]) });
export const hourSelectionSchema = z.object({
  picks: z.array(hourPick).max(2),
  trade_picks: z.array(hourPick).max(2).optional(),
  trade_source: z.enum(["model", "ranking", "none"]).optional(),
  trade_strategy_mode: z.enum(["selected", "both"]).default("selected"),
  rank_method: z.enum(["recent_raw_buy_minutes", "movement_to_cost"]).optional(),
  model: z.string().nullish(),
  reason: z.string(),
  window_index: z.number().int().min(0).max(3).optional(),
  window_status: z.enum(["pending", "resolved"]).optional(),
  boundary_at: time.optional(),
});
const decimal = z.string().max(128).refine((value) => {
  try {
    formatDecimal(value);
    return true;
  } catch {
    return false;
  }
}, "Некорректная точная сумма");

export const autopilotPolicySchema = z.object({
  enabled: z.boolean(),
  environment: z.literal("demo"),
  symbol: scalpSymbol,
  symbols: z.array(scalpSymbol).max(2).default([]),
  watch_symbols: z.array(scalpSymbol).max(6).default([]),
  selection_mode: z.enum(["fixed", "llm"]).default("fixed"),
  rank_fallback_on_abstain: z.boolean().default(false),
  rank_by_recent_signals: z.boolean().default(false),
  hour_strategy_mode: z.enum(["selected", "both"]).default("selected"),
  selection_review_seconds: z.union([z.literal(0), z.literal(1800)]).default(0),
  signal_mode: z.enum(["llm", "scalp_shadow", "scalp_demo"]).default("llm"),
  scalp: z.record(z.unknown()).optional(),
  interval_seconds: z.number().int().positive(),
  poll_seconds: z.number().finite().positive(),
  cooldown_seconds: z.number().int().nonnegative(),
  target_notional: decimal,
  max_entry_notional: decimal,
  max_positions: z.number().int().min(1).max(2),
  entry_timeout_seconds: z.number().int().positive(),
  max_hold_seconds: z.number().int().positive(),
  max_price_deviation_percent: decimal,
  max_completed_cycles: z.number().int().positive(),
  max_run_seconds: z.number().int().positive(),
  max_cycle_dust_quote: decimal,
  max_total_dust_quote: decimal,
});

const controlSchema = z.object({
  environment: z.literal("demo"),
  enabled: z.boolean(),
  status: z.enum(["stopped", "running", "paused", "completed", "failed"]),
  run_id: identity.nullable(),
  started_at: time.nullable(),
  stopped_at: time.nullable(),
  next_analysis_at: time.nullable(),
  max_completed_cycles: z.number().int().positive(),
  configuration_hash: z.string().regex(/^[a-f0-9]{64}$/).nullable(),
  configuration: z.record(z.unknown()),
  last_error: z.string().max(2000).nullable(),
  version: z.number().int().nonnegative(),
});

export const autopilotIterationSchema = z.object({
  iteration_id: identity,
  idempotency_key: identity,
  run_id: identity,
  environment: z.literal("demo"),
  symbol: scalpSymbol,
  scheduled_at: time,
  status: z.enum([
    "scheduled", "analyzing", "awaiting_llm", "validating", "submitting",
    "monitoring", "completed", "skipped", "failed",
  ]),
  snapshot_id: z.number().int().positive().nullable(),
  llm_run_id: identity.nullable(),
  decision: z.record(z.unknown()).nullable(),
  action: z.enum(["buy", "sell", "hold", "no_trade"]).nullable(),
  reason_codes: z.array(z.string().max(2000)).max(100),
  order_intent_id: identity.nullable(),
  trade_cycle_id: identity.nullable(),
  proposal: z.record(z.unknown()).nullable(),
  metadata: z.record(z.unknown()),
  error_code: z.string().max(100).nullable(),
  created_at: time,
  updated_at: time,
  finished_at: time.nullable(),
  version: z.number().int().nonnegative(),
});

export const autopilotSchema = z.object({
  configured: z.boolean(),
  environment: z.enum(["paper", "demo", "testnet", "live", "research"]),
  runtime_ready: z.boolean(),
  supervision_active: z.boolean(),
  selector_ready: z.boolean().nullish(),
  policy: autopilotPolicySchema,
  control: controlSchema.nullable(),
  iterations: z.array(autopilotIterationSchema).max(30),
  received_at: time,
}).superRefine((value, context) => {
  if (value.configured && value.environment !== "demo") context.addIssue({
    code: z.ZodIssueCode.custom,
    message: "Автопилот доступен только в DEMO",
  });
}).transform((value) => ({ ...value, is_stale: false }));

export type AutopilotStatus = z.infer<typeof autopilotSchema>;
export type AutopilotIteration = z.infer<typeof autopilotIterationSchema>;
export type AutopilotCommand = "start" | "pause" | "resume" | "stop";
// This query family is already purged when the admin session or environment changes.
export const autopilotKey = ["system-private", "autopilot"] as const;

function parse(value: unknown): AutopilotStatus {
  const result = autopilotSchema.safeParse(value);
  if (!result.success) throw new Error("Backend вернул некорректное состояние автопилота");
  return result.data;
}

export const autopilotApi = {
  status: async (signal?: AbortSignal) => parse(
    await api.get<unknown>("/api/v1/autopilot", { signal }),
  ),
  command: async (command: AutopilotCommand) => {
    const result = parse(await api.post<unknown>(`/api/v1/autopilot/${command}`, {}));
    if (result.environment !== "demo")
      throw new Error("Режим ответа автопилота отличается от DEMO");
    return result;
  },
};
