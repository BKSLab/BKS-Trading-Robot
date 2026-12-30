import { z } from "zod";
import { api } from "@/shared/api/client";
import { tradingMetadataSchema } from "@/shared/api/trading";
const decimal = z
  .string()
  .max(128)
  .regex(/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/);
const time = z.string().datetime({ offset: true });
export const systemSchema = tradingMetadataSchema.extend({
  components: z
    .array(
      z.object({
        component: z.string().max(200),
        status: z.enum([
          "healthy",
          "degraded",
          "unavailable",
          "not_configured",
        ]),
        last_message_at: time.nullable(),
        detail: z.string().max(4000).nullable(),
      }),
    )
    .max(100),
  trading: z.object({
    entries_paused: z.boolean(),
    manual_orders_enabled: z.boolean(),
    runtime_ready: z.boolean(),
    can_resume: z.boolean(),
    can_cancel_entries: z.boolean(),
    can_close_positions: z.boolean(),
    reason: z.string().max(4000).nullable(),
  }),
  limits: z.object({
    max_order_notional: decimal,
    max_open_positions: z.number().int().nonnegative(),
    max_daily_loss: decimal,
  }),
});
const controlSchema = tradingMetadataSchema.extend({
  entries_paused: z.boolean(),
  updated_at: time.nullable(),
});
const bulkSchema = tradingMetadataSchema.extend({
  items: z
    .array(z.object({ intent_id: z.string(), status: z.string() }))
    .max(1000),
  errors: z
    .array(z.object({ intent_id: z.string(), reason: z.string() }))
    .max(1000),
});
const auditSchema = tradingMetadataSchema.extend({
  items: z
    .array(
      z.object({
        id: z.number().int(),
        actor: z.string(),
        action: z.string(),
        created_at: time,
        payload: z.record(z.unknown()),
      }),
    )
    .max(100),
});
const metricsSchema = tradingMetadataSchema.extend({
  metrics: z.record(z.number().finite().nullable()),
  unavailable: z.array(z.string()).max(1000),
  scope: z.string(),
});
const closeSchema = tradingMetadataSchema.extend({
  mode: z.enum(["paper", "demo"]),
  items: z
    .array(
      z.object({
        cycle_id: z.string(),
        intent_id: z.string(),
        status: z.string(),
      }),
    )
    .max(1000),
  errors: z
    .array(
      z.object({
        cycle_id: z.string(),
        intent_id: z.string().nullable(),
        reason: z.string(),
      }),
    )
    .max(1000),
}).superRefine((value, context) => {
  if (value.environment !== value.mode) context.addIssue({
    code: z.ZodIssueCode.custom,
    message: "Режим ответа ручного выхода отличается от окружения",
  });
});
export type SystemStatus = z.infer<typeof systemSchema>;
export type SystemCommand =
  "pause" | "resume" | "cancel-entries" | "close-positions";
export const systemApi = {
  status: async (signal?: AbortSignal) =>
    systemSchema.parse(
      await api.get<unknown>("/api/v1/system/status", { signal }),
    ),
  audit: async (offset: number, signal?: AbortSignal) =>
    auditSchema.parse(
      await api.get<unknown>(`/api/v1/events?limit=50&offset=${offset}`, {
        signal,
      }),
    ),
  metrics: async (signal?: AbortSignal) =>
    metricsSchema.parse(
      await api.get<unknown>("/api/v1/system/metrics", { signal }),
    ),
  command: async (command: SystemCommand, idempotencyKey?: string | null) => {
    if (command === "close-positions" && !idempotencyKey)
      throw new Error("Для ручного выхода нужен идентификатор команды");
    const value = await api.post<unknown>(
      `/api/v1/trading/${command}`,
      {
        confirmed: true,
      },
      command === "close-positions"
        ? { headers: { "Idempotency-Key": idempotencyKey! } }
        : undefined,
    );
    return command === "close-positions"
      ? closeSchema.parse(value)
      : command === "cancel-entries"
        ? bulkSchema.parse(value)
        : controlSchema.parse(value);
  },
};
