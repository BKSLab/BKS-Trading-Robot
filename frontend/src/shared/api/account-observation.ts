import { z } from "zod";
import { api } from "@/shared/api/client";
import { orderSnapshotSchema } from "@/shared/api/trading";
import { balanceSchema, executionSchema } from "@/shared/api/ws-protocol";

const time = z.string().datetime({ offset: true });
const text = z.string().min(1).max(200);
const decimal = z.string().max(128).regex(/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/);
const live = { environment: z.literal("live") };
// Manual exchange orders can have an empty client-generated orderLinkId.
const observedOrderSchema = orderSnapshotSchema.extend({ ...live, order_link_id: z.string().max(200) });

export const accountObservationSchema = z.object({
  enabled: z.boolean(),
  environment: z.literal("live"),
  execution_allowed: z.literal(false),
  status: z.enum(["disabled", "starting", "healthy", "degraded", "unavailable"]),
  is_stale: z.boolean(),
  last_sync: time.nullable(),
  error_code: text.nullable(),
  account_info: z.object({
    unified_margin_status: z.number().int().nullable(),
    margin_mode: text.nullable(),
    spot_hedging_status: text.nullable(),
  }).nullable(),
  balances: z.array(balanceSchema.extend(live)).max(500),
  fee_rates: z.array(z.object({
    ...live,
    symbol: text,
    maker_fee_rate: decimal,
    taker_fee_rate: decimal,
  })).max(100),
  open_orders: z.array(observedOrderSchema).max(500),
  recent_orders: z.array(observedOrderSchema).max(500),
  executions: z.array(executionSchema.extend(live)).max(500),
  history_complete: z.boolean(),
  executions_complete: z.boolean(),
  history_window_days: z.literal(7),
  history_start: time.nullable(),
  history_end: time.nullable(),
  private_stream: z.object({
    state: z.enum(["disconnected", "connected", "degraded"]),
    last_message_at: time.nullable(),
    last_event_at: time.nullable(),
    last_resync_at: time.nullable(),
    reconnects: z.number().int().nonnegative(),
  }),
});

export type AccountObservation = z.infer<typeof accountObservationSchema>;
export type ObservedOrder = AccountObservation["open_orders"][number];
export const accountObservationKey = ["account", "observation", "live"] as const;

export const accountObservationApi = {
  get: async (signal?: AbortSignal) => {
    const result = accountObservationSchema.safeParse(
      await api.get<unknown>("/api/v1/account/observation", { signal }),
    );
    if (!result.success)
      throw new Error("Backend вернул некорректные данные реального аккаунта");
    return result.data;
  },
};
