import { z } from "zod";
import { api } from "@/shared/api/client";
import {
  balanceSchema,
  executionSchema,
  streamEnvironmentSchema,
} from "@/shared/api/ws-protocol";
import { compareDecimal } from "@/shared/lib/decimal";

const decimal = z
  .string()
  .max(128)
  .regex(/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/);
const timestamp = z.string().datetime({ offset: true });
const text = z.string().min(1).max(200);
const side = z.enum(["Buy", "Sell"]);
const orderType = z.enum(["Market", "Limit"]);
const internalStatus = z.enum([
  "PENDING_SUBMISSION",
  "ACKNOWLEDGED",
  "PARTIALLY_FILLED",
  "FILLED",
  "CANCELED",
  "REJECTED",
  "UNKNOWN_SUBMISSION",
  "UNPROTECTED",
]);
const readStatus = z.union([
  internalStatus,
  z.literal("PENDING_RECONCILIATION"),
]);
const requestSchema = z
  .object({
    symbol: text,
    side,
    order_type: orderType,
    qty: decimal,
    price: decimal.nullish(),
    time_in_force: z.enum(["GTC", "IOC", "FOK"]),
    order_link_id: text.nullish(),
    order_filter: z.enum(["Order", "tpslOrder", "StopOrder"]),
    take_profit: decimal.nullish(),
    stop_loss: decimal.nullish(),
    tp_order_type: orderType.nullish(),
    sl_order_type: orderType.nullish(),
    tp_limit_price: decimal.nullish(),
    sl_limit_price: decimal.nullish(),
    slippage_tolerance: decimal.nullish(),
  })
  .passthrough();
export const orderSnapshotSchema = z
  .object({
    environment: streamEnvironmentSchema.nullish(),
    order_id: text.nullish(),
    order_link_id: z.string().max(200),
    symbol: text,
    side,
    order_type: orderType,
    qty: decimal,
    price: decimal.nullish(),
    filled_qty: decimal,
    avg_fill_price: decimal.nullish(),
    status: internalStatus,
    exchange_status: z.string().nullish(),
    stop_order_type: z.string().nullish(),
    trigger_price: decimal.nullish(),
    take_profit: decimal.nullish(),
    stop_loss: decimal.nullish(),
    tp_limit_price: decimal.nullish(),
    sl_limit_price: decimal.nullish(),
    order_filter: z.enum(["Order", "tpslOrder", "StopOrder"]).nullish(),
    leaves_qty: decimal.nullish(),
    oco_trigger_by: z.string().nullish(),
    exchange_updated_at: timestamp.nullish(),
    created_at: timestamp,
    updated_at: timestamp,
  })
  .passthrough();
const orderItemSchema = z
  .object({
    intent_id: text,
    order_link_id: text,
    status: readStatus,
    request: requestSchema,
    order: orderSnapshotSchema.nullable(),
    confirmed_filled_qty: decimal,
    executions_complete: z.boolean(),
    created_at: timestamp,
  })
  .superRefine((item, context) => {
    if (
      item.status === "FILLED" &&
      (!item.executions_complete ||
        compareDecimal(
          item.confirmed_filled_qty,
          item.order?.qty ?? item.request.qty,
        ) < 0 ||
        compareDecimal(
          item.confirmed_filled_qty,
          item.order?.filled_qty ?? "0",
        ) < 0)
    ) {
      context.addIssue({
        code: z.ZodIssueCode.custom,
        message: "FILLED requires complete confirmed executions",
      });
    }
  });
const tradeCycleSchema = z.object({
  trade_cycle_id: text,
  environment: streamEnvironmentSchema.nullish(),
  symbol: text,
  side,
  entry_fill_ids: z.array(text).max(1000),
  exit_fill_ids: z.array(text).max(1000),
  fees_total: decimal,
  realized_pnl: decimal.nullish(),
  status: z.enum(["OPEN", "CLOSED"]),
  opened_at: timestamp,
  closed_at: timestamp.nullish(),
});
export const tradingMetadataSchema = z.object({
  environment: streamEnvironmentSchema,
  source_time: timestamp.nullable(),
  received_at: timestamp,
  is_stale: z.boolean(),
});
const metadata = tradingMetadataSchema;
const ordersSchema = metadata.extend({
  items: z.array(orderItemSchema).max(100),
  limit: z.number().int().min(1).max(100),
  offset: z.number().int().nonnegative(),
});
const executionsSchema = metadata.extend({
  items: z.array(executionSchema).max(100),
});
const tradesSchema = metadata.extend({
  items: z.array(tradeCycleSchema).max(100),
});
const balancesSchema = metadata.extend({
  items: z.array(balanceSchema).max(1000),
  last_sync: timestamp.nullable(),
});
const orderDetailsSchema = metadata.extend({
  item: orderItemSchema,
  fills: z.array(executionSchema).max(1000),
  trade_cycle: tradeCycleSchema.nullable(),
});
const cancelSchema = metadata.extend({
  intent_id: text,
  status: z.string().min(1).max(100),
});
const intentSchema = z.object({
  intent_id: text,
  environment: streamEnvironmentSchema.nullish(),
  order_link_id: text,
  request: requestSchema,
  status: internalStatus,
  correlation_id: z.string().nullable(),
  created_at: timestamp,
});
const protectionSchema = z.object({
  entry_id: text,
  environment: streamEnvironmentSchema.nullish(),
  state: z.enum(["UNPROTECTED", "PENDING_CONFIRMATION", "PROTECTED"]),
  protection_order_ids: z.array(text).max(1000),
  association_verified: z.boolean(),
  evidence_reference: z.string().nullable(),
  entry_qty: decimal,
  exited_qty: decimal,
  checked_at: timestamp.nullable(),
  stop_price: decimal.nullable(),
  take_profit_price: decimal.nullable(),
  protected_qty: decimal.nullable(),
  detail: z.string().nullable(),
});
export const tradeDetailsSchema = metadata
  .extend({
    cycle: tradeCycleSchema,
    entry_fills: z.array(executionSchema).max(10000),
    exit_fills: z.array(executionSchema).max(10000),
    orders: z.array(intentSchema).max(1000),
    exchange_orders: z.array(orderSnapshotSchema).max(1000),
    protection: z.array(protectionSchema).max(1000),
    fills_complete: z.boolean(),
    entry_qty: decimal.nullable(),
    exit_qty: decimal.nullable(),
    entry_avg_price: decimal.nullable(),
    exit_avg_price: decimal.nullable(),
    fees: z.array(z.object({ asset: text, total: decimal })).max(1000),
    decision_id: z.string().nullable(),
  })
  .superRefine((value, context) => {
    if (
      [
        value.cycle,
        ...value.entry_fills,
        ...value.exit_fills,
        ...value.orders,
        ...value.exchange_orders,
        ...value.protection,
      ].some(
        (item) => item.environment && item.environment !== value.environment,
      )
    )
      context.addIssue({
        code: z.ZodIssueCode.custom,
        message: "Mixed trade environments",
      });
  });
export type OrderDetails = z.infer<typeof orderDetailsSchema>;

export type TradingMetadata = z.infer<typeof metadata>;
export type OrderItem = z.infer<typeof orderItemSchema>;
export type Execution = z.infer<typeof executionSchema>;
export type TradeCycle = z.infer<typeof tradeCycleSchema>;
export type OrdersResponse = z.infer<typeof ordersSchema>;
export type ExecutionsResponse = z.infer<typeof executionsSchema>;
export type TradeCyclesResponse = z.infer<typeof tradesSchema>;
export type BalancesResponse = z.infer<typeof balancesSchema>;
export const DASHBOARD_JOURNAL_LIMIT = 50;
export const tradingQueryKeys = {
  orders: (environment: string | null) =>
    ["orders", "overview", environment] as const,
  executions: (environment: string | null) =>
    ["executions", "overview", environment] as const,
  trades: (environment: string | null) =>
    ["trades", "overview", environment] as const,
  balances: (environment: string | null) =>
    ["account", "balances", "overview", environment] as const,
};

async function read<T>(
  path: string,
  schema: z.ZodType<T>,
  signal?: AbortSignal,
): Promise<T> {
  const parsed = schema.safeParse(await api.get<unknown>(path, { signal }));
  if (!parsed.success)
    throw new Error("Backend вернул некорректные данные торгового журнала");
  const response = parsed.data as TradingMetadata & {
    items: {
      environment?: string | null;
      order?: { environment?: string | null } | null;
    }[];
  };
  if (
    response.items.some(
      (item) =>
        (item.environment && item.environment !== response.environment) ||
        (item.order?.environment &&
          item.order.environment !== response.environment),
    )
  ) {
    throw new Error("Backend вернул записи другого торгового режима");
  }
  return parsed.data;
}

export const tradingApi = {
  orders: (signal?: AbortSignal) =>
    read(
      `/api/v1/orders?limit=${DASHBOARD_JOURNAL_LIMIT}&offset=0`,
      ordersSchema,
      signal,
    ),
  executions: (signal?: AbortSignal) =>
    read(
      `/api/v1/executions?limit=${DASHBOARD_JOURNAL_LIMIT}&offset=0`,
      executionsSchema,
      signal,
    ),
  trades: (signal?: AbortSignal) =>
    read(
      `/api/v1/trades?limit=${DASHBOARD_JOURNAL_LIMIT}&offset=0`,
      tradesSchema,
      signal,
    ),
  balances: (signal?: AbortSignal) =>
    read("/api/v1/account/balances", balancesSchema, signal),
  journalOrders: (offset: number, signal?: AbortSignal) =>
    read(`/api/v1/orders?limit=50&offset=${offset}`, ordersSchema, signal),
  journalExecutions: (offset: number, signal?: AbortSignal) =>
    read(
      `/api/v1/executions?limit=50&offset=${offset}`,
      executionsSchema,
      signal,
    ),
  journalTrades: (offset: number, signal?: AbortSignal) =>
    read(`/api/v1/trades?limit=50&offset=${offset}`, tradesSchema, signal),
  order: async (id: string, signal?: AbortSignal) =>
    orderDetailsSchema.parse(
      await api.get<unknown>(`/api/v1/orders/${encodeURIComponent(id)}`, {
        signal,
      }),
    ),
  trade: async (id: string, signal?: AbortSignal) => {
    const result = tradeDetailsSchema.parse(
      await api.get<unknown>(`/api/v1/trades/${encodeURIComponent(id)}`, {
        signal,
      }),
    );
    if (result.cycle.trade_cycle_id !== id)
      throw new Error("Backend вернул другую сделку");
    return result;
  },
  cancel: async (id: string) =>
    cancelSchema.parse(
      await api.post<unknown>(
        `/api/v1/orders/${encodeURIComponent(id)}/cancel`,
      ),
    ),
};
