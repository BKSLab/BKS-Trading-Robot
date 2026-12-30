import { z } from "zod";

// Канонический PlatformEvent из backend/domain/events.py, а не предложенный
// envelope из frontend-spec §6.1. Decimal остаётся строкой, включая exponent.
const text = z.string().min(1).max(200);
const timestamp = z.string().datetime({ offset: true });
const decimal = z.string().max(128).regex(/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/);
const integer = z.number().int().nonnegative().safe();
const symbol = z.string().min(1).max(50);
const side = z.enum(["Buy", "Sell"]);
export const streamEnvironmentSchema = z.enum(["paper", "demo", "testnet", "live"]);
export type StreamEnvironment = z.infer<typeof streamEnvironmentSchema>;

export const eventChannelSchema = z.enum([
  "market.ticker", "market.kline", "market.orderbook", "market.trade",
  "account.balance", "order.updated", "execution.created", "risk.alert",
  "news.item", "context.updated", "decision.created", "system.status",
]);
export type EventChannel = z.infer<typeof eventChannelSchema>;

const ticker = z.object({
  symbol,
  last_price: decimal,
  bid1_price: decimal.nullish(),
  ask1_price: decimal.nullish(),
  high_price_24h: decimal,
  low_price_24h: decimal,
  volume_24h: decimal,
  turnover_24h: decimal,
  price_change_24h: decimal,
  observed_at: timestamp,
}).passthrough();

const candle = z.object({
  symbol,
  interval: text,
  open_time: timestamp,
  open: decimal,
  high: decimal,
  low: decimal,
  close: decimal,
  volume: decimal,
  turnover: decimal.nullish(),
  is_closed: z.boolean(),
}).passthrough();

const level = z.object({ price: decimal, qty: decimal }).passthrough();
const orderbook = z.object({
  symbol,
  bids: z.array(level).max(1000),
  asks: z.array(level).max(1000),
  update_id: integer.nullish(),
  sequence: integer.nullish(),
  exchange_time: timestamp.nullish(),
  received_at: timestamp,
}).passthrough();

const trade = z.object({
  symbol,
  trade_id: text,
  price: decimal,
  qty: decimal,
  side,
  exchange_time: timestamp,
  observed_at: timestamp,
}).passthrough();

const balance = z.object({
  asset: text,
  environment: streamEnvironmentSchema.nullish(),
  free: decimal,
  locked: decimal,
}).passthrough();

const order = z.object({
  order_link_id: text,
  order_id: text.nullable(),
  from_status: z.enum([
    "PENDING_SUBMISSION", "ACKNOWLEDGED", "PARTIALLY_FILLED", "FILLED",
    "CANCELED", "REJECTED", "UNKNOWN_SUBMISSION", "UNPROTECTED",
  ]),
  to_status: z.enum([
    "PENDING_SUBMISSION", "ACKNOWLEDGED", "PARTIALLY_FILLED", "FILLED",
    "CANCELED", "REJECTED", "UNKNOWN_SUBMISSION", "UNPROTECTED",
  ]),
  filled_qty: decimal,
  avg_fill_price: decimal.nullish(),
  reason: z.string().max(2000).nullish(),
}).passthrough();

const execution = z.object({
  exec_id: text,
  environment: streamEnvironmentSchema.nullish(),
  order_id: text.nullish(),
  order_link_id: text.nullish(),
  symbol,
  side,
  price: decimal,
  qty: decimal,
  fee: decimal,
  fee_asset: text,
  is_maker: z.boolean().nullish(),
  exchange_time: timestamp,
  observed_at: timestamp,
}).passthrough();

const connection = z.object({
  component: text,
  state: z.enum(["CONNECTED", "DEGRADED", "STALE", "DISCONNECTED"]),
  last_message_at: timestamp.nullish(),
  detail: z.string().max(2000).nullish(),
}).passthrough();

const envelope = z.object({
  schema_version: z.literal("1"),
  event_id: text,
  timestamp_utc: timestamp,
  source: z.enum(["bybit", "platform", "paper", "news", "risk", "system", "preview.synthetic"]),
  environment: streamEnvironmentSchema.nullish(),
  sequence: integer.nullish(),
  correlation_id: text.nullish(),
  order_id: text.nullish(),
  decision_id: text.nullish(),
  exchange_timestamp: timestamp.nullish(),
});

// У ещё не реализованных backend-каналов пока нет payload-контракта.
// Они валидируются как object и используются только для REST invalidation.
const futurePayload = z.record(z.unknown());
export const platformEventSchema = z.discriminatedUnion("type", [
  envelope.extend({ type: z.literal("market.ticker"), payload: ticker }),
  envelope.extend({ type: z.literal("market.kline"), payload: candle }),
  envelope.extend({ type: z.literal("market.orderbook"), payload: orderbook }),
  envelope.extend({ type: z.literal("market.trade"), payload: trade }),
  envelope.extend({ type: z.literal("account.balance"), payload: balance }),
  envelope.extend({ type: z.literal("order.updated"), payload: order }),
  envelope.extend({ type: z.literal("execution.created"), payload: execution }),
  envelope.extend({ type: z.literal("risk.alert"), payload: futurePayload }),
  envelope.extend({ type: z.literal("news.item"), payload: futurePayload }),
  envelope.extend({ type: z.literal("context.updated"), payload: futurePayload }),
  envelope.extend({ type: z.literal("decision.created"), payload: futurePayload }),
  envelope.extend({ type: z.literal("system.status"), payload: connection }),
]);
export type PlatformEvent = z.infer<typeof platformEventSchema>;

const subscriptionList = z.union([z.literal("all"), z.array(text).max(256)]);
export const streamControlSchema = z.discriminatedUnion("msg", [
  z.object({
    msg: z.literal("subscribed"), ts: timestamp,
    symbols: subscriptionList, channels: subscriptionList,
  }),
  z.object({
    msg: z.literal("snapshot_begin"), ts: timestamp,
    environment: streamEnvironmentSchema,
    symbols: z.array(z.object({
      symbol, is_stale: z.boolean(), source_time: timestamp.nullable(),
    })).max(256),
  }),
  z.object({ msg: z.literal("snapshot_end"), ts: timestamp }),
  z.object({ msg: z.literal("heartbeat"), ts: timestamp }),
  z.object({ msg: z.literal("error"), detail: z.string().max(2000), ts: timestamp.optional() }),
]);
export type StreamControl = z.infer<typeof streamControlSchema>;
export type SnapshotBegin = Extract<StreamControl, { msg: "snapshot_begin" }>;

export const streamMessageSchema = z.union([streamControlSchema, platformEventSchema]);
export { ticker as tickerSchema, candle as candleSchema, orderbook as orderBookSchema, trade as publicTradeSchema,
  execution as executionSchema, balance as balanceSchema };
