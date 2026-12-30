import { z } from "zod";
import { api } from "@/shared/api/client";
const time = z.string().datetime({ offset: true });
const decimal = z
  .string()
  .max(128)
  .regex(/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/);
const metadata = z.object({ received_at: time, is_stale: z.boolean() });
const id = z.number().int();
const healthStatus = z.enum(["healthy", "degraded", "stale", "unavailable"]);
export const contextSourceSchema = z.object({
  id: id.nullable(),
  name: z.string().max(200),
  kind: z.enum(["rss", "json_api", "ics", "html"]),
  url: z.string().max(2048),
  enabled: z.boolean(),
  priority: z.enum(["P0", "P1", "P2"]),
  language: z.string(),
  tags: z.array(z.string()).max(100),
  symbol_scope: z.array(z.string()).max(100),
  poll_interval_seconds: z.number().int().positive(),
  timeout_seconds: z.number().int().positive(),
  max_items_per_poll: z.number().int().positive(),
  health_status: healthStatus,
  last_checked_at: time.nullable(),
  last_success_at: time.nullable(),
  last_error_at: time.nullable(),
  last_error: z.string().nullable(),
  consecutive_errors: z.number().int().nonnegative(),
  config_redacted: z.boolean(),
});
const evidence = z.object({
  id: id.nullable(),
  event_id: id,
  source_id: id,
  url: z.string().max(4096),
  published_at: time.nullable(),
  role: z.enum(["primary", "secondary"]),
  excerpt: z.string().max(2000).nullable(),
  fingerprint: z.string().nullable(),
  observed_at: time.nullish(),
});
const event = z.object({
  id: id.nullable(),
  event_type: z.string(),
  title: z.string().max(10000),
  summary: z.string().max(20000).nullable(),
  symbols: z.array(z.string()),
  published_at: time.nullable(),
  observed_at: time,
  event_time: time.nullable(),
  status: z.enum(["rumor", "confirmed", "corrected", "retracted"]),
  severity: z.enum(["info", "warning", "critical"]).nullable(),
  confidence: decimal.nullable(),
  source_count: z.number().int().positive(),
  cluster_id: z.string().nullable(),
});
export const contextEventSchema = z.object({
  event,
  evidence: z.array(evidence).max(200),
  revision_id: id.nullable(),
  raw_item_ids: z.array(id).max(1000),
  language: z.string(),
  canonical_url: z.string(),
  fingerprint: z.string(),
  primary: z.boolean(),
  significance_score: decimal,
});
const health = z.object({
  overall: z.enum(["ok", "degraded", "stale", "insufficient_data"]),
  sources: z
    .array(
      z.object({
        source_id: id,
        name: z.string(),
        status: healthStatus,
        last_success_at: time.nullable(),
        freshness_seconds: z.number().int().nullable(),
      }),
    )
    .max(1000),
  stale_sources: z.array(id),
  limitations: z.array(z.string()),
});
const trend = z.object({
  kind: z.enum([
    "operational_alert",
    "macro_upcoming",
    "news_burst",
    "market_sentiment_change",
    "stale_data",
  ]),
  window: z.enum(["1h", "6h", "24h", "72h"]),
  as_of: time,
  symbols: z.array(z.string()),
  significance_score: decimal,
  event_ids: z.array(id),
  evidence_ids: z.array(id),
  features: z.record(decimal),
  detail: z.string(),
});
const payload = z
  .object({
    schema_version: z.literal("1.0"),
    symbols: z.array(z.string()),
    as_of: time,
    valid_until: time,
    generated_at: time,
    health,
    market_regime_context: z.object({
      risk_level: z.enum(["unknown", "normal", "elevated"]),
      reasons: z.array(z.string()),
    }),
    narrative: z.string().max(100000),
    limitations: z.array(z.string()),
    input_hash: z.string(),
    input_item_ids: z.array(id).max(10000),
    recent_events: z.array(contextEventSchema).max(200),
    upcoming_events: z.array(contextEventSchema).max(200),
    trends: z.array(trend).max(1000),
  })
  .passthrough();
export const snapshotSchema = z.object({
  id: id.nullable(),
  as_of: time,
  valid_until: time,
  symbols: z.array(z.string()),
  payload,
  schema_version: z.string(),
  input_item_ids: z.array(id),
  generated_at: time.nullable(),
  input_hash: z.string().nullish(),
  model_id: z.string().nullable(),
  prompt_version: z.string().nullable(),
});
const sourceList = metadata.extend({
  items: z.array(contextSourceSchema).max(100),
  limit: z.number().int(),
  offset: z.number().int(),
});
const sourceResponse = metadata.extend({ source: contextSourceSchema });
const eventList = metadata.extend({
  items: z.array(contextEventSchema).max(100),
  limit: z.number().int(),
  offset: z.number().int(),
  as_of: time,
});
const trendList = metadata.extend({
  items: z.array(trend).max(1000),
  window: z.enum(["1h", "6h", "24h", "72h"]),
  as_of: time,
});
const currentSnapshot = metadata.extend({
  snapshot: snapshotSchema.nullable(),
  status: z.enum(["available", "stale", "unavailable"]),
  limitations: z.array(z.string()),
});
const snapshots = metadata.extend({
  items: z.array(snapshotSchema).max(100),
  limit: z.number().int(),
  offset: z.number().int(),
});
const healthResponse = metadata.extend({
  health,
  latest_snapshot_at: time.nullable(),
  snapshot_status: z.enum(["available", "stale", "unavailable"]),
});
const checkSchema = metadata.extend({
  source_id: id,
  status: z.enum(["healthy", "degraded", "unavailable"]),
  checked_at: time,
  http_status: z.number().int().nullable(),
  item_count: z.number().int(),
  error_code: z.string().nullable(),
});
export type ContextSource = z.infer<typeof contextSourceSchema>;
export type ContextEvent = z.infer<typeof contextEventSchema>;
export type ContextSnapshot = z.infer<typeof snapshotSchema>;
export { payload as contextPayloadSchema };
export interface CreateContextSource {
  name: string;
  kind: ContextSource["kind"];
  url: string;
  enabled: false;
  poll_interval_seconds: number;
}
const symbolQuery = (symbol: string) =>
  symbol ? `&symbol=${encodeURIComponent(symbol)}` : "";
export const contextApi = {
  sources: async (offset: number, signal?: AbortSignal) =>
    sourceList.parse(
      await api.get<unknown>(
        `/api/v1/context/sources?limit=50&offset=${offset}`,
        { signal },
      ),
    ),
  events: async (symbol: string, offset: number, signal?: AbortSignal) =>
    eventList.parse(
      await api.get<unknown>(
        `/api/v1/context/events?limit=50&offset=${offset}${symbolQuery(symbol)}`,
        { signal },
      ),
    ),
  trends: async (symbol: string, window: string, signal?: AbortSignal) =>
    trendList.parse(
      await api.get<unknown>(
        `/api/v1/context/trends?window=${window}${symbolQuery(symbol)}`,
        { signal },
      ),
    ),
  snapshot: async (symbol: string, signal?: AbortSignal) =>
    currentSnapshot.parse(
      await api.get<unknown>(
        `/api/v1/context/snapshot${symbol ? `?symbol=${encodeURIComponent(symbol)}` : ""}`,
        { signal },
      ),
    ),
  snapshotById: async (snapshotId: number, signal?: AbortSignal) => {
    const result = currentSnapshot.parse(
      await api.get<unknown>(`/api/v1/context/snapshots/${snapshotId}`, {
        signal,
      }),
    );
    if (result.snapshot && result.snapshot.id !== snapshotId)
      throw new Error("Backend вернул другой снимок контекста");
    return result;
  },
  snapshots: async (offset: number, signal?: AbortSignal) =>
    snapshots.parse(
      await api.get<unknown>(
        `/api/v1/context/snapshots?limit=20&offset=${offset}`,
        { signal },
      ),
    ),
  health: async (signal?: AbortSignal) =>
    healthResponse.parse(
      await api.get<unknown>("/api/v1/context/health", { signal }),
    ),
  create: async (source: CreateContextSource) =>
    sourceResponse.parse(
      await api.post<unknown>("/api/v1/context/sources", source),
    ),
  enable: async (sourceId: number, enabled: boolean) =>
    sourceResponse.parse(
      await api.patch<unknown>(`/api/v1/context/sources/${sourceId}`, {
        enabled,
      }),
    ),
  check: async (sourceId: number) =>
    checkSchema.parse(
      await api.post<unknown>(`/api/v1/context/sources/${sourceId}/check`),
    ),
};
