import type { DashboardResource } from "@/features/overview/model/use-dashboard-data";
import { ApiError } from "@/shared/api/client";
import { utcDateTime } from "@/shared/lib/utc";

export function DashboardState({ resource, empty }: { resource: DashboardResource<unknown>; empty: string }) {
  if (resource.state === "loading") return <p role="status" className="py-5 text-sm text-text-secondary">Загрузка данных…</p>;
  if (resource.state === "not_authorized") return <p className="py-4 text-sm text-warning">{resource.error instanceof ApiError && resource.error.status === 403 ? "Не подключено: доступ запрещён." : "Не подключено: требуется вход администратора."} Данные счёта и журнала недоступны.</p>;
  if (resource.state === "error") return <p role="alert" className="py-4 text-sm text-warning">{resource.error instanceof ApiError ? resource.error.message : "Не удалось загрузить данные. Обновите обзор."}{resource.error instanceof ApiError && resource.error.traceId ? <span className="block text-xs">Код обращения: {resource.error.traceId}</span> : null}</p>;
  if (resource.state === "disconnected") return <p className="py-4 text-sm text-text-secondary">Не подключено</p>;
  if (resource.data && typeof resource.data === "object" && "items" in resource.data && Array.isArray(resource.data.items) && resource.data.items.length === 0) return <p className="py-4 text-sm text-text-secondary">{empty}</p>;
  return null;
}

export function DashboardFreshness({ resource }: { resource: DashboardResource<unknown> }) {
  if (!resource.metadata) return null;
  const time = resource.metadata.source_time ?? resource.metadata.received_at;
  return <p className="mt-3 text-xs text-text-secondary">
    <span className={resource.state === "stale" ? "font-semibold text-warning" : ""}>{resource.state === "stale" ? "Неактуально" : "Снимок REST"}</span>
    {" · "}{resource.metadata.environment.toUpperCase()}{" · "}<time className="nums" dateTime={time}>{utcDateTime(time)}</time>
    {resource.error && resource.state === "stale" ? <span className="block text-warning">Последнее обновление не удалось; показан предыдущий снимок.</span> : null}
  </p>;
}

export function UnavailableData({ detail }: { detail: string }) {
  return <div className="py-3"><p className="text-sm font-medium text-text-secondary">Не подключено</p><p className="mt-2 text-xs leading-relaxed text-text-secondary">{detail}</p></div>;
}
