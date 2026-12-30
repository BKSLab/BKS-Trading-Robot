import { ApiError } from "@/shared/api/client";
import { utcDateTime } from "@/shared/lib/utc";

export interface ResourceStateProps {
  loading: boolean;
  notAuthorized: boolean;
  error: Error | null;
  data: unknown;
  stale: boolean;
}
export function ResourceState({
  loading,
  notAuthorized,
  error,
  data,
}: ResourceStateProps) {
  if (loading)
    return (
      <p role="status" className="py-4 text-text-secondary">
        Загрузка данных…
      </p>
    );
  if (notAuthorized)
    return (
      <p className="py-4 text-warning">
        Не подключено: требуется вход администратора или разрешение на доступ.
      </p>
    );
  if (error && !data)
    return (
      <p role="alert" className="py-4 text-warning">
        {error instanceof ApiError
          ? error.message
          : "Не удалось загрузить данные"}
        {error instanceof ApiError && error.traceId ? (
          <span className="block">Код обращения: {error.traceId}</span>
        ) : null}
      </p>
    );
  return null;
}
export function ResourceFreshness({
  data,
  stale,
}: {
  data?: {
    received_at: string;
    source_time?: string | null;
    environment?: string;
  };
  stale: boolean;
}) {
  if (!data) return null;
  const time = data.source_time ?? data.received_at;
  return (
    <p className="mt-3 text-xs text-text-secondary">
      <span className={stale ? "font-semibold text-warning" : ""}>
        {stale ? "Неактуально · последний доступный снимок" : "Снимок REST"}
      </span>
      {data.environment ? ` · ${data.environment.toUpperCase()}` : ""} ·{" "}
      <time dateTime={time}>{utcDateTime(time)}</time>
    </p>
  );
}
