import type { ContextEvent, ContextSnapshot } from "@/shared/api/context";
import { externalUrl } from "@/shared/lib/external-url";
import { utcDateTime } from "@/shared/lib/utc";
const status = {
  rumor: "Требует проверки",
  confirmed: "Подтверждено",
  corrected: "Исправлено",
  retracted: "Отозвано",
};
export function SafeSourceLink({ url, label }: { url: string; label: string }) {
  const href = externalUrl(url);
  return href ? (
    <a
      href={href}
      target="_blank"
      rel="noopener noreferrer"
      className="text-info underline"
    >
      {label}
    </a>
  ) : (
    <span className="text-text-secondary">{label} · ссылка недоступна</span>
  );
}
function Fact({
  item,
  sources,
}: {
  item: ContextEvent;
  sources: Map<number, string>;
}) {
  const value = item.event;
  return (
    <article className="py-3">
      <h3 className="text-sm font-semibold">{value.title}</h3>
      <p className="mt-1 text-xs text-warning">
        {status[value.status]} · {value.event_type} ·{" "}
        {value.symbols.join(", ") || "Весь рынок"} · источников{" "}
        {value.source_count}
      </p>
      {value.summary ? (
        <p className="mt-2 whitespace-pre-wrap text-sm text-text-secondary">
          {value.summary}
        </p>
      ) : null}
      <dl className="mt-2 grid gap-1 text-xs text-text-secondary">
        <div>
          <dt className="inline">Опубликовано: </dt>
          <dd className="inline">
            {value.published_at
              ? utcDateTime(value.published_at)
              : "Время не предоставлено"}
          </dd>
        </div>
        <div>
          <dt className="inline">Известно платформе с: </dt>
          <dd className="inline">{utcDateTime(value.observed_at)}</dd>
        </div>
        <div>
          <dt className="inline">Версия факта: </dt>
          <dd className="inline">{item.revision_id ?? "Не записана"}</dd>
        </div>
      </dl>
      <ul className="mt-2 space-y-2 text-xs">
        {item.evidence.map((evidence, index) => (
          <li key={evidence.id ?? index}>
            <SafeSourceLink
              url={evidence.url}
              label={`${sources.get(evidence.source_id) ?? `Источник ${evidence.source_id}`} · ${evidence.role === "primary" ? "первоисточник" : "вторичный"}`}
            />
            {evidence.excerpt ? (
              <blockquote className="mt-1 whitespace-pre-wrap border-l border-border pl-2 text-text-secondary">
                {evidence.excerpt}
              </blockquote>
            ) : null}
          </li>
        ))}
      </ul>
      {item.evidence.length === 0 ? (
        <p className="mt-2 text-xs">
          <SafeSourceLink url={item.canonical_url} label="Исходный материал" />
        </p>
      ) : null}
    </article>
  );
}
export function FactFeed({
  items,
  sources,
}: {
  items: ContextEvent[];
  sources: Map<number, string>;
}) {
  const groups = new Map<string, ContextEvent[]>();
  for (const item of items.slice(0, 50)) {
    const key =
      item.event.cluster_id ?? `event:${item.event.id}:${item.revision_id}`;
    groups.set(key, [...(groups.get(key) ?? []), item]);
  }
  if (!items.length)
    return (
      <p className="py-4 text-sm text-text-secondary">
        Событий пока нет. Отсутствие новостей не означает нейтральный рынок.
      </p>
    );
  return (
    <ol className="divide-y divide-border">
      {[...groups].map(([key, group]) => (
        <li key={key}>
          <Fact item={group[0]} sources={sources} />
          {group.length > 1 ? (
            <details className="pb-3">
              <summary className="cursor-pointer text-xs text-info">
                Группа дубликатов: {group.length} материалов
              </summary>
              {group.slice(1).map((item, index) => (
                <Fact
                  key={`${item.event.id}:${item.revision_id}:${index}`}
                  item={item}
                  sources={sources}
                />
              ))}
            </details>
          ) : null}
        </li>
      ))}
    </ol>
  );
}
export function SnapshotView({
  snapshot,
  stale = false,
}: {
  snapshot: ContextSnapshot;
  stale?: boolean;
}) {
  return (
    <div className="text-sm">
      <p className="font-medium">
        Снимок #{snapshot.id ?? "не записан"} ·{" "}
        {snapshot.symbols.join(", ") || "Весь рынок"} · схема{" "}
        {snapshot.schema_version} / payload {snapshot.payload.schema_version}
      </p>
      <p
        className={`mt-2 text-xs ${stale ? "text-warning" : "text-text-secondary"}`}
      >
        {stale ? "Неактуально · " : ""}Граница знаний:{" "}
        {utcDateTime(snapshot.as_of)} · действителен до{" "}
        {utcDateTime(snapshot.valid_until)}
      </p>
      <p className="mt-3 whitespace-pre-wrap leading-relaxed">
        {snapshot.payload.narrative || "Текстовая сводка не предоставлена"}
      </p>
      <p className="mt-3 text-xs text-text-secondary">
        Фон: {snapshot.payload.market_regime_context.risk_level} · здоровье
        входов: {snapshot.payload.health.overall}. Контекст не является
        разрешением на сделку.
      </p>
      {snapshot.payload.limitations.length ? (
        <ul className="mt-2 list-inside list-disc text-xs text-warning">
          {snapshot.payload.limitations.map((item, index) => (
            <li key={index}>{item}</li>
          ))}
        </ul>
      ) : null}
      <details className="mt-3">
        <summary className="cursor-pointer text-xs text-info">
          Происхождение и техническая трасса контекста
        </summary>
        <dl className="mt-2 space-y-1 break-all text-xs">
          <div>
            <dt className="inline">input_hash: </dt>
            <dd className="inline">
              {snapshot.input_hash ?? snapshot.payload.input_hash}
            </dd>
          </div>
          <div>
            <dt className="inline">input_item_ids: </dt>
            <dd className="inline">
              {snapshot.input_item_ids.join(", ") || "Нет"}
            </dd>
          </div>
          <div>
            <dt className="inline">generated_at: </dt>
            <dd className="inline">
              {snapshot.generated_at
                ? utcDateTime(snapshot.generated_at)
                : "Не записано"}
            </dd>
          </div>
        </dl>
        <pre className="mt-2 max-h-80 overflow-auto whitespace-pre-wrap break-all rounded bg-bg-base p-3 text-xs">
          {JSON.stringify(snapshot.payload, null, 2).slice(0, 40000)}
        </pre>
      </details>
    </div>
  );
}
