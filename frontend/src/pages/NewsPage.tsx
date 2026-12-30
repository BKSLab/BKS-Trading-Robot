import { useState, type FormEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import {
  contextApi,
  type ContextSource,
  type CreateContextSource,
} from "@/shared/api/context";
import { usePrivateResource } from "@/shared/api/use-private-resource";
import { ApiError } from "@/shared/api/client";
import { externalUrl } from "@/shared/lib/external-url";
import { utcDateTime } from "@/shared/lib/utc";
import { Panel } from "@/shared/ui/Panel";
import { ResourceFreshness, ResourceState } from "@/shared/ui/ResourceState";
import { ConfirmActionDialog } from "@/shared/ui/ConfirmActionDialog";
import {
  FactFeed,
  SafeSourceLink,
  SnapshotView,
} from "@/features/context/ContextViews";

const optionalReasons = new Map([
  ["needs-credentials", "Для подключения нужны учётные данные провайдера."],
  ["needs-configuration", "Для подключения нужна дополнительная настройка."],
  ["access-unavailable", "Источник сейчас недоступен для получения данных."],
]);

function optionalReason(source: ContextSource): string {
  if (source.enabled || !source.tags.includes("optional")) return "";
  return source.tags
    .map((tag) => optionalReasons.get(tag))
    .filter(Boolean)
    .join(" ");
}

export default function NewsPage() {
  const [symbol, setSymbol] = useState("");
  const [window, setWindow] = useState("24h");
  const [offset, setOffset] = useState(0);
  const [sourceOffset, setSourceOffset] = useState(0);
  const [showAdditionalSources, setShowAdditionalSources] = useState(false);
  const [historyOffset, setHistoryOffset] = useState(0);
  const [toggle, setToggle] = useState<ContextSource | null>(null);
  const [notice, setNotice] = useState("");
  const [validation, setValidation] = useState("");
  const events = usePrivateResource(
    ["context", "events", symbol, offset],
    (signal) => contextApi.events(symbol, offset, signal),
  );
  const sources = usePrivateResource(
    ["context", "sources", sourceOffset],
    (signal) => contextApi.sources(sourceOffset, signal),
  );
  const current = usePrivateResource(
    ["context", "snapshot", symbol],
    (signal) => contextApi.snapshot(symbol, signal),
  );
  const trends = usePrivateResource(
    ["context", "trends", symbol, window],
    (signal) => contextApi.trends(symbol, window, signal),
  );
  const history = usePrivateResource(
    ["context", "snapshots", historyOffset],
    (signal) => contextApi.snapshots(historyOffset, signal),
  );
  const health = usePrivateResource(["context", "health"], contextApi.health);
  const client = useQueryClient();
  const mutation = useMutation({
    mutationFn: async (
      action:
        | { kind: "create"; input: CreateContextSource }
        | { kind: "check"; id: number }
        | { kind: "toggle"; source: ContextSource },
    ) => {
      if (sources.notAuthorized || sources.stale)
        throw new Error("Обновите реестр источников перед изменением");
      if (action.kind === "create") return contextApi.create(action.input);
      if (action.kind === "check") return contextApi.check(action.id);
      if (action.source.id === null) throw new Error("Источник не записан");
      return contextApi.enable(action.source.id, !action.source.enabled);
    },
    onSuccess: (result) => {
      setToggle(null);
      setNotice(
        "status" in result
          ? `Проверка источника: ${result.status}${result.error_code ? ` · ${result.error_code}` : ""}`
          : `Источник ${result.source.name}: ${result.source.enabled ? "включён" : "отключён"}`,
      );
      void client.invalidateQueries({ queryKey: ["context"] });
    },
  });
  function create(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const values = new FormData(event.currentTarget);
    const url = String(values.get("url") ?? "");
    if (!externalUrl(url)) {
      setValidation("Укажите публичный HTTP(S) URL без учётных данных.");
      return;
    }
    setValidation("");
    mutation.mutate({
      kind: "create",
      input: {
        name: String(values.get("name")),
        url,
        kind: String(values.get("kind")) as ContextSource["kind"],
        poll_interval_seconds: Number(values.get("poll")),
        enabled: false,
      },
    });
  }
  const sourceNames = new Map(
    (sources.data?.items ?? []).flatMap((source) =>
      source.id === null ? [] : [[source.id, source.name] as const],
    ),
  );
  const additionalSources = (sources.data?.items ?? []).filter(
    (source) => !source.enabled && source.tags.includes("optional"),
  );
  const visibleSources = (sources.data?.items ?? []).filter(
    (source) =>
      showAdditionalSources ||
      source.enabled ||
      !source.tags.includes("optional"),
  );
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <h1 className="text-xl font-semibold">Новости и контекст</h1>
        <button
          type="button"
          disabled={events.notAuthorized}
          onClick={() => {
            void events.refresh();
            void current.refresh();
            void trends.refresh();
            void sources.refresh();
            void health.refresh();
            void history.refresh();
          }}
          className="rounded border border-border px-3 py-2 text-sm"
        >
          Обновить контекст
        </button>
      </div>
      <div className="flex flex-wrap gap-4 text-sm">
        <label className="flex items-center gap-2">
          Инструмент
          <select
            value={symbol}
            onChange={(event) => {
              setSymbol(event.target.value);
              setOffset(0);
            }}
            className="rounded border border-border bg-bg-base px-2 py-1"
          >
            <option value="">Весь рынок</option>
            <option>BTCUSDT</option>
            <option>ETHUSDT</option>
          </select>
        </label>
        <label className="flex items-center gap-2">
          Окно трендов
          <select
            value={window}
            onChange={(event) => setWindow(event.target.value)}
            className="rounded border border-border bg-bg-base px-2 py-1"
          >
            {["1h", "6h", "24h", "72h"].map((item) => (
              <option key={item}>{item}</option>
            ))}
          </select>
        </label>
      </div>
      <div className="grid items-start gap-4 xl:grid-cols-2">
        <Panel title="Лента фактов">
          <ResourceState {...events} />
          {events.data ? (
            <>
              <p className="mb-2 text-xs text-text-secondary">
                Известно платформе на {utcDateTime(events.data.as_of)}.
                Публикация и наблюдение учитываются отдельно.
              </p>
              <FactFeed items={events.data.items} sources={sourceNames} />
              <div className="mt-3 flex gap-3 text-sm">
                <button
                  type="button"
                  disabled={offset === 0}
                  onClick={() => setOffset(Math.max(0, offset - 50))}
                >
                  Предыдущие факты
                </button>
                <span>{offset}</span>
                <button
                  type="button"
                  disabled={events.data.items.length < 50 || offset >= 10000}
                  onClick={() => setOffset(offset + 50)}
                >
                  Следующие факты
                </button>
              </div>
            </>
          ) : null}
          <ResourceFreshness data={events.data} stale={events.stale} />
        </Panel>
        <div className="space-y-4">
          <Panel title="Текущий информационный фон">
            <ResourceState {...current} />
            {current.data ? (
              <>
                {current.data.snapshot ? (
                  <SnapshotView
                    snapshot={current.data.snapshot}
                    stale={
                      current.stale ||
                      current.data.status !== "available" ||
                      Date.parse(current.data.snapshot.valid_until) <=
                        current.referenceTime
                    }
                  />
                ) : (
                  <p className="py-3 text-sm text-text-secondary">
                    Контекст недоступен: снимок ещё не сформирован.
                  </p>
                )}
                {current.data.limitations.length ? (
                  <p className="mt-3 text-xs text-warning">
                    {current.data.limitations.join(" · ")}
                  </p>
                ) : null}
              </>
            ) : null}
            <ResourceFreshness
              data={current.data}
              stale={current.stale || current.data?.status === "stale"}
            />
          </Panel>
          <Panel title="Детерминированные наблюдения">
            <ResourceState {...trends} />
            {trends.data ? (
              trends.data.items.length ? (
                <ul className="space-y-3 text-sm">
                  {trends.data.items.slice(0, 100).map((trend, index) => (
                    <li key={`${trend.kind}:${index}`}>
                      <p className="font-medium">
                        {trend.kind} · {trend.window}
                      </p>
                      <p className="mt-1 text-text-secondary">{trend.detail}</p>
                      <p className="mt-1 text-xs text-text-secondary">
                        События: {trend.event_ids.join(", ") || "Нет"} ·
                        значимость {trend.significance_score}/100
                      </p>
                    </li>
                  ))}
                </ul>
              ) : (
                <p className="text-sm text-text-secondary">
                  Наблюдений за это окно нет. Торговый сигнал не создаётся.
                </p>
              )
            ) : null}
            <ResourceFreshness data={trends.data} stale={trends.stale} />
          </Panel>
        </div>
      </div>
      <Panel title="Здоровье контура контекста">
        <ResourceState {...health} />
        {health.data ? (
          <>
            <p className="text-sm">
              {health.data.health.overall} · снимок{" "}
              {health.data.snapshot_status}
            </p>
            <ul className="mt-3 grid gap-2 text-xs sm:grid-cols-2">
              {health.data.health.sources.map((source) => (
                <li key={source.source_id}>
                  {source.name}: {source.status} · последнее успешное получение{" "}
                  {source.last_success_at
                    ? utcDateTime(source.last_success_at)
                    : "Не наблюдалось"}{" "}
                  · возраст{" "}
                  {source.freshness_seconds === null
                    ? "Неизвестен"
                    : `${source.freshness_seconds} с`}
                </li>
              ))}
            </ul>
            {health.data.health.limitations.length ? (
              <p className="mt-3 text-xs text-warning">
                {health.data.health.limitations.join(" · ")}
              </p>
            ) : null}
          </>
        ) : null}
        <ResourceFreshness data={health.data} stale={health.stale} />
      </Panel>
      <Panel title="История информационного фона">
        <ResourceState {...history} />
        {history.data ? (
          <>
            {history.data.items.length ? (
              <ul className="space-y-3">
                {history.data.items.map((snapshot) => (
                  <li key={`${snapshot.id}:${snapshot.as_of}`}>
                    <details>
                      <summary className="cursor-pointer text-sm text-info">
                        Снимок #{snapshot.id} · {utcDateTime(snapshot.as_of)}
                      </summary>
                      <div className="mt-3">
                        <SnapshotView snapshot={snapshot} />
                      </div>
                    </details>
                  </li>
                ))}
              </ul>
            ) : (
              <p className="text-sm text-text-secondary">
                Истории снимков пока нет.
              </p>
            )}
            <div className="mt-3 flex gap-3 text-sm">
              <button
                type="button"
                disabled={historyOffset === 0}
                onClick={() =>
                  setHistoryOffset(Math.max(0, historyOffset - 20))
                }
              >
                Предыдущие снимки
              </button>
              <span>{historyOffset}</span>
              <button
                type="button"
                disabled={
                  history.data.items.length < 20 || historyOffset >= 10000
                }
                onClick={() => setHistoryOffset(historyOffset + 20)}
              >
                Следующие снимки
              </button>
            </div>
          </>
        ) : null}
        <ResourceFreshness data={history.data} stale={history.stale} />
      </Panel>
      <Panel title="Реестр источников">
        <ResourceState {...sources} />
        {sources.data ? (
          <>
            <label className="mb-2 flex items-center gap-2 text-sm">
              <input
                type="checkbox"
                checked={showAdditionalSources}
                onChange={(event) =>
                  setShowAdditionalSources(event.target.checked)
                }
                aria-controls="news-source-list"
                aria-describedby="news-source-hidden-count"
                className="size-4 accent-info"
              />
              Показать дополнительные источники
            </label>
            <p
              id="news-source-hidden-count"
              className="mb-2 text-xs text-text-secondary"
            >
              Скрыто дополнительных источников на этой странице:{" "}
              {showAdditionalSources ? 0 : additionalSources.length}.
            </p>
            <ul id="news-source-list" className="divide-y divide-border">
              {visibleSources.map((source) => (
                <li key={source.id ?? source.name} className="py-3 text-sm">
                  <div className="flex flex-wrap justify-between gap-3">
                    <div>
                      <h3 className="font-medium">
                        {source.name} ·{" "}
                        {source.enabled ? "Включён" : "Отключён"}
                      </h3>
                      <p className="mt-1 text-xs text-text-secondary">
                        {source.kind} · {source.priority} ·{" "}
                        {source.health_status} · интервал{" "}
                        {source.poll_interval_seconds} с
                      </p>
                      {optionalReason(source) ? (
                        <p className="mt-1 text-xs text-text-secondary">
                          {optionalReason(source)}
                        </p>
                      ) : null}
                      <p className="mt-1 break-all text-xs">
                        <SafeSourceLink url={source.url} label={source.url} />
                      </p>
                      <p className="mt-1 text-xs text-text-secondary">
                        Проверен:{" "}
                        {source.last_checked_at
                          ? utcDateTime(source.last_checked_at)
                          : "Никогда"}{" "}
                        · Успех:{" "}
                        {source.last_success_at
                          ? utcDateTime(source.last_success_at)
                          : "Никогда"}
                      </p>
                      {source.config_redacted ? (
                        <p className="mt-1 text-xs text-warning">
                          Часть конфигурации скрыта сервером. Изменение статуса
                          не перезаписывает URL и настройки.
                        </p>
                      ) : null}
                    </div>
                    <div className="flex items-start gap-2">
                      <button
                        type="button"
                        disabled={
                          source.id === null ||
                          sources.stale ||
                          mutation.isPending
                        }
                        onClick={() =>
                          source.id !== null &&
                          mutation.mutate({ kind: "check", id: source.id })
                        }
                        className="rounded border border-border px-3 py-1"
                      >
                        Проверить {source.name}
                      </button>
                      <button
                        type="button"
                        disabled={
                          source.id === null ||
                          sources.stale ||
                          mutation.isPending ||
                          (!source.enabled &&
                            (source.health_status !== "healthy" ||
                              source.last_checked_at === null))
                        }
                        onClick={() => {
                          mutation.reset();
                          setToggle(source);
                        }}
                        className="rounded border border-border px-3 py-1"
                      >
                        {source.enabled ? "Отключить" : "Включить"}{" "}
                        {source.name}
                      </button>
                    </div>
                  </div>
                </li>
              ))}
            </ul>
            {sources.data.items.length === 0 ? (
              <p className="text-sm text-text-secondary">
                Источники не добавлены.
              </p>
            ) : visibleSources.length === 0 ? (
              <p className="text-sm text-text-secondary">
                Дополнительные источники скрыты. Включите их показ выше.
              </p>
            ) : null}
            <div className="mt-3 flex gap-3 text-sm">
              <button
                type="button"
                disabled={sourceOffset === 0}
                onClick={() => setSourceOffset(Math.max(0, sourceOffset - 50))}
              >
                Предыдущие источники
              </button>
              <span>{sourceOffset}</span>
              <button
                type="button"
                disabled={
                  sources.data.items.length < 50 || sourceOffset >= 10000
                }
                onClick={() => setSourceOffset(sourceOffset + 50)}
              >
                Следующие источники
              </button>
            </div>
            <form
              onSubmit={create}
              className="mt-5 grid gap-3 rounded border border-border p-3 text-sm sm:grid-cols-2"
            >
              <h3 className="font-medium sm:col-span-2">
                Добавить отключённый источник
              </h3>
              <label className="grid gap-1">
                Название
                <input
                  name="name"
                  required
                  maxLength={200}
                  className="min-w-0 rounded border border-border bg-bg-base px-2 py-1"
                />
              </label>
              <label className="grid gap-1">
                Формат
                <select
                  name="kind"
                  className="rounded border border-border bg-bg-base px-2 py-1"
                >
                  <option value="rss">RSS / Atom</option>
                  <option value="json_api">JSON API</option>
                  <option value="ics">ICS</option>
                  <option value="html">HTML</option>
                </select>
              </label>
              <label className="grid gap-1 sm:col-span-2">
                Публичный URL
                <input
                  name="url"
                  type="url"
                  required
                  maxLength={2048}
                  className="min-w-0 rounded border border-border bg-bg-base px-2 py-1"
                />
              </label>
              <label className="grid gap-1">
                Интервал опроса, секунды
                <input
                  name="poll"
                  type="number"
                  required
                  defaultValue={300}
                  min={60}
                  max={604800}
                  className="min-w-0 rounded border border-border bg-bg-base px-2 py-1"
                />
              </label>
              <button
                type="submit"
                disabled={sources.stale || mutation.isPending}
                className="self-end rounded border border-info px-3 py-2 text-info"
              >
                Добавить источник
              </button>
              <p className="text-xs text-text-secondary sm:col-span-2">
                Новый источник отключён. Сначала выполните проверку, затем
                отдельно включите. Секреты в форму не вводятся.
              </p>
            </form>
          </>
        ) : null}
        <ResourceFreshness data={sources.data} stale={sources.stale} />
      </Panel>
      {validation ? (
        <p role="alert" className="text-sm text-warning">
          {validation}
        </p>
      ) : null}
      {notice ? (
        <p role="status" className="text-sm text-info">
          {notice}
        </p>
      ) : null}
      {mutation.error ? (
        <p role="alert" className="text-sm text-warning">
          {mutation.error.message}
          {mutation.error instanceof ApiError && mutation.error.traceId
            ? ` · ${mutation.error.traceId}`
            : ""}
        </p>
      ) : null}
      {toggle && !sources.notAuthorized && !sources.stale ? (
        <ConfirmActionDialog
          title={`${toggle.enabled ? "Отключить" : "Включить"} источник?`}
          pending={mutation.isPending}
          onCancel={() => setToggle(null)}
          onConfirm={() =>
            mutation.mutateAsync({ kind: "toggle", source: toggle })
          }
        >
          <p>
            {toggle.name}.{" "}
            {toggle.enabled
              ? "Новые материалы перестанут поступать; история сохранится."
              : "Сервер проверит возможность опроса. Публичные материалы остаются недоверенными входными данными."}
          </p>
        </ConfirmActionDialog>
      ) : null}
    </div>
  );
}
