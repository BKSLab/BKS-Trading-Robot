import { useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { analysisApi, type Decision } from "@/shared/api/analysis";
import { contextApi } from "@/shared/api/context";
import { ApiError } from "@/shared/api/client";
import { usePrivateResource } from "@/shared/api/use-private-resource";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { utcDateTime } from "@/shared/lib/utc";
import { Panel } from "@/shared/ui/Panel";
import { ResourceFreshness, ResourceState } from "@/shared/ui/ResourceState";
import { SnapshotView } from "@/features/context/ContextViews";

function DecisionEvidence({ decision }: { decision: Decision }) {
  const analysis = usePrivateResource(
    ["analysis", "run", decision.analysis_run_id],
    (signal) => analysisApi.run(decision.analysis_run_id, signal),
  );
  const context = usePrivateResource(
    ["context", "snapshot-id", decision.snapshot_id],
    (signal) => contextApi.snapshotById(decision.snapshot_id, signal),
  );
  const run = analysis.data?.analysis;
  return (
    <div className="mt-4 grid items-start gap-4 xl:grid-cols-2">
      <section aria-label="Записанный MOCK-анализ">
        <h3 className="mb-3 text-sm font-semibold">Записанный MOCK-анализ</h3>
        <ResourceState {...analysis} />
        {run ? (
          <>
            <p className="text-sm font-semibold text-warning">
              MOCK · provider={run.provider} · {run.analysis_version} ·{" "}
              {run.result.status}
            </p>
            <p className="mt-3 whitespace-pre-wrap text-sm">
              {run.result.summary}
            </p>
            <p className="mt-2 text-xs text-text-secondary">
              Это наблюдение локального mock, без языковой модели, прогноза и
              разрешения на торговлю. Вероятность дохода не рассчитывается.
            </p>
            <dl className="mt-3 grid gap-2 break-all text-xs">
              <div>
                <dt>Граница входа / срок результата</dt>
                <dd>
                  {utcDateTime(run.input.as_of)} →{" "}
                  {utcDateTime(run.result.valid_until)}
                </dd>
              </div>
              <div>
                <dt>Model / prompt</dt>
                <dd>Не используются</dd>
              </div>
              <div>
                <dt>Evidence IDs</dt>
                <dd>{run.result.evidence_ids.join(", ") || "Нет"}</dd>
              </div>
              <div>
                <dt>Измеренная задержка / стоимость / токены</dt>
                <dd>
                  {run.latency_ms === null
                    ? "Не измерена"
                    : `${run.latency_ms} мс`}{" "}
                  /{" "}
                  {run.cost_usd === null
                    ? "Не измерена"
                    : `${run.cost_usd} USD`}{" "}
                  /{" "}
                  {run.prompt_tokens === null
                    ? "Не измерены"
                    : `${run.prompt_tokens} + ${run.completion_tokens ?? "?"}`}
                </dd>
              </div>
              <div>
                <dt>input_hash</dt>
                <dd>{run.input_hash}</dd>
              </div>
            </dl>
            <ul className="mt-3 list-inside list-disc text-xs text-warning">
              {run.result.limitations.map((item) => (
                <li key={item}>{item}</li>
              ))}
            </ul>
            <details className="mt-3">
              <summary className="cursor-pointer text-xs text-info">
                Точные входы и результат
              </summary>
              <pre className="mt-2 max-h-96 overflow-auto whitespace-pre-wrap break-all rounded bg-bg-base p-3 text-xs">
                {JSON.stringify(
                  { input: run.input, result: run.result },
                  null,
                  2,
                ).slice(0, 50000)}
              </pre>
            </details>
          </>
        ) : null}
        <ResourceFreshness
          data={analysis.data}
          stale={
            analysis.stale ||
            (run
              ? Date.parse(run.result.valid_until) <= analysis.referenceTime
              : false)
          }
        />
      </section>
      <section aria-label="Контекст принятого решения">
        <h3 className="mb-3 text-sm font-semibold">
          Контекст принятого решения · #{decision.snapshot_id}
        </h3>
        <p className="mb-3 text-xs text-text-secondary">
          Загружается точный сохранённый снимок по ID. Поздние новости и текущая
          сводка его не заменяют.
        </p>
        <ResourceState {...context} />
        {context.data?.snapshot ? (
          <SnapshotView
            snapshot={context.data.snapshot}
            stale={context.stale || context.data.status !== "available"}
          />
        ) : context.data ? (
          <p className="text-sm text-warning">Сохранённый снимок недоступен.</p>
        ) : null}
        <ResourceFreshness
          data={context.data}
          stale={context.stale || context.data?.status === "stale"}
        />
      </section>
    </div>
  );
}
function DecisionDetail({ id, onClose }: { id: string; onClose: () => void }) {
  const resource = usePrivateResource(["decisions", "detail", id], (signal) =>
    analysisApi.decision(id, signal),
  );
  const decision = resource.data?.decision;
  return (
    <Panel title="Трасса решения">
      <button
        type="button"
        onClick={onClose}
        className="mb-3 rounded border border-border px-3 py-1 text-sm"
      >
        Закрыть трассу
      </button>
      <ResourceState {...resource} />
      {decision ? (
        <>
          <p className="break-all text-sm font-semibold text-warning">
            NO_TRADE · исполнение запрещено · {decision.decision_id}
          </p>
          <dl className="mt-3 grid gap-3 text-xs sm:grid-cols-2">
            <div>
              <dt>Стратегия / режим движка</dt>
              <dd>{decision.strategy_version} / STUB</dd>
            </div>
            <div>
              <dt>Инструмент / время решения</dt>
              <dd>
                {decision.symbol} · {utcDateTime(decision.created_at)}
              </dd>
            </div>
            <div>
              <dt>Наблюдение / анализ</dt>
              <dd className="break-all">
                {decision.signal_id} / {decision.analysis_run_id}
              </dd>
            </div>
            <div>
              <dt>Причины отказа</dt>
              <dd>{decision.reason_codes.join(" · ")}</dd>
            </div>
            <div>
              <dt>Risk check / ордер / цикл</dt>
              <dd>
                {decision.trace.risk_check_id ?? "Не запускался"} /{" "}
                {decision.trace.order_link_id ?? "Не создавался"} /{" "}
                {decision.trace.trade_cycle_id ?? "Не создавался"}
              </dd>
            </div>
            <div>
              <dt>Исполнения / PnL</dt>
              <dd>
                {decision.trace.fill_exec_ids.join(", ") || "Нет исполнений"} /{" "}
                {decision.trace.realized_pnl ?? "Не рассчитывался"}
              </dd>
            </div>
            <div>
              <dt>trace_id</dt>
              <dd className="break-all">
                {decision.correlation_id ?? "Не записан"}
              </dd>
            </div>
          </dl>
          <DecisionEvidence decision={decision} />
        </>
      ) : null}
      <ResourceFreshness data={resource.data} stale={resource.stale} />
    </Panel>
  );
}
export default function DecisionsPage() {
  const [params, setParams] = useSearchParams();
  const selected = params.get("id");
  const [symbol, setSymbol] = useState<"BTCUSDT" | "ETHUSDT">("BTCUSDT");
  const [offset, setOffset] = useState(0);
  const [from, setFrom] = useState("");
  const [to, setTo] = useState("");
  const [notice, setNotice] = useState("");
  const [runOffset, setRunOffset] = useState(0);
  const decisions = usePrivateResource(
    ["decisions", "journal", offset],
    (signal) => analysisApi.decisions(offset, signal),
  );
  const current = usePrivateResource(
    ["context", "snapshot", symbol],
    (signal) => contextApi.snapshot(symbol, signal),
  );
  const runs = usePrivateResource(
    ["analysis", "journal", runOffset],
    (signal) => analysisApi.runs(runOffset, signal),
  );
  const client = useQueryClient();
  const environment = useUiStore((state) => state.tradingMode);
  const snapshot = current.data?.snapshot;
  const canMock =
    !!snapshot?.id &&
    current.data?.status === "available" &&
    !current.stale &&
    !current.notAuthorized &&
    Date.parse(snapshot.valid_until) > current.referenceTime &&
    snapshot.symbols.includes(symbol);
  const mock = useMutation({
    mutationFn: async () => {
      if (
        !canMock ||
        !snapshot?.id ||
        useAuthStore.getState().status !== "authorized" ||
        Date.parse(snapshot.valid_until) <= Date.now()
      )
        throw new Error(
          "Для mock нужен актуальный сохранённый снимок выбранного инструмента",
        );
      return analysisApi.mock(snapshot.id, symbol);
    },
    onSuccess: (result) => {
      if (environment !== null && result.analysis.environment !== environment)
        return;
      setNotice(
        result.is_replay
          ? "MOCK: возвращена существующая запись. NO_TRADE, исполнение запрещено."
          : "MOCK-наблюдение и NO_TRADE сохранены. Исполнение запрещено.",
      );
      setParams({ id: result.decision.decision_id });
      void client.invalidateQueries({ queryKey: ["decisions"] });
      void client.invalidateQueries({ queryKey: ["analysis"] });
    },
  });
  const rows = (decisions.data?.items ?? []).filter(
    (decision) =>
      decision.symbol === symbol &&
      (!from ||
        Date.parse(decision.created_at) >= Date.parse(`${from}T00:00:00Z`)) &&
      (!to ||
        Date.parse(decision.created_at) <
          Date.parse(`${to}T00:00:00Z`) + 86_400_000),
  );
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <h1 className="text-xl font-semibold">Решения и анализ</h1>
        <Link to="/llm" className="rounded border border-border px-3 py-2 text-sm text-info">LLM-анализ →</Link>
        <button
          type="button"
          disabled={decisions.notAuthorized}
          onClick={() => {
            void decisions.refresh();
            void runs.refresh();
            void current.refresh();
          }}
          className="rounded border border-border px-3 py-2 text-sm"
        >
          Обновить решения
        </button>
      </div>
      <div
        role="note"
        className="rounded border border-warning/50 bg-bg-panel p-4 text-sm"
      >
        <p className="font-semibold text-warning">
          MOCK / STUB · только NO_TRADE · исполнение запрещено
        </p>
        <p className="mt-2 text-text-secondary">
          Локальный mock сохраняет наблюдение и причины отказа. Реальный анализ
          моделью доступен в разделе «LLM-анализ»; BUY, SELL и торговые команды
          в этом MOCK-разделе недоступны.
        </p>
      </div>
      <div className="flex flex-wrap items-end gap-3 text-sm">
        <label className="grid gap-1">
          Инструмент
          <select
            value={symbol}
            onChange={(event) => {
              setSymbol(event.target.value as typeof symbol);
              setOffset(0);
              setParams({});
            }}
            className="rounded border border-border bg-bg-base px-3 py-2"
          >
            <option>BTCUSDT</option>
            <option>ETHUSDT</option>
          </select>
        </label>
        <label className="grid gap-1">
          С даты UTC
          <input
            type="date"
            value={from}
            onChange={(event) => setFrom(event.target.value)}
            className="rounded border border-border bg-bg-base px-2 py-2"
          />
        </label>
        <label className="grid gap-1">
          По дату UTC
          <input
            type="date"
            value={to}
            onChange={(event) => setTo(event.target.value)}
            className="rounded border border-border bg-bg-base px-2 py-2"
          />
        </label>
        <button
          type="button"
          disabled={!canMock || mock.isPending}
          onClick={() => mock.mutate()}
          className="rounded border border-info px-3 py-2 text-info"
        >
          {mock.isPending
            ? "Запись MOCK…"
            : "Записать MOCK-анализ без торговли"}
        </button>
      </div>
      <p className="text-xs text-text-secondary">
        Фильтры применяются к текущей странице. Доступна одна стратегия
        no-trade-stub-v1; risk-check и ордера не запускаются. Контекст для mock:{" "}
        {snapshot?.id ? `#${snapshot.id}` : "недоступен"}.
      </p>
      {notice ? (
        <p role="status" className="text-sm text-info">
          {notice}
        </p>
      ) : null}
      {mock.error ? (
        <p role="alert" className="text-sm text-warning">
          {mock.error.message}
          {mock.error instanceof ApiError && mock.error.traceId
            ? ` · ${mock.error.traceId}`
            : ""}
        </p>
      ) : null}
      <Panel title="Журнал решений">
        <ResourceState {...decisions} />
        {decisions.data ? (
          <>
            {rows.length ? (
              <ol className="divide-y divide-border">
                {rows.map((decision) => (
                  <li key={decision.decision_id} className="py-4 text-sm">
                    <div className="flex flex-wrap items-start justify-between gap-3">
                      <div>
                        <p className="font-semibold text-warning">
                          NO_TRADE · {decision.symbol} ·{" "}
                          {decision.environment.toUpperCase()}
                        </p>
                        <p className="mt-1 text-xs text-text-secondary">
                          {utcDateTime(decision.created_at)} ·{" "}
                          {decision.strategy_version}
                        </p>
                        <p className="mt-2 break-all text-xs">
                          {decision.decision_id}
                        </p>
                        <p className="mt-2 text-xs text-text-secondary">
                          {decision.reason_codes.join(" · ")}
                        </p>
                      </div>
                      <button
                        type="button"
                        onClick={() => setParams({ id: decision.decision_id })}
                        className="rounded border border-border px-3 py-2"
                      >
                        Открыть решение {decision.decision_id}
                      </button>
                    </div>
                  </li>
                ))}
              </ol>
            ) : (
              <p className="py-4 text-sm text-text-secondary">
                Решений по фильтрам на этой странице нет. Отсутствие записи не
                означает HOLD.
              </p>
            )}
            <div className="mt-3 flex flex-wrap gap-3 text-sm">
              <button
                type="button"
                disabled={offset === 0}
                onClick={() => setOffset(Math.max(0, offset - 50))}
              >
                Предыдущие решения
              </button>
              <span>Смещение {offset}</span>
              <button
                type="button"
                disabled={decisions.data.items.length < 50 || offset >= 10000}
                onClick={() => setOffset(offset + 50)}
              >
                Следующие решения
              </button>
            </div>
          </>
        ) : null}
        <ResourceFreshness data={decisions.data} stale={decisions.stale} />
      </Panel>
      {selected && !decisions.notAuthorized ? (
        <DecisionDetail
          key={`${environment}:${selected}`}
          id={selected}
          onClose={() => setParams({})}
        />
      ) : null}
      <Panel title="Последние запуски анализа">
        <ResourceState {...runs} />
        {runs.data ? (
          runs.data.items.length ? (
            <ul className="divide-y divide-border">
              {runs.data.items.map((run) => (
                <li
                  key={run.analysis_run_id}
                  className="break-all py-3 text-sm"
                >
                  MOCK · {run.symbol} · {run.result.status} ·{" "}
                  {utcDateTime(run.generated_at)}
                  <span className="mt-1 block text-xs text-text-secondary">
                    {run.analysis_run_id} → snapshot #{run.snapshot_id} ·{" "}
                    {run.result.summary}
                  </span>
                </li>
              ))}
            </ul>
          ) : (
            <p className="text-sm text-text-secondary">
              Mock-анализ ещё не запускался.
            </p>
          )
        ) : null}
        {runs.data ? (
          <div className="mt-3 flex flex-wrap gap-3 text-sm">
            <button
              type="button"
              disabled={runOffset === 0}
              onClick={() => setRunOffset(Math.max(0, runOffset - 20))}
            >
              Предыдущие запуски
            </button>
            <span>Смещение {runOffset}</span>
            <button
              type="button"
              disabled={runs.data.items.length < 20 || runOffset >= 10000}
              onClick={() => setRunOffset(runOffset + 20)}
            >
              Следующие запуски
            </button>
          </div>
        ) : null}
        <ResourceFreshness data={runs.data} stale={runs.stale} />
      </Panel>
    </div>
  );
}
