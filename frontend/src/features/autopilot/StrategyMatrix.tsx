import { strategyLabels } from "./strategy-labels";
import { useEffect, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { connectStrategyUpdates, strategiesApi, type Evaluation, type StrategyCell, type StrategyDefinition, type StrategyId, type StrategySymbol } from "@/shared/api/strategies";
import { usePrivateResource } from "@/shared/api/use-private-resource";
import { utcDateTime } from "@/shared/lib/utc";
import { Badge } from "@/shared/ui/Badge";
import { Panel } from "@/shared/ui/Panel";
import { ResourceFreshness, ResourceState } from "@/shared/ui/ResourceState";

const statusColor = {
  ENABLED: "positive",
  OBSERVING: "neutral",
  CANDIDATE: "info",
  READY: "positive",
  BLOCKED: "negative",
  OFF: "neutral",
} as const;

const stageLabels: Record<string, string> = {
  setup_found: "Найден сетап",
  candle_confirmed: "Подтверждена свеча",
  microstructure_confirmed: "Подтверждены стакан и лента",
  cost_gate_passed: "Пройдена проверка издержек",
  selected_by_llm: "Разрешено селектором",
  risk_allowed: "Пройдена риск-проверка",
  order_sent: "Отправлена заявка",
  filled: "Есть исполнение",
};

function displaySymbol(symbol: StrategySymbol) {
  return symbol.replace(/(USDT|USDC)$/, "/$1");
}

function EvaluationRow({ item }: { item: Evaluation }) {
  const prices = [item.proposed_entry, item.proposed_stop, item.proposed_target];
  return (
    <li className="space-y-1 px-3 py-2 text-sm">
      <details>
        <summary className="cursor-pointer">
          <time dateTime={item.evaluated_at}>{utcDateTime(item.evaluated_at)}</time>
          {" · "}<span className="font-medium">{item.status}</span>
          {item.shadow_all_pairs ? " · наблюдение по всем парам" : ""}
        </summary>
        <p className="mt-1 text-text-secondary">{item.data_source} · v{item.version}</p>
        {item.provenance.data_asof ? (
          <p>Данные на <time dateTime={item.provenance.data_asof}>{utcDateTime(item.provenance.data_asof)}</time></p>
        ) : null}
        {prices.some((value) => value !== null) ? (
          <p>Вход / SL / TP · {prices.map((value) => value ?? "—").join(" / ")}</p>
        ) : null}
        {item.provenance.replay ? (
          <p className="break-all text-text-secondary">
            Replay · {item.provenance.replay.archive ?? item.provenance.replay.reason ?? "нет записи"}
          </p>
        ) : null}
        {Object.keys(item.features).length ? (
          <dl className="mt-2 grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)] gap-x-2 gap-y-1 text-xs">
            {Object.entries(item.features).map(([name, value]) => (
              <div key={name} className="contents">
                <dt className="break-all font-mono text-text-secondary">{name}</dt>
                <dd className="break-all font-mono">{value === null ? "—" : String(value)}</dd>
              </div>
            ))}
          </dl>
        ) : null}
      </details>
      {item.reason_codes.length ? <p className="break-words font-mono text-xs">{item.reason_codes.join(", ")}</p> : null}
    </li>
  );
}

function StrategyDetails({ symbol, definition }: { symbol: StrategySymbol; definition: StrategyDefinition }) {
  const id = definition.strategy_id;
  const [rejected, setRejected] = useState(false);
  const [cursors, setCursors] = useState<(number | null)[]>([null]);
  const before = cursors[cursors.length - 1];
  const history = usePrivateResource(
    ["strategy-private", "history", symbol, id, rejected, before],
    (signal) => strategiesApi.history(symbol, id, rejected, before, signal),
    { refetchInterval: () => before === null ? 15_000 : false },
  );
  const metrics = usePrivateResource(
    ["strategy-private", "metrics", symbol, id],
    (signal) => strategiesApi.metrics(symbol, id, signal),
    { refetchInterval: () => 60_000 },
  );
  const aggregate = metrics.data?.rows[0];
  const next = history.data?.next_before_id;

  return (
    <div className="mt-4 space-y-3 border-t border-border pt-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3 className="font-semibold">{displaySymbol(symbol)} · {strategyLabels[id]}</h3>
        <label className="flex items-center gap-2 text-sm">
          <input type="checkbox" checked={rejected} onChange={(event) => {
            setRejected(event.target.checked);
            setCursors([null]);
          }} />
          Только отказы
        </label>
      </div>
      {Object.keys(definition.parameters).length ? (
        <details className="text-sm">
          <summary className="cursor-pointer">Параметры · v{definition.version}</summary>
          <pre className="mt-2 max-h-48 overflow-auto whitespace-pre-wrap break-all rounded border border-border p-2 text-xs">
            {JSON.stringify(definition.parameters, null, 2)}
          </pre>
        </details>
      ) : null}
      <ResourceState {...history} />
      {history.data ? (
        <>
          {history.data.items.length ? (
            <ol aria-label="Журнал оценок" className="divide-y divide-border rounded border border-border">
              {history.data.items.map((item) => <EvaluationRow key={item.id} item={item} />)}
            </ol>
          ) : <p className="text-sm text-text-secondary">В журнале пока нет оценок по этому фильтру.</p>}
          {cursors.length > 1 || next ? (
            <div className="flex gap-2">
              <button type="button" className="rounded border border-border px-3 py-1 text-sm disabled:opacity-50" disabled={cursors.length === 1}
                onClick={() => setCursors((pages) => pages.slice(0, -1))}>Новее</button>
              <button type="button" className="rounded border border-border px-3 py-1 text-sm disabled:opacity-50" disabled={!next}
                onClick={() => { if (next) setCursors((pages) => [...pages, next]); }}>Старше</button>
            </div>
          ) : null}
        </>
      ) : null}
      <ResourceState {...metrics} />
      {aggregate ? (
        <details className="text-sm">
          <summary className="cursor-pointer">Диагностика за 24 часа</summary>
          <p className="my-2">
            Оценок {aggregate.evaluation_count} · кандидатов {aggregate.candidate_count} · готовых {aggregate.ready_count} · сигналов {aggregate.signal_count} · сделок {aggregate.trades_count}
          </p>
          {aggregate.p95_feature_latency !== null || aggregate.p95_signal_latency !== null || aggregate.p95_delivery_latency != null ? (
            <p className="mb-2 text-xs text-text-secondary">
              Задержка p95 · признаки {aggregate.p95_feature_latency?.toFixed(1) ?? "—"} мс · сигнал {aggregate.p95_signal_latency?.toFixed(1) ?? "—"} мс
              {aggregate.p95_delivery_latency != null && <> · от записи до чтения {aggregate.p95_delivery_latency.toFixed(1)} мс</>}
            </p>
          ) : null}
          {metrics.data?.sample_truncated ? (
            <p className="mb-2 text-xs text-warning">
              Счётчики и причины охватывают весь период. Для статистики задержек учтено {aggregate.sample_evaluation_count} оценок по этой паре и стратегии с <time dateTime={metrics.data.sample_since}>{utcDateTime(metrics.data.sample_since)}</time>.
            </p>
          ) : null}
          <dl className="space-y-1 text-xs">
            {Object.entries(stageLabels).map(([key, label]) => {
              const stage = aggregate.stages[key];
              return (
                <div key={key} className="flex flex-wrap items-baseline gap-x-2">
                  <dt>{label}</dt>
                  <dd className="text-text-secondary">{stage?.observed ? `${stage.passed}/${stage.observed}` : "нет данных"}{stage?.main_reason ? ` · ${stage.main_reason}` : ""}</dd>
                </div>
              );
            })}
          </dl>
          {Object.keys(aggregate.blocked_by_reason).length ? (
            <p className="mt-2 break-words text-xs">Причины блокировки · {Object.entries(aggregate.blocked_by_reason).map(([reason, count]) => `${reason} (${count})`).join(", ")}</p>
          ) : null}
        </details>
      ) : null}
    </div>
  );
}

export function StrategyMatrix() {
  const resource = usePrivateResource(["strategy-private", "matrix"], strategiesApi.matrix);
  const queryClient = useQueryClient();
  const [selection, select] = useState<{ symbol: StrategySymbol; strategy: StrategyId } | null>(null);
  const definitions = resource.data?.strategies;
  const cells = new Map(resource.data?.cells.map((cell) => [`${cell.symbol}:${cell.strategy_id}`, cell]));
  const selected = definitions?.find((item) => item.strategy_id === selection?.strategy);
  const watching = definitions?.some((item) => item.mode === "legacy" ? item.shadow_enabled : item.enabled) ?? false;

  useEffect(() => {
    if (!watching) return;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const updated = new Map<string, [StrategySymbol, StrategyId]>();
    const socket = connectStrategyUpdates((symbol, id) => {
      updated.set(`${symbol}:${id}`, [symbol, id]);
      if (timer !== null) return;
      timer = setTimeout(() => {
        timer = null;
        void queryClient.invalidateQueries({ queryKey: ["strategy-private", "matrix"] });
        for (const [market, strategy] of updated.values()) {
          void queryClient.invalidateQueries({
            queryKey: ["strategy-private", "history", market, strategy, false, null],
          });
          void queryClient.invalidateQueries({
            queryKey: ["strategy-private", "history", market, strategy, true, null],
          });
        }
        updated.clear();
      }, 5000);
    });
    return () => {
      socket.onmessage = null;
      socket.close();
      if (timer !== null) clearTimeout(timer);
    };
  }, [queryClient, watching]);

  function cellContent(cell: StrategyCell | undefined) {
    return (
      <>
        <Badge variant={cell?.status ? statusColor[cell.status] : "neutral"}>{cell?.status ?? "Нет данных"}</Badge>
        {cell?.shadow || cell?.shadow_all_pairs ? (
          <span className="mt-1 block text-xs text-text-secondary">{cell.shadow_all_pairs ? "Все пары" : "Наблюдение"}</span>
        ) : null}
        {cell?.reason_codes[0] ? (
          <span className="mt-1 block max-w-36 break-all font-mono text-xs text-text-secondary">{cell.reason_codes[0]}</span>
        ) : null}
      </>
    );
  }

  return (
    <Panel title="Матрица стратегий" className="min-w-0">
      {resource.error && !resource.data && !resource.notAuthorized ? (
        <p role="status" className="text-sm text-warning">Не удалось загрузить матрицу стратегий.</p>
      ) : <ResourceState {...resource} />}
      {resource.data ? (
        <>
          <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
            <p className="text-xs text-text-secondary">Экспериментальные стратегии работают в режиме наблюдения.</p>
            <button type="button" className="rounded border border-border px-3 py-1 text-sm" disabled={resource.refreshing} onClick={() => void resource.refresh()}>
              Обновить матрицу
            </button>
          </div>
          <div role="region" aria-label="Статусы стратегий по торговым парам" tabIndex={0} className="max-w-full overflow-x-auto rounded border border-border">
            <table className="w-full min-w-max border-collapse text-left text-sm">
              <thead className="bg-bg-elevated text-xs">
                <tr>
                  <th scope="col" className="sticky left-0 bg-bg-elevated px-3 py-2">Пара</th>
                  {definitions?.map((item) => <th scope="col" key={item.strategy_id} className="px-3 py-2" title={item.strategy_id}>{strategyLabels[item.strategy_id]}</th>)}
                </tr>
              </thead>
              <tbody className="divide-y divide-border">
                {resource.data.symbols.map((symbol) => (
                  <tr key={symbol}>
                    <th scope="row" className="sticky left-0 bg-bg-panel px-3 py-2 align-top font-medium">{displaySymbol(symbol)}</th>
                    {definitions?.map((item) => {
                      const cell = cells.get(`${symbol}:${item.strategy_id}`);
                      const active = selection?.symbol === symbol && selection.strategy === item.strategy_id;
                      return (
                        <td key={item.strategy_id} className="px-2 py-1 align-top">
                          <button
                            type="button"
                            aria-label={`${displaySymbol(symbol)} · ${strategyLabels[item.strategy_id]} · ${cell?.status ?? "Нет данных"}`}
                            aria-pressed={active}
                            className="rounded border border-transparent px-1 py-1 text-left hover:border-border aria-pressed:border-info"
                            onClick={() => select(active ? null : { symbol, strategy: item.strategy_id })}
                          >
                            {cellContent(cell)}
                          </button>
                        </td>
                      );
                    })}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <ResourceFreshness data={resource.data} stale={resource.stale} />
          {selection && selected ? <StrategyDetails key={`${selection.symbol}:${selected.strategy_id}`} symbol={selection.symbol} definition={selected} /> : null}
        </>
      ) : null}
    </Panel>
  );
}
