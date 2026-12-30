import { useEffect, useRef, useState, type FormEvent } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ArrowRight, RefreshCw, Sparkles } from "lucide-react";
import { llmApi, type LlmConfig } from "@/shared/api/llm";
import { contextApi, type ContextSnapshot } from "@/shared/api/context";
import { usePrivateResource } from "@/shared/api/use-private-resource";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { utcDateTime } from "@/shared/lib/utc";
import { cn } from "@/shared/lib/cn";
import { Panel } from "@/shared/ui/Panel";
import {
  DecisionResult, ExactData, PipelineTimeline, SafeLlmError, StageResponses,
} from "@/features/llm/LlmViews";

import { actionTitles, amount, promptTitles, runStatus, safeLlmMessage } from "@/features/llm/llm-format";

const controlClass = "min-h-10 rounded border border-border bg-bg-base px-3 py-2 text-sm";
function LlmResourceState(resource: {
  loading: boolean; notAuthorized: boolean; data: unknown; error: Error | null;
}) {
  if (resource.loading) return <p role="status" className="py-3 text-sm text-text-secondary">Загрузка данных…</p>;
  if (resource.notAuthorized) return <p className="py-3 text-sm text-warning">Для просмотра и запуска анализа войдите как администратор.</p>;
  return <SafeLlmError error={resource.error} />;
}
function Configuration({ config }: { config: LlmConfig }) {
  const limits = config.limits;
  return <details className="mt-4 border-t border-border pt-3">
    <summary className="cursor-pointer text-sm text-info">Модели и лимиты анализа</summary>
    <div className="mt-4 grid gap-5 lg:grid-cols-2">
      <div>
        <h3 className="text-sm font-semibold">Модель для каждого этапа</h3>
        <dl className="mt-3 space-y-3 text-sm">{config.prompts.map((prompt) => <div key={prompt.prompt_key} className="min-w-0">
          <dt className="text-xs text-text-secondary">{promptTitles[prompt.prompt_key]}</dt>
          <dd className="mt-1 break-all">{prompt.model_id} <span className="text-xs text-text-secondary">· {prompt.prompt_version}</span></dd>
        </div>)}</dl>
      </div>
      <div>
        <h3 className="text-sm font-semibold">Ограничения сервера</h3>
        <dl className="mt-3 grid gap-3 text-sm sm:grid-cols-2">
          {[
            ["Время одного запроса", `${limits.timeout_seconds} с`],
            ["Время всего запуска", `${limits.run_timeout_seconds} с`],
            ["Максимум выходных токенов", limits.max_output_tokens.toLocaleString("ru-RU")],
            ["Одновременные запуски", String(limits.max_concurrency)],
            ["Бюджет на запуск", `${amount(limits.run_budget)} ${limits.budget_currency}`],
            ["Бюджет на день", `${amount(limits.daily_budget)} ${limits.budget_currency}`],
            ["Запросов в день", limits.max_daily_requests.toLocaleString("ru-RU")],
          ].map(([label, value]) => <div key={label}><dt className="text-xs text-text-secondary">{label}</dt><dd className="mt-1 nums">{value}</dd></div>)}
        </dl>
        <p className="mt-4 text-xs text-text-secondary">Настройки моделей и лимитов задаются на сервере.</p>
      </div>
    </div>
  </details>;
}
function SelectedRun({ id }: { id: string }) {
  const resource = usePrivateResource(
    ["llm", "run", id], (signal) => llmApi.run(id, signal),
    { refetchInterval: (value) => value && ["queued", "running"].includes(value.run.status) ? 1500 : false },
  );
  const run = resource.data?.run;
  if (!run) return <Panel title="Выбранный запуск"><LlmResourceState {...resource} /></Panel>;
  const stagesDone = run.stages.filter((stage) => ["completed", "cached"].includes(stage.status));
  const tokensKnown = run.stages.filter((stage) => stage.tokens_input !== null && stage.tokens_output !== null);
  const tokens = tokensKnown.reduce((total, stage) => total + stage.tokens_input! + stage.tokens_output!, 0);
  return <div className="space-y-4" aria-label="Выбранный LLM-запуск">
    <Panel title="Выбранный запуск">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="min-w-0">
          <p className="text-lg font-semibold">{run.symbol.replace("USDT", "/USDT")} <span className="text-sm font-normal text-text-secondary">· {run.environment.toUpperCase()}</span></p>
          <p className="mt-1 break-all text-xs text-text-secondary">Запуск {run.run_id} · снимок #{run.snapshot_id}</p>
        </div>
        <button type="button" className={controlClass} disabled={resource.notAuthorized || resource.refreshing} onClick={() => void resource.refresh()}>Обновить запуск</button>
      </div>
      <LlmResourceState {...resource} />
      {resource.error || (resource.stale && ["queued", "running"].includes(run.status)) ? <p role="status" className="mt-3 text-sm text-warning">Показан последний сохранённый ответ. Обновите состояние запуска.</p> : null}
      <dl className="mt-4 grid gap-3 text-xs sm:grid-cols-2 xl:grid-cols-4">
        <div><dt className="text-text-secondary">Запрошен</dt><dd className="mt-1">{utcDateTime(run.requested_at)}</dd></div>
        <div><dt className="text-text-secondary">Граница входных данных</dt><dd className="mt-1">{utcDateTime(run.as_of)}</dd></div>
        <div><dt className="text-text-secondary">Контекст действителен до</dt><dd className={cn("mt-1", Date.parse(run.valid_until) <= resource.referenceTime && "text-warning")}>{utcDateTime(run.valid_until)}{Date.parse(run.valid_until) <= resource.referenceTime ? " · истёк" : ""}</dd></div>
        <div><dt className="text-text-secondary">Учтённые токены</dt><dd className="mt-1 nums">{tokensKnown.length ? tokens.toLocaleString("ru-RU") : "Нет данных"}{tokensKnown.length > 0 && tokensKnown.length < stagesDone.length ? " · учёт неполный" : ""}</dd></div>
      </dl>
      <p className="mt-3 text-xs text-text-secondary">Источник рынка: {run.input_payload.market_source === "preview_synthetic" ? "Синтетический предпросмотр" : run.input_payload.market_source === "bybit_public" ? "Публичные данные Bybit" : "Недоступен"}. История содержит входы, известные на момент запуска.</p>
      {run.error_code ? <p role="alert" className="mt-3 text-sm text-warning">{safeLlmMessage(run.error_code)}</p> : null}
      {run.input_payload.limitations.length ? <ul aria-label="Ограничения входных данных" className="mt-3 list-inside list-disc text-xs text-warning">{run.input_payload.limitations.map((item, index) => <li key={index}>{item}</li>)}</ul> : null}
      <ExactData title="Точные входы запуска и итог проверки" value={{ input: run.input_payload, input_hash: run.input_hash, configuration_hash: run.configuration_hash, decision: run.decision, validation: run.validation, execution_allowed: run.execution_allowed }} />
    </Panel>
    <PipelineTimeline run={run} />
    <DecisionResult run={run} referenceTime={resource.referenceTime} />
    <StageResponses run={run} />
  </div>;
}

export default function LlmPage() {
  const [params, setParams] = useSearchParams();
  const symbol = params.get("symbol") === "ETHUSDT" ? "ETHUSDT" : "BTCUSDT";
  const [snapshotChoice, setSnapshotChoice] = useState("");
  const [offset, setOffset] = useState(0);
  const [notice, setNotice] = useState("");
  const pendingController = useRef<AbortController | null>(null);
  const status = useAuthStore((state) => state.status);
  const environment = useUiStore((state) => state.tradingMode);
  const config = usePrivateResource(["llm", "config"], llmApi.config);
  const current = usePrivateResource(["context", "snapshot", symbol], (signal) => contextApi.snapshot(symbol, signal));
  const snapshots = usePrivateResource(["context", "snapshots", 0], (signal) => contextApi.snapshots(0, signal));
  const history = usePrivateResource(["llm", "history", offset], (signal) => llmApi.runs(offset, signal));
  const client = useQueryClient();
  useEffect(() => {
    const cancel = () => pendingController.current?.abort();
    const unsubscribeAuth = useAuthStore.subscribe((next, previous) => {
      if (next.status !== "authorized" || next.session !== previous.session) cancel();
    });
    const unsubscribeMode = useUiStore.subscribe((next, previous) => {
      if (next.tradingMode !== previous.tradingMode) cancel();
    });
    return () => { cancel(); unsubscribeAuth(); unsubscribeMode(); };
  }, []);
  const referenceTime = Math.max(current.referenceTime, snapshots.referenceTime);
  const contextReadable = !current.loading && !snapshots.loading &&
    !current.notAuthorized && !snapshots.notAuthorized &&
    !current.error && !snapshots.error;
  const candidates = new Map<number, { snapshot: ContextSnapshot; available: boolean }>();
  for (const snapshot of snapshots.data?.items ?? []) {
    if (snapshot.id !== null) candidates.set(snapshot.id, { snapshot, available: contextReadable });
  }
  if (current.data?.snapshot?.id != null) candidates.set(current.data.snapshot.id, {
    snapshot: current.data.snapshot, available: contextReadable && current.data.status !== "unavailable",
  });
  const freshSnapshots = [...candidates.values()].filter(({ snapshot, available }) =>
    available && ["ok", "degraded"].includes(snapshot.payload.health.overall) &&
    snapshot.symbols.includes(symbol) && Date.parse(snapshot.valid_until) > referenceTime && Date.parse(snapshot.as_of) <= referenceTime,
  ).map(({ snapshot }) => snapshot).sort((a, b) => Date.parse(b.as_of) - Date.parse(a.as_of));
  const snapshot = snapshotChoice ? freshSnapshots.find((item) => String(item.id) === snapshotChoice) : freshSnapshots[0];
  const canStart = status === "authorized" && config.data?.enabled && config.data.configured && !config.stale && !!snapshot?.id;
  const start = useMutation({
    mutationFn: async (input: { snapshotId: number; symbol: "BTCUSDT" | "ETHUSDT"; sessionKey: string; environment: string | null }) => {
      if (!canStart || !snapshot || useAuthStore.getState().status !== "authorized")
        throw new Error("LLM input unavailable");
      pendingController.current?.abort();
      const controller = new AbortController();
      pendingController.current = controller;
      return llmApi.create(input.snapshotId, input.symbol, controller.signal);
    },
    onSuccess: (result, input) => {
      if (pendingController.current?.signal.aborted || useAuthStore.getState().status !== "authorized" || useAuthStore.getState().session?.expires_at !== input.sessionKey || useUiStore.getState().tradingMode !== input.environment || (input.environment !== null && result.environment !== input.environment)) return;
      client.setQueryData(["llm", "run", result.run.run_id, input.environment], result);
      setParams({ run: result.run.run_id, symbol: input.symbol });
      setNotice(result.is_replay ? "Открыт существующий запуск с теми же входами. Повторный запрос к модели не создан." : "Анализ запущен. Этапы обновляются автоматически.");
      void client.invalidateQueries({ queryKey: ["llm", "history"] });
    },
    retry: false,
  });
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const sessionKey = useAuthStore.getState().session?.expires_at;
    if (!canStart || !snapshot?.id || !sessionKey || start.isPending) return;
    setNotice("");
    start.mutate({ snapshotId: snapshot.id, symbol, sessionKey, environment });
  }
  const visibleRuns = history.data?.items.filter((run) => run.symbol === symbol) ?? [];
  const selected = params.get("run") ?? visibleRuns[0]?.run_id;
  return <div className="space-y-4">
    <div className="flex flex-wrap items-start justify-between gap-3">
      <div>
        <h1 className="flex items-center gap-2 text-xl font-semibold"><Sparkles aria-hidden className="size-5 shrink-0 text-info" />LLM-анализ</h1>
        <p className="mt-2 max-w-3xl text-sm text-text-secondary">От фактов и рыночного контекста к предложению модели и обязательной риск-проверке. Все шесть этапов сохраняются в истории.</p>
      </div>
      <Link to="/decisions" className="inline-flex items-center gap-2 rounded border border-border px-3 py-2 text-sm text-info">MOCK-анализ и решения <ArrowRight aria-hidden className="size-4 shrink-0" /></Link>
    </div>
    <Panel title="Новый анализ">
      <LlmResourceState {...config} />
      {config.data ? <p className="text-sm"><span className={cn("font-semibold", config.data.enabled && config.data.configured ? "text-info" : "text-warning")}>{config.data.enabled ? config.data.configured ? "Готов к запуску" : "Подключение не настроено" : "LLM отключён"}</span><span className="text-text-secondary"> · Провайдер: {config.data.provider}</span></p> : null}
      <form onSubmit={submit} className="mt-4 flex flex-wrap items-end gap-3">
        <label className="flex min-w-0 flex-col gap-2 text-xs text-text-secondary">Инструмент
          <select className={controlClass} value={symbol} disabled={start.isPending} onChange={(event) => { setParams({ symbol: event.target.value }); setSnapshotChoice(""); setNotice(""); setOffset(0); start.reset(); }}>
            <option value="BTCUSDT">BTC/USDT</option><option value="ETHUSDT">ETH/USDT</option>
          </select>
        </label>
        <label className="flex min-w-0 flex-1 basis-64 flex-col gap-2 text-xs text-text-secondary">Свежий снимок контекста
          <select className={controlClass} value={snapshot?.id ?? ""} disabled={start.isPending || !freshSnapshots.length} onChange={(event) => { setSnapshotChoice(event.target.value); start.reset(); }} aria-describedby="llm-snapshot-help">
            <option value="">Выберите свежий снимок</option>
            {freshSnapshots.map((item) => <option key={item.id} value={item.id!}>#{item.id} · {utcDateTime(item.as_of)}</option>)}
          </select>
        </label>
        <button type="button" className={cn(controlClass, "inline-flex items-center gap-2")} disabled={current.notAuthorized || current.refreshing || snapshots.refreshing} onClick={() => { void current.refresh(); void snapshots.refresh(); void config.refresh(); }}><RefreshCw aria-hidden className="size-4 shrink-0" />Обновить контекст</button>
        <button type="submit" disabled={!canStart || start.isPending} className="min-h-10 rounded border border-info bg-info/10 px-4 py-2 text-sm font-semibold text-info">{start.isPending ? "Запуск…" : "Запустить LLM-анализ"}</button>
      </form>
      <p id="llm-snapshot-help" className="mt-3 text-xs text-text-secondary">{snapshot ? `Снимок #${snapshot.id} · до ${utcDateTime(snapshot.valid_until)} · событий: ${snapshot.payload.recent_events.length + snapshot.payload.upcoming_events.length}.` : "Для запуска нужен сохранённый актуальный снимок выбранного инструмента."} Анализ использует платные запросы в пределах серверных лимитов.</p>
      {!snapshot && status === "authorized" ? <><LlmResourceState {...current} /><SafeLlmError error={snapshots.error} /></> : null}
      {snapshot?.payload.health.overall === "degraded" ? <div role="note" aria-label="Ограничения источников" className="mt-3 rounded border border-warning/50 bg-warning/5 p-3 text-sm">
        <p className="font-semibold text-warning">Часть источников недоступна или обновляется с задержкой.</p>
        <p className="mt-1 text-text-secondary">Снимок остаётся актуальным. Анализ доступен и учтёт ограничения новостного контекста.</p>
        {snapshot.payload.health.sources.some((source) => source.status !== "healthy") ? <p className="mt-2 text-xs text-text-secondary">Неполные источники: {snapshot.payload.health.sources.filter((source) => source.status !== "healthy").map((source) => source.name).join(", ")}.</p> : null}
      </div> : null}
      {snapshot ? <p className="mt-3 text-sm text-text-secondary">{snapshot.payload.narrative}</p> : null}
      {status === "authorized" ? <SafeLlmError error={start.error} /> : null}
      {notice && status === "authorized" ? <p role="status" className="mt-3 text-sm text-info">{notice}</p> : null}
      {config.data ? <Configuration config={config.data} /> : null}
    </Panel>
    <Panel title="История LLM-запусков">
      <LlmResourceState {...history} />
      {history.data ? <>
        <p className="mb-3 text-xs text-text-secondary">{symbol.replace("USDT", "/USDT")} · {history.data.environment.toUpperCase()} · показана страница из {history.data.items.length} запусков</p>
        <ul className="grid gap-2 md:grid-cols-2 xl:grid-cols-3">{visibleRuns.map((run) => <li key={run.run_id} className="min-w-0">
          <button type="button" aria-label={`Открыть LLM-запуск ${run.run_id}`} aria-pressed={selected === run.run_id} onClick={() => setParams({ run: run.run_id, symbol })} className={cn("h-full w-full rounded border p-3 text-left text-sm", selected === run.run_id ? "border-info bg-info/5" : "border-border hover:bg-bg-elevated")}>
            <span className="flex flex-wrap justify-between gap-2 font-semibold"><span>{runStatus[run.status]}</span><span>{run.validation ? actionTitles[run.validation.accepted_action].split(" · ")[0] : "Решения ещё нет"}</span></span>
            <span className="mt-2 block text-xs text-text-secondary">{utcDateTime(run.requested_at)} · снимок #{run.snapshot_id}</span>
            <span className="mt-1 block break-all text-xs text-text-secondary">{run.run_id}</span>
          </button>
        </li>)}</ul>
        {!visibleRuns.length ? <p className="py-3 text-sm text-text-secondary">Запусков по этому инструменту на странице нет.</p> : null}
        <div className="mt-4 flex flex-wrap items-center gap-3 text-sm">
          <button type="button" className={controlClass} disabled={offset === 0} onClick={() => setOffset(Math.max(0, offset - 20))}>Предыдущие</button>
          <button type="button" className={controlClass} disabled={history.data.items.length < 20} onClick={() => setOffset(offset + 20)}>Следующие</button>
          <button type="button" className={controlClass} disabled={history.refreshing} onClick={() => void history.refresh()}>Обновить историю</button>
        </div>
      </> : null}
    </Panel>
    {selected && status === "authorized" && !history.notAuthorized ? <SelectedRun key={selected} id={selected} /> : null}
  </div>;
}
