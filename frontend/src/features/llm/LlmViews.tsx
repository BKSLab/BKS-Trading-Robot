import { Check, Circle, Clock3, LoaderCircle, ShieldCheck } from "lucide-react";
import {
  llmOutputs, llmPromptKeys, type LlmDecision, type LlmRun, type LlmStage,
} from "@/shared/api/llm";
import { ApiError } from "@/shared/api/client";
import { cn } from "@/shared/lib/cn";
import { utcDateTime } from "@/shared/lib/utc";
import { Panel } from "@/shared/ui/Panel";
import { actionTitles, amount, modelDecision, promptDescriptions, promptTitles, reasons, runStatus, safeLlmMessage, stageCost, stageStatus } from "@/features/llm/llm-format";

export function SafeLlmError({ error }: { error: unknown }) {
  if (!error) return null;
  let message = "Не удалось получить данные LLM. Обновите страницу анализа.";
  if (error instanceof ApiError) {
    message = error.status === 401 || error.status === 403
      ? "Требуется вход администратора или разрешение на доступ."
      : reasons[error.code ?? ""] ?? (error.status === 429
        ? "Достигнут лимит запросов. Повторите позже."
        : message);
  }
  return <p role="alert" className="mt-3 text-sm text-warning">{message}</p>;
}
function Evidence({ ids }: { ids: number[] }) {
  return <p className="mt-2 text-xs text-text-secondary">Источники снимка: {ids.length ? ids.map((id) => `#${id}`).join(", ") : "не указаны"}</p>;
}
function Limitations({ items }: { items: string[] }) {
  return items.length ? <ul aria-label="Ограничения ответа" className="mt-3 list-inside list-disc space-y-1 text-xs text-warning">
    {items.map((item, index) => <li key={index}>{item}</li>)}
  </ul> : null;
}
export function ExactData({ title, value }: { title: string; value: unknown }) {
  return <details className="mt-4 min-w-0 border-t border-border pt-3">
    <summary className="cursor-pointer text-sm text-info">{title}</summary>
    <pre className="mt-3 max-h-96 max-w-full overflow-auto whitespace-pre-wrap break-all rounded bg-bg-base p-3 text-xs">{JSON.stringify(value, null, 2)}</pre>
  </details>;
}
function ResponseMeta({ value }: { value: { as_of: string; valid_until: string; evidence_ids: number[]; limitations: string[] } }) {
  return <>
    <Evidence ids={value.evidence_ids} />
    <p className="mt-2 text-xs text-text-secondary">Данные на {utcDateTime(value.as_of)} · ответ до {utcDateTime(value.valid_until)}</p>
    <Limitations items={value.limitations} />
  </>;
}
function StageOutput({ stage }: { stage: LlmStage }) {
  if (!stage.output_payload) return <p className="mt-3 text-sm text-text-secondary">{
    stage.status === "running" ? "Ожидаем проверенный ответ модели…" : stage.status === "failed" ? "Проверенный ответ не получен." : stage.status === "skipped" ? "Этап не выполнялся после остановки цепочки." : "Ответ появится после выполнения этапа."
  }</p>;
  if (stage.prompt_key === "news_extract") {
    const parsed = llmOutputs.news_extract.safeParse(stage.output_payload);
    if (!parsed.success) return null;
    const value = parsed.data;
    const sentiments = { positive: "Позитивный фон", negative: "Негативный фон", mixed: "Смешанный фон", neutral: "Нейтральный фон" };
    return <div className="mt-3">
      <p className="mb-3 text-sm font-semibold">Выделено фактов: {value.items.length}</p>
      <ul className="space-y-4">
        {value.items.map((item, index) => <li key={index} className="border-l-2 border-border pl-3">
          <p className="text-sm font-semibold">{item.title}</p>
          <p className="mt-1 whitespace-pre-wrap text-sm text-text-secondary">{item.summary}</p>
          <p className="mt-2 text-xs">{item.assets.join(" · ") || "Без привязки к активу"} · {sentiments[item.sentiment]}</p>
          <Evidence ids={item.evidence_ids} />
        </li>)}
      </ul>
      {!value.items.length ? <p className="text-sm text-text-secondary">Модель не выделила подтверждённых фактов.</p> : null}
      <ResponseMeta value={value} />
    </div>;
  }
  if (stage.prompt_key === "news_match") {
    const parsed = llmOutputs.news_match.safeParse(stage.output_payload);
    if (!parsed.success) return null;
    return <div className="mt-3">
      <ul className="space-y-3">{parsed.data.matches.map((item, index) => <li key={index} className="border-l-2 border-border pl-3">
        <p className="text-sm font-semibold">{item.symbol.replace("USDT", "/USDT")} · соответствие {Math.round(item.relevance * 100)}%</p>
        <p className="mt-1 whitespace-pre-wrap text-sm text-text-secondary">{item.reason}</p>
        <Evidence ids={item.evidence_ids} />
      </li>)}</ul>
      {!parsed.data.matches.length ? <p className="text-sm text-text-secondary">Связанных с инструментом фактов не найдено.</p> : null}
      <ResponseMeta value={parsed.data} />
    </div>;
  }
  if (stage.prompt_key === "decision") {
    const parsed = llmOutputs.decision.safeParse(stage.output_payload);
    if (!parsed.success) return null;
    return <div className="mt-3">
      <p className="text-base font-semibold">{actionTitles[parsed.data.action]}</p>
      <p className="mt-2 whitespace-pre-wrap text-sm">{parsed.data.reason}</p>
      <p className="mt-2 text-xs text-text-secondary">Уверенность модели: {Math.round(parsed.data.confidence * 100)}% · до {utcDateTime(parsed.data.valid_until)}</p>
      <Evidence ids={parsed.data.evidence_ids} />
    </div>;
  }
  if (stage.prompt_key === "situation") {
    const parsed = llmOutputs.situation.safeParse(stage.output_payload);
    if (!parsed.success) return null;
    const bias = { bullish: "Ожидание роста", bearish: "Ожидание снижения", neutral: "Нейтральная ситуация", uncertain: "Недостаточно определённости" };
    return <div className="mt-3">
      <p className="text-sm font-semibold">{bias[parsed.data.market_bias]} · уверенность {Math.round(parsed.data.confidence * 100)}%</p>
      <p className="mt-2 whitespace-pre-wrap text-sm text-text-secondary">{parsed.data.summary}</p>
      {parsed.data.risks.length ? <div className="mt-3"><p className="text-sm font-semibold">Риски по оценке модели</p><ul className="mt-1 list-inside list-disc text-sm text-warning">{parsed.data.risks.map((risk, index) => <li key={index}>{risk}</li>)}</ul></div> : null}
      <ResponseMeta value={parsed.data} />
    </div>;
  }
  const parsed = llmOutputs[stage.prompt_key].safeParse(stage.output_payload);
  if (!parsed.success) return null;
  return <div className="mt-3"><p className="whitespace-pre-wrap text-sm">{parsed.data.summary}</p><ResponseMeta value={parsed.data} /></div>;
}
function StatusIcon({ status }: { status: LlmStage["status"] }) {
  if (status === "running") return <LoaderCircle aria-hidden className="size-4 shrink-0 animate-spin text-info" />;
  if (status === "completed" || status === "cached") return <Check aria-hidden className="size-4 shrink-0 text-info" />;
  if (status === "failed") return <span aria-hidden className="font-semibold text-warning">!</span>;
  if (status === "pending") return <Clock3 aria-hidden className="size-4 shrink-0 text-text-secondary" />;
  return <Circle aria-hidden className="size-4 shrink-0 text-text-secondary" />;
}
export function PipelineTimeline({ run }: { run: LlmRun }) {
  const completed = run.stages.filter((stage) => ["completed", "cached"].includes(stage.status)).length;
  return <Panel title="Цепочка анализа">
    <p role="status" className="mb-4 text-sm text-text-secondary">{runStatus[run.status]} · пройдено {completed} из 6 этапов</p>
    <ol className="grid gap-2 sm:grid-cols-2 xl:grid-cols-6">
      {llmPromptKeys.map((key, index) => {
        const status = run.stages.find((item) => item.prompt_key === key)?.status ?? "pending";
        return <li key={key} className={cn("min-w-0 rounded border p-3", status === "running" ? "border-info bg-info/5" : "border-border")}>
          <a href={`#llm-stage-${key}`} className="block text-sm">
            <span className="mb-2 flex items-center justify-between gap-2 text-text-secondary"><span>Этап {index + 1}</span><StatusIcon status={status} /></span>
            <span className="block font-semibold">{promptTitles[key]}</span>
            <span className="mt-2 block text-xs text-text-secondary">{stageStatus[status]}</span>
          </a>
        </li>;
      })}
    </ol>
  </Panel>;
}
export function StageResponses({ run }: { run: LlmRun }) {
  return <Panel title="Ответы по этапам">
    <div className="divide-y divide-border">{llmPromptKeys.map((key, index) => {
      const stage = run.stages.find((item) => item.prompt_key === key);
      return <section id={`llm-stage-${key}`} key={key} aria-labelledby={`llm-stage-title-${key}`} className="min-w-0 scroll-mt-4 py-5 first:pt-0 last:pb-0">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h3 id={`llm-stage-title-${key}`} className="flex items-center gap-2 text-base font-semibold"><span className="text-text-secondary">{index + 1}.</span> {promptTitles[key]}</h3>
          <span className="inline-flex items-center gap-2 text-xs"><StatusIcon status={stage?.status ?? "pending"} />{stageStatus[stage?.status ?? "pending"]}</span>
        </div>
        <p className="mt-1 text-xs text-text-secondary">{promptDescriptions[key]}</p>
        {stage ? <>
          <dl className="mt-3 grid gap-x-5 gap-y-2 text-xs sm:grid-cols-2 xl:grid-cols-5">
            <div className="min-w-0"><dt className="text-text-secondary">Модель / версия промпта</dt><dd className="mt-1 break-all">{stage.model_id} · {stage.prompt_version}</dd></div>
            <div><dt className="text-text-secondary">Время / попытки</dt><dd className="mt-1 nums">{stage.latency_ms === null ? "Нет данных" : `${stage.latency_ms.toLocaleString("ru-RU")} мс`} · {stage.attempts}</dd></div>
            <div><dt className="text-text-secondary">Токены · вход / выход</dt><dd className="mt-1 nums">{stage.tokens_input ?? "Нет данных"} / {stage.tokens_output ?? "Нет данных"}</dd></div>
            <div><dt className="text-text-secondary">Стоимость</dt><dd className="mt-1 nums">{stageCost(stage)}</dd></div>
            <div><dt className="text-text-secondary">Резерв бюджета</dt><dd className="mt-1 nums">{stage.reserved_amount != null && stage.reserved_currency ? `${amount(stage.reserved_amount)} ${stage.reserved_currency}` : "Нет данных"}</dd></div>
          </dl>
          {stage.started_at ? <p className="mt-2 text-xs text-text-secondary">Начало {utcDateTime(stage.started_at)}{stage.finished_at ? ` · конец ${utcDateTime(stage.finished_at)}` : ""}</p> : null}
          {stage.error_code ? <p role="alert" className="mt-3 text-sm text-warning">{safeLlmMessage(stage.error_code)}</p> : null}
          <StageOutput stage={stage} />
          {(stage.input_payload || stage.output_payload) ? <ExactData title="Точный вход и проверенный ответ этапа" value={{ input: stage.input_payload, validated_output: stage.output_payload }} /> : null}
        </> : <p className="mt-3 text-sm text-text-secondary">Этап ожидает запуска.</p>}
      </section>;
    })}</div>
  </Panel>;
}
function Proposal({ decision, symbol }: { decision: LlmDecision; symbol: LlmRun["symbol"] }) {
  const proposal = decision.proposed_trade;
  if (!proposal) return <p className="mt-4 text-sm text-text-secondary">Параметры новой сделки не предложены.</p>;
  return <div className="mt-4 border-t border-border pt-3">
    <h4 className="text-sm font-semibold">Предлагаемые параметры сделки</h4>
    <dl className="mt-3 grid gap-3 text-sm sm:grid-cols-2">
      {[
        ["Сумма", `${amount(proposal.quote_notional)} USDT`],
        ["Количество", proposal.base_quantity === null ? "Не указано" : `${amount(proposal.base_quantity)} ${symbol.slice(0, 3)}`],
        ["Цена входа", `${amount(proposal.entry_price)} USDT`],
        ["Стоп-лосс", `${amount(proposal.stop_loss)} USDT`],
        ["Тейк-профит", `${amount(proposal.take_profit)} USDT`],
      ].map(([label, value]) => <div key={label}><dt className="text-xs text-text-secondary">{label}</dt><dd className="mt-1 nums">{value}</dd></div>)}
    </dl>
  </div>;
}
export function DecisionResult({ run, referenceTime }: { run: LlmRun; referenceTime: number }) {
  const decision = modelDecision(run);
  const validation = run.validation;
  return <Panel title="Результат анализа">
    <div className="grid gap-5 lg:grid-cols-2">
      <section aria-label="Предложение модели" className="min-w-0">
        <h3 className="text-xs font-semibold uppercase tracking-wide text-text-secondary">Предложение модели</h3>
        {decision ? <>
          <p className={cn("mt-3 text-xl font-semibold", decision.action === "buy" && "text-positive", decision.action === "sell" && "text-negative")}>{actionTitles[decision.action]}</p>
          <p className="mt-3 whitespace-pre-wrap text-sm">{decision.reason}</p>
          <div className="mt-4 flex flex-wrap items-baseline gap-2"><span className="nums text-2xl font-semibold">{Math.round(decision.confidence * 100)}%</span><span className="text-sm text-text-secondary">уверенность модели</span></div>
          <p className="mt-1 text-xs text-text-secondary">Самооценка модели; вероятность дохода не рассчитывается.</p>
          <p className={cn("mt-3 text-xs", Date.parse(decision.valid_until) <= referenceTime ? "text-warning" : "text-text-secondary")}>{Date.parse(decision.valid_until) <= referenceTime ? "Срок действия истёк" : "Действует до"} · {utcDateTime(decision.valid_until)}</p>
          <Evidence ids={decision.evidence_ids} />
          <Proposal decision={decision} symbol={run.symbol} />
        </> : <p className="mt-3 text-sm text-text-secondary">{run.status === "failed" ? "Модельное предложение не получено." : "Предложение появится на пятом этапе."}</p>}
      </section>
      <section aria-label="Итог обязательной риск-проверки" className="min-w-0 border-t border-border pt-4 lg:border-t-0 lg:border-l lg:pt-0 lg:pl-5">
        <h3 className="flex items-center gap-2 text-xs font-semibold uppercase tracking-wide text-text-secondary"><ShieldCheck aria-hidden className="size-4 shrink-0" />Итог обязательной риск-проверки</h3>
        {validation ? <>
          <p className="mt-3 text-xl font-semibold">{actionTitles[validation.accepted_action]}</p>
          <p className="mt-2 text-sm text-text-secondary">{!decision ? "Полный модельный анализ не завершён. Система выбрала отказ от сделки." : validation.reason_codes.length || validation.checks.some((check) => !check.passed) ? "Предложение модели ограничено обязательными проверками." : "Предложение прошло проверку на допустимое действие."}</p>
          <ul className="mt-4 space-y-2 text-sm">{validation.checks.map((check, index) => <li key={`${check.code}-${index}`} className={cn("flex items-start gap-2", !check.passed && "text-warning")}><span aria-hidden>{check.passed ? "✓" : "!"}</span><span><span className="font-semibold">{check.passed ? "Пройдено" : "Не пройдено"}</span> · {!check.passed ? reasons[check.code] ?? check.label : check.label}</span></li>)}</ul>
          {validation.reason_codes.length ? <ul aria-label="Причины результата риск-проверки" className="mt-4 list-inside list-disc space-y-1 text-sm text-warning">{validation.reason_codes.map((code) => <li key={code}>{reasons[code] ?? "Обязательная проверка ограничила допустимое действие."}</li>)}</ul> : null}
        </> : <p className="mt-3 text-sm text-text-secondary">{run.status === "failed" ? "Риск-проверка не завершена. Допуск к исполнению отсутствует." : "Проверка выполняется после получения предложения модели."}</p>}
        <div role="note" className="mt-4 rounded border border-warning/50 bg-warning/5 p-3 text-sm">
          <p className="font-semibold text-warning">Исполнение заблокировано</p>
          <p className="mt-1 text-text-secondary">Результат сохраняется для анализа. Биржевые ордера не создаются.</p>
        </div>
      </section>
    </div>
  </Panel>;
}
