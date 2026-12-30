import { strategyLabels } from "./strategy-labels";
import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import {
  autopilotApi, autopilotKey, autopilotPolicySchema, hourSelectionSchema,
  type AutopilotCommand, type AutopilotIteration, type AutopilotStatus,
} from "@/shared/api/autopilot";
import { ApiError } from "@/shared/api/client";
import { usePrivateResource } from "@/shared/api/use-private-resource";
import { useUiStore } from "@/shared/config/ui-store";
import { useAuthStore } from "@/shared/config/auth-store";
import { formatDecimal } from "@/shared/lib/decimal";
import { utcDateTime } from "@/shared/lib/utc";
import { Badge } from "@/shared/ui/Badge";
import { ConfirmActionDialog } from "@/shared/ui/ConfirmActionDialog";
import { Panel } from "@/shared/ui/Panel";
import { ResourceFreshness, ResourceState } from "@/shared/ui/ResourceState";

const commands: Record<AutopilotCommand, string> = {
  start: "Запустить DEMO-автопилот",
  pause: "Пауза автопилота",
  resume: "Продолжить автопилот",
  stop: "Остановить автопилот",
};
const statuses = {
  running: "Работает", paused: "Пауза", stopped: "Остановлен",
  completed: "Пилот завершён", failed: "Требует проверки",
};
const phases: Record<AutopilotIteration["status"], string> = {
  scheduled: "Анализ запланирован", analyzing: "Сбор контекста",
  awaiting_llm: "Ожидает ответ LLM", validating: "Проверка предложения",
  submitting: "Проверка отправки входа", monitoring: "Сопровождение позиции",
  completed: "Цикл завершён", skipped: "Без сделки", failed: "Требует проверки",
};
const actions = { buy: "BUY · Покупка", sell: "SELL · Продажа", hold: "HOLD · Ожидание", no_trade: "NO_TRADE · Без сделки" };
const reasonLabels: Record<string, string> = {
  entries_paused: "Новые входы на паузе",
  fresh_context_unavailable: "Свежий контекст недоступен",
  paused_before_admission: "Пауза до отправки входа",
  no_eligible_buy: "Подходящего сигнала на покупку нет",
  no_scalp_setup: "Нет подтверждённого импульса или отскока",
  shadow_signal_observed: "Сигнал записан в режиме наблюдения, заявка не создаётся",
  hour_strategy_not_selected: "Сигнал относится к другой стратегии часа",
  signal_already_observed: "Этот сигнал уже рассмотрен",
  market_unavailable: "Свежий стакан недоступен",
  scalp_no_signal: "Нет подтверждённого импульса или отскока",
  scalp_flow_buy_pressure_insufficient: "В потоке сделок недостаточно покупок",
  scalp_book_sell_pressure: "В стакане преобладают заявки на продажу",
  scalp_book_stale: "Стакан старше допустимого срока",
  scalp_flow_window_incomplete: "Окно потока сделок ещё прогревается",
  scalp_flow_trades_insufficient: "В окне наблюдения недостаточно сделок",
  scalp_candle_history_insufficient: "Недостаточно закрытых минутных свечей",
  scalp_candle_stale: "Закрытые свечи устарели",
  scalp_spread_too_wide: "Спред превышает допустимый размер",
  scalp_net_target_insufficient: "Цель не покрывает комиссии и запас на исполнение",
  scalp_exit_below_minimum: "Объём выхода после комиссии ниже минимума биржи",
  scalp_fee_unavailable: "Не удалось проверить комиссию счёта",
  scalp_fee_scope_invalid: "Комиссия не соответствует счёту или инструменту",
  scalp_history_unavailable: "История рынка временно недоступна",
  scalp_instrument_unavailable: "Не удалось проверить ограничения инструмента",
  scalp_facts_timeout: "Истекло время получения рыночных данных",
  scalp_exchange_clock_unavailable: "Не удалось подтвердить время биржи",
};
const reasonText = (codes: string[]) => codes.map((code) => reasonLabels[code] ?? code).join(" · ");
const hourReasons: Record<string, string> = {
  abstain: "Модель пропустила выбор пар",
  no_eligible_pairs: "Подходящих пар нет",
  model_unavailable: "Модель недоступна",
  model_error: "Не удалось получить выбор модели",
  invalid_response: "Ответ модели не прошёл проверку",
  budget_unavailable: "Лимит запроса модели исчерпан",
  review_pending: "DeepSeek пересматривает пары и стратегии",
  review_interrupted: "Пересмотр прерван. Новые входы запрещены до следующего выбора",
};

function policyFor(data: AutopilotStatus) {
  if (!data.control || !["running", "paused"].includes(data.control.status)) return data.policy;
  const frozen = autopilotPolicySchema.safeParse(data.control?.configuration);
  return frozen.success ? frozen.data : data.policy;
}

function Reference({ name, value }: { name: string; value: string | number | null }) {
  return <div className="min-w-0"><dt className="text-text-secondary">{name}</dt><dd className="break-all font-mono">{value ?? "Не создан"}</dd></div>;
}

function IterationDetails({ item }: { item: AutopilotIteration }) {
  const strategy = item.metadata.strategy;
  const name = typeof strategy === "string" && Object.hasOwn(strategyLabels, strategy)
    ? strategyLabels[strategy as keyof typeof strategyLabels] : "Условия входа не выполнены";
  return (
    <div className="mt-3 min-w-0 space-y-3 text-sm">
      <p>{phases[item.status]}{item.action ? ` · ${actions[item.action]}` : ""}</p>
      {item.metadata.source === "scalp_v1" ? (
        <div>
          <p>Рыночный сигнал · {name}</p>
          <details className="mt-2">
            <summary className="cursor-pointer">Рыночные признаки и издержки</summary>
            <pre className="mt-2 max-h-64 overflow-auto whitespace-pre-wrap break-all rounded bg-bg-base p-3 text-xs">{JSON.stringify(item.metadata.features ?? {}, null, 2)}</pre>
          </details>
        </div>
      ) : null}
      <dl className="grid min-w-0 gap-3 sm:grid-cols-2 lg:grid-cols-3">
        <Reference name="Итерация" value={item.iteration_id} />
        <Reference name="Снимок контекста" value={item.snapshot_id} />
        <Reference name="Запуск LLM" value={item.llm_run_id} />
        <Reference name="Намерение входа" value={item.order_intent_id} />
        <Reference name="Торговый цикл" value={item.trade_cycle_id} />
        <Reference name="Источник" value={typeof item.metadata.source === "string" ? item.metadata.source : null} />
      </dl>
      {item.reason_codes.length ? <p className="break-words">Причины: {reasonText(item.reason_codes)}</p> : null}
      {item.error_code ? <p className="break-all text-warning">Ошибка: {item.error_code}</p> : null}
      {item.proposal ? (
        <details>
          <summary className="cursor-pointer">Предложение для исполнения</summary>
          <pre role="region" aria-label="Предложение для исполнения" tabIndex={0} className="mt-2 max-h-64 overflow-auto whitespace-pre-wrap break-all rounded bg-bg-base p-3 text-xs">{JSON.stringify(item.proposal, null, 2)}</pre>
        </details>
      ) : null}
      <p className="text-xs text-text-secondary">Обновлено {utcDateTime(item.updated_at)}. Сохранённое предложение проходит отдельную проверку перед входом.</p>
    </div>
  );
}

function DemoAutopilot() {
  const resource = usePrivateResource(autopilotKey, autopilotApi.status, {
    refetchInterval: (data) => data?.control?.status === "running" || data?.supervision_active ? 5_000 : 15_000,
  });
  const client = useQueryClient();
  const [action, setAction] = useState<AutopilotCommand | null>(null);
  const [notice, setNotice] = useState("");
  const data = resource.data;
  const control = data?.control;
  const policy = data ? policyFor(data) : null;
  const breakoutBars = policy?.scalp?.impulse_breakout_bars;
  const parsedChoice = hourSelectionSchema.safeParse(control?.configuration.hour_selection);
  const choice = parsedChoice.success ? parsedChoice.data : null;
  const rawWindows = control?.configuration.selection_windows;
  const selections = Array.isArray(rawWindows) && rawWindows.length <= 4
    ? rawWindows.flatMap((item) => {
      const parsed = hourSelectionSchema.safeParse(item);
      return parsed.success ? [parsed.data] : [];
    })
    : choice ? [choice] : [];
  const tradePicks = choice?.window_status === "pending" ? [] : choice?.trade_picks ?? choice?.picks ?? [];
  const badgeSymbols = policy?.watch_symbols?.length
    ? policy.watch_symbols : policy?.symbols.length ? policy.symbols : policy ? [policy.symbol] : [];
  const observationOnly = policy?.signal_mode === "scalp_shadow"
    || (policy?.selection_mode === "llm" && !tradePicks.length);
  const commandPolicy = action === "start" ? data?.policy : policy;
  const commandCycleLimit = action === "start"
    ? data?.policy.max_completed_cycles
    : control?.max_completed_cycles ?? policy?.max_completed_cycles;
  const ready = !!data && data.environment === "demo" && data.configured && data.runtime_ready && !resource.stale && !resource.notAuthorized;
  const activeWork = data?.iterations.some((item) => !["completed", "skipped", "failed"].includes(item.status)) ?? false;
  const allowed = (command: AutopilotCommand) => ready && (
    command === "start" ? data?.selector_ready !== false && !activeWork && (!control || ["stopped", "completed", "failed"].includes(control.status))
      : command === "resume" ? control?.status === "paused"
        : command === "pause" ? control?.status === "running"
          : !!control && ["running", "paused"].includes(control.status)
  );
  const mutation = useMutation({
    mutationFn: async (command: AutopilotCommand) => {
      if (!allowed(command) || useAuthStore.getState().status !== "authorized" || useUiStore.getState().tradingMode !== "demo")
        throw new Error("Команда недоступна: обновите состояние DEMO-автопилота");
      return autopilotApi.command(command);
    },
    onSuccess: async (_receipt, command) => {
      setAction(null);
      setNotice(command === "start" ? "DEMO-пилот запущен сервером."
        : command === "resume" ? "Сервер подтвердил продолжение DEMO-пилота."
          : "Новые входы запрещены. Открытые позиции продолжают сопровождаться сервером.");
      if (useAuthStore.getState().status !== "authorized") return;
      await client.invalidateQueries({ queryKey: ["system-private"] });
    },
  });
  const currentIteration = data?.iterations.find((item) => item.run_id === control?.run_id);
  const completedShown = data?.iterations.filter((item) => item.run_id === control?.run_id && item.status === "completed" && item.trade_cycle_id !== null).length ?? 0;

  return (
    <Panel title="DEMO-автопилот">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="max-w-prose text-sm text-text-secondary">Автоматический анализ и входы по лимитам DEMO-пилота.</p>
        <button type="button" disabled={resource.notAuthorized || resource.refreshing} onClick={() => void resource.refresh()} className="rounded border border-border px-3 py-2 text-sm">Обновить автопилот</button>
      </div>
      <ResourceState {...resource} />
      {data && policy ? (
        <>
          <div className="mt-4 flex flex-wrap gap-2">
            <Badge variant={control?.status === "failed" ? "warning" : "neutral"}>{control ? statuses[control.status] : "Не запускался"}</Badge>
            <Badge>DEMO · {badgeSymbols.map((symbol) => symbol.replace("USDT", "/USDT")).join(" · ")}</Badge>
            <Badge>{policy.signal_mode === "scalp_shadow" ? "Скальпинг · наблюдение без заявок" : policy.signal_mode === "scalp_demo" ? "Скальпинг · DEMO-сделки" : "Решения LLM"}</Badge>
            <Badge variant={data.runtime_ready ? "neutral" : "warning"}>Runtime: {data.runtime_ready ? "готов" : "не готов"}</Badge>
            <Badge variant={data.supervision_active ? "neutral" : "warning"}>Сопровождение: {data.supervision_active ? "активно" : "недоступно"}</Badge>
          </div>
          {!data.configured ? <p className="mt-3 text-sm text-warning">Автопилот отключён в конфигурации сервера.</p> : null}
          <dl className="mt-4 grid gap-4 text-sm sm:grid-cols-2 lg:grid-cols-4">
            <div><dt className="text-text-secondary">Новые входы</dt><dd>{control?.enabled ? observationOnly ? "Наблюдение без заявок" : "Разрешены пилотом" : "Запрещены"}</dd></div>
            <div><dt className="text-text-secondary">Следующий анализ</dt><dd className="nums">{control?.enabled && control.next_analysis_at ? utcDateTime(control.next_analysis_at) : "Не запланирован"}</dd></div>
            <div><dt className="text-text-secondary">Размер входа</dt><dd className="nums">{formatDecimal(policy.target_notional)} USDT{policy.symbols.length > 1 ? " на каждую пару" : ""} · максимум {formatDecimal(policy.max_entry_notional)} USDT</dd></div>
            <div><dt className="text-text-secondary">Лимит пилота</dt><dd className="nums">{policy.max_positions} {policy.max_positions === 1 ? "позиция" : "позиции, по одной на пару"} · завершённых циклов: {control?.max_completed_cycles ?? policy.max_completed_cycles}</dd></div>
          </dl>
          {selections.map((selection) => {
            const picks = selection.window_status === "pending" ? [] : selection.trade_picks ?? selection.picks;
            return <div key={selection.window_index ?? "hour"} className="mt-4 text-sm">
              <p className="font-medium">{selection.window_index === 0 ? "Выбор на старте"
                : selection.window_index !== undefined ? `Пересмотр через ${selection.window_index * 30} минут`
                : control?.status === "running" || control?.status === "paused" ? "Выбор на час" : "Выбор прошлого прогона"}</p>
              {selection.trade_source === "ranking" ? <p className="text-text-secondary">Резервный выбор по рейтингу</p> : null}
              {selection.rank_method ? (
                <p className="text-text-secondary">{selection.rank_method === "recent_raw_buy_minutes"
                  ? "Рейтинг по недавним сигналам"
                  : "Рейтинг по движению цены и расходам"}</p>
              ) : null}
              <p className="text-text-secondary">{picks.length
                ? picks.map(({ symbol, strategy }) => `${symbol.replace("USDT", "/USDT")} · ${selection.trade_strategy_mode === "both" ? "импульс и отскок" : strategyLabels[strategy].replace(/^./, (letter) => letter.toLowerCase())}`).join(", ")
                : hourReasons[selection.reason] ?? "Пары для торговли не выбраны"}</p>
            </div>;
          })}
          {policy.selection_mode === "llm" && (!choice || control?.status === "stopped" || control?.status === "completed" || control?.status === "failed") ? (
            <p className="mt-4 text-sm text-text-secondary">{policy.selection_review_seconds
              ? `DeepSeek выбирает до двух пар и по одной стратегии на старте и через ${policy.max_run_seconds === 7200 ? "30, 60 и 90" : "30"} минут. При пустом выборе входы приостановлены.`
              : "DeepSeek выберет до двух пар и стратегии при запуске часа."}</p>
          ) : null}
          <p className="mt-4 text-sm text-text-secondary">План защиты: SL на Bybit, TP приложением. Пауза и остановка запрещают новые входы, сопровождение открытых позиций продолжается. Уже начатая отправка может завершиться.</p>
          {currentIteration ? (
            <div className="mt-4 border-t border-border pt-3 text-sm">
              <p className="font-medium">Последний анализ: {phases[currentIteration.status]}{currentIteration.action ? ` · ${actions[currentIteration.action]}` : ""}</p>
              {currentIteration.reason_codes.length ? <p className="mt-1 break-words text-text-secondary">Причины: {reasonText(currentIteration.reason_codes)}</p> : null}
              {typeof currentIteration.decision?.reason === "string" ? <p className="mt-1 break-words text-text-secondary">{currentIteration.decision.reason.slice(0, 2000)}</p> : null}
              {currentIteration.error_code ? <p className="mt-1 break-all text-warning">Ошибка: {currentIteration.error_code}</p> : null}
            </div>
          ) : null}
          {control?.last_error ? <p role="alert" className="mt-3 break-words text-sm text-warning">{control.last_error}</p> : null}
          <div className="mt-4 flex flex-wrap gap-3">
            {(Object.keys(commands) as AutopilotCommand[]).map((command) => (
              <button type="button" key={command} disabled={!allowed(command) || mutation.isPending} onClick={() => { mutation.reset(); setAction(command); }} className="rounded border border-warning px-3 py-2 text-sm text-warning">{commands[command]}</button>
            ))}
          </div>
          {!data.runtime_ready || resource.stale ? <p className="mt-3 text-sm text-warning">Управление недоступно: нужен свежий снимок и готовый runtime.</p> : null}
          {notice ? <p role="status" className="mt-3 text-sm text-info">{notice}</p> : null}
          <details className="mt-4 min-w-0 border-t border-border pt-3">
            <summary className="cursor-pointer text-sm font-medium">Лимиты и журнал автопилота</summary>
            <dl className="mt-3 grid gap-3 text-sm sm:grid-cols-2 lg:grid-cols-3">
              <div><dt className="text-text-secondary">Анализ / пауза между входами</dt><dd>{policy.interval_seconds} / {policy.cooldown_seconds} с</dd></div>
              <div><dt className="text-text-secondary">Срок входа / удержания / пилота</dt><dd>{policy.entry_timeout_seconds} / {policy.max_hold_seconds} / {policy.max_run_seconds} с</dd></div>
              <div><dt className="text-text-secondary">Отклонение цены</dt><dd>{formatDecimal(policy.max_price_deviation_percent)}%</dd></div>
              {policy.signal_mode !== "llm" ? (
                <div><dt className="text-text-secondary">Свечей для пробоя</dt><dd>{typeof breakoutBars === "number" ? breakoutBars : 5}</dd></div>
              ) : null}
              <div><dt className="text-text-secondary">Мелкий остаток: цикл / всего</dt><dd>{formatDecimal(policy.max_cycle_dust_quote)} / {formatDecimal(policy.max_total_dust_quote)} USDT</dd></div>
              <Reference name="Запуск пилота" value={control?.run_id ?? null} />
              <div><dt className="text-text-secondary">Завершено в доступной истории</dt><dd>{completedShown} · в снимке до 30 итераций</dd></div>
            </dl>
            {data.iterations.length ? data.iterations.map((item) => (
              <details className="mt-3 min-w-0 border-t border-border pt-3" key={item.iteration_id}>
                <summary className="cursor-pointer text-sm">{utcDateTime(item.scheduled_at)} · {item.symbol.replace("USDT", "/USDT")} · {phases[item.status]}</summary>
                <IterationDetails item={item} />
              </details>
            )) : <p className="mt-3 text-sm text-text-secondary">Итерации ещё не создавались.</p>}
          </details>
        </>
      ) : null}
      <ResourceFreshness data={data} stale={resource.stale} />
      {action && data && commandPolicy ? (
        <ConfirmActionDialog title={commands[action]} pending={mutation.isPending} onCancel={() => setAction(null)} onConfirm={() => mutation.mutateAsync(action)}>
          <p>{action === "start" || action === "resume"
            ? commandPolicy.selection_mode === "llm"
              ? action === "resume"
                ? "Сервер продолжит прогон с сохранённым выбором пар и стратегий."
                : `DeepSeek выберет до двух пар и стратегии ${commandPolicy.max_run_seconds === 7200 ? "на старте и через 30, 60 и 90 минут" : "на этот час"}. Сервер наблюдает все ${commandPolicy.watch_symbols.length} пар. ${commandPolicy.signal_mode === "scalp_shadow" ? "Заявки отключены." : `DEMO-входы по выбранным парам ограничены ${formatDecimal(commandPolicy.target_notional)} USDT на вход.`}`
              : commandPolicy.signal_mode === "scalp_shadow"
              ? "Сервер будет записывать рыночные сигналы и причины отказа без создания заявок. Результаты наблюдения не подтверждают прибыльность стратегии."
              : `Сервер сможет автоматически открывать DEMO-сделки ${(commandPolicy.symbols.length ? commandPolicy.symbols : [commandPolicy.symbol]).map((symbol) => symbol.replace("USDT", "/USDT")).join(", ")}: ${formatDecimal(commandPolicy.target_notional)} USDT на вход${commandPolicy.symbols.length > 1 ? " по каждой паре" : ""}, максимум ${formatDecimal(commandPolicy.max_entry_notional)} USDT, ${commandPolicy.max_positions} ${commandPolicy.max_positions === 1 ? "позиция" : "позиции, по одной на пару"}. Лимит завершённых циклов за пилот: ${commandCycleLimit}. Каждый вход проходит отдельную проверку.`
            : "Новые входы будут запрещены. Открытые позиции и защитные заявки сохраняются, сопровождение продолжается. Уже начатая отправка может завершиться."}</p>
          {mutation.error ? <p role="alert" className="mt-3 text-warning">{mutation.error instanceof ApiError ? mutation.error.message : mutation.error instanceof Error ? mutation.error.message : "Команда не выполнена"}</p> : null}
          {action === "start" && commandPolicy.rank_fallback_on_abstain ? (
            <p className="mt-2">Если DeepSeek пропустит выбор, сервер возьмёт до двух пар со стратегиями из рейтинга.</p>
          ) : null}
          {action === "start" && commandPolicy.hour_strategy_mode === "both" ? (
            <p className="mt-2">На выбранных парах доступны импульс и отскок.</p>
          ) : null}
          {action === "start" && commandPolicy.rank_by_recent_signals ? (
            <p className="mt-2">Рейтинг учитывает сигналы за последние 60 минут при достаточном покрытии.</p>
          ) : null}
        </ConfirmActionDialog>
      ) : null}
    </Panel>
  );
}

export function AutopilotPanel() {
  const environment = useUiStore((state) => state.tradingMode);
  return environment === "demo" ? <DemoAutopilot /> : null;
}
