import { llmOutputs, type LlmPromptKey, type LlmRun, type LlmStage } from "@/shared/api/llm";
import { formatDecimal } from "@/shared/lib/decimal";

export const promptTitles: Record<LlmPromptKey, string> = {
  news_extract: "Факты из новостей",
  news_match: "Связь с инструментом",
  news_summary: "Сводка контекста",
  situation: "Оценка ситуации",
  decision: "Предложение модели",
  explanation: "Объяснение результата",
};
export const promptDescriptions: Record<LlmPromptKey, string> = {
  news_extract: "Модель выделяет факты и связывает их с сохранёнными источниками.",
  news_match: "Модель оценивает, насколько факты относятся к выбранному инструменту.",
  news_summary: "Связанные факты собираются в краткую новостную сводку.",
  situation: "Модель сопоставляет контекст, рынок, портфель и ограничения.",
  decision: "Модель предлагает действие и, при необходимости, параметры сделки.",
  explanation: "Итог объясняется с учётом обязательной риск-проверки.",
};
export const runStatus = {
  queued: "В очереди", running: "Выполняется", completed: "Завершён", failed: "Остановлен с ошибкой",
};
export const stageStatus = {
  pending: "Ожидает", running: "Выполняется", completed: "Готово", cached: "Из кэша", failed: "Ошибка", skipped: "Пропущен",
};
export const actionTitles = {
  buy: "BUY · Купить", sell: "SELL · Продать", hold: "HOLD · Сохранить позицию", no_trade: "NO_TRADE · Без сделки",
};
export const reasons: Record<string, string> = {
  snapshot_stale: "Снимок контекста устарел. Выберите свежий снимок.",
  input_from_future: "Время входных данных находится в будущем.",
  response_stale: "Ответ модели получен после окончания срока действия контекста.",
  context_unhealthy: "Качество новостного контекста не позволяет выполнить анализ.",
  context_unavailable: "Новостной контекст недоступен.",
  context_provenance: "Новости не соответствуют времени сохранённого снимка.",
  insufficient_context: "В сохранённом снимке недостаточно фактов для анализа.",
  instrument_unavailable: "Ограничения торгового инструмента недоступны.",
  future_data: "Вход содержит данные, которые ещё не были известны на момент анализа.",
  market_unavailable: "Рыночные данные недоступны.",
  market_stale: "Рыночные данные устарели.",
  portfolio_unverified: "Состояние портфеля не подтверждено.",
  unknown_evidence: "Модель сослалась на источник вне выбранного снимка.",
  decision_expired: "Срок действия предложения истёк.",
  risk_max_notional: "Сумма сделки превышает лимит.",
  risk_position_limit: "Превышен лимит позиции.",
  risk_daily_loss: "Достигнут дневной лимит убытка.",
  risk_time_sync: "Время сервера не подтверждено.",
  risk_stale_market_data: "Рыночные данные устарели или недоступны.",
  risk_private_stream_lost: "Приватный поток состояния биржи недоступен.",
  risk_balance_unverified: "Доступный баланс не подтверждён.",
  risk_insufficient_balance: "Недостаточно доступных средств с учётом комиссии.",
  risk_unknown_submission_pending: "Неизвестен результат предыдущей отправки заявки. Нужна сверка.",
  risk_unprotected_position: "У существующей позиции не подтверждена защита.",
  risk_daily_loss_limit: "Достигнут дневной лимит убытка.",
  risk_leverage_forbidden: "Торговля с плечом запрещена.",
  risk_instrument_not_trading: "Торговля инструментом сейчас недоступна.",
  risk_below_min_qty: "Количество меньше минимального размера заявки.",
  risk_below_min_notional: "Сумма меньше минимального размера заявки.",
  risk_max_notional_exceeded: "Сумма сделки превышает разрешённый лимит.",
  insufficient_balance: "Недостаточно доступных средств.",
  instrument_constraints: "Параметры не соответствуют ограничениям инструмента.",
  trade_parameters_invalid: "Параметры предлагаемой сделки не прошли проверку.",
  protection_parameters_invalid: "Защитные цены не соответствуют направлению сделки.",
  incomplete_risk_input: "Недостаточно подтверждённых данных для риск-проверки.",
  entries_paused: "Новые сделки приостановлены оператором.",
  reconciliation_unhealthy: "Торговый журнал требует сверки.",
  hold_without_position: "Позиции для удержания нет.",
  llm_disabled: "LLM-анализ отключён в настройках сервера.",
  llm_not_configured: "На сервере не настроено подключение к LLM-провайдеру.",
  llm_queue_full: "Очередь анализа заполнена. Повторите запуск позже.",
  invalid_input: "Входные данные не прошли проверку. Обновите контекст.",
  llm_input_invalid: "Входные данные не прошли проверку. Обновите контекст.",
  llm_input_too_large: "Объём контекста превышает разрешённый размер.",
  run_timeout: "Истекло время выполнения анализа.",
  llm_timeout: "Провайдер не ответил за отведённое время.",
  configuration_changed: "Настройки моделей изменились во время анализа. Создайте новый запуск.",
  provider_error: "LLM-провайдер временно недоступен.",
  llm_unavailable: "LLM-провайдер временно недоступен.",
  invalid_response: "Ответ модели не прошёл проверку структуры.",
  llm_invalid_response: "Ответ модели не прошёл проверку структуры.",
  budget_exceeded: "Достигнут лимит запросов или бюджета LLM.",
  llm_budget_exceeded: "Достигнут лимит запросов или бюджета LLM.",
  lease_lost: "Запуск прерван на сервере. Проверьте историю перед повторным запуском.",
};
export function safeLlmMessage(code: string | null | undefined): string {
  return (code && reasons[code]) || "Анализ недоступен. Обновите данные или повторите запуск позже.";
}
export function amount(value: string): string {
  try { return formatDecimal(value); } catch { return value; }
}
export function modelDecision(run: LlmRun) {
  const stage = run.stages.find((item) => item.prompt_key === "decision");
  const parsed = llmOutputs.decision.safeParse(stage?.output_payload);
  return parsed.success ? parsed.data : run.status === "failed" ? null : run.decision;
}
export function stageCost(stage: LlmStage): string {
  const value = stage.cost_amount ?? stage.cost_usd;
  const currency = stage.cost_currency ?? (stage.cost_usd != null ? "USD" : null);
  if (value == null || currency == null) return "Нет данных";
  return `${stage.cost_estimated ? "Оценка · " : ""}${amount(value)} ${currency}`;
}
