import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { systemApi, type SystemCommand } from "@/shared/api/system";
import { usePrivateResource } from "@/shared/api/use-private-resource";
import { ApiError } from "@/shared/api/client";
import { useUiStore } from "@/shared/config/ui-store";
import { Panel } from "@/shared/ui/Panel";
import { ResourceFreshness, ResourceState } from "@/shared/ui/ResourceState";
import { ConfirmActionDialog } from "@/shared/ui/ConfirmActionDialog";
import { TradingModeBadge } from "@/shared/ui/TradingModeBadge";
import { formatDecimal } from "@/shared/lib/decimal";
import { utcDateTime } from "@/shared/lib/utc";
import { downloadFile } from "@/shared/lib/csv";
import { AutopilotPanel } from "@/features/autopilot/AutopilotPanel";
import { StrategyMatrix } from "@/features/autopilot/StrategyMatrix";

const labels: Record<SystemCommand, string> = {
  pause: "Пауза новых сделок",
  resume: "Возобновить входы",
  "cancel-entries": "Отменить заявки на вход",
  "close-positions": "Закрыть позиции",
};
const descriptions: Record<SystemCommand, string> = {
  pause:
    "Пауза запрещает новые входы. Защитные заявки сохраняются, позиции не закрываются. Уже начатая отправка может завершиться.",
  resume:
    "Возобновляются только разрешённые серверной конфигурацией входы. Каждый ордер повторно проходит риск-проверку. Автономная стратегия этим действием не включается.",
  "cancel-entries":
    "Отменяются собственные обычные заявки BUY на вход. Продажи и защитные заявки сохраняются. Отмена не закрывает исполненный объём; возможен частичный результат.",
  "close-positions":
    "Сервер зафиксирует собственные циклы текущего окружения и создаст SELL-намерения для подтверждённого остатка. Защитные заявки не отменяются: при TP/SL или дочерней защите цикл будет отклонён с PROTECTION_CONFLICT. В DEMO объём округляется вниз по шагу биржи, ограничение проскальзывания — 0,5%. Мелкий остаток сохраняет цикл OPEN. Лимиты риска могут отклонить часть выходов. Это запрос выхода, а не подтверждение продажи. Сохраняйте паузу до завершения отправки; после снятия паузы queued-выходы удерживаются сервером.",
};
const healthLabels = {
  healthy: "Исправен",
  degraded: "Деградация",
  unavailable: "Недоступен",
  not_configured: "Не настроен",
};
export default function SystemPage() {
  const [action, setAction] = useState<SystemCommand | null>(null);
  const [offset, setOffset] = useState(0);
  const [notice, setNotice] = useState("");
  const [commandKey, setCommandKey] = useState<string | null>(null);
  const status = usePrivateResource(
    ["system-private", "status"],
    systemApi.status,
  );
  const audit = usePrivateResource(
    ["system-private", "audit", offset],
    (signal) => systemApi.audit(offset, signal),
  );
  const metrics = usePrivateResource(
    ["system-private", "metrics"],
    systemApi.metrics,
  );
  const environment = useUiStore((state) => state.tradingMode);
  const ws = useUiStore((state) => state.wsConnection);
  const wsPhase = useUiStore((state) => state.wsPhase);
  const lastMarket = useUiStore((state) => state.lastMarketUpdateAt);
  const client = useQueryClient();
  const commandsReady =
    !!status.data &&
    !status.stale &&
    !status.notAuthorized &&
    (environment === "paper" || environment === "demo") &&
    status.data.environment === environment;
  const capabilities = status.data?.trading;
  const commandLabel = (command: SystemCommand) => command === "close-positions"
    ? `${labels[command]} (${environment?.toUpperCase() ?? "—"})`
    : labels[command];
  const allowed = (command: SystemCommand) =>
    commandsReady &&
    (command === "pause"
      ? !capabilities?.entries_paused
      : command === "resume"
        ? !!capabilities?.entries_paused && !!capabilities.can_resume
        : command === "cancel-entries"
          ? !!capabilities?.can_cancel_entries
          : !!capabilities?.can_close_positions &&
            !!capabilities.entries_paused &&
            !!capabilities.manual_orders_enabled &&
            !!capabilities.runtime_ready);
  const mutation = useMutation({
    mutationFn: async (command: SystemCommand) => {
      if (!allowed(command))
        throw new Error("Команда недоступна: обновите состояние сервера");
      const receipt = await systemApi.command(command, commandKey);
      if (receipt.environment !== environment)
        throw new Error("Режим ответа команды отличается от активного окружения");
      return receipt;
    },
    onSuccess: (receipt) => {
      setAction(null);
      setNotice(
        "mode" in receipt
          ? `${receipt.mode.toUpperCase()}: запросов выхода ${receipt.items.length}; ошибок ${receipt.errors.length}. Результат продажи проверяйте по подтверждённым исполнениям. ${receipt.items.map((item) => `${item.cycle_id}: ${item.status}`).join("; ")} ${receipt.errors.map((item) => `${item.cycle_id}: ${item.reason}`).join("; ")}`
          : "items" in receipt
            ? `Команды приняты: ${receipt.items.length}; ошибок: ${receipt.errors.length}. ${receipt.errors.map((item) => `${item.intent_id}: ${item.reason}`).join("; ")}`
            : receipt.entries_paused
              ? "Пауза новых входов подтверждена сервером. Защита и позиции сохранены."
              : "Сервер подтвердил возобновление разрешённых входов.",
      );
      void client.invalidateQueries({ queryKey: ["system-private"] });
      void client.invalidateQueries({ queryKey: ["orders"] });
      void client.invalidateQueries({ queryKey: ["trades"] });
      void client.invalidateQueries({ queryKey: ["portfolio"] });
      void client.invalidateQueries({ queryKey: ["account"] });
    },
  });
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <h1 className="text-xl font-semibold">Система и управление</h1>
        <button
          type="button"
          disabled={status.notAuthorized || status.refreshing}
          onClick={() => {
            void status.refresh();
            void audit.refresh();
            void metrics.refresh();
          }}
          className="rounded border border-border px-3 py-2 text-sm"
        >
          Обновить систему
        </button>
      </div>
      <Panel title="Режим и торговые команды">
        <ResourceState {...status} />
        {status.data ? (
          <>
            <TradingModeBadge mode={status.data.environment} />
            <p className="my-3 text-sm">
              {capabilities?.entries_paused
                ? "Новые входы на паузе"
                : "Пауза входов снята"}
              . Ручные ордера:{" "}
              {capabilities?.manual_orders_enabled
                ? "разрешены конфигурацией сервера"
                : "отключены"}
              . Runtime: {capabilities?.runtime_ready ? "готов" : "не готов"}.
            </p>
            <p className="mb-3 text-sm text-text-secondary">
              Команды интерфейса доступны в PAPER и DEMO по свежему снимку. Режим
              меняется конфигурацией backend; локального переключателя нет.
            </p>
            {capabilities?.reason ? (
              <p className="mb-3 text-sm text-warning">{capabilities.reason}</p>
            ) : null}
            <div className="flex flex-wrap gap-3">
              {(Object.keys(labels) as SystemCommand[]).map((command) => (
                <button
                  type="button"
                  key={command}
                  disabled={!allowed(command)}
                  onClick={() => {
                    setAction(command);
                    setCommandKey(
                      command === "close-positions"
                        ? crypto.randomUUID()
                        : null,
                    );
                    mutation.reset();
                  }}
                  className="rounded border border-warning px-3 py-2 text-sm text-warning"
                >
                  {commandLabel(command)}
                </button>
              ))}
            </div>
            <p className="mt-3 text-xs text-text-secondary">
              Пауза, отмена и закрытие — независимые действия. Ручной выход
              доступен только при паузе, готовом runtime и разрешении сервера.
              Конфликт с защитой отклоняет выход; защита не отменяется.
            </p>
          </>
        ) : null}
        <ResourceFreshness data={status.data} stale={status.stale} />
      </Panel>
      {notice ? (
        <p role="status" className="text-sm text-info">
          {notice}
        </p>
      ) : null}
      <AutopilotPanel />
      <StrategyMatrix />
      <Panel title="Здоровье компонентов">
        <ResourceState {...status} />
        {status.data ? (
          status.data.components.length ? (
            <ul className="divide-y divide-border">
              {status.data.components.map((component) => (
                <li className="py-3 text-sm" key={component.component}>
                  <div className="flex flex-wrap justify-between gap-2">
                    <span className="font-medium">{component.component}</span>
                    <span
                      className={
                        component.status === "healthy"
                          ? "text-text-primary"
                          : "text-warning"
                      }
                    >
                      {healthLabels[component.status]}
                    </span>
                  </div>
                  <p className="mt-1 text-xs text-text-secondary">
                    Последнее сообщение:{" "}
                    {component.last_message_at
                      ? utcDateTime(component.last_message_at)
                      : "Не наблюдалось"}
                  </p>
                  {component.detail ? (
                    <p className="mt-1 text-xs text-text-secondary">
                      {component.detail}
                    </p>
                  ) : null}
                </li>
              ))}
            </ul>
          ) : (
            <p className="text-sm text-text-secondary">
              Компоненты не предоставлены.
            </p>
          )
        ) : null}
        <ResourceFreshness data={status.data} stale={status.stale} />
      </Panel>
      <Panel title="Рыночное соединение браузера">
        <dl className="grid gap-2 text-sm sm:grid-cols-3">
          <div>
            <dt>WebSocket</dt>
            <dd>
              {ws} · {wsPhase}
            </dd>
          </div>
          <div>
            <dt>Последние рыночные данные</dt>
            <dd>
              {lastMarket === null
                ? "Не получены"
                : utcDateTime(new Date(lastMarket).toISOString())}
            </dd>
          </div>
          <div>
            <dt>Задержка / число reconnect</dt>
            <dd>Серверная метрика не подключена</dd>
          </div>
        </dl>
      </Panel>
      <Panel title="Измерения backend">
        <ResourceState {...metrics} />
        {metrics.data ? (
          <>
            <p className="mb-3 text-xs text-text-secondary">
              {metrics.data.scope}. Показатели процесса и сохранённого журнала
              не являются обещанием рыночной задержки.
            </p>
            <button
              type="button"
              onClick={() =>
                metrics.data &&
                downloadFile(
                  `metrics-${metrics.data.environment}.json`,
                  JSON.stringify(metrics.data, null, 2),
                  "application/json",
                )
              }
              className="mb-3 rounded border border-border px-3 py-1 text-sm"
            >
              Экспорт метрик JSON
            </button>
            {Object.keys(metrics.data.metrics).length ? (
              <div
                role="region"
                aria-label="Метрики backend"
                tabIndex={0}
                className="overflow-x-auto"
              >
                <table className="w-full text-sm">
                  <caption className="sr-only">
                    Фактические счётчики и измерения backend
                  </caption>
                  <thead>
                    <tr>
                      <th scope="col" className="px-3 py-2 text-left">
                        Метрика
                      </th>
                      <th scope="col" className="px-3 py-2 text-left">
                        Значение
                      </th>
                    </tr>
                  </thead>
                  <tbody>
                    {Object.entries(metrics.data.metrics)
                      .slice(0, 500)
                      .map(([name, value]) => (
                        <tr key={name}>
                          <th
                            scope="row"
                            className="break-all px-3 py-2 text-left font-normal"
                          >
                            {name}
                          </th>
                          <td className="nums px-3 py-2">
                            {value === null ? "Не наблюдалось" : String(value)}
                          </td>
                        </tr>
                      ))}
                  </tbody>
                </table>
              </div>
            ) : (
              <p className="text-sm text-text-secondary">Измерений пока нет.</p>
            )}
            {metrics.data.unavailable.length ? (
              <p className="mt-3 text-xs text-warning">
                Не наблюдалось: {metrics.data.unavailable.join(" · ")}
              </p>
            ) : null}
          </>
        ) : null}
        <ResourceFreshness data={metrics.data} stale={metrics.stale} />
      </Panel>
      <Panel title="Серверные риск-лимиты">
        <ResourceState {...status} />
        {status.data ? (
          <dl className="grid gap-3 text-sm sm:grid-cols-3">
            <div>
              <dt>Макс. ордер USDT</dt>
              <dd className="nums">
                {formatDecimal(status.data.limits.max_order_notional)}
              </dd>
            </div>
            <div>
              <dt>Макс. открытых позиций</dt>
              <dd>{status.data.limits.max_open_positions}</dd>
            </div>
            <div>
              <dt>Макс. дневной убыток USDT</dt>
              <dd className="nums">
                {formatDecimal(status.data.limits.max_daily_loss)}
              </dd>
            </div>
          </dl>
        ) : null}
        <p className="mt-3 text-xs text-text-secondary">
          Только чтение. Изменение лимитов через UI не поддерживается.
        </p>
        <ResourceFreshness data={status.data} stale={status.stale} />
      </Panel>
      <Panel title="Журнал действий">
        <ResourceState {...audit} />
        {audit.data ? (
          <>
            {audit.data.items.length ? (
              <ol className="divide-y divide-border">
                {audit.data.items.map((item) => (
                  <li key={item.id} className="break-words py-3 text-sm">
                    <p>
                      {item.action} · {item.actor}
                    </p>
                    <time
                      className="text-xs text-text-secondary"
                      dateTime={item.created_at}
                    >
                      {utcDateTime(item.created_at)}
                    </time>
                    <p className="text-xs text-text-secondary">
                      trace_id:{" "}
                      {typeof item.payload.trace_id === "string"
                        ? item.payload.trace_id
                        : typeof item.payload.correlation_id === "string"
                          ? item.payload.correlation_id
                          : "Не записан"}
                    </p>
                  </li>
                ))}
              </ol>
            ) : (
              <p className="text-sm text-text-secondary">
                Действия ещё не записаны.
              </p>
            )}
            <div className="mt-3 flex flex-wrap gap-3 text-sm">
              <button
                type="button"
                disabled={offset === 0}
                onClick={() => setOffset(Math.max(0, offset - 50))}
              >
                Предыдущие действия
              </button>
              <span>Смещение {offset}</span>
              <button
                type="button"
                disabled={audit.data.items.length < 50 || offset >= 10000}
                onClick={() => setOffset(offset + 50)}
              >
                Следующие действия
              </button>
            </div>
          </>
        ) : null}
        <ResourceFreshness data={audit.data} stale={audit.stale} />
      </Panel>
      {action && allowed(action) ? (
        <ConfirmActionDialog
          title={commandLabel(action)}
          pending={mutation.isPending}
          onCancel={() => setAction(null)}
          onConfirm={() => mutation.mutateAsync(action)}
        >
          <p className="mb-2 font-semibold">PAPER</p>
          <p>{descriptions[action]}</p>
          {mutation.error ? (
            <p role="alert" className="mt-3 text-warning">
              {mutation.error.message}
              {mutation.error instanceof ApiError && mutation.error.traceId
                ? ` · ${mutation.error.traceId}`
                : ""}
            </p>
          ) : null}
        </ConfirmActionDialog>
      ) : null}
    </div>
  );
}
