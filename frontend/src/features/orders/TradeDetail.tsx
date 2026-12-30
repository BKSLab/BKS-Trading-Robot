import { tradingApi } from "@/shared/api/trading";
import { usePrivateResource } from "@/shared/api/use-private-resource";
import { formatDecimal } from "@/shared/lib/decimal";
import { utcDateTime } from "@/shared/lib/utc";
import { Panel } from "@/shared/ui/Panel";
import { ResourceFreshness, ResourceState } from "@/shared/ui/ResourceState";
import { ExecutionTable } from "@/features/orders/ExecutionTable";
function money(value: string | null | undefined) {
  return value == null ? "Нет данных" : formatDecimal(value);
}
export function TradeDetail({
  id,
  onClose,
}: {
  id: string;
  onClose: () => void;
}) {
  const resource = usePrivateResource(["trades", "detail", id], (signal) =>
    tradingApi.trade(id, signal),
  );
  const data = resource.data;
  return (
    <div className="mt-4">
      <Panel title="Полные данные сделки">
        <button
          type="button"
          onClick={onClose}
          className="mb-3 rounded border border-border px-3 py-1 text-sm"
        >
          Закрыть сделку
        </button>
        <ResourceState {...resource} />
        {data ? (
          <>
            <p className="break-all text-sm font-semibold">
              {data.cycle.symbol} · {data.cycle.trade_cycle_id}
            </p>
            <p
              className={`mt-2 text-sm ${data.fills_complete ? "text-text-secondary" : "text-warning"}`}
            >
              {data.fills_complete
                ? "Все ссылки на исполнения подтверждены. Средние цены рассчитаны backend по полному циклу."
                : "Журнал неполон: часть исполнений или снимков не согласована. PnL и полное исполнение не подтверждаются."}
            </p>
            <dl className="my-4 grid gap-3 text-sm sm:grid-cols-2">
              <div>
                <dt>Вход: объём / средняя цена USDT</dt>
                <dd className="nums">
                  {money(data.entry_qty)} / {money(data.entry_avg_price)}
                </dd>
              </div>
              <div>
                <dt>Выход: объём / средняя цена USDT</dt>
                <dd className="nums">
                  {money(data.exit_qty)} / {money(data.exit_avg_price)}
                </dd>
              </div>
              <div>
                <dt>Реализованный PnL USDT</dt>
                <dd className="nums">
                  {data.fills_complete
                    ? money(data.cycle.realized_pnl)
                    : "Не подтверждён"}
                </dd>
              </div>
              <div>
                <dt>Фактические комиссии по активам</dt>
                <dd>
                  {data.fees.length
                    ? data.fees
                        .map((fee) => `${money(fee.total)} ${fee.asset}`)
                        .join(" · ")
                    : "Не записаны"}
                </dd>
              </div>
              <div>
                <dt>Решение</dt>
                <dd>{data.decision_id ?? "Связь с решением не записана"}</dd>
              </div>
            </dl>
            <h3 className="mb-2 text-sm font-semibold">Исполнения входа</h3>
            <ExecutionTable
              items={data.entry_fills}
              label="Полные исполнения входа"
            />
            <h3 className="my-3 text-sm font-semibold">Исполнения выхода</h3>
            <ExecutionTable
              items={data.exit_fills}
              label="Полные исполнения выхода"
            />
            <h3 className="my-3 text-sm font-semibold">
              Запрошенные SL / TP и ордера
            </h3>
            {data.orders.length ? (
              <ul className="space-y-2 text-xs">
                {data.orders.slice(0, 50).map((order) => (
                  <li key={order.intent_id} className="break-all">
                    {order.order_link_id} · {order.request.side} · SL{" "}
                    {money(order.request.stop_loss)} / TP{" "}
                    {money(order.request.take_profit)} · намерение, не
                    подтверждение защиты
                  </li>
                ))}
              </ul>
            ) : (
              <p className="text-sm text-text-secondary">
                Связанные намерения не найдены.
              </p>
            )}
            <h3 className="my-3 text-sm font-semibold">Проверки защиты</h3>
            {data.protection.length ? (
              <ul className="space-y-3 text-xs">
                {data.protection.slice(0, 50).map((protection) => (
                  <li key={protection.entry_id}>
                    <p className="break-all">
                      {protection.entry_id} ·{" "}
                      {protection.state === "UNPROTECTED"
                        ? "Не защищено"
                        : protection.state === "PENDING_CONFIRMATION"
                          ? "Ожидается подтверждение"
                          : protection.association_verified &&
                              protection.protection_order_ids.length
                            ? "PROTECTED: записанное подтверждение связи"
                            : "Требуется проверка связи защиты"}
                    </p>
                    <p>
                      Проверено:{" "}
                      {protection.checked_at
                        ? utcDateTime(protection.checked_at)
                        : "Время не записано"}{" "}
                      · SL {money(protection.stop_price)} / TP{" "}
                      {money(protection.take_profit_price)} · покрыто{" "}
                      {money(protection.protected_qty)}
                    </p>
                    <p className="break-all">
                      Дочерние ордера:{" "}
                      {protection.protection_order_ids.join(", ") || "Нет"}
                    </p>
                  </li>
                ))}
              </ul>
            ) : (
              <p className="text-sm text-text-secondary">
                Проверки защиты не записаны. Наличие SL/TP в запросе не
                подтверждает защиту.
              </p>
            )}
            <p className="mt-3 text-xs text-text-secondary">
              Защита показана на время записанной проверки. На экране до 50
              намерений и 50 проверок; всего {data.orders.length} /{" "}
              {data.protection.length}. Исполнения разбиты на страницы по 50.
            </p>
          </>
        ) : null}
        <ResourceFreshness data={data} stale={resource.stale} />
      </Panel>
    </div>
  );
}
