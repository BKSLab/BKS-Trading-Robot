import { memo } from "react";
import type { DashboardOrders } from "@/features/overview/model/use-dashboard-data";
import { activeOrders, ORDER_STATUS_LABELS } from "@/features/overview/model/journal-projection";
import { DashboardFreshness, DashboardState } from "@/features/overview/ui/DashboardState";
import { formatDecimal } from "@/shared/lib/decimal";
import { Panel } from "@/shared/ui/Panel";

export const ActiveOrders = memo(function ActiveOrders({ resource }: { resource: DashboardOrders }) {
  const orders = activeOrders(resource.data?.items ?? []);
  return <Panel title="Активные ордера по журналу">
    <DashboardState resource={resource} empty="Журнал ордеров пуст." />
    {resource.data && resource.data.items.length > 0 && orders.length === 0 ? <p className="py-4 text-sm text-text-secondary">В загруженной странице нет активных ордеров.</p> : null}
    {orders.length > 0 ? <div tabIndex={0} role="region" aria-label="Активные ордера" aria-live="off" className="max-h-96 overflow-auto rounded border border-border">
      <table className="w-full text-left text-xs"><caption className="sr-only">Активные намерения из последних {resource.data!.items.length} записей журнала. Подтверждённый статус задаёт backend.</caption>
        <thead className="bg-bg-elevated text-text-secondary"><tr>{["orderLinkId", "Пара / сторона", "Статус", "Количество", "Подтверждено", "Цена, USDT"].map((title) => <th scope="col" className="whitespace-nowrap px-2 py-2 font-normal" key={title}>{title}</th>)}</tr></thead>
        <tbody className="nums divide-y divide-border">
          {orders.map((item) => <tr key={item.intent_id}>
            <th scope="row" className="max-w-40 break-all px-2 py-2 font-normal">{item.order_link_id}</th>
            <td className="whitespace-nowrap px-2 py-2">{item.request.symbol}<br /><span className={item.request.side === "Buy" ? "text-positive" : "text-negative"}>{item.request.side === "Buy" ? "↑ Покупка" : "↓ Продажа"}</span></td>
            <td className={`px-2 py-2 ${["UNKNOWN_SUBMISSION", "UNPROTECTED", "PENDING_RECONCILIATION"].includes(item.status) ? "text-warning" : ""}`}>
              {ORDER_STATUS_LABELS[item.status]}{!item.executions_complete ? <span className="mt-1 block text-text-secondary">Журнал исполнений неполон</span> : null}
            </td>
            <td className="whitespace-nowrap px-2 py-2">{formatDecimal(item.request.qty)} {item.request.symbol.replace("USDT", "")}</td>
            <td className="whitespace-nowrap px-2 py-2">{formatDecimal(item.confirmed_filled_qty)}</td>
            <td className="whitespace-nowrap px-2 py-2">{item.order?.price || item.request.price ? formatDecimal(item.order?.price ?? item.request.price!) : "Рыночная"}</td>
          </tr>)}
        </tbody>
      </table>
    </div> : null}
    {resource.data ? <p className="mt-2 text-xs text-text-secondary">Загружено {resource.data.items.length} записей; это ограниченная страница, не полный счётчик счёта.</p> : null}
    <DashboardFreshness resource={resource} />
  </Panel>;
});

export const ProtectionSummary = memo(function ProtectionSummary({ resource }: { resource: DashboardOrders }) {
  const orders = activeOrders(resource.data?.items ?? []);
  const unprotected = orders.filter((item) => item.status === "UNPROTECTED");
  const pending = orders.filter((item) => item.status === "UNKNOWN_SUBMISSION" || item.status === "PENDING_RECONCILIATION");
  const requested = orders.filter((item) => item.request.take_profit || item.request.stop_loss);
  return <Panel title="Защита и риски">
    <DashboardState resource={resource} empty="Нет загруженных ордеров для проверки." />
    {resource.data && resource.data.items.length > 0 ? <>
      {unprotected.length > 0 ? <p role="status" className="mb-2 text-sm font-semibold text-warning">Не защищено: {unprotected.length} ордеров в загруженной странице.</p> : null}
      {pending.length > 0 ? <p className="mb-2 text-sm text-warning">Требуется сверка: {pending.length}. Итог исполнения ещё не подтверждён.</p> : null}
      <p className="text-sm text-text-secondary">Подтверждение защитных ордеров: <strong>Не подключено</strong></p>
      <p className="mt-2 text-xs leading-relaxed text-text-secondary">Запрошены TP/SL у {requested.length} активных ордеров. Параметры намерения не подтверждают фактическую защиту.</p>
    </> : null}
    <DashboardFreshness resource={resource} />
  </Panel>;
});
