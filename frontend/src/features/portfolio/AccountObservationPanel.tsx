import { ExecutionTable } from "@/features/orders/ExecutionTable";
import { ORDER_STATUS_LABELS } from "@/features/overview/model/journal-projection";
import type { AccountObservation, ObservedOrder } from "@/shared/api/account-observation";
import { useAccountObservation } from "@/shared/api/use-account-observation";
import { compareDecimal, formatDecimal, multiplyDecimal } from "@/shared/lib/decimal";
import { utcDateTime } from "@/shared/lib/utc";
import { Badge } from "@/shared/ui/Badge";
import { Panel } from "@/shared/ui/Panel";
import { ResourceState } from "@/shared/ui/ResourceState";

const cell = "border-b border-border px-3 py-2 text-left align-top";
const streamLabels = {
  connected: "подключён",
  disconnected: "отключён",
  degraded: "с ограничениями",
};
const timestamp = (value: string | null) => value ? utcDateTime(value) : "Нет данных";

function OrderList({ orders, title, reliable }: {
  orders: ObservedOrder[];
  title: string;
  reliable: boolean;
}) {
  return (
    <details className="border-t border-border py-3">
      <summary className="cursor-pointer text-sm font-medium">
        {title} · {orders.length}
      </summary>
      {orders.length ? (
        <>
          <div role="region" aria-label={title} tabIndex={0} className="mt-3 overflow-x-auto">
            <table className="w-full text-sm">
              <caption className="sr-only">{title} реального аккаунта Bybit, время UTC</caption>
              <thead>
                <tr>{["Инструмент", "Сторона / тип", "Объём / исполнено", "Цена", "Статус", "Обновление UTC"].map((label) => (
                  <th scope="col" className={cell} key={label}>{label}</th>
                ))}</tr>
              </thead>
              <tbody>{orders.slice(0, 20).map((order) => (
                <tr key={order.order_id ?? order.order_link_id}>
                  <th scope="row" className={cell}>{order.symbol}</th>
                  <td className={cell}>{order.side === "Buy" ? "Покупка" : "Продажа"} · {order.order_type}</td>
                  <td className={`${cell} nums`}>{formatDecimal(order.qty)} / {formatDecimal(order.filled_qty)}</td>
                  <td className={`${cell} nums`}>{order.order_type === "Market" ? "Рыночная" : order.price == null ? "Нет данных" : formatDecimal(order.price)}</td>
                  <td className={cell}>{ORDER_STATUS_LABELS[order.status]}</td>
                  <td className={`${cell} whitespace-nowrap`}>{utcDateTime(order.updated_at)}</td>
                </tr>
              ))}</tbody>
            </table>
          </div>
          {orders.length > 20 ? <p className="mt-2 text-xs text-text-secondary">Показаны 20 последних заявок из {orders.length} в снимке.</p> : null}
        </>
      ) : (
        <p className="mt-3 text-sm text-text-secondary">
          {reliable ? "Заявок в полученном снимке нет." : "Актуальное отсутствие заявок не подтверждено."}
        </p>
      )}
    </details>
  );
}

function Snapshot({ data, reliable }: { data: AccountObservation; reliable: boolean }) {
  const nonzero = data.balances.filter((balance) =>
    compareDecimal(balance.free, "0") !== 0 || compareDecimal(balance.locked, "0") !== 0,
  );
  return (
    <>
      <div className="mt-4 grid gap-5 lg:grid-cols-2">
        <div>
          <h3 className="mb-2 text-sm font-medium">Остатки активов реального аккаунта</h3>
          {nonzero.length ? (
            <div role="region" aria-label="Балансы реального аккаунта" tabIndex={0} className="overflow-x-auto">
              <table className="w-full text-sm">
                <caption className="sr-only">Средства Bybit mainnet, отдельно от виртуального портфеля</caption>
                <thead><tr>{["Актив", "Свободный остаток", "В резерве"].map((label) => <th scope="col" className={cell} key={label}>{label}</th>)}</tr></thead>
                <tbody>{nonzero.slice(0, 20).map((balance) => (
                  <tr key={balance.asset}>
                    <th scope="row" className={cell}>{balance.asset}</th>
                    <td className={`${cell} nums`}>{formatDecimal(balance.free)}</td>
                    <td className={`${cell} nums`}>{formatDecimal(balance.locked)}</td>
                  </tr>
                ))}</tbody>
              </table>
              {nonzero.length > 20 ? <p className="mt-2 text-xs text-text-secondary">Показаны первые 20 активов из {nonzero.length}.</p> : null}
            </div>
          ) : (
            <p className="text-sm text-text-secondary">
              {reliable ? "Ненулевых остатков в торговом кошельке нет." : "Баланс требует обновления. Отсутствие средств не подтверждено."}
            </p>
          )}
        </div>
        <div>
          <h3 className="mb-2 text-sm font-medium">Спотовые комиссии</h3>
          <div role="region" aria-label="Комиссии реального аккаунта" tabIndex={0} className="overflow-x-auto">
            <table className="w-full text-sm">
              <caption className="sr-only">Персональные комиссии Bybit в процентах</caption>
              <thead><tr>{["Инструмент", "Maker", "Taker"].map((label) => <th scope="col" className={cell} key={label}>{label}</th>)}</tr></thead>
              <tbody>{["BTCUSDT", "ETHUSDT"].map((symbol) => {
                const fee = data.fee_rates.find((item) => item.symbol === symbol);
                return <tr key={symbol}>
                  <th scope="row" className={cell}>{symbol}</th>
                  <td className={`${cell} nums`}>{fee ? `${formatDecimal(multiplyDecimal(fee.maker_fee_rate, "100"))}%` : "Нет данных"}</td>
                  <td className={`${cell} nums`}>{fee ? `${formatDecimal(multiplyDecimal(fee.taker_fee_rate, "100"))}%` : "Нет данных"}</td>
                </tr>;
              })}</tbody>
            </table>
          </div>
        </div>
      </div>
      <div className="mt-4">
        <OrderList orders={data.open_orders} title="Активные заявки Bybit" reliable={reliable} />
        <OrderList orders={data.recent_orders} title="Недавние заявки Bybit" reliable={reliable && data.history_complete} />
        <details className="border-t border-border py-3">
          <summary className="cursor-pointer text-sm font-medium">Исполнения Bybit · {data.executions.length}</summary>
          <div className="mt-3">
            {data.executions.length ? <ExecutionTable items={data.executions} label="Исполнения реального аккаунта" /> : (
              <p className="text-sm text-text-secondary">{reliable && data.executions_complete ? "Исполнений за доступный период нет." : "Отсутствие исполнений за период не подтверждено."}</p>
            )}
          </div>
        </details>
      </div>
      <p className="text-xs text-text-secondary">
        Доступные на бирже заявки и исполнения за последние {data.history_window_days} дней
        {data.history_start && data.history_end ? ` · ${timestamp(data.history_start)} → ${timestamp(data.history_end)}` : ""}.
        {" "}Снимок ограничен 500 записями каждого типа. Отменённые и отклонённые заявки биржа хранит 24 часа.
      </p>
      {!data.history_complete || !data.executions_complete ? (
        <p className="mt-2 text-sm text-warning">История получена частично: отсутствие записей не подтверждает отсутствие операций.</p>
      ) : null}
    </>
  );
}

export function AccountObservationPanel() {
  const resource = useAccountObservation();
  const data = resource.data;
  const enabled = data?.enabled && data.status !== "disabled";
  const reliable = data?.status === "healthy" && !resource.stale;
  return (
    <Panel title="Реальный аккаунт Bybit · только чтение">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="max-w-prose text-sm text-text-secondary">Mainnet · данные биржевого аккаунта. Заявки и исполнения BTCUSDT/ETHUSDT. Отправка заявок отключена. Средства отделены от портфеля робота.</p>
        <button type="button" disabled={resource.notAuthorized || resource.refreshing} onClick={() => void resource.refresh()} className="shrink-0 rounded border border-border px-3 py-2 text-sm">Обновить аккаунт</button>
      </div>
      <ResourceState {...resource} />
      {data && !enabled ? <p className="mt-3 text-sm text-text-secondary">Наблюдение за реальным аккаунтом выключено. Баланс не запрашивается.</p> : null}
      {data && enabled ? (
        <>
          <div className="mt-3 flex flex-wrap gap-2">
            <Badge variant={!resource.restStale ? "positive" : "warning"}>REST: {!data.last_sync ? "снимка нет" : resource.restStale ? "требует сверки" : "актуально"}</Badge>
            <Badge variant={data.private_stream.state === "connected" ? "positive" : "warning"}>Приватный WS: {streamLabels[data.private_stream.state]}</Badge>
          </div>
          <dl className="mt-3 grid gap-x-6 gap-y-2 text-xs text-text-secondary sm:grid-cols-2">
            <div><dt>Последняя REST-сверка</dt><dd className="mt-1 nums">{timestamp(data.last_sync)}</dd></div>
            <div><dt>Последнее сообщение WS</dt><dd className="mt-1 nums">{timestamp(data.private_stream.last_message_at)}</dd></div>
            <div><dt>Последнее событие аккаунта</dt><dd className="mt-1 nums">{data.private_stream.last_event_at ? timestamp(data.private_stream.last_event_at) : "Событий аккаунта ещё нет"}</dd></div>
            <div><dt>Сверка после подключения WS · переподключения: {data.private_stream.reconnects}</dt><dd className="mt-1 nums">{timestamp(data.private_stream.last_resync_at)}</dd></div>
          </dl>
          {!data.last_sync ? (
            <p role="status" className="mt-3 text-sm text-warning">{data.status === "starting" ? "Подключаем реальный аккаунт. Баланс ещё не получен." : "Данные реального аккаунта недоступны. Баланс неизвестен."}</p>
          ) : (
            <>
              {!reliable ? <p role="status" className="mt-3 text-sm text-warning">Неактуально · последний доступный снимок. Состояние аккаунта требует сверки.</p> : null}
              <Snapshot data={data} reliable={reliable} />
            </>
          )}
        </>
      ) : null}
    </Panel>
  );
}
