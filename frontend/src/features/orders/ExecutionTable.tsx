import { useState } from "react";
import type { Execution } from "@/shared/api/trading";
import { formatDecimal } from "@/shared/lib/decimal";
import { utcDateTime } from "@/shared/lib/utc";
const cell = "border-b border-border px-3 py-2 text-left align-top";
function money(value: string) {
  return formatDecimal(value);
}
export function ExecutionTable({
  items,
  label = "Таблица исполнений",
}: {
  items: Execution[];
  label?: string;
}) {
  const [page, setPage] = useState(0);
  const unique = [
    ...new Map(items.map((item) => [item.exec_id, item])).values(),
  ];
  const lastPage = Math.max(0, Math.ceil(unique.length / 50) - 1);
  const current = Math.min(page, lastPage);
  return (
    <div
      role="region"
      aria-label={label}
      tabIndex={0}
      className="overflow-x-auto"
    >
      <table className="w-full text-sm">
        <caption className="sr-only">
          Подтверждённые исполнения, время UTC
        </caption>
        <thead>
          <tr>
            {[
              "Время UTC",
              "Инструмент",
              "Сторона",
              "Объём",
              "Цена",
              "Комиссия",
              "execId / ордер",
            ].map((title) => (
              <th scope="col" className={cell} key={title}>
                {title}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {unique.slice(current * 50, current * 50 + 50).map((fill) => (
            <tr key={fill.exec_id}>
              <td className={cell}>{utcDateTime(fill.exchange_time)}</td>
              <td className={cell}>{fill.symbol}</td>
              <td className={cell}>
                {fill.side === "Buy" ? "↑ Покупка" : "↓ Продажа"}
              </td>
              <td className={`${cell} nums`}>{money(fill.qty)}</td>
              <td className={`${cell} nums`}>{money(fill.price)}</td>
              <td className={`${cell} nums`}>
                {money(fill.fee)} {fill.fee_asset}
              </td>
              <td className={`${cell} break-all`}>
                {fill.exec_id}
                <span className="block text-xs text-text-secondary">
                  {fill.order_link_id ?? fill.order_id ?? "Нет связи"}
                </span>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {unique.length > 50 ? (
        <div className="my-3 flex flex-wrap gap-3 text-sm">
          <button
            type="button"
            disabled={current === 0}
            onClick={() => setPage(current - 1)}
          >
            Предыдущие исполнения
          </button>
          <span>
            {current + 1} / {lastPage + 1}
          </span>
          <button
            type="button"
            disabled={current === lastPage}
            onClick={() => setPage(current + 1)}
          >
            Следующие исполнения
          </button>
        </div>
      ) : null}
    </div>
  );
}
