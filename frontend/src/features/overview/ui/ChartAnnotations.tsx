import type { ChartExecutionMarker, ChartPriceLevel } from "@/features/market/model/chart-overlays";
import type { Execution } from "@/shared/api/trading";
import { formatDecimal } from "@/shared/lib/decimal";
import { utcDateTime } from "@/shared/lib/utc";

export function ChartAnnotations({ markers, levels, fills }: { markers: readonly ChartExecutionMarker[]; levels: readonly ChartPriceLevel[]; fills: readonly Execution[] }) {
  if (markers.length === 0 && levels.length === 0) return null;
  return <details className="mt-4 rounded border border-border p-3">
    <summary className="cursor-pointer text-sm font-semibold">Исполнения и уровни на графике</summary>
    {markers.length > 0 ? <div className="mt-3 overflow-x-auto"><table className="w-full text-left text-xs">
      <caption className="mb-2 text-left font-medium">Подтверждённые исполнения на графике, UTC</caption>
      <thead className="text-text-secondary"><tr>{["execId", "Время", "Метка", "Количество", "Цена, USDT"].map((label) => <th key={label} scope="col" className="px-2 py-2">{label}</th>)}</tr></thead>
      <tbody className="nums divide-y divide-border">{markers.map((marker) => {
        const fill = fills.find((entry) => entry.exec_id === marker.id)!;
        return <tr key={marker.id}><th scope="row" className="break-all px-2 py-2 font-normal">{fill.exec_id}</th><td className="whitespace-nowrap px-2 py-2"><time dateTime={fill.exchange_time}>{utcDateTime(fill.exchange_time)}</time></td><td className="px-2 py-2">{marker.label}</td><td className="px-2 py-2">{formatDecimal(fill.qty)}</td><td className="px-2 py-2">{formatDecimal(fill.price)}</td></tr>;
      })}</tbody>
    </table></div> : null}
    {levels.length > 0 ? <ul aria-label="Уровни на графике" className="mt-3 space-y-2 text-xs">{levels.map((level) => <li key={level.id} className="nums">{level.label}: {formatDecimal(level.price)} USDT</li>)}</ul> : null}
    {levels.some((level) => level.kind === "requested-protection") ? <p className="mt-2 text-xs text-warning">Запрошенные TP/SL не означают подтверждённую защиту.</p> : null}
  </details>;
}
