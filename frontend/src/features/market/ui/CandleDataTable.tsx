import { memo, useId, useState } from "react";
import type { Candle, MarketSymbol } from "@/shared/api/market";
import { formatDecimal } from "@/shared/lib/decimal";
import { utcDateTime } from "@/shared/lib/utc";

const PAGE_SIZE = 25;
export const CandleDataTable = memo(function CandleDataTable({ candles, symbol, timeframe }: { candles: readonly Candle[]; symbol: MarketSymbol; timeframe: string }) {
  const [page, setPage] = useState(0);
  const id = useId();
  const maxPage = Math.max(0, Math.ceil(candles.length / PAGE_SIZE) - 1);
  const currentPage = Math.min(page, maxPage);
  const newestFirst = [...candles].reverse();
  const rows = newestFirst.slice(currentPage * PAGE_SIZE, (currentPage + 1) * PAGE_SIZE);
  return (
    <div className="mt-4">
      <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
        <h3 id={`${id}-title`} className="text-sm font-semibold">Таблица свечей · OHLCV</h3>
        <a href="#market-chart" className="text-xs text-info underline underline-offset-4">К графику</a>
      </div>
      <div tabIndex={0} role="region" aria-labelledby={`${id}-title`} className="max-w-full overflow-x-auto rounded border border-border">
        <table className="w-full text-left text-xs">
          <caption className="sr-only">Свечи {symbol}, {timeframe}, UTC. Точные OHLCV, новые свечи первыми.</caption>
          <thead className="bg-bg-elevated text-text-secondary"><tr>
            {["Время открытия, UTC", "Open", "High", "Low", "Close", "Объём", "Свеча"].map((title) => <th key={title} scope="col" className="whitespace-nowrap px-3 py-2 font-medium">{title}</th>)}
          </tr></thead>
          <tbody className="nums divide-y divide-border">
            {rows.map((candle) => <tr key={candle.open_time}>
              <th scope="row" className="whitespace-nowrap px-3 py-2 font-normal"><time dateTime={candle.open_time}>{utcDateTime(candle.open_time)}</time></th>
              {[candle.open, candle.high, candle.low, candle.close, candle.volume].map((value, index) => <td className="whitespace-nowrap px-3 py-2" key={index}>{formatDecimal(value)}</td>)}
              <td className="whitespace-nowrap px-3 py-2 text-text-secondary">{candle.is_closed ? "Закрыта" : "Формируется"}</td>
            </tr>)}
            {rows.length === 0 ? <tr><td colSpan={7} className="px-3 py-5 text-text-secondary">Нет свечей за выбранный интервал.</td></tr> : null}
          </tbody>
        </table>
      </div>
      <div className="mt-2 flex flex-wrap items-center justify-between gap-2 text-xs text-text-secondary">
        <span className="nums">{rows.length > 0 ? `${currentPage * PAGE_SIZE + 1}–${currentPage * PAGE_SIZE + rows.length}` : "0"} из {candles.length}</span>
        <div className="flex gap-2">
          <button type="button" disabled={currentPage === 0} onClick={() => setPage(currentPage - 1)} className="rounded border border-border px-3 py-2 disabled:opacity-40" aria-label="Более новые свечи">Новее</button>
          <button type="button" disabled={currentPage >= maxPage} onClick={() => setPage(currentPage + 1)} className="rounded border border-border px-3 py-2 disabled:opacity-40" aria-label="Более старые свечи">Старее</button>
        </div>
      </div>
    </div>
  );
});
