import { memo, useId, useMemo, useState } from "react";
import { RefreshCw } from "lucide-react";
import type { MarketResource } from "@/features/market/model/use-market-data";
import type { MarketSymbol, PublicTrade } from "@/shared/api/market";
import { compareDecimal, formatDecimal, multiplyDecimal } from "@/shared/lib/decimal";
import { utcTime } from "@/shared/lib/utc";
import { Panel } from "@/shared/ui/Panel";
import { MarketEmpty, MarketError, MarketFeedStatus } from "@/features/market/ui/MarketState";

export const RecentTrades = memo(function RecentTrades({ symbol, resource, onRefresh }: {
  symbol: MarketSymbol; resource: MarketResource<PublicTrade[]>; onRefresh: () => void;
}) {
  const filterId = useId();
  const [largeOnly, setLargeOnly] = useState(false);
  const [minimum, setMinimum] = useState("10000");
  const validMinimum = /^(?:0|[1-9]\d{0,19})(?:\.\d{1,8})?$/.test(minimum);
  const prints = useMemo(() => (resource.data ?? []).map((trade) => ({ trade, notional: multiplyDecimal(trade.price, trade.qty) }))
    .filter(({ notional }) => !largeOnly || (validMinimum && compareDecimal(notional, minimum) >= 0)), [resource.data, largeOnly, validMinimum, minimum]);
  return (
    <Panel title="Публичные сделки">
      <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
        <label className="flex items-center gap-2"><input type="checkbox" checked={largeOnly} onChange={(event) => setLargeOnly(event.target.checked)} className="size-4 accent-info" />Только крупные принты</label>
        <button type="button" onClick={onRefresh} disabled={resource.loading} className="inline-flex items-center gap-1.5 rounded border border-border px-2 py-2 disabled:opacity-40" aria-label="Обновить снимок публичных сделок">
          <RefreshCw aria-hidden className="size-3" />Обновить снимок
        </button>
      </div>
      <div className="mt-3 flex flex-wrap items-center gap-2 text-xs text-text-secondary">
        <label htmlFor={filterId}>Минимальный объём, USDT</label>
        <input id={filterId} type="text" inputMode="decimal" value={minimum} disabled={!largeOnly} onChange={(event) => setMinimum(event.target.value)}
          maxLength={29} aria-invalid={largeOnly && !validMinimum} aria-describedby={largeOnly && !validMinimum ? `${filterId}-error` : undefined}
          className="nums w-28 rounded border border-border bg-bg-elevated px-2 py-2 text-text-primary disabled:opacity-40" />
      </div>
      {largeOnly && !validMinimum ? <p id={`${filterId}-error`} role="alert" className="mt-2 text-xs text-warning">Введите число от 0, дробная часть через точку.</p> : null}
      <MarketError error={resource.error} />
      {resource.data ? (
        <div tabIndex={0} role="region" aria-label="Лента публичных сделок" aria-live="off" className="mt-3 max-h-96 overflow-auto rounded border border-border">
          <table className="w-full text-left text-xs">
            <caption className="sr-only">Последние публичные сделки {symbol}, новые первыми. Время UTC.</caption>
            <thead className="bg-bg-elevated text-text-secondary"><tr>
              {["Время, UTC", "Сторона", "Цена, USDT", `Объём, ${symbol.replace("USDT", "")}`, "Сумма, USDT"].map((title) => <th scope="col" key={title} className="whitespace-nowrap px-2 py-2 font-normal">{title}</th>)}
            </tr></thead>
            <tbody className="nums divide-y divide-border/50">
              {prints.map(({ trade, notional }) => <tr key={trade.trade_id}>
                <th scope="row" className="whitespace-nowrap px-2 py-2 font-normal"><time dateTime={trade.exchange_time}>{utcTime(trade.exchange_time, true)}</time></th>
                <td className={`whitespace-nowrap px-2 py-2 ${trade.side === "Buy" ? "text-positive" : "text-negative"}`}>{trade.side === "Buy" ? "↑ Покупка" : "↓ Продажа"}</td>
                <td className="whitespace-nowrap px-2 py-2">{formatDecimal(trade.price)}</td>
                <td className="whitespace-nowrap px-2 py-2">{formatDecimal(trade.qty)}</td>
                <td className="whitespace-nowrap px-2 py-2">{formatDecimal(notional)}</td>
              </tr>)}
              {prints.length === 0 ? <tr><td colSpan={5} className="px-3 py-5 text-text-secondary">{largeOnly ? "Нет сделок по выбранному фильтру." : "Публичных сделок пока нет."}</td></tr> : null}
            </tbody>
          </table>
        </div>
      ) : <MarketEmpty loading={resource.loading} empty="Лента сделок не подключена. Обновите снимок после запуска backend." />}
      <p className="mt-2 text-xs text-text-secondary">Последние {resource.data?.length ?? 0} принтов. Это публичные сделки рынка.</p>
      <MarketFeedStatus feed={resource.feed} />
    </Panel>
  );
});
