import { memo, useId, useMemo } from "react";
import { RefreshCw } from "lucide-react";
import type { MarketResource } from "@/features/market/model/use-market-data";
import type { MarketSymbol, OrderBookData } from "@/shared/api/market";
import { addDecimal, compareDecimal, formatDecimal, subtractDecimal } from "@/shared/lib/decimal";
import { Panel } from "@/shared/ui/Panel";
import { MarketEmpty, MarketError, MarketFeedStatus } from "@/features/market/ui/MarketState";

type Level = OrderBookData["bids"][number];
function levelsWithDepth(levels: readonly Level[], depth: number) {
  let cumulative = "0";
  return levels.slice(0, depth).map((level) => {
    cumulative = addDecimal(cumulative, level.qty);
    return { ...level, cumulative };
  });
}

function BookSide({ levels, side, symbol }: { levels: ReturnType<typeof levelsWithDepth>; side: "bid" | "ask"; symbol: MarketSymbol }) {
  const captionId = useId();
  const total = Number(levels.at(-1)?.cumulative ?? "0");
  const base = symbol.replace("USDT", "");
  return (
    <div tabIndex={0} role="region" aria-labelledby={captionId} className="min-w-0 overflow-x-auto">
      <table className="w-full text-right text-xs">
        <caption id={captionId} className={`py-2 text-left font-semibold ${side === "bid" ? "text-positive" : "text-negative"}`}>
          {side === "bid" ? "Покупатели · BID ↓" : "Продавцы · ASK ↑"}
          <span className="sr-only"> {symbol}, {levels.length} уровней</span>
        </caption>
        <thead className="text-text-secondary"><tr>
          <th scope="col" className="px-2 py-2 text-left font-normal">Цена, USDT</th>
          <th scope="col" className="px-2 py-2 font-normal">Объём, {base}</th>
          <th scope="col" className="px-2 py-2 font-normal">Глубина, {base}</th>
        </tr></thead>
        <tbody className="nums divide-y divide-border/50">
          {levels.map((level) => <tr key={level.price}>
            <th scope="row" className={`relative whitespace-nowrap px-2 py-1.5 text-left font-medium ${side === "bid" ? "text-positive" : "text-negative"}`}>
              <span aria-hidden className={`absolute inset-y-0 left-0 ${side === "bid" ? "bg-positive/10" : "bg-negative/10"}`} style={{ width: `${total > 0 && Number.isFinite(total) ? Math.min(100, Number(level.cumulative) / total * 100) : 0}%` }} />
              <span className="relative">{formatDecimal(level.price)}</span>
            </th>
            <td className="whitespace-nowrap px-2 py-1.5">{formatDecimal(level.qty)}</td>
            <td className="whitespace-nowrap px-2 py-1.5 text-text-secondary">{formatDecimal(level.cumulative)}</td>
          </tr>)}
          {levels.length === 0 ? <tr><td colSpan={3} className="px-2 py-4 text-left text-text-secondary">Нет уровней.</td></tr> : null}
        </tbody>
      </table>
    </div>
  );
}

export const OrderBook = memo(function OrderBook({ symbol, depth, onDepthChange, resource, onRefresh }: {
  symbol: MarketSymbol; depth: number; onDepthChange: (depth: number) => void;
  resource: MarketResource<OrderBookData>; onRefresh: () => void;
}) {
  const depthId = useId();
  const book = resource.data;
  const bids = useMemo(() => levelsWithDepth(book?.bids ?? [], depth), [book, depth]);
  const asks = useMemo(() => levelsWithDepth(book?.asks ?? [], depth), [book, depth]);
  const spread = bids[0] && asks[0] ? subtractDecimal(asks[0].price, bids[0].price) : null;
  return (
    <Panel title="Стакан">
      <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
        <label htmlFor={depthId} className="flex items-center gap-2 text-text-secondary">Глубина
          <select id={depthId} value={depth} onChange={(event) => onDepthChange(Number(event.target.value))} className="rounded border border-border bg-bg-elevated px-2 py-2 text-text-primary">
            {[10, 20, 50].map((value) => <option value={value} key={value}>{value} уровней</option>)}
          </select>
        </label>
        <button type="button" onClick={onRefresh} disabled={resource.loading} className="inline-flex items-center gap-1.5 rounded border border-border px-2 py-2 disabled:opacity-40" aria-label="Обновить снимок стакана">
          <RefreshCw aria-hidden className="size-3" />Обновить снимок
        </button>
      </div>
      <MarketError error={resource.error} />
      {book ? (
        <div aria-live="off">
          <p className="nums mt-3 border-y border-border py-2 text-sm">
            Спред: <strong>{spread === null ? "—" : `${formatDecimal(spread)} USDT`}</strong>
            {spread !== null && compareDecimal(spread, "0") < 0 ? <span className="ml-2 text-warning">Пересечённый стакан</span> : null}
          </p>
          <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-1 2xl:grid-cols-2">
            <BookSide side="bid" symbol={symbol} levels={bids} />
            <BookSide side="ask" symbol={symbol} levels={asks} />
          </div>
          <p className="mt-2 text-xs text-text-secondary">Показано {bids.length} bid / {asks.length} ask из выбранных {depth}. Поток передаёт ограниченный снимок.</p>
        </div>
      ) : <MarketEmpty loading={resource.loading} empty="Стакан не подключён. Обновите снимок после запуска backend." />}
      <MarketFeedStatus feed={resource.feed} />
    </Panel>
  );
});
