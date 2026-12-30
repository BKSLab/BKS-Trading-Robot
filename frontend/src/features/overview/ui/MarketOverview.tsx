import { memo } from "react";
import type { MarketResource } from "@/features/market/model/use-market-data";
import type { MarketSymbol, OrderBookData, Ticker } from "@/shared/api/market";
import { MarketEmpty, MarketError, MarketFeedStatus } from "@/features/market/ui/MarketState";
import { compareDecimal, formatDecimal, multiplyDecimal, subtractDecimal } from "@/shared/lib/decimal";
import { Panel } from "@/shared/ui/Panel";

export const MarketOverview = memo(function MarketOverview({ symbol, ticker, book }: { symbol: MarketSymbol; ticker: MarketResource<Ticker>; book: MarketResource<OrderBookData> }) {
  const price = ticker.data;
  const spread = book.data?.asks[0] && book.data?.bids[0] ? subtractDecimal(book.data.asks[0].price, book.data.bids[0].price) : null;
  const direction = price ? compareDecimal(price.price_change_24h, "0") : 0;
  return <Panel title={`Рыночная панель · ${symbol.replace("USDT", "/USDT")}`}>
    <MarketError error={ticker.error} />
    {price ? <>
      <p className="nums break-all text-2xl font-semibold">{formatDecimal(price.last_price)} <span className="text-sm text-text-secondary">USDT</span></p>
      <p className={`nums mt-2 text-sm ${direction > 0 ? "text-positive" : direction < 0 ? "text-negative" : "text-text-secondary"}`}>{direction > 0 ? "↑ +" : direction < 0 ? "↓ " : "Без изменения "}{formatDecimal(multiplyDecimal(price.price_change_24h, "100"))}% за 24ч</p>
      <dl className="mt-4 grid grid-cols-2 gap-3 text-xs">
        <div><dt className="text-text-secondary">Объём за 24ч</dt><dd className="nums mt-1">{formatDecimal(price.volume_24h)} {symbol.replace("USDT", "")}</dd></div>
        <div><dt className="text-text-secondary">Спред</dt><dd className="nums mt-1">{spread === null ? "Не подключено" : `${formatDecimal(spread)} USDT`}</dd></div>
        <div className="col-span-2"><dt className="text-text-secondary">Волатильность</dt><dd className="mt-1">Не подключено</dd></div>
      </dl>
    </> : <MarketEmpty loading={ticker.loading} empty="Не подключено: котировка ещё не получена." />}
    <MarketFeedStatus feed={ticker.feed} />
    <MarketError error={book.error} />
    {book.feed ? <div className="mt-3 border-t border-border pt-2"><p className="text-xs font-semibold text-text-secondary">Источник спреда</p><MarketFeedStatus feed={book.feed} /></div> : null}
  </Panel>;
});
