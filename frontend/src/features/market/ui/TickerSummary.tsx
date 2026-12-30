import { memo } from "react";
import type { MarketResource } from "@/features/market/model/use-market-data";
import type { MarketSymbol, Ticker } from "@/shared/api/market";
import { compareDecimal, formatDecimal, multiplyDecimal } from "@/shared/lib/decimal";
import { Panel } from "@/shared/ui/Panel";
import { MarketEmpty, MarketError, MarketFeedStatus } from "@/features/market/ui/MarketState";

export const TickerSummary = memo(function TickerSummary({ symbol, resource }: { symbol: MarketSymbol; resource: MarketResource<Ticker> }) {
  const ticker = resource.data;
  const direction = ticker ? compareDecimal(ticker.price_change_24h, "0") : 0;
  return (
    <Panel title={`Котировка ${symbol.replace("USDT", "/USDT")}`}>
      <MarketError error={resource.error} />
      {ticker ? (
        <>
          <div className="flex flex-wrap items-baseline gap-x-4 gap-y-2">
            <p className="nums break-all text-3xl font-semibold tracking-tight">{formatDecimal(ticker.last_price)} <span className="text-sm font-normal text-text-secondary">USDT</span></p>
            <p className={`nums text-sm font-medium ${direction > 0 ? "text-positive" : direction < 0 ? "text-negative" : "text-text-secondary"}`}>
              {direction > 0 ? "↑ +" : direction < 0 ? "↓ " : "Без изменения "}{formatDecimal(multiplyDecimal(ticker.price_change_24h, "100"))}%<span className="ml-1 text-text-secondary">за 24ч</span>
            </p>
          </div>
          <dl className="mt-4 grid grid-cols-2 gap-x-6 gap-y-3 text-sm sm:grid-cols-4">
            {[
              ["Объём за 24ч", `${formatDecimal(ticker.volume_24h)} ${symbol.replace("USDT", "")}`],
              ["Оборот за 24ч", `${formatDecimal(ticker.turnover_24h)} USDT`],
              ["Максимум за 24ч", formatDecimal(ticker.high_price_24h)],
              ["Минимум за 24ч", formatDecimal(ticker.low_price_24h)],
            ].map(([label, value]) => <div key={label}><dt className="text-xs text-text-secondary">{label}</dt><dd className="nums mt-1 break-all font-medium">{value}</dd></div>)}
          </dl>
        </>
      ) : <MarketEmpty loading={resource.loading} empty="Котировка не подключена. Обновите снимок после запуска backend." />}
      <MarketFeedStatus feed={resource.feed} />
    </Panel>
  );
});
