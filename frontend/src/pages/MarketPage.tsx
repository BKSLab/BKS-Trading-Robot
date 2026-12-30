import { useState } from "react";
import { RefreshCw } from "lucide-react";
import { MARKET_SYMBOLS, TIMEFRAMES, type MarketSymbol, type Timeframe } from "@/shared/api/market";
import { Panel } from "@/shared/ui/Panel";
import { useMarketData } from "@/features/market/model/use-market-data";
import { CandleChart } from "@/features/market/ui/CandleChart";
import { CandleDataTable } from "@/features/market/ui/CandleDataTable";
import { MarketDataMode, MarketEmpty, MarketError, MarketFeedStatus } from "@/features/market/ui/MarketState";
import { OrderBook } from "@/features/market/ui/OrderBook";
import { RecentTrades } from "@/features/market/ui/RecentTrades";
import { TickerSummary } from "@/features/market/ui/TickerSummary";

export default function MarketPage() {
  const [symbol, setSymbol] = useState<MarketSymbol>("BTCUSDT");
  const [interval, setInterval] = useState<Timeframe>("1");
  const [depth, setDepth] = useState(20);
  const data = useMarketData(symbol, interval, depth);
  const timeframe = TIMEFRAMES.find((item) => item.value === interval)!.label;
  return (
    <div className="mx-auto flex max-w-[1800px] flex-col gap-4">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div><h1 className="text-xl font-bold tracking-tight">Рынок</h1><p className="mt-1 text-xs text-text-secondary">Spot · публичные данные · время UTC</p></div>
        <MarketDataMode mode={data.mode} />
      </div>
      <div className="flex flex-wrap items-end gap-3 rounded-lg border border-border bg-bg-panel p-3">
        <label htmlFor="market-symbol" className="flex flex-col gap-1.5 text-xs text-text-secondary">Инструмент
          <select id="market-symbol" value={symbol} onChange={(event) => setSymbol(event.target.value as MarketSymbol)} className="min-h-10 rounded border border-border bg-bg-elevated px-3 py-2 text-sm font-semibold text-text-primary">
            {MARKET_SYMBOLS.map((item) => <option value={item} key={item}>{item.replace("USDT", "/USDT")}</option>)}
          </select>
        </label>
        <label htmlFor="market-timeframe" className="flex flex-col gap-1.5 text-xs text-text-secondary">Таймфрейм
          <select id="market-timeframe" value={interval} onChange={(event) => setInterval(event.target.value as Timeframe)} className="min-h-10 rounded border border-border bg-bg-elevated px-3 py-2 text-sm text-text-primary">
            {TIMEFRAMES.map((item) => <option value={item.value} key={item.value}>{item.label}</option>)}
          </select>
        </label>
        <button type="button" onClick={data.refresh} disabled={data.refreshing} className="ml-auto inline-flex min-h-10 items-center gap-2 rounded border border-border px-3 py-2 text-sm disabled:opacity-40">
          <RefreshCw className="size-4" aria-hidden />Обновить снимок
        </button>
      </div>
      <TickerSummary symbol={symbol} resource={data.ticker} />
      <div className="grid min-w-0 gap-4 xl:grid-cols-[minmax(0,1.65fr)_minmax(0,1fr)]">
        <div className="min-w-0">
          <Panel title={`Свечи ${symbol.replace("USDT", "/USDT")} · ${timeframe}`}>
            <MarketError error={data.candles.error} />
            {data.candles.data?.length ? <CandleChart key={`chart:${symbol}:${interval}`} candles={data.candles.data} label={`${symbol}, ${timeframe}`} />
              : <MarketEmpty loading={data.candles.loading} empty="Нет свечей за выбранный интервал. История ещё не загружена в backend." />}
            <CandleDataTable key={`table:${symbol}:${interval}`} candles={data.candles.data ?? []} symbol={symbol} timeframe={timeframe} />
            <MarketFeedStatus feed={data.candles.feed} />
          </Panel>
        </div>
        <div className="flex min-w-0 flex-col gap-4">
          <OrderBook symbol={symbol} depth={depth} onDepthChange={setDepth} resource={data.orderbook} onRefresh={data.refreshBook} />
          <RecentTrades key={symbol} symbol={symbol} resource={data.trades} onRefresh={data.refreshTrades} />
        </div>
      </div>
    </div>
  );
}
