import { useMemo, useState } from "react";
import { RefreshCw } from "lucide-react";
import {
  MARKET_SYMBOLS,
  TIMEFRAMES,
  type MarketSymbol,
  type Timeframe,
} from "@/shared/api/market";
import { Panel } from "@/shared/ui/Panel";
import { useMarketData } from "@/features/market/model/use-market-data";
import { CandleChart } from "@/features/market/ui/CandleChart";
import { CandleDataTable } from "@/features/market/ui/CandleDataTable";
import {
  MarketDataMode,
  MarketEmpty,
  MarketError,
  MarketFeedStatus,
} from "@/features/market/ui/MarketState";
import { useDashboardData } from "@/features/overview/model/use-dashboard-data";
import {
  chartExecutions,
  chartOrderLevels,
} from "@/features/overview/model/journal-projection";
import { KpiRow } from "@/features/overview/ui/KpiRow";
import {
  ActiveOrders,
  ProtectionSummary,
} from "@/features/overview/ui/ActiveOrders";
import { EventFlow } from "@/features/overview/ui/EventFlow";
import { MarketOverview } from "@/features/overview/ui/MarketOverview";
import { ChartAnnotations } from "@/features/overview/ui/ChartAnnotations";
import { analysisApi } from "@/shared/api/analysis";
import { portfolioApi } from "@/shared/api/portfolio";
import { contextApi } from "@/shared/api/context";
import { usePrivateResource } from "@/shared/api/use-private-resource";
import { ResourceFreshness, ResourceState } from "@/shared/ui/ResourceState";
import { SafeSourceLink } from "@/features/context/ContextViews";
import { utcDateTime } from "@/shared/lib/utc";

export default function OverviewPage() {
  const [symbol, setSymbol] = useState<MarketSymbol>("BTCUSDT");
  const [interval, setInterval] = useState<Timeframe>("1");
  const market = useMarketData(symbol, interval, 20, { includeTrades: false });
  const dashboard = useDashboardData();
  const summary = usePrivateResource(
    ["portfolio", "summary", { period: "day" }],
    (signal) => portfolioApi.summary({ period: "day" }, signal),
  );
  const context = usePrivateResource(
    ["context", "snapshot", symbol],
    (signal) => contextApi.snapshot(symbol, signal),
  );
  const decisions = usePrivateResource(["decisions", "journal", 0], (signal) =>
    analysisApi.decisions(0, signal),
  );
  const latestDecision = decisions.data?.items.find(
    (decision) => decision.symbol === symbol,
  );
  const timeframe = TIMEFRAMES.find((item) => item.value === interval)!.label;
  const markers = useMemo(
    () =>
      chartExecutions(
        dashboard.data.executions?.items ?? [],
        dashboard.data.trades?.items ?? [],
        symbol,
        market.candles.data ?? [],
      ),
    [
      dashboard.data.executions,
      dashboard.data.trades,
      symbol,
      market.candles.data,
    ],
  );
  const ordersStale = dashboard.orders.state === "stale";
  const levels = useMemo(
    () =>
      ordersStale
        ? []
        : chartOrderLevels(dashboard.data.orders?.items ?? [], symbol),
    [dashboard.data.orders, symbol, ordersStale],
  );
  const refresh = () => {
    market.refresh();
    dashboard.refresh();
    if (!summary.notAuthorized) void summary.refresh();
    if (!context.notAuthorized) void context.refresh();
    if (!decisions.notAuthorized) void decisions.refresh();
  };
  return (
    <div className="mx-auto flex max-w-[1800px] flex-col gap-4">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <h1 className="text-xl font-bold tracking-tight">Обзор</h1>
          <p className="mt-1 text-xs text-text-secondary">
            Рынок и факты журнала · время UTC
          </p>
        </div>
        <button
          type="button"
          onClick={refresh}
          disabled={market.refreshing || dashboard.refreshing}
          className="inline-flex items-center gap-2 rounded border border-border px-3 py-2 text-sm disabled:opacity-40"
        >
          <RefreshCw aria-hidden className="size-4" />
          Обновить обзор
        </button>
      </div>
      <KpiRow
        balances={dashboard.balances}
        summary={summary.data}
        summaryStale={summary.stale}
      />
      <div className="grid min-w-0 grid-cols-1 gap-4 xl:grid-cols-12">
        <div className="min-w-0 xl:col-span-8">
          <Panel title="График выбранной пары">
            <div className="mb-4 flex flex-wrap items-end gap-3">
              <label
                htmlFor="overview-symbol"
                className="flex flex-col gap-1 text-xs text-text-secondary"
              >
                Инструмент
                <select
                  id="overview-symbol"
                  value={symbol}
                  onChange={(event) =>
                    setSymbol(event.target.value as MarketSymbol)
                  }
                  className="min-h-10 rounded border border-border bg-bg-elevated px-3 py-2 text-sm text-text-primary"
                >
                  {MARKET_SYMBOLS.map((item) => (
                    <option key={item} value={item}>
                      {item.replace("USDT", "/USDT")}
                    </option>
                  ))}
                </select>
              </label>
              <label
                htmlFor="overview-timeframe"
                className="flex flex-col gap-1 text-xs text-text-secondary"
              >
                Таймфрейм
                <select
                  id="overview-timeframe"
                  value={interval}
                  onChange={(event) =>
                    setInterval(event.target.value as Timeframe)
                  }
                  className="min-h-10 rounded border border-border bg-bg-elevated px-3 py-2 text-sm text-text-primary"
                >
                  {TIMEFRAMES.map((item) => (
                    <option key={item.value} value={item.value}>
                      {item.label}
                    </option>
                  ))}
                </select>
              </label>
              <div className="ml-auto">
                <MarketDataMode mode={market.mode} />
              </div>
            </div>
            <MarketError error={market.candles.error} />
            {market.candles.data?.length ? (
              <CandleChart
                key={`overview-chart:${symbol}:${interval}`}
                candles={market.candles.data}
                label={`${symbol}, ${timeframe}`}
                markers={markers}
                levels={levels}
              />
            ) : (
              <MarketEmpty
                loading={market.candles.loading}
                empty="Нет свечей за выбранный интервал. История ещё не загружена в backend."
              />
            )}
            <CandleDataTable
              key={`overview-table:${symbol}:${interval}`}
              candles={market.candles.data ?? []}
              symbol={symbol}
              timeframe={timeframe}
            />
            <ChartAnnotations
              markers={markers}
              levels={levels}
              fills={dashboard.data.executions?.items ?? []}
            />
            {dashboard.executions.state === "not_authorized" ? (
              <p className="mt-3 text-xs text-warning">
                Отметки исполнений не подключены: нет доступа к журналу.
              </p>
            ) : null}
            <MarketFeedStatus feed={market.candles.feed} />
          </Panel>
        </div>
        <div className="min-w-0 xl:col-span-4">
          <MarketOverview
            symbol={symbol}
            ticker={market.ticker}
            book={market.orderbook}
          />
        </div>
        <div className="min-w-0 xl:col-span-5">
          <Panel title="Что делает робот сейчас">
            <p className="mb-3 text-sm text-text-secondary">
              Торговый статус неизвестен: самостоятельная стратегия не
              подключена. Готовность runtime не означает торговую активность.
            </p>
            <ResourceState {...decisions} />
            {latestDecision ? (
              <>
                <p className="text-sm font-semibold text-warning">
                  Последняя запись: NO_TRADE · MOCK / STUB · исполнение
                  запрещено
                </p>
                <p className="mt-2 text-xs text-text-secondary">
                  {utcDateTime(latestDecision.created_at)} ·{" "}
                  {latestDecision.strategy_version}
                </p>
                <p className="mt-2 text-xs">
                  {latestDecision.reason_codes.join(" · ")}
                </p>
                <a
                  className="mt-3 inline-block break-all text-xs text-info underline"
                  href={`/decisions?id=${encodeURIComponent(latestDecision.decision_id)}`}
                >
                  Открыть решение {latestDecision.decision_id}
                </a>
              </>
            ) : decisions.data ? (
              <p className="text-sm text-text-secondary">
                Решений выбранной пары среди последних 50 записей нет.
              </p>
            ) : null}
            <ResourceFreshness data={decisions.data} stale={decisions.stale} />
          </Panel>
        </div>
        <div className="min-w-0 xl:col-span-7">
          <ActiveOrders resource={dashboard.orders} />
        </div>
        <div className="min-w-0 xl:col-span-6">
          <ProtectionSummary resource={dashboard.orders} />
        </div>
        <div className="min-w-0 xl:col-span-6">
          <Panel title="Новостная сводка">
            <ResourceState {...context} />
            {context.data?.snapshot ? (
              <>
                <p className="text-sm leading-relaxed">
                  {context.data.snapshot.payload.narrative.slice(0, 600) ||
                    "Сводка не предоставлена"}
                </p>
                <p className="mt-2 text-xs text-text-secondary">
                  Снимок #{context.data.snapshot.id} · граница знаний{" "}
                  {utcDateTime(context.data.snapshot.as_of)} · годен до{" "}
                  {utcDateTime(context.data.snapshot.valid_until)}
                </p>
                <ul className="mt-3 space-y-2 text-xs">
                  {context.data.snapshot.payload.recent_events
                    .slice(0, 3)
                    .map((item) => (
                      <li key={item.event.id}>
                        {item.event.title}
                        {item.evidence[0] ? (
                          <>
                            {" "}
                            ·{" "}
                            <SafeSourceLink
                              url={item.evidence[0].url}
                              label="Источник"
                            />
                          </>
                        ) : null}
                      </li>
                    ))}
                </ul>
              </>
            ) : context.data ? (
              <p className="text-sm text-text-secondary">
                Контекст ещё не сформирован.
              </p>
            ) : null}
            <ResourceFreshness
              data={context.data}
              stale={
                context.stale ||
                context.data?.status === "stale" ||
                (context.data?.snapshot
                  ? Date.parse(context.data.snapshot.valid_until) <=
                    context.referenceTime
                  : false)
              }
            />
          </Panel>
        </div>
        <div className="min-w-0 xl:col-span-12">
          <EventFlow
            decisions={decisions.data?.items}
            orders={dashboard.orders}
            executions={dashboard.executions}
            trades={dashboard.trades}
          />
        </div>
      </div>
    </div>
  );
}
