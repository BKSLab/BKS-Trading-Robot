import { memo } from "react";
import type { DashboardBalances } from "@/features/overview/model/use-dashboard-data";
import {
  DashboardFreshness,
  DashboardState,
} from "@/features/overview/ui/DashboardState";
import { formatDecimal } from "@/shared/lib/decimal";
import { Panel } from "@/shared/ui/Panel";
import type { PortfolioSummary } from "@/shared/api/portfolio";

const UNAVAILABLE = [
  ["Equity", "Оценка всех активов в USDT не получена"],
  ["Реализованный PnL за день", "Нет сводного результата за день"],
  ["Нереализованный PnL", "Оценка открытых позиций не получена"],
  ["Количество сделок", "Полный счётчик сделок не получен"],
  ["Комиссия", "Итог по комиссиям не получен"],
  ["Макс. дневная просадка", "Дневная просадка не получена"],
];
export const KpiRow = memo(function KpiRow({
  balances,
  summary,
  summaryStale,
}: {
  balances: DashboardBalances;
  summary?: PortfolioSummary;
  summaryStale?: boolean;
}) {
  const usdt = balances.data?.items.find((balance) => balance.asset === "USDT");
  const values: Record<string, string | null> = {
    Equity: summary?.equity_usdt ?? null,
    "Реализованный PnL за день": summary?.realized_pnl ?? null,
    "Количество сделок": summary ? String(summary.closed_trades) : null,
    Комиссия: summary?.fees_paid_usdt ?? null,
    "Макс. дневная просадка": summary?.max_drawdown_pct ?? null,
  };
  const metric = ([title, detail]: readonly string[]) => (
    <div key={title}>
      <dt className="text-xs text-text-secondary">{title}</dt>
      <dd
        className={`nums mt-2 text-sm font-semibold ${summaryStale && values[title] !== null ? "text-warning" : ""}`}
      >
        {values[title] != null
          ? `${formatDecimal(values[title])}${title.includes("просадка") ? "%" : title === "Количество сделок" ? "" : " USDT"}`
          : "Не подключено"}
      </dd>
      <dd className="mt-1 text-xs text-text-secondary">
        {values[title] != null
          ? `${summaryStale ? "Неактуально · " : ""}${title === "Количество сделок" ? "Закрытые циклы за день UTC" : "closed_cycles_v1 · день UTC"}`
          : detail}
      </dd>
    </div>
  );
  return (
    <Panel title="Показатели счёта">
      <dl className="grid gap-x-5 gap-y-5 sm:grid-cols-2 lg:grid-cols-4 2xl:grid-cols-7">
        {metric(UNAVAILABLE[0])}
        <div>
          <dt className="text-xs text-text-secondary">Свободно USDT</dt>
          <dd
            className={`nums mt-2 text-lg font-semibold ${balances.state === "stale" ? "text-warning" : ""}`}
          >
            {balances.state === "loading"
              ? "Загрузка…"
              : usdt
                ? `${formatDecimal(usdt.free)} USDT`
                : "Не подключено"}
          </dd>
          <dd className="mt-1 text-xs text-text-secondary">
            {balances.state === "not_authorized"
              ? "Требуется вход администратора"
              : balances.state === "stale"
                ? "Неактуальный остаток"
                : usdt
                  ? "Свободный остаток по счёту"
                  : "Остаток USDT не получен"}
          </dd>
        </div>
        {UNAVAILABLE.slice(1).map(metric)}
      </dl>
      <DashboardState
        resource={balances}
        empty="Счёт не содержит полученных остатков."
      />
      <DashboardFreshness resource={balances} />
      {summary && !summary.fees_complete ? (
        <p className="mt-2 text-xs text-warning">
          Комиссии в USDT неполны. Неоценённые комиссии не заменены нулём.
        </p>
      ) : null}
    </Panel>
  );
});
