import { useState, type FormEvent } from "react";
import {
  portfolioApi,
  type PortfolioPeriod,
  type PortfolioSummary,
} from "@/shared/api/portfolio";
import { usePrivateResource } from "@/shared/api/use-private-resource";
import { formatDecimal, multiplyDecimal } from "@/shared/lib/decimal";
import { csvDocument, downloadCsv } from "@/shared/lib/csv";
import { utcDateTime } from "@/shared/lib/utc";
import { Panel } from "@/shared/ui/Panel";
import { ResourceFreshness, ResourceState } from "@/shared/ui/ResourceState";
import { EquityChart } from "@/features/portfolio/EquityChart";
import { AccountObservationPanel } from "@/features/portfolio/AccountObservationPanel";

function amount(value: string | null) {
  return value === null ? "Не определено" : formatDecimal(value);
}
function exportSummary(data: PortfolioSummary) {
  downloadCsv(
    `portfolio-${data.environment}-${data.start.slice(0, 10)}.csv`,
    csvDocument([
      [
        "method",
        data.method,
        "environment",
        data.environment,
        "start_utc",
        data.start,
        "end_utc_exclusive",
        data.end,
      ],
      [
        "realized_pnl_usdt",
        data.realized_pnl,
        "fees_paid_usdt",
        data.fees_paid_usdt,
        "fees_complete",
        String(data.fees_complete),
        "history_complete",
        String(data.history_complete),
      ],
      [
        "equity_usdt",
        data.equity_usdt,
        "closed_trades",
        data.closed_trades,
        "win_rate",
        data.win_rate,
        "average_win_usdt",
        data.average_win,
        "average_loss_usdt",
        data.average_loss,
        "profit_factor",
        data.profit_factor,
        "max_drawdown_pct",
        data.max_drawdown_pct,
      ],
      ["asset", "free", "locked", "value_usdt", "price_time_utc", "is_stale"],
      ...data.balances.map((balance) => [
        balance.asset,
        balance.free,
        balance.locked,
        balance.value_usdt,
        balance.price_time,
        String(balance.is_stale),
      ]),
      ["time_utc", "equity_usdt", "drawdown_pct"],
      ...data.equity_curve.map((point) => [
        point.time,
        point.equity_usdt,
        point.drawdown_pct,
      ]),
    ]),
  );
}
export default function PortfolioPage() {
  const [period, setPeriod] = useState<PortfolioPeriod>({ period: "day" });
  const [custom, setCustom] = useState(false);
  const [validation, setValidation] = useState("");
  const resource = usePrivateResource(
    ["portfolio", "summary", period],
    (signal) => portfolioApi.summary(period, signal),
  );
  const data = resource.data;
  function apply(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const values = new FormData(event.currentTarget);
    const start = Date.parse(`${values.get("start")}:00Z`),
      end = Date.parse(`${values.get("end")}:00Z`);
    if (
      !Number.isFinite(start) ||
      !Number.isFinite(end) ||
      end <= start ||
      end - start > 90 * 86_400_000
    ) {
      setValidation("Укажите начало и конец UTC: от 1 минуты до 90 дней.");
      return;
    }
    setValidation("");
    setPeriod({
      period: "custom",
      start: new Date(start).toISOString(),
      end: new Date(end).toISOString(),
    });
  }
  const metrics = data
    ? [
        ["Стоимость счёта, USDT", amount(data.equity_usdt)],
        ["Реализованный PnL USDT", amount(data.realized_pnl)],
        ["Комиссии USDT", amount(data.fees_paid_usdt)],
        ["Закрытые сделки", String(data.closed_trades)],
        [
          "Win rate",
          data.win_rate === null
            ? "Не определено"
            : `${formatDecimal(multiplyDecimal(data.win_rate, "100"))}%`,
        ],
        ["Средний выигрыш USDT", amount(data.average_win)],
        ["Средний проигрыш USDT", amount(data.average_loss)],
        ["Profit factor", amount(data.profit_factor)],
        ["Макс. drawdown %", amount(data.max_drawdown_pct)],
      ]
    : [];
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <h1 className="text-xl font-semibold">Портфель и PnL</h1>
        <div className="flex flex-wrap gap-2">
          <button
            type="button"
            disabled={resource.notAuthorized || resource.refreshing}
            onClick={() => void resource.refresh()}
            className="rounded border border-border px-3 py-2 text-sm"
          >
            Обновить портфель
          </button>
          <button
            type="button"
            disabled={!data}
            onClick={() => data && exportSummary(data)}
            className="rounded border border-border px-3 py-2 text-sm"
          >
            Экспорт CSV
          </button>
        </div>
      </div>
      <AccountObservationPanel />
      <p className="text-sm font-medium">
        Портфель робота{data ? ` · ${data.environment.toUpperCase()}` : ""}
        {data?.environment === "paper" ? " · виртуальные средства" : ""}
      </p>
      <label className="flex flex-wrap items-center gap-2 text-sm">
        Период
        <select
          value={custom ? "custom" : period.period}
          onChange={(event) => {
            const value = event.target.value;
            setCustom(value === "custom");
            setValidation("");
            if (value !== "custom")
              setPeriod({ period: value as "day" | "7d" | "30d" });
          }}
          className="rounded border border-border bg-bg-base px-3 py-2"
        >
          <option value="day">Сегодня UTC</option>
          <option value="7d">7 дней</option>
          <option value="30d">30 дней</option>
          <option value="custom">Произвольный</option>
        </select>
      </label>
      {custom ? (
        <form
          onSubmit={apply}
          className="flex flex-wrap items-end gap-3 text-sm"
        >
          <label className="grid gap-1">
            Начало UTC
            <input
              name="start"
              type="datetime-local"
              required
              className="max-w-full rounded border border-border bg-bg-base px-2 py-1"
            />
          </label>
          <label className="grid gap-1">
            Конец UTC, не включительно
            <input
              name="end"
              type="datetime-local"
              required
              className="max-w-full rounded border border-border bg-bg-base px-2 py-1"
            />
          </label>
          <button
            type="submit"
            className="rounded border border-border px-3 py-2"
          >
            Применить период
          </button>
        </form>
      ) : null}
      {validation ? (
        <p role="alert" className="text-warning">
          {validation}
        </p>
      ) : null}
      <Panel title="Динамика счёта">
        <ResourceState {...resource} />
        {data ? (
          <EquityChart
            key={JSON.stringify(period)}
            points={data.equity_curve}
          />
        ) : null}
        <ResourceFreshness data={data} stale={resource.stale} />
      </Panel>
      <Panel title="Результаты периода">
        <ResourceState {...resource} />
        {data ? (
          <>
            <p className="mb-4 text-xs text-text-secondary">
              {utcDateTime(data.start)} → {utcDateTime(data.end)} (конец не
              включается)
            </p>
            <dl className="grid grid-cols-1 gap-4 sm:grid-cols-3">
              {metrics.map(([title, value]) => (
                <div key={title}>
                  <dt className="text-xs text-text-secondary">{title}</dt>
                  <dd className="nums mt-1 text-lg">{value}</dd>
                </div>
              ))}
            </dl>
            {!data.fees_complete ? (
              <p className="mt-4 text-sm text-warning">
                Комиссии в USDT неполны: часть комиссий требует оценки.
                Неизвестная сумма не заменяется нулём.
              </p>
            ) : null}
            {!data.history_complete ? (
              <p className="mt-3 text-sm text-warning">
                История equity ограничена. Просадка относится к доступным
                наблюдениям.
              </p>
            ) : null}
            {data.closed_trades === 0 ? (
              <p className="mt-3 text-sm text-text-secondary">
                Закрытых сделок за период нет.
              </p>
            ) : null}
          </>
        ) : null}
        <ResourceFreshness data={data} stale={resource.stale} />
      </Panel>
      <Panel title="Балансы активов">
        <ResourceState {...resource} />
        {data ? (
          data.balances.length ? (
            <div
              role="region"
              aria-label="Балансы"
              tabIndex={0}
              className="overflow-x-auto"
            >
              <table className="w-full text-sm">
                <caption className="sr-only">
                  Свободные и зарезервированные средства
                </caption>
                <thead>
                  <tr>
                    {[
                      "Актив",
                      "Свободно",
                      "В резерве",
                      "Оценка USDT",
                      "Цена UTC / актуальность",
                    ].map((name) => (
                      <th
                        scope="col"
                        key={name}
                        className="border-b border-border px-3 py-2 text-left"
                      >
                        {name}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {data.balances.map((balance) => (
                    <tr key={balance.asset}>
                      <th scope="row" className="px-3 py-2 text-left">
                        {balance.asset}
                      </th>
                      <td className="nums px-3 py-2">{amount(balance.free)}</td>
                      <td className="nums px-3 py-2">
                        {amount(balance.locked)}
                      </td>
                      <td className="nums px-3 py-2">
                        {amount(balance.value_usdt)}
                      </td>
                      <td className="px-3 py-2">
                        {balance.price_time
                          ? utcDateTime(balance.price_time)
                          : "Цена не предоставлена"}
                        {balance.is_stale ? " · Неактуально" : ""}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : (
            <p className="text-sm text-text-secondary">
              Балансы ещё не получены.
            </p>
          )
        ) : null}
        <ResourceFreshness data={data} stale={resource.stale} />
      </Panel>
      <Panel title="Метод расчёта">
        <p className="text-sm leading-relaxed text-text-secondary">
          closed_cycles_v1: реализованный PnL, число сделок и статистика
          рассчитаны сервером по всем записанным CLOSED-циклам, закрытым внутри
          выбранного полуинтервала UTC. Комиссии показаны отдельно и повторно не
          вычитаются из серверного PnL. Equity — оценка фактических балансов;
          история и drawdown строятся только по записанным наблюдениям.
          Неопределённые показатели не заменяются нулём. CSV содержит исходные
          Decimal и защищён от формул электронных таблиц.
        </p>
      </Panel>
    </div>
  );
}
