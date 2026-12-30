import { memo, useMemo } from "react";
import { journalEvents } from "@/features/overview/model/journal-projection";
import type {
  DashboardExecutions,
  DashboardOrders,
  DashboardResource,
  DashboardTrades,
} from "@/features/overview/model/use-dashboard-data";
import {
  DashboardFreshness,
  DashboardState,
} from "@/features/overview/ui/DashboardState";
import { utcDateTime } from "@/shared/lib/utc";
import { Panel } from "@/shared/ui/Panel";
import type { Decision } from "@/shared/api/analysis";

export const EventFlow = memo(function EventFlow({
  orders,
  executions,
  trades,
  decisions,
}: {
  orders: DashboardOrders;
  executions: DashboardExecutions;
  trades: DashboardTrades;
  decisions?: Decision[];
}) {
  const events = useMemo(
    () =>
      journalEvents(
        orders.data?.items ?? [],
        executions.data?.items ?? [],
        trades.data?.items ?? [],
        decisions,
      ),
    [orders.data, executions.data, trades.data, decisions],
  );
  const sources: { title: string; resource: DashboardResource<unknown> }[] = [
    { title: "Ордера", resource: orders },
    { title: "Исполнения", resource: executions },
    { title: "Закрытия", resource: trades },
  ];
  return (
    <Panel title="Лента событий">
      <p className="mb-3 text-xs leading-relaxed text-text-secondary">
        {decisions?.length
          ? "Наблюдение → NO_TRADE: записанные MOCK/STUB решения. Risk-check и ордер для отказа не создавались. Связь с другими ордерами не предполагается."
          : "Наблюдения и решения не получены."}{" "}
        Ниже — факты из загруженных журналов.
      </p>
      <div className="grid gap-2 text-xs text-text-secondary sm:grid-cols-3">
        {sources.map(({ title, resource }) => (
          <div key={title}>
            <h3 className="text-xs font-semibold text-text-primary">{title}</h3>
            <DashboardState resource={resource} empty="Нет записей." />
            <DashboardFreshness resource={resource} />
          </div>
        ))}
      </div>
      {events.length > 0 ? (
        <ol
          aria-label="Фактические события журнала"
          aria-live="off"
          className="mt-4 max-h-[32rem] divide-y divide-border overflow-y-auto"
        >
          {events.map((event) => (
            <li key={event.id} className="py-3">
              <div className="flex flex-wrap items-baseline justify-between gap-2">
                <span className="text-sm font-semibold">{event.title}</span>
                <time
                  dateTime={event.time}
                  className="nums text-xs text-text-secondary"
                >
                  {utcDateTime(event.time)}
                </time>
              </div>
              <p className="nums mt-1 text-xs leading-relaxed text-text-secondary">
                {event.detail}
              </p>
              <p className="mt-1 break-all text-xs text-text-secondary">
                {event.relation}
              </p>
            </li>
          ))}
        </ol>
      ) : null}
      <p className="mt-3 text-xs text-text-secondary">
        Последние {events.length} событий загруженных страниц. Самостоятельная
        стратегия и запуск risk-check для MOCK/STUB отсутствуют.
      </p>
    </Panel>
  );
});
