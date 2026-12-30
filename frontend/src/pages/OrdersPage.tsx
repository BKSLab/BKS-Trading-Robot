import { ExecutionTable } from "@/features/orders/ExecutionTable";
import { TradeDetail } from "@/features/orders/TradeDetail";
import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import {
  tradingApi,
  type Execution,
  type OrderItem,
  type TradeCycle,
} from "@/shared/api/trading";
import { usePrivateResource } from "@/shared/api/use-private-resource";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { ORDER_STATUS_LABELS } from "@/features/overview/model/journal-projection";
import { formatDecimal } from "@/shared/lib/decimal";
import { utcDateTime } from "@/shared/lib/utc";
import { Panel } from "@/shared/ui/Panel";
import { ResourceFreshness, ResourceState } from "@/shared/ui/ResourceState";
import { ConfirmActionDialog } from "@/shared/ui/ConfirmActionDialog";
import { ApiError } from "@/shared/api/client";

const tabs = [
  "Активные ордера",
  "История ордеров",
  "Исполнения",
  "Закрытые сделки",
  "Защитные ордера",
] as const;
const terminal = new Set(["FILLED", "CANCELED", "REJECTED"]);
const cell = "border-b border-border px-3 py-2 text-left align-top";
function money(value: string | null | undefined) {
  return value == null ? "Нет данных" : formatDecimal(value);
}
function CycleTable({
  items,
  fills,
}: {
  items: TradeCycle[];
  fills: Execution[];
}) {
  const [selected, setSelected] = useState<string | null>(null);
  return (
    <>
      <div
        role="region"
        aria-label="Закрытые торговые циклы"
        tabIndex={0}
        className="overflow-x-auto"
      >
        <table className="w-full min-w-[52rem] text-sm">
          <caption className="sr-only">
            Закрытые сделки по фактическому журналу
          </caption>
          <thead>
            <tr>
              {[
                "Цикл / инструмент",
                "Вход → выход UTC",
                "Комиссии / PnL",
                "Исполнения и решение",
              ].map((title) => (
                <th scope="col" className={cell} key={title}>
                  {title}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {items.map((cycle) => (
              <tr key={cycle.trade_cycle_id}>
                <th scope="row" className={`${cell} break-all font-normal`}>
                  {cycle.symbol}
                  <span className="block text-xs">{cycle.trade_cycle_id}</span>
                </th>
                <td className={cell}>
                  {utcDateTime(cycle.opened_at)}
                  <br />→{" "}
                  {cycle.closed_at
                    ? utcDateTime(cycle.closed_at)
                    : "Нет подтверждённого выхода"}
                </td>
                <td className={`${cell} nums`}>
                  Комиссии: {money(cycle.fees_total)}
                  <br />
                  PnL: {money(cycle.realized_pnl)} USDT
                </td>
                <td className={cell}>
                  <button
                    type="button"
                    onClick={() => setSelected(cycle.trade_cycle_id)}
                    className="mb-2 text-info underline"
                  >
                    Полная сделка {cycle.trade_cycle_id}
                  </button>
                  <details>
                    <summary className="cursor-pointer">
                      Входы {cycle.entry_fill_ids.length} / выходы{" "}
                      {cycle.exit_fill_ids.length}
                    </summary>
                    <p className="my-2 break-all text-xs">
                      {[...cycle.entry_fill_ids, ...cycle.exit_fill_ids].join(
                        ", ",
                      )}
                    </p>
                    <ExecutionTable
                      items={fills.filter((fill) =>
                        [
                          ...cycle.entry_fill_ids,
                          ...cycle.exit_fill_ids,
                        ].includes(fill.exec_id),
                      )}
                    />
                    <p className="mt-2 text-xs text-text-secondary">
                      Показаны исполнения текущей страницы. Средняя цена и объём
                      доступны только при полном наборе fills. Связь с решением
                      не предоставлена backend.
                    </p>
                  </details>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {selected ? (
        <TradeDetail id={selected} onClose={() => setSelected(null)} />
      ) : null}
    </>
  );
}
function OrderDetail({ id, onClose }: { id: string; onClose: () => void }) {
  const resource = usePrivateResource(["orders", "detail", id], (signal) =>
    tradingApi.order(id, signal),
  );
  const detail = resource.data;
  return (
    <Panel title="Подробности ордера">
      <button
        type="button"
        className="mb-3 rounded border border-border px-3 py-1"
        onClick={onClose}
      >
        Закрыть подробности
      </button>
      <ResourceState {...resource} />
      {detail ? (
        <>
          <dl className="grid gap-2 text-sm sm:grid-cols-2">
            <div>
              <dt>Идентификатор</dt>
              <dd className="break-all nums">{detail.item.order_link_id}</dd>
            </div>
            <div>
              <dt>Подтверждённый статус</dt>
              <dd>{ORDER_STATUS_LABELS[detail.item.status]}</dd>
            </div>
            <div>
              <dt>Подтверждённый объём</dt>
              <dd className="nums">
                {money(detail.item.confirmed_filled_qty)} /{" "}
                {money(detail.item.request.qty)}
              </dd>
            </div>
            <div>
              <dt>Средняя цена снимка биржи</dt>
              <dd className="nums">
                {money(detail.item.order?.avg_fill_price)} USDT
              </dd>
            </div>
            <div>
              <dt>SL / TP в снимке биржи</dt>
              <dd className="nums">
                {money(detail.item.order?.stop_loss)} /{" "}
                {money(detail.item.order?.take_profit)}
              </dd>
            </div>
            <div>
              <dt>SL / TP в намерении</dt>
              <dd className="nums">
                {money(detail.item.request.stop_loss)} /{" "}
                {money(detail.item.request.take_profit)} — установка не
                подтверждается этим полем
              </dd>
            </div>
          </dl>
          <p className="my-3 text-sm text-warning">
            {detail.item.executions_complete
              ? "Журнал исполнений согласован со снимком."
              : "Сверка исполнений не завершена. Снимок биржи не подтверждает полноту fills."}
          </p>
          <ExecutionTable items={detail.fills} />
          {detail.trade_cycle ? (
            <CycleTable items={[detail.trade_cycle]} fills={detail.fills} />
          ) : (
            <p className="mt-3 text-sm text-text-secondary">
              Связанный торговый цикл не записан. Связь с решением не
              предоставлена backend.
            </p>
          )}
        </>
      ) : null}
      <ResourceFreshness data={detail} stale={resource.stale} />
    </Panel>
  );
}

export default function OrdersPage() {
  const [tab, setTab] = useState<(typeof tabs)[number]>(tabs[0]);
  const [offset, setOffset] = useState(0);
  const [symbol, setSymbol] = useState("");
  const [selected, setSelected] = useState<string | null>(null);
  const [cancel, setCancel] = useState<OrderItem | null>(null);
  const [notice, setNotice] = useState("");
  const environment = useUiStore((state) => state.tradingMode);
  const authorized = useAuthStore((state) => state.status === "authorized");
  const client = useQueryClient();
  const orders = usePrivateResource(["orders", "journal", offset], (signal) =>
    tradingApi.journalOrders(offset, signal),
  );
  const executions = usePrivateResource(
    ["executions", "journal", offset],
    (signal) => tradingApi.journalExecutions(offset, signal),
  );
  const trades = usePrivateResource(["trades", "journal", offset], (signal) =>
    tradingApi.journalTrades(offset, signal),
  );
  const command = useMutation({
    mutationFn: async (item: OrderItem) => {
      if (
        !authorized ||
        orders.stale ||
        (environment !== "paper" && environment !== "demo") ||
        orders.data?.environment !== environment
      )
        throw new Error("Команда недоступна: войдите и обновите снимок PAPER/DEMO");
      return tradingApi.cancel(item.intent_id);
    },
    onSuccess: (receipt) => {
      setCancel(null);
      setNotice(
        receipt.status === "CANCELED"
          ? "Локальная отмена подтверждена сервером."
          : "Запрос отмены принят. Окончательный статус ожидает подтверждения сервера.",
      );
      void client.invalidateQueries({ queryKey: ["orders"] });
    },
  });
  const resource =
    tab === "Исполнения"
      ? executions
      : tab === "Закрытые сделки"
        ? trades
        : orders;
  const rows = (orders.data?.items ?? []).filter(
    (item) =>
      (!symbol || item.request.symbol === symbol) &&
      (tab !== "Активные ордера" || !terminal.has(item.status)) &&
      (tab !== "Защитные ордера" ||
        item.request.order_filter !== "Order" ||
        item.request.stop_loss != null ||
        item.request.take_profit != null ||
        item.status === "UNPROTECTED"),
  );
  const fills = (executions.data?.items ?? []).filter(
    (item) => !symbol || item.symbol === symbol,
  );
  const cycles = (trades.data?.items ?? []).filter(
    (item) => item.status === "CLOSED" && (!symbol || item.symbol === symbol),
  );
  const visibleCount =
    tab === "Исполнения"
      ? fills.length
      : tab === "Закрытые сделки"
        ? cycles.length
        : rows.length;
  const sourceCount = resource.data?.items.length ?? 0;
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold">Ордера и исполнения</h1>
          <p className="mt-1 text-sm text-text-secondary">
            Фактический журнал текущего режима. Ручной ввод новых ордеров
            отключён.
          </p>
        </div>
        <button
          type="button"
          disabled={!authorized || resource.refreshing}
          onClick={() => void resource.refresh()}
          className="rounded border border-border px-3 py-2"
        >
          Обновить журнал
        </button>
      </div>
      <nav aria-label="Разделы журнала" className="flex flex-wrap gap-2">
        {tabs.map((name) => (
          <button
            type="button"
            key={name}
            aria-pressed={tab === name}
            onClick={() => {
              setTab(name);
              setOffset(0);
              setSelected(null);
              setCancel(null);
              command.reset();
            }}
            className={`rounded border px-3 py-2 text-sm ${tab === name ? "border-info text-info" : "border-border text-text-secondary"}`}
          >
            {name}
          </button>
        ))}
      </nav>
      <Panel title={tab}>
        <label className="mb-3 inline-flex items-center gap-2 text-sm">
          Инструмент
          <select
            value={symbol}
            onChange={(event) => setSymbol(event.target.value)}
            className="rounded border border-border bg-bg-base px-2 py-1"
          >
            <option value="">Все</option>
            <option>BTCUSDT</option>
            <option>ETHUSDT</option>
          </select>
        </label>
        <ResourceState {...resource} />
        {resource.data ? (
          <>
            {tab === "Защитные ордера" ? (
              <p className="mb-3 text-sm text-warning">
                Журнал содержит фактические защитные заявки и записанные запросы
                SL/TP. Наличие запроса не означает работающую защиту. Полная
                история аудита защиты не подключена.
              </p>
            ) : null}
            {visibleCount === 0 ? (
              <p className="py-4 text-text-secondary">
                Нет записей на этой странице.
              </p>
            ) : tab === "Исполнения" ? (
              <ExecutionTable items={fills} />
            ) : tab === "Закрытые сделки" ? (
              <CycleTable items={cycles} fills={executions.data?.items ?? []} />
            ) : (
              <div
                role="region"
                aria-label="Таблица ордеров"
                tabIndex={0}
                className="overflow-x-auto"
              >
                <table className="w-full min-w-[52rem] text-sm">
                  <caption className="sr-only">
                    Ордеры и подтверждённые статусы
                  </caption>
                  <thead>
                    <tr>
                      {[
                        "Ордер / время UTC",
                        "Инструмент / сторона",
                        "Статус",
                        "Объём / цена USDT",
                        "SL / TP запрошены",
                        "Действия",
                      ].map((name) => (
                        <th scope="col" key={name} className={cell}>
                          {name}
                        </th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {rows.map((item) => (
                      <tr key={item.intent_id}>
                        <th
                          scope="row"
                          className={`${cell} break-all font-normal`}
                        >
                          {item.order_link_id}
                          <span className="block text-xs text-text-secondary">
                            {utcDateTime(item.created_at)}
                          </span>
                        </th>
                        <td className={cell}>
                          {item.request.symbol}
                          <br />
                          {item.request.side === "Buy"
                            ? "↑ Покупка"
                            : "↓ Продажа"}
                        </td>
                        <td className={cell}>
                          {ORDER_STATUS_LABELS[item.status]}
                          <span className="block text-xs text-text-secondary">
                            {item.executions_complete
                              ? "Исполнения сверены"
                              : "Требуется сверка fills"}
                          </span>
                        </td>
                        <td className={`${cell} nums`}>
                          {money(item.confirmed_filled_qty)} /{" "}
                          {money(item.request.qty)}
                          <br />
                          {money(
                            (item.executions_complete ? item.order?.avg_fill_price : null)
                              ?? item.order?.price ?? item.request.price,
                          )}
                        </td>
                        <td className={`${cell} nums`}>
                          {money(item.request.stop_loss)} /{" "}
                          {money(item.request.take_profit)}
                        </td>
                        <td className={cell}>
                          <button
                            type="button"
                            className="text-info underline"
                            onClick={() => setSelected(item.intent_id)}
                          >
                            Подробности {item.order_link_id}
                          </button>
                          {!terminal.has(item.status) ? (
                            <button
                              type="button"
                              disabled={
                                !authorized || orders.stale ||
                                (environment !== "paper" && environment !== "demo")
                              }
                              onClick={() => {
                                setCancel(item);
                                command.reset();
                              }}
                              className="mt-2 block rounded border border-warning px-2 py-1 text-warning"
                            >
                              Отменить {item.order_link_id}
                            </button>
                          ) : null}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
            <p className="mt-3 text-xs text-text-secondary">
              Фильтры применяются к текущей странице, до 50 исходных записей.
              Отмена доступна в PAPER и DEMO по свежему снимку; сервер повторно
              проверяет состояние.
            </p>
            <div className="mt-3 flex flex-wrap items-center gap-3 text-sm">
              <button
                type="button"
                disabled={offset === 0 || resource.refreshing}
                onClick={() => {
                  setOffset(Math.max(0, offset - 50));
                  setSelected(null);
                  setCancel(null);
                }}
                className="rounded border border-border px-3 py-1"
              >
                Предыдущая страница
              </button>
              <span>Смещение {offset}</span>
              <button
                type="button"
                disabled={
                  sourceCount < 50 || offset >= 10000 || resource.refreshing
                }
                onClick={() => {
                  setOffset(offset + 50);
                  setSelected(null);
                  setCancel(null);
                }}
                className="rounded border border-border px-3 py-1"
              >
                Следующая страница
              </button>
            </div>
          </>
        ) : null}
        <ResourceFreshness data={resource.data} stale={resource.stale} />
      </Panel>
      {selected && authorized ? (
        <OrderDetail
          key={`${environment}:${selected}`}
          id={selected}
          onClose={() => setSelected(null)}
        />
      ) : null}
      {notice ? (
        <p role="status" className="text-sm text-info">
          {notice}
        </p>
      ) : null}
      {cancel &&
      authorized &&
      (environment === "paper" || environment === "demo") &&
      orders.data &&
      !orders.stale ? (
        <ConfirmActionDialog
          title="Отменить ордер?"
          pending={command.isPending}
          onCancel={() => setCancel(null)}
          onConfirm={() => command.mutateAsync(cancel)}
        >
          <p>
            {environment.toUpperCase()} · {cancel.request.symbol} · {cancel.order_link_id}
          </p>
          <p className="mt-2">
            Отмена этой заявки не закрывает уже исполненный объём. Защитная
            заявка, если выбрана, перестанет защищать позицию после
            подтверждения отмены.
          </p>
          {command.error ? (
            <p role="alert" className="mt-2 text-warning">
              {command.error.message}
              {command.error instanceof ApiError && command.error.traceId
                ? ` · ${command.error.traceId}`
                : ""}
            </p>
          ) : null}
        </ConfirmActionDialog>
      ) : null}
    </div>
  );
}
