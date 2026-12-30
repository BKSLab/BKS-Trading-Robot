import type { Candle, MarketSymbol } from "@/shared/api/market";
import type { Execution, OrderItem, TradeCycle } from "@/shared/api/trading";
import type {
  ChartExecutionMarker,
  ChartPriceLevel,
} from "@/features/market/model/chart-overlays";
import type { Decision } from "@/shared/api/analysis";
import { compareDecimal, formatDecimal } from "@/shared/lib/decimal";

export const ORDER_STATUS_LABELS: Record<OrderItem["status"], string> = {
  PENDING_SUBMISSION: "Ожидает отправки",
  ACKNOWLEDGED: "Подтверждён",
  PARTIALLY_FILLED: "Частично исполнен",
  FILLED: "Исполнен",
  CANCELED: "Отменён",
  REJECTED: "Отклонён",
  UNKNOWN_SUBMISSION: "Исход отправки неизвестен",
  UNPROTECTED: "Не защищено",
  PENDING_RECONCILIATION: "Ожидается сверка",
};
export function activeOrders(orders: readonly OrderItem[]): OrderItem[] {
  return orders.filter(
    (order) => !["FILLED", "CANCELED", "REJECTED"].includes(order.status),
  );
}

export function chartExecutions(
  fills: readonly Execution[],
  cycles: readonly TradeCycle[],
  symbol: MarketSymbol,
  candles: readonly Candle[],
): ChartExecutionMarker[] {
  const entries = new Set(cycles.flatMap((cycle) => cycle.entry_fill_ids));
  const exits = new Set(cycles.flatMap((cycle) => cycle.exit_fill_ids));
  const markers = new Map<string, ChartExecutionMarker>();
  for (const fill of fills) {
    if (fill.symbol !== symbol || compareDecimal(fill.qty, "0") <= 0) continue;
    const time = Date.parse(fill.exchange_time);
    let candle: Candle | undefined;
    for (let index = candles.length - 1; index >= 0; index--) {
      if (Date.parse(candles[index].open_time) <= time) {
        candle = candles[index];
        break;
      }
    }
    if (!candle) continue;
    const intervalMs =
      candle.interval === "D" ? 86_400_000 : Number(candle.interval) * 60_000;
    if (time >= Date.parse(candle.open_time) + intervalMs) continue;
    markers.set(fill.exec_id, {
      id: fill.exec_id,
      candleTime: candle.open_time,
      side: fill.side,
      label: entries.has(fill.exec_id)
        ? "Вход"
        : exits.has(fill.exec_id)
          ? "Выход"
          : fill.side === "Buy"
            ? "Покупка"
            : "Продажа",
    });
  }
  return [...markers.values()]
    .sort((a, b) => Date.parse(a.candleTime) - Date.parse(b.candleTime))
    .slice(-20);
}

export function chartOrderLevels(
  orders: readonly OrderItem[],
  symbol: MarketSymbol,
): ChartPriceLevel[] {
  const levels: ChartPriceLevel[] = [];
  for (const item of activeOrders(orders)) {
    if (item.request.symbol !== symbol) continue;
    const price = item.order?.price ?? item.request.price;
    if (price)
      levels.push({
        id: `${item.intent_id}:price`,
        price,
        kind: "order",
        label: item.order ? "Ордер" : "Намерение",
      });
    if (item.request.take_profit)
      levels.push({
        id: `${item.intent_id}:tp`,
        price: item.request.take_profit,
        kind: "requested-protection",
        label: "TP запрошен",
      });
    if (item.request.stop_loss)
      levels.push({
        id: `${item.intent_id}:sl`,
        price: item.request.stop_loss,
        kind: "requested-protection",
        label: "SL запрошен",
      });
  }
  return levels.slice(0, 10);
}

export interface JournalEvent {
  id: string;
  kind: "order" | "execution" | "close" | "decision";
  time: string;
  title: string;
  detail: string;
  relation: string;
}
export function journalEvents(
  orders: readonly OrderItem[],
  executions: readonly Execution[],
  cycles: readonly TradeCycle[],
  decisions: readonly Decision[] = [],
): JournalEvent[] {
  const events = new Map<string, JournalEvent>();
  for (const decision of decisions)
    events.set(`decision:${decision.decision_id}`, {
      id: `decision:${decision.decision_id}`,
      kind: "decision",
      time: decision.created_at,
      title: "Решение NO_TRADE · MOCK / STUB",
      detail: `${decision.symbol} · исполнение запрещено · ${decision.reason_codes.join(" · ")}`,
      relation: `decision_id: ${decision.decision_id} · signal_id: ${decision.signal_id} · snapshot_id: ${decision.snapshot_id} · analysis_run_id: ${decision.analysis_run_id}`,
    });
  for (const item of orders)
    events.set(`intent:${item.intent_id}`, {
      id: `intent:${item.intent_id}`,
      kind: "order",
      time: item.created_at,
      title: "Создано намерение ордера",
      detail: `${item.request.symbol} · ${item.request.side === "Buy" ? "Покупка" : "Продажа"} · ${formatDecimal(item.request.qty)} · состояние при последнем чтении: ${ORDER_STATUS_LABELS[item.status]}`,
      relation: `orderLinkId: ${item.order_link_id}`,
    });
  for (const fill of executions) {
    const related = orders.find(
      (item) =>
        item.order_link_id === fill.order_link_id ||
        (fill.order_id !== null &&
          fill.order_id !== undefined &&
          item.order?.order_id === fill.order_id),
    );
    events.set(`fill:${fill.exec_id}`, {
      id: `fill:${fill.exec_id}`,
      kind: "execution",
      time: fill.exchange_time,
      title: "Подтверждено исполнение",
      detail: `${fill.symbol} · ${fill.side === "Buy" ? "Покупка" : "Продажа"} ${formatDecimal(fill.qty)} по ${formatDecimal(fill.price)} USDT · комиссия ${formatDecimal(fill.fee)} ${fill.fee_asset}`,
      relation: `execId: ${fill.exec_id}${related ? ` · orderLinkId: ${related.order_link_id}` : " · связь с намерением не получена"}`,
    });
  }
  for (const cycle of cycles) {
    if (cycle.status !== "CLOSED" || !cycle.closed_at) continue;
    events.set(`cycle:${cycle.trade_cycle_id}`, {
      id: `cycle:${cycle.trade_cycle_id}`,
      kind: "close",
      time: cycle.closed_at,
      title: "Закрыт торговый цикл",
      detail: `${cycle.symbol}${cycle.realized_pnl === null || cycle.realized_pnl === undefined ? "" : ` · PnL по журналу ${formatDecimal(cycle.realized_pnl)} USDT`}`,
      relation: `trade_cycle_id: ${cycle.trade_cycle_id}`,
    });
  }
  return [...events.values()]
    .sort(
      (a, b) =>
        Date.parse(b.time) - Date.parse(a.time) || a.id.localeCompare(b.id),
    )
    .slice(0, 20);
}
