import type { StrategyId } from "@/shared/api/strategies";

export const strategyLabels: Record<StrategyId, string> = {
  impulse: "Импульс",
  rebound: "Отскок",
  microtrend: "Микротренд",
  pullback: "Откат",
  range_breakout: "Пробой диапазона",
  breakout_retest: "Ретест пробоя",
  vwap_reversion: "Возврат к VWAP",
  orderbook_imbalance: "Дисбаланс стакана",
};
