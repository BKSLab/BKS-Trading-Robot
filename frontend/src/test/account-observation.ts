import type { AccountObservation, ObservedOrder } from "@/shared/api/account-observation";

export function accountObservationFixture(overrides: Partial<AccountObservation> = {}): AccountObservation {
  const now = new Date().toISOString();
  return {
    enabled: true,
    environment: "live",
    execution_allowed: false,
    status: "healthy",
    is_stale: false,
    last_sync: now,
    error_code: null,
    account_info: { unified_margin_status: 5, margin_mode: "REGULAR_MARGIN", spot_hedging_status: "OFF" },
    balances: [],
    fee_rates: [
      { environment: "live", symbol: "BTCUSDT", maker_fee_rate: "0.001", taker_fee_rate: "0.0016" },
      { environment: "live", symbol: "ETHUSDT", maker_fee_rate: "0.0012", taker_fee_rate: "0.002" },
    ],
    open_orders: [],
    recent_orders: [],
    executions: [],
    history_complete: true,
    executions_complete: true,
    history_window_days: 7,
    history_start: new Date(Date.now() - 7 * 86_400_000).toISOString(),
    history_end: now,
    private_stream: { state: "connected", last_message_at: now, last_event_at: null, last_resync_at: now, reconnects: 0 },
    ...overrides,
  };
}

export function disabledAccountObservationFixture(): AccountObservation {
  return accountObservationFixture({
    enabled: false, status: "disabled", is_stale: true, last_sync: null, account_info: null,
    fee_rates: [], history_complete: false, executions_complete: false, history_start: null, history_end: null,
    private_stream: { state: "disconnected", last_message_at: null, last_event_at: null, last_resync_at: null, reconnects: 0 },
  });
}

export function observedOrderFixture(overrides: Partial<ObservedOrder> = {}): ObservedOrder {
  const now = new Date().toISOString();
  return {
    environment: "live", order_id: "exchange-order", order_link_id: "client-order",
    symbol: "BTCUSDT", side: "Buy", order_type: "Limit", qty: "0.003000000001",
    price: "60000.000000001", filled_qty: "0.001", status: "PARTIALLY_FILLED",
    created_at: now, updated_at: now, ...overrides,
  };
}

export function observedExecutionFixture(): AccountObservation["executions"][number] {
  const now = new Date().toISOString();
  return {
    environment: "live", exec_id: "execution-1", order_id: "exchange-order", order_link_id: "client-order",
    symbol: "BTCUSDT", side: "Buy", price: "60000.000000001", qty: "0.001000000001",
    fee: "0.000001000001", fee_asset: "BTC", exchange_time: now, observed_at: now,
  };
}
