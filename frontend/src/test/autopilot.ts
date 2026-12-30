import type { AutopilotIteration, AutopilotStatus } from "@/shared/api/autopilot";

export function autopilotFixture(updates: Partial<AutopilotStatus> = {}): AutopilotStatus {
  return {
    configured: true, environment: "demo", runtime_ready: true, supervision_active: true,
    policy: {
      enabled: true, environment: "demo", symbol: "ETHUSDT", symbols: [],
      watch_symbols: [], selection_mode: "fixed", rank_fallback_on_abstain: false,
      rank_by_recent_signals: false,
      selection_review_seconds: 0,
      hour_strategy_mode: "selected", signal_mode: "llm", interval_seconds: 300,
      poll_seconds: 2, cooldown_seconds: 300, target_notional: "8", max_entry_notional: "10",
      max_positions: 1, entry_timeout_seconds: 120, max_hold_seconds: 1800,
      max_price_deviation_percent: "0.5", max_completed_cycles: 1, max_run_seconds: 3600,
      max_cycle_dust_quote: "0.10", max_total_dust_quote: "0.50",
    },
    control: null, iterations: [], received_at: new Date().toISOString(), is_stale: false,
    ...updates,
  };
}

export function runningAutopilotFixture(status: "running" | "paused" | "stopped" = "running"): AutopilotStatus {
  const fixture = autopilotFixture();
  return {
    ...fixture,
    control: {
      environment: "demo", enabled: status === "running", status, run_id: "pilot-run",
      started_at: new Date().toISOString(), stopped_at: null,
      next_analysis_at: new Date(Date.now() + 300_000).toISOString(), max_completed_cycles: 1,
      configuration_hash: "a".repeat(64), configuration: fixture.policy,
      last_error: null, version: 0,
    },
  };
}

export function autopilotIterationFixture(updates: Partial<AutopilotIteration> = {}): AutopilotIteration {
  const now = new Date().toISOString();
  return {
    iteration_id: "private-iteration", idempotency_key: "private-key", run_id: "pilot-run",
    environment: "demo", symbol: "ETHUSDT", scheduled_at: now, status: "skipped",
    snapshot_id: 55, llm_run_id: "private-llm-run", decision: { action: "no_trade", reason: "Нет подходящего сигнала." },
    action: "no_trade", reason_codes: ["no_eligible_buy"], order_intent_id: null,
    trade_cycle_id: null, proposal: null, metadata: { source: "real_llm" }, error_code: null,
    created_at: now, updated_at: now, finished_at: now, version: 1, ...updates,
  };
}
