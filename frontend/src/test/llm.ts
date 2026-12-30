import type { LlmConfig, LlmRun, LlmStage } from "@/shared/api/llm";
import { operationsFixture, routeOperations } from "@/test/operations";
import { mockResponse } from "@/test/market";
const llmPromptKeys = ["news_extract", "news_match", "news_summary", "situation", "decision", "explanation"] as const;

/** Explicit isolated wire fixtures; no call to an LLM or exchange. */
export function llmFixture() {
  const now = new Date().toISOString();
  const asOf = new Date(Date.now() - 30_000).toISOString();
  const until = new Date(Date.now() + 600_000).toISOString();
  const facts = { as_of: asOf, valid_until: until, evidence_ids: [100], limitations: [] };
  const decision = {
    action: "buy" as const, confidence: 0.78, reason: "Положительный новостной фон при ограниченном риске.",
    evidence_ids: [100], valid_until: until,
    proposed_trade: { quote_notional: "25", base_quantity: "0.0004", entry_price: "62500", stop_loss: "61000", take_profit: "65500" },
  };
  const outputs: Record<typeof llmPromptKeys[number], Record<string, unknown>> = {
    news_extract: { ...facts, items: [{ title: "Подтверждённое обновление сети", summary: "Опубликован проверяемый факт об обновлении инфраструктуры.", evidence_ids: [100], assets: ["BTC"], sentiment: "positive" }] },
    news_match: { ...facts, matches: [{ evidence_ids: [100], symbol: "BTCUSDT", relevance: 0.9, reason: "Обновление напрямую связано с инфраструктурой Bitcoin." }] },
    news_summary: { ...facts, summary: "Инфраструктурная новость формирует умеренно положительный контекст." },
    situation: { ...facts, summary: "Ликвидность достаточна; требуется подтверждение состояния портфеля.", market_bias: "bullish", confidence: 0.73, risks: ["Возможен рост волатильности."] },
    decision,
    explanation: { ...facts, summary: "Модель предложила покупку, однако обязательная проверка запретила новую сделку." },
  };
  const prompts = llmPromptKeys.map((prompt_key, index) => ({
    prompt_key, title: prompt_key,
    model_id: index === 3 || index === 4 ? "deepseek/deepseek-v4.1-flash-1214" : "qwen/qwen3-30b-a3b-instruct-2507", prompt_version: "1",
  }));
  const stages: LlmStage[] = prompts.map((prompt, index) => ({
    ...prompt, status: "completed", started_at: asOf, finished_at: now, latency_ms: 850 + index * 10,
    input_payload: { snapshot_id: 5, evidence_ids: [100], prompt_key: prompt.prompt_key },
    output_payload: outputs[prompt.prompt_key], error_code: null, tokens_input: 1200 + index, tokens_output: 150 + index,
    cost_amount: index === 2 ? null : "0.0125", cost_currency: index === 2 ? null : "RUB",
    reserved_amount: "0.25", reserved_currency: "RUB", cost_usd: null, cost_estimated: false, attempts: 1,
  }));
  const run: LlmRun = {
    run_id: "llm-fixture-001", environment: "paper", snapshot_id: 5, symbol: "BTCUSDT", status: "completed",
    requested_at: asOf, started_at: asOf, finished_at: now, as_of: asOf, valid_until: until,
    input_hash: "a".repeat(64), configuration_hash: "b".repeat(64),
    input_payload: {
      schema_version: "1", snapshot_id: 5, symbol: "BTCUSDT", environment: "paper", as_of: asOf, valid_until: until,
      market_source: "preview_synthetic", context: { narrative: "Сохранённый контекст первоначального запуска.", evidence_ids: [100] },
      market: { last_price: "62500" }, portfolio: { status: "unverified" }, limits: { max_order_notional: "100" },
      limitations: ["Синтетические рыночные данные."], evidence_ids: [100],
    },
    stages, decision,
    validation: { accepted_action: "no_trade", reason_codes: ["portfolio_unverified"], checks: [{ code: "snapshot_fresh", label: "Свежесть входного снимка", passed: true }, { code: "portfolio_unverified", label: "Портфель подтверждён", passed: false }], execution_allowed: false },
    error_code: null, execution_allowed: false,
  };
  const config: LlmConfig = {
    enabled: true, configured: true, provider: "polza", prompts,
    limits: { timeout_seconds: 45, run_timeout_seconds: 300, max_output_tokens: 3000, max_concurrency: 1, daily_budget: "100", run_budget: "10", budget_currency: "RUB", max_daily_requests: 100 },
    received_at: now,
  };
  return { run, config, received_at: now };
}
export function runningLlmFixture(): LlmRun {
  const run = llmFixture().run;
  return { ...run, status: "running", finished_at: null, decision: null, validation: null, stages: run.stages.map((stage, index) =>
    index === 0 ? stage : { ...stage, status: index === 1 ? "running" : "pending", finished_at: null, input_payload: index === 1 ? stage.input_payload : null, output_payload: null, latency_ms: null, tokens_input: null, tokens_output: null, cost_amount: null, cost_currency: null, attempts: index === 1 ? 1 : 0 },
  ) };
}
export function routeLlm(input: string, options: { empty?: boolean; run?: LlmRun } = {}): Response {
  const url = new URL(input, "http://localhost");
  const fixture = llmFixture();
  const run = options.run ?? fixture.run;
  if (url.pathname === "/api/v1/llm/config") return mockResponse(fixture.config);
  if (url.pathname === "/api/v1/llm/runs") return mockResponse({ items: options.empty ? [] : [run], limit: 20, offset: 0, environment: "paper", received_at: fixture.received_at });
  if (url.pathname.startsWith("/api/v1/llm/runs/")) return mockResponse({ run, received_at: fixture.received_at });
  return routeOperations(input);
}
export function llmContextFixture(symbol: "BTCUSDT" | "ETHUSDT" = "BTCUSDT") {
  const context = operationsFixture();
  for (const snapshot of [context.snapshot.snapshot, ...context.snapshots.items]) {
    snapshot.symbols = [symbol];
    snapshot.payload.symbols = [symbol];
  }
  return context;
}
