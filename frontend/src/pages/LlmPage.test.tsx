import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "jest-axe";
import LlmPage from "@/pages/LlmPage";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { llmContextFixture, llmFixture, routeLlm, runningLlmFixture } from "@/test/llm";
import { mockResponse } from "@/test/market";

const clients: QueryClient[] = [];
beforeEach(() => {
  useAuthStore.getState().authorize({ username: "test", csrf_token: "csrf", expires_at: new Date(Date.now() + 60_000).toISOString() });
  useUiStore.setState({ tradingMode: "paper" });
  vi.stubGlobal("fetch", vi.fn(async (url: string) => routeLlm(url)));
});
afterEach(() => {
  clients.splice(0).forEach((client) => client.clear());
  vi.unstubAllGlobals();
  useAuthStore.getState().clear();
});
function mount(path = "/llm") {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: Infinity } } });
  clients.push(client);
  return { ...render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[path]}><main><LlmPage /></main></MemoryRouter></QueryClientProvider>), client };
}
describe("LLM analysis", () => {
  it("renders every structured response, separates the proposal from risk acceptance, and keeps unknown cost separate from reserves", async () => {
    const view = mount();
    const result = await screen.findByRole("region", { name: "Результат анализа" });
    expect(within(result).getByRole("region", { name: "Предложение модели" })).toHaveTextContent("BUY · Купить");
    const validation = within(result).getByRole("region", { name: "Итог обязательной риск-проверки" });
    expect(validation).toHaveTextContent("NO_TRADE · Без сделки");
    expect(validation).toHaveTextContent("Предложение модели ограничено");
    expect(validation).toHaveTextContent("Исполнение заблокировано");
    expect(result).toHaveTextContent("78%");
    expect(result).toHaveTextContent("вероятность дохода не рассчитывается");
    expect(result).toHaveTextContent(/62\s500 USDT/);
    for (const text of [
      "Подтверждённое обновление сети", "Обновление напрямую связано с инфраструктурой Bitcoin.",
      "Инфраструктурная новость формирует умеренно положительный контекст.",
      "Ликвидность достаточна; требуется подтверждение состояния портфеля.",
      "Модель предложила покупку, однако обязательная проверка запретила новую сделку.",
    ]) expect(screen.getByText(text)).toBeInTheDocument();
    const summary = screen.getByRole("region", { name: "Ответы по этапам" }).querySelector("#llm-stage-news_summary")!;
    expect(summary).toHaveTextContent("СтоимостьНет данных");
    expect(summary).toHaveTextContent("Резерв бюджета0.25 RUB");
    expect(summary).not.toHaveTextContent("0.25 USD");
    await userEvent.click(screen.getByText("Модели и лимиты анализа"));
    expect(screen.getByText("10 RUB")).toBeInTheDocument();
    expect(screen.getAllByText(/qwen\/qwen3-30b-a3b-instruct-2507/).length).toBeGreaterThan(0);
    expect(await axe(view.container)).toHaveNoViolations();
  });
  it("starts once with CSRF, polls a running run into completion, and never sends an order", async () => {
    const fixture = llmFixture();
    let detailReads = 0;
    const fetch = vi.fn(async (url: string, init?: RequestInit) => {
      if (init?.method === "POST") return mockResponse({ run: runningLlmFixture(), is_replay: false, received_at: fixture.received_at }, 202);
      if (url.includes(`/llm/runs/${fixture.run.run_id}`)) return mockResponse({ run: ++detailReads < 2 ? runningLlmFixture() : fixture.run, received_at: fixture.received_at });
      return routeLlm(url, { empty: true });
    });
    vi.stubGlobal("fetch", fetch);
    mount();
    const start = screen.getByRole("button", { name: "Запустить LLM-анализ" });
    await waitFor(() => expect(start).toBeEnabled());
    await userEvent.click(start);
    expect(await screen.findByText(/Анализ запущен/)).toBeInTheDocument();
    expect(await screen.findByText("Выполняется · пройдено 1 из 6 этапов")).toBeInTheDocument();
    expect(await screen.findByText("Завершён · пройдено 6 из 6 этапов", {}, { timeout: 4500 })).toBeInTheDocument();
    const commands = fetch.mock.calls.filter(([, init]) => init?.method === "POST");
    expect(commands).toHaveLength(1);
    expect(commands[0][1]).toMatchObject({ body: '{"snapshot_id":5,"symbol":"BTCUSDT"}', headers: expect.objectContaining({ "X-CSRF-Token": "csrf" }) });
    expect(fetch.mock.calls.some(([url]) => /orders|trading\//.test(url))).toBe(false);
  });
  it("allows a valid degraded snapshot despite aggregate stale flags and warns about partial sources", async () => {
    const context = llmContextFixture();
    context.snapshot.status = "stale";
    context.snapshot.is_stale = true;
    context.snapshot.snapshot.payload.health.overall = "degraded";
    context.snapshot.snapshot.payload.health.sources[0].name = "CoinDesk";
    context.snapshot.snapshot.payload.health.sources[0].status = "degraded";
    const fixture = llmFixture();
    const fetch = vi.fn(async (url: string, init?: RequestInit) => init?.method === "POST"
      ? mockResponse({ run: fixture.run, is_replay: false, received_at: fixture.received_at }, 202)
      : url.includes("/context/snapshots?") ? mockResponse(context.snapshots)
      : url.includes("/context/snapshot?") ? mockResponse(context.snapshot)
      : routeLlm(url, { empty: true }));
    vi.stubGlobal("fetch", fetch);
    mount();
    const start = screen.getByRole("button", { name: "Запустить LLM-анализ" });
    await waitFor(() => expect(start).toBeEnabled());
    const warning = screen.getByRole("note", { name: "Ограничения источников" });
    expect(warning).toHaveTextContent("Часть источников недоступна");
    expect(warning).toHaveTextContent("Снимок остаётся актуальным");
    expect(warning).toHaveTextContent("CoinDesk");
    await userEvent.click(start);
    await screen.findByText(/Анализ запущен/);
    expect(fetch.mock.calls.filter(([, init]) => init?.method === "POST")).toHaveLength(1);
  });
  it.each(["expired", "future", "stale", "insufficient_data"])("blocks a %s snapshot and context of another instrument", async (condition) => {
    const context = llmContextFixture();
    context.snapshot.status = "stale";
    context.snapshot.is_stale = true;
    context.snapshots.is_stale = true;
    for (const snapshot of [context.snapshot.snapshot, ...context.snapshots.items]) {
      if (condition === "expired") snapshot.valid_until = new Date(Date.now() - 1000).toISOString();
      else if (condition === "future") snapshot.as_of = new Date(Date.now() + 60_000).toISOString();
      else snapshot.payload.health.overall = condition;
    }
    vi.stubGlobal("fetch", vi.fn(async (url: string) => url.includes("/context/snapshots?") ? mockResponse(context.snapshots) : url.includes("/context/snapshot?") ? mockResponse(context.snapshot) : routeLlm(url)));
    mount();
    await screen.findByText(/Готов к запуску/);
    expect(screen.getByRole("button", { name: "Запустить LLM-анализ" })).toBeDisabled();
    await userEvent.selectOptions(screen.getByLabelText("Инструмент"), "ETHUSDT");
    expect(screen.getByRole("combobox", { name: "Свежий снимок контекста" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Запустить LLM-анализ" })).toBeDisabled();
  });
  it.each([403, 503])("blocks cached snapshots after context access fails with HTTP %i", async (status) => {
    const { client } = mount();
    const start = screen.getByRole("button", { name: "Запустить LLM-анализ" });
    await waitFor(() => expect(start).toBeEnabled());
    vi.stubGlobal("fetch", vi.fn(async (url: string) => url.includes("/context/snapshot?")
      ? mockResponse({ message: "Context unavailable" }, status) : routeLlm(url)));
    await act(async () => { await client.invalidateQueries({ queryKey: ["context"] }); });
    await waitFor(() => expect(start).toBeDisabled());
    expect(screen.getByRole("combobox", { name: "Свежий снимок контекста" })).toBeDisabled();
  });
  it("shows a safe provider error without exposing raw provider messages", async () => {
    vi.stubGlobal("fetch", vi.fn(async (url: string, init?: RequestInit) => init?.method === "POST" ? mockResponse({ code: "llm_unavailable", message: "SECRET_PROVIDER_BODY sk-never-display" }, 503) : routeLlm(url, { empty: true })));
    mount();
    const start = screen.getByRole("button", { name: "Запустить LLM-анализ" });
    await waitFor(() => expect(start).toBeEnabled());
    await userEvent.click(start);
    expect(await screen.findByRole("alert")).toHaveTextContent("LLM-провайдер временно недоступен");
    expect(screen.queryByText(/SECRET_PROVIDER_BODY|sk-never-display/)).not.toBeInTheDocument();
  });
  it("does not present a server fallback as a model response after an incomplete run", async () => {
    const run = runningLlmFixture();
    run.status = "failed";
    run.error_code = "llm_timeout";
    run.decision = { action: "no_trade", confidence: 0, reason: "Server fallback", evidence_ids: [], valid_until: run.valid_until, proposed_trade: null };
    run.validation = { accepted_action: "no_trade", reason_codes: ["llm_timeout"], checks: [{ code: "llm_timeout", label: "Complete valid AI analysis", passed: false }], execution_allowed: false };
    run.stages = run.stages.map((stage) => stage.status === "running" ? { ...stage, status: "failed", error_code: "llm_timeout" } : stage.status === "pending" ? { ...stage, status: "skipped" } : stage);
    vi.stubGlobal("fetch", vi.fn(async (url: string) => routeLlm(url, { run })));
    mount();
    const result = await screen.findByRole("region", { name: "Результат анализа" });
    const model = within(result).getByRole("region", { name: "Предложение модели" });
    expect(model).toHaveTextContent("Модельное предложение не получено");
    expect(model).not.toHaveTextContent("0%");
    expect(model).not.toHaveTextContent("Server fallback");
    const validation = within(result).getByRole("region", { name: "Итог обязательной риск-проверки" });
    expect(validation).toHaveTextContent("NO_TRADE · Без сделки");
    expect(validation).toHaveTextContent("Провайдер не ответил за отведённое время");
    expect(validation).not.toHaveTextContent("Предложение прошло проверку");
  });
  it("aborts detail polling and hides private data on logout", async () => {
    let detailSignal: AbortSignal | null = null;
    vi.stubGlobal("fetch", vi.fn(async (url: string, init?: RequestInit) => {
      if (url.includes("/llm/runs/")) {
        detailSignal = init?.signal as AbortSignal;
        return new Promise<Response>((_resolve, reject) => detailSignal!.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError"))));
      }
      return routeLlm(url, { run: runningLlmFixture() });
    }));
    mount();
    await waitFor(() => expect(detailSignal).not.toBeNull());
    act(() => useAuthStore.getState().clear());
    await waitFor(() => expect(detailSignal?.aborted).toBe(true));
    expect(screen.queryByRole("region", { name: "Результат анализа" })).not.toBeInTheDocument();
    expect(screen.queryByText(/llm-fixture-001/)).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Запустить LLM-анализ" })).toBeDisabled();
  });
  it("aborts an in-flight start when the session is revoked", async () => {
    let startSignal: AbortSignal | null = null;
    vi.stubGlobal("fetch", vi.fn(async (url: string, init?: RequestInit) => {
      if (init?.method === "POST") {
        startSignal = init.signal as AbortSignal;
        return new Promise<Response>((_resolve, reject) => startSignal!.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError"))));
      }
      return routeLlm(url, { empty: true });
    }));
    mount();
    const start = screen.getByRole("button", { name: "Запустить LLM-анализ" });
    await waitFor(() => expect(start).toBeEnabled());
    await userEvent.click(start);
    await waitFor(() => expect(startSignal).not.toBeNull());
    act(() => useAuthStore.getState().clear());
    await waitFor(() => expect(startSignal?.aborted).toBe(true));
    expect(screen.queryByText(/Анализ запущен/)).not.toBeInTheDocument();
  });
});
