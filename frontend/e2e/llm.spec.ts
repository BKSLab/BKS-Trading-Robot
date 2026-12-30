import { test, expect, type Page } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";
import { llmContextFixture, llmFixture, runningLlmFixture } from "../src/test/llm";

test.use({ channel: "chrome" });

/** Browser contract harness: fixtures only, never an LLM provider or exchange. */
async function installLlmBackend(page: Page, options: { empty?: boolean; providerError?: boolean; running?: boolean; degradedContext?: boolean } = {}) {
  const fixture = llmFixture();
  const commands: { path: string; body: unknown; csrf: string | undefined }[] = [];
  const requests: string[] = [];
  let authorized = true;
  let created = !options.empty;
  let detailReads = 0;
  await page.context().addCookies([{ name: "bks_admin_session", value: "llm-e2e-session", domain: "127.0.0.1", path: "/", httpOnly: true, secure: false, sameSite: "Strict" }]);
  await page.route("**/api/v1/**", async (route) => {
    const request = route.request(), url = new URL(request.url()), method = request.method();
    requests.push(url.pathname);
    const headers = { "access-control-allow-origin": "http://127.0.0.1:4173", "access-control-allow-credentials": "true", "access-control-allow-headers": "Content-Type,X-CSRF-Token", "access-control-allow-methods": "GET,POST,OPTIONS", "cache-control": "no-store" };
    const reply = (json: unknown, status = 200) => route.fulfill({ status, json, headers });
    if (method === "OPTIONS") { await route.fulfill({ status: 204, headers }); return; }
    const requestHeaders = await request.allHeaders();
    const cookieValid = requestHeaders.cookie?.includes("bks_admin_session=llm-e2e-session");
    if (!authorized || !cookieValid) { await reply({ code: "unauthorized", message: "Session required" }, 401); return; }
    if (url.pathname === "/api/v1/auth/session") {
      await reply({ username: "llm-admin", csrf_token: "llm-e2e-csrf", expires_at: new Date(Date.now() + 3_600_000).toISOString() }); return;
    }
    if (method === "POST") {
      commands.push({ path: url.pathname, body: request.postData() ? request.postDataJSON() : null, csrf: requestHeaders["x-csrf-token"] });
      if (requestHeaders["x-csrf-token"] !== "llm-e2e-csrf") { await reply({ message: "CSRF rejected" }, 403); return; }
      if (url.pathname === "/api/v1/auth/logout") { authorized = false; await route.fulfill({ status: 204, headers }); return; }
      if (url.pathname === "/api/v1/llm/runs") {
        if (options.providerError) { await reply({ code: "llm_unavailable", message: "SECRET_PROVIDER_BODY sk-fixture-secret" }, 503); return; }
        created = true;
        await reply({ run: runningLlmFixture(), is_replay: false, received_at: fixture.received_at }, 202); return;
      }
      await reply({ message: "Unexpected command" }, 404); return;
    }
    if (url.pathname === "/api/v1/llm/config") { await reply(fixture.config); return; }
    if (url.pathname === "/api/v1/llm/runs") {
      await reply({ items: created ? [options.running ? runningLlmFixture() : fixture.run] : [], limit: 20, offset: 0, environment: "paper", received_at: new Date().toISOString() }); return;
    }
    if (url.pathname.startsWith("/api/v1/llm/runs/")) {
      const run = options.running || (options.empty && ++detailReads < 2) ? runningLlmFixture() : fixture.run;
      await reply({ run, received_at: new Date().toISOString() }); return;
    }
    const context = llmContextFixture(url.searchParams.get("symbol") === "ETHUSDT" ? "ETHUSDT" : "BTCUSDT");
    if (options.degradedContext) {
      context.snapshot.status = "stale";
      context.snapshot.is_stale = true;
      context.snapshot.snapshot.payload.health.overall = "degraded";
      context.snapshot.snapshot.payload.health.sources.push({
        ...context.snapshot.snapshot.payload.health.sources[0], source_id: 2,
        name: "CoinDesk", status: "degraded",
      });
    }
    const paths: Record<string, unknown> = { "/api/v1/context/snapshot": context.snapshot, "/api/v1/context/snapshots": context.snapshots, "/api/v1/system/status": context.system };
    await reply(paths[url.pathname] ?? { message: "Unknown fixture route" }, paths[url.pathname] ? 200 : 404);
  });
  await page.routeWebSocket("**/api/v1/stream", (socket) => {
    const ts = new Date().toISOString();
    socket.send(JSON.stringify({ msg: "snapshot_begin", environment: "paper", ts, symbols: [] }));
    socket.send(JSON.stringify({ msg: "snapshot_end", environment: "paper", ts }));
  });
  return { commands, requests, fixture };
}

test("LLM: starts through the admin session, completes six stages and separates model action from risk result", async ({ page }) => {
  const backend = await installLlmBackend(page, { empty: true, degradedContext: true });
  await page.setViewportSize({ width: 1440, height: 1100 });
  await page.goto("/llm");
  await expect(page.getByRole("heading", { name: "LLM-анализ", exact: true })).toBeVisible();
  const start = page.getByRole("button", { name: "Запустить LLM-анализ", exact: true });
  await expect(start).toBeEnabled();
  await expect(page.getByRole("note", { name: "Ограничения источников", exact: true })).toContainText("CoinDesk");
  await start.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByText("Выполняется · пройдено 1 из 6 этапов", { exact: true })).toBeVisible();
  await expect(page.getByText("Завершён · пройдено 6 из 6 этапов", { exact: true })).toBeVisible();
  const result = page.getByRole("region", { name: "Результат анализа", exact: true });
  await expect(result.getByRole("region", { name: "Предложение модели", exact: true })).toContainText("BUY · Купить");
  await expect(result.getByRole("region", { name: "Итог обязательной риск-проверки", exact: true })).toContainText("NO_TRADE · Без сделки");
  await expect(result).toContainText("Исполнение заблокировано");
  await expect(result).toContainText("вероятность дохода не рассчитывается");
  await expect(page.getByText("Подтверждённое обновление сети", { exact: true })).toBeVisible();
  await expect(page.getByText("Модель предложила покупку, однако обязательная проверка запретила новую сделку.", { exact: true })).toBeVisible();
  await page.getByText("Точные входы запуска и итог проверки", { exact: true }).click();
  await expect(page.getByRole("region", { name: "Выбранный запуск", exact: true })).toContainText("Сохранённый контекст первоначального запуска.");
  await page.getByText("Точные входы запуска и итог проверки", { exact: true }).click();
  expect(backend.commands).toEqual([{ path: "/api/v1/llm/runs", body: { snapshot_id: 5, symbol: "BTCUSDT" }, csrf: "llm-e2e-csrf" }]);
  expect(backend.requests.some((path) => /orders|trading\//.test(path))).toBe(false);
  await page.locator("main").evaluate((element) => { element.scrollTop = 0; });
  await page.screenshot({ path: test.info().outputPath("llm-overview-desktop.png") });
  await page.getByRole("region", { name: "Цепочка анализа", exact: true }).evaluate((element) => element.scrollIntoView({ block: "start" }));
  await page.screenshot({ path: test.info().outputPath("llm-completed-desktop.png") });
});

test("LLM: provider errors are safe and a running run disappears on logout", async ({ page }) => {
  const backend = await installLlmBackend(page, { empty: true, providerError: true });
  await page.goto("/llm");
  const start = page.getByRole("button", { name: "Запустить LLM-анализ", exact: true });
  await expect(start).toBeEnabled();
  await start.click();
  await expect(page.getByRole("alert")).toContainText("LLM-провайдер временно недоступен");
  await expect(page.getByText(/SECRET_PROVIDER_BODY|sk-fixture-secret/)).toHaveCount(0);
  await page.getByRole("button", { name: "Выйти", exact: true }).click();
  await expect(page).toHaveURL(/\/login$/);
  await expect(start).toHaveCount(0);
  await expect(page.getByRole("navigation")).toHaveCount(0);
  expect(backend.commands.map((command) => command.path)).toEqual(["/api/v1/llm/runs", "/api/v1/auth/logout"]);
});

test("LLM: active polling stops after logout and exact outputs stay private", async ({ page }) => {
  const backend = await installLlmBackend(page, { running: true });
  await page.goto("/llm");
  await expect(page.getByText("Выполняется · пройдено 1 из 6 этапов", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Выйти", exact: true }).click();
  await expect(page).toHaveURL(/\/login$/);
  await expect(page.getByRole("region", { name: "Ответы по этапам", exact: true })).toHaveCount(0);
  const count = backend.requests.filter((path) => path.includes("/llm/runs/")).length;
  await page.waitForTimeout(1700);
  expect(backend.requests.filter((path) => path.includes("/llm/runs/")).length).toBe(count);
});

test("LLM: 320px, 200% text, keyboard controls and six readable stage responses", async ({ page }) => {
  await installLlmBackend(page);
  await page.setViewportSize({ width: 320, height: 800 });
  await page.goto("/llm");
  await expect(page.getByRole("region", { name: "Результат анализа", exact: true })).toBeVisible();
  await page.getByRole("region", { name: "Новый анализ", exact: true }).screenshot({ path: test.info().outputPath("llm-launch-mobile.png") });
  await page.getByText("Модели и лимиты анализа", { exact: true }).click();
  await page.evaluate(async () => {
    document.documentElement.style.fontSize = "200%";
    await document.fonts.ready;
    await new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve())));
  });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  const instrument = page.getByRole("combobox", { name: "Инструмент", exact: true });
  await instrument.focus();
  await expect(instrument).toBeInViewport({ ratio: 1 });
  await page.keyboard.press("End");
  await expect(instrument).toHaveValue("ETHUSDT");
  await expect(page.getByRole("button", { name: "Запустить LLM-анализ", exact: true })).toBeEnabled();
  await instrument.selectOption("BTCUSDT");
  await expect(page.getByRole("region", { name: "Ответы по этапам", exact: true })).toBeVisible();
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await test.info().attach("llm-reflow", { contentType: "application/json", body: JSON.stringify(await page.evaluate(() => ({ viewport: innerWidth, documentWidth: document.documentElement.scrollWidth, fontSize: getComputedStyle(document.documentElement).fontSize }))) });
  await page.getByRole("region", { name: "Результат анализа", exact: true }).screenshot({ path: test.info().outputPath("llm-result-mobile-200pct.png") });
});
