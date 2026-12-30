import { test, expect, type Page } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";
import operationsFixture from "../src/test/fixtures/operations-context.json" with { type: "json" };
import { autopilotFixture, autopilotIterationFixture, runningAutopilotFixture } from "../src/test/autopilot";

test.use({ channel: "chrome" });

/** Isolated DTO harness: no provider, exchange or real trading commands. */
async function installAutopilotBackend(page: Page, active = false) {
  let fixture = active ? runningAutopilotFixture() : autopilotFixture();
  if (active) fixture.iterations = [autopilotIterationFixture({
    iteration_id: "autopilot-private-iteration-0000000000000000000000000000000000",
    proposal: { qty: "0.002000000000001", price: "4000", stop_loss: "3960" },
  })];
  let authorized = true;
  const commands: { path: string; body: unknown; csrf: string | undefined }[] = [];
  const requests: string[] = [];
  await page.context().addCookies([{
    name: "bks_admin_session", value: "autopilot-e2e-session", domain: "127.0.0.1", path: "/",
    httpOnly: true, sameSite: "Strict", secure: false,
  }]);
  await page.route("**/api/v1/**", async (route) => {
    const request = route.request(), path = new URL(request.url()).pathname;
    const headers = await request.allHeaders();
    requests.push(path);
    const reply = (json: unknown, status = 200) => route.fulfill({ status, json, headers: { "cache-control": "no-store" } });
    if (!authorized || !headers.cookie?.includes("bks_admin_session=autopilot-e2e-session")) {
      await reply({ message: "Session required" }, 401); return;
    }
    if (path === "/api/v1/auth/session") {
      await reply({ username: "autopilot-admin", csrf_token: "autopilot-e2e-csrf", expires_at: new Date(Date.now() + 3_600_000).toISOString() }); return;
    }
    if (request.method() === "POST") {
      if (headers["x-csrf-token"] !== "autopilot-e2e-csrf") { await reply({ message: "CSRF required" }, 403); return; }
      commands.push({ path, body: request.postDataJSON(), csrf: headers["x-csrf-token"] });
      if (path === "/api/v1/auth/logout") {
        authorized = false; await route.fulfill({ status: 204, headers: { "cache-control": "no-store" } }); return;
      }
      if (path.startsWith("/api/v1/autopilot/")) {
        const command = path.split("/").at(-1);
        fixture = runningAutopilotFixture(command === "pause" ? "paused" : command === "stop" ? "stopped" : "running");
        await reply(fixture); return;
      }
      await reply({ message: "Unexpected command" }, 404); return;
    }
    const now = new Date().toISOString();
    const metadata = { environment: "demo", source_time: now, received_at: now, is_stale: false };
    if (path === "/api/v1/autopilot") { await reply({ ...fixture, received_at: now }); return; }
    if (path === "/api/v1/system/status") {
      await reply({
        ...operationsFixture.system, ...metadata,
        components: [{ component: "autopilot", status: "healthy", last_message_at: now, detail: "DEMO pilot configured" }],
        limits: { max_order_notional: "10", max_open_positions: 1, max_daily_loss: "1" },
      }); return;
    }
    if (path === "/api/v1/events") { await reply({ ...metadata, items: [] }); return; }
    if (path === "/api/v1/system/metrics") { await reply({ ...metadata, metrics: {}, unavailable: [], scope: "Test process" }); return; }
    if (path === "/api/v1/strategies") {
      const symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "LINKUSDT"];
      const strategies = [
        "impulse", "rebound", "microtrend", "pullback", "range_breakout", "breakout_retest",
        "vwap_reversion", "orderbook_imbalance",
      ].map((strategy_id) => ({
        strategy_id, mode: ["impulse", "rebound"].includes(strategy_id) ? "legacy" : "shadow",
        version: "1.0", enabled: strategy_id === "microtrend", parameters: {},
      }));
      await reply({ ...metadata, symbols, strategies, shadow_all_pairs: true,
        cells: symbols.flatMap((symbol) => strategies.map(({ strategy_id }) => ({
          symbol, strategy_id, status: strategy_id === "microtrend" ? "BLOCKED" : "OFF",
          evaluated_at: now, expires_at: null, reason_codes: strategy_id === "microtrend" ? ["STALE_BOOK"] : [],
          shadow_all_pairs: strategy_id === "microtrend",
        }))),
      }); return;
    }
    if (path === "/api/v1/strategies/evaluations") {
      await reply({ ...metadata, next_before_id: null, items: [] }); return;
    }
    if (path === "/api/v1/strategies/metrics") {
      await reply({ ...metadata, sample_truncated: false, sample_since: now, rows: [] }); return;
    }
    await reply({ message: "Fixture not found" }, 404);
  });
  await page.routeWebSocket("**/api/v1/stream", (socket) => socket.close());
  await page.routeWebSocket("**/ws/strategies", (socket) => socket.close());
  return { commands, requests };
}

test("autopilot confirms DEMO start, preserves supervision on stop and stops reads after logout", async ({ page }) => {
  const backend = await installAutopilotBackend(page);
  await page.setViewportSize({ width: 1440, height: 1000 });
  await page.goto("/system");
  const panel = page.getByRole("region", { name: "DEMO-автопилот", exact: true });
  const start = panel.getByRole("button", { name: "Запустить DEMO-автопилот", exact: true });
  await expect(start).toBeEnabled();
  await start.focus();
  await page.keyboard.press("Enter");
  const dialog = page.getByRole("dialog");
  await expect(dialog).toContainText("8 USDT на вход, максимум 10 USDT");
  await dialog.getByRole("button", { name: "Подтвердить действие" }).click();
  await expect(panel.getByText("DEMO-пилот запущен сервером.", { exact: true })).toBeVisible();
  await expect(panel.getByText("Работает", { exact: true })).toBeVisible();
  await panel.screenshot({ path: test.info().outputPath("autopilot-desktop.png") });
  await panel.getByRole("button", { name: "Остановить автопилот" }).click();
  await expect(page.getByRole("dialog")).toContainText("сопровождение продолжается");
  await page.getByRole("dialog").getByRole("button", { name: "Подтвердить действие" }).click();
  await expect(panel.getByText("Остановлен", { exact: true })).toBeVisible();
  expect(backend.commands).toEqual([
    { path: "/api/v1/autopilot/start", body: {}, csrf: "autopilot-e2e-csrf" },
    { path: "/api/v1/autopilot/stop", body: {}, csrf: "autopilot-e2e-csrf" },
  ]);
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await page.getByRole("button", { name: "Выйти", exact: true }).click();
  await expect(page).toHaveURL(/\/login$/);
  await expect(panel).toHaveCount(0);
  const reads = backend.requests.filter((path) => path === "/api/v1/autopilot").length;
  await page.waitForTimeout(5_200);
  expect(backend.requests.filter((path) => path === "/api/v1/autopilot").length).toBe(reads);
});

test("the strategy matrix contains six pairs and scrolls inside its panel on mobile", async ({ page }) => {
  await installAutopilotBackend(page);
  await page.setViewportSize({ width: 320, height: 800 });
  await page.goto("/system");
  const matrix = page.getByRole("region", { name: "Матрица стратегий", exact: true });
  await expect(matrix.getByRole("rowheader")).toHaveCount(6);
  await expect(matrix.getByRole("columnheader")).toHaveCount(9);
  const viewport = matrix.getByRole("region", { name: "Статусы стратегий по торговым парам" });
  expect(await viewport.evaluate((element) => element.scrollWidth > element.clientWidth)).toBe(true);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await matrix.getByRole("button", { name: "ETH/USDT · Микротренд · BLOCKED" }).click();
  await expect(matrix.getByText("В журнале пока нет оценок по этому фильтру.")).toBeVisible();
});

test("autopilot reflows at 320px and 200% text with readable journal details", async ({ page }) => {
  await installAutopilotBackend(page, true);
  await page.setViewportSize({ width: 320, height: 800 });
  await page.goto("/system");
  const panel = page.getByRole("region", { name: "DEMO-автопилот", exact: true });
  await expect(panel.getByText(/Последний анализ: Без сделки · NO_TRADE/)).toBeVisible();
  await expect(panel.getByText("Причины: Подходящего сигнала на покупку нет", { exact: true }).filter({ visible: true })).toBeVisible();
  await panel.screenshot({ path: test.info().outputPath("autopilot-mobile.png") });
  await panel.getByText("Лимиты и журнал автопилота", { exact: true }).click();
  await panel.locator("summary").filter({ hasText: /UTC · ETH\/USDT · Без сделки/ }).click();
  await expect(panel.getByText("private-llm-run", { exact: true })).toBeVisible();
  await panel.getByText("Предложение для исполнения", { exact: true }).click();
  await expect(panel.getByText(/0.002000000000001/)).toBeVisible();
  await panel.evaluate((element) => {
    for (const node of element.querySelectorAll<HTMLElement>("p, dt, dd, summary, button, pre"))
      node.style.fontSize = `${parseFloat(getComputedStyle(node).fontSize) * 2}px`;
  });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  expect(await panel.evaluate((element) => element.scrollWidth <= element.clientWidth)).toBe(true);
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await panel.screenshot({ path: test.info().outputPath("autopilot-mobile-text-200.png") });
});
