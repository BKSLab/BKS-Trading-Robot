import { test, expect, type Page, type WebSocketRoute } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";
import tradingFixture from "../src/test/fixtures/trading-overview.json" with { type: "json" };
import operationsFixture from "../src/test/fixtures/operations-context.json" with { type: "json" };
import portfolioFixture from "../src/test/fixtures/portfolio.json" with { type: "json" };
import analysisFixture from "../src/test/fixtures/analysis-decisions.json" with { type: "json" };
import { marketFixture } from "../src/test/market";
import { tickerEvent } from "../src/test/stream";
import { accountObservationFixture, disabledAccountObservationFixture } from "../src/test/account-observation";

test.use({ channel: "chrome" });

/** Isolated DTO fixtures only: this harness never sends exchange commands. */
async function installBackend(
  page: Page,
  options: { anonymous?: boolean; newerContext?: boolean; observation?: ReturnType<typeof accountObservationFixture> } = {},
) {
  const sockets: WebSocketRoute[] = [];
  const commands: {
    path: string;
    body: unknown;
    csrf: string | undefined;
    origin: string | undefined;
  }[] = [];
  const requests: string[] = [];
  let authorized = !options.anonymous;
  let paused = false;
  if (authorized)
    await page
      .context()
      .addCookies([
        {
          name: "bks_admin_session",
          value: "e2e-session",
          domain: "127.0.0.1",
          path: "/",
          httpOnly: true,
          secure: false,
          sameSite: "Strict",
        },
      ]);
  const now = new Date().toISOString();
  function fresh<T>(value: T): T {
    const offset = Date.now() - Date.parse("2026-10-15T10:00:00Z");
    return JSON.parse(
      JSON.stringify(value).replace(
        /2026-10-15T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|\+00:00)/g,
        (time) => new Date(Date.parse(time) + offset).toISOString(),
      ),
    ) as T;
  }
  await page.route("**/api/v1/**", async (route) => {
    const request = route.request(),
      url = new URL(request.url()),
      method = request.method();
    requests.push(url.pathname);
    const requestHeaders = await request.allHeaders();
    const cookieValid =
      requestHeaders.cookie?.includes("bks_admin_session=e2e-session") === true;
    const headers = {
      "access-control-allow-origin": "http://127.0.0.1:4173",
      "access-control-allow-credentials": "true",
      "access-control-allow-headers": "Content-Type,X-CSRF-Token",
      "access-control-allow-methods": "GET,POST,PATCH,OPTIONS",
      "cache-control": "no-store",
    };
    if (method === "OPTIONS") {
      await route.fulfill({ status: 204, headers });
      return;
    }
    const reply = (
      json: unknown,
      status = 200,
      additional: Record<string, string> = {},
    ) =>
      route.fulfill({ status, json, headers: { ...headers, ...additional } });
    const session = {
      username: "test-admin",
      csrf_token: "e2e-csrf",
      expires_at: new Date(Date.now() + 3_600_000).toISOString(),
    };
    if (url.pathname === "/api/v1/auth/login") {
      authorized = true;
      await reply(session, 200, {
        "set-cookie":
          "bks_admin_session=e2e-session; HttpOnly; SameSite=Strict; Path=/",
      });
      return;
    }
    if (url.pathname === "/api/v1/auth/session") {
      await reply(
        authorized && cookieValid ? session : { message: "Session required" },
        authorized && cookieValid ? 200 : 401,
      );
      return;
    }
    if (!authorized || !cookieValid) {
      await reply({ message: "Session required" }, 401);
      return;
    }
    const market =
      /\/market\/(BTCUSDT|ETHUSDT)\/(ticker|candles|orderbook|trades)$/.exec(
        url.pathname,
      );
    if (market) {
      const fixture = marketFixture(
        market[1] as "BTCUSDT" | "ETHUSDT",
        (url.searchParams.get("interval") ?? "1") as "1",
      );
      await reply(fixture[market[2] as keyof typeof fixture]);
      return;
    }
    if (method !== "GET") {
      const csrf = requestHeaders["x-csrf-token"],
        origin = requestHeaders.origin;
      commands.push({
        path: url.pathname,
        body: request.postDataJSON(),
        csrf,
        origin,
      });
      if (csrf !== session.csrf_token || origin !== "http://127.0.0.1:4173") {
        await reply({ message: "CSRF rejected" }, 403);
        return;
      }
      if (url.pathname === "/api/v1/auth/logout") {
        authorized = false;
        await route.fulfill({
          status: 204,
          headers: {
            ...headers,
            "set-cookie": "bks_admin_session=; Max-Age=0; Path=/",
          },
        });
        return;
      }
      if (url.pathname.endsWith("/cancel")) {
        await reply(
          {
            ...fresh(tradingFixture.orders),
            intent_id: tradingFixture.orders.items[0].intent_id,
            status: "CANCEL_REQUESTED",
          },
          202,
        );
        return;
      }
      if (url.pathname.endsWith("/pause") || url.pathname.endsWith("/resume")) {
        paused = url.pathname.endsWith("/pause");
        await reply({
          ...fresh(operationsFixture.system),
          entries_paused: paused,
          updated_at: now,
        });
        return;
      }
      if (url.pathname.endsWith("/cancel-entries")) {
        await reply({
          ...fresh(operationsFixture.system),
          items: [],
          errors: [],
        });
        return;
      }
      if (url.pathname === "/api/v1/analysis/mock") {
        await reply(fresh(analysisFixture.mock));
        return;
      }
      await reply({ message: "Unexpected fixture command" }, 404);
      return;
    }
    const paths: Record<string, unknown> = {
      "/api/v1/orders": fresh(tradingFixture.orders),
      "/api/v1/executions": fresh(tradingFixture.executions),
      "/api/v1/trades": fresh(tradingFixture.trades),
      "/api/v1/account/balances": fresh(tradingFixture.balances),
      "/api/v1/account/summary": fresh(portfolioFixture),
      "/api/v1/account/observation": options.observation ?? disabledAccountObservationFixture(),
      "/api/v1/system/status": {
        ...fresh(operationsFixture.system),
        trading: {
          ...operationsFixture.system.trading,
          entries_paused: paused,
        },
      },
      "/api/v1/system/metrics": fresh(operationsFixture.metrics),
      "/api/v1/events": fresh(operationsFixture.audit),
      "/api/v1/context/sources": fresh(operationsFixture.sources),
      "/api/v1/context/events": fresh(operationsFixture.events),
      "/api/v1/context/snapshot": fresh(operationsFixture.snapshot),
      "/api/v1/context/snapshots": fresh(operationsFixture.snapshots),
      "/api/v1/context/trends": fresh(operationsFixture.trends),
      "/api/v1/context/health": fresh(operationsFixture.health),
      "/api/v1/decisions": fresh(analysisFixture.decisions),
      [`/api/v1/decisions/${analysisFixture.decision.decision.decision_id}`]:
        fresh(analysisFixture.decision),
      "/api/v1/analysis/runs": fresh(analysisFixture.runs),
      [`/api/v1/analysis/runs/${analysisFixture.run.analysis.analysis_run_id}`]:
        fresh(analysisFixture.run),
      "/api/v1/context/snapshots/5": fresh(operationsFixture.snapshot),
    };
    if (options.newerContext && url.pathname === "/api/v1/context/snapshot") {
      const current = fresh(operationsFixture.snapshot);
      current.snapshot.id = 999;
      current.snapshot.payload.narrative = "FUTURE NEWS NOT KNOWN AT DECISION";
      await reply(current);
      return;
    }
    if (
      url.pathname ===
      `/api/v1/orders/${tradingFixture.orders.items[0].intent_id}`
    ) {
      await reply({
        ...fresh(tradingFixture.orders),
        item: fresh(tradingFixture.orders.items[0]),
        fills: fresh(tradingFixture.executions.items),
        trade_cycle: fresh(tradingFixture.trades.items[0]),
      });
      return;
    }
    await reply(
      paths[url.pathname] ?? { message: "Unknown fixture route" },
      paths[url.pathname] ? 200 : 404,
    );
  });
  await page.routeWebSocket("**/api/v1/stream", (socket) => {
    sockets.push(socket);
    const ts = new Date().toISOString();
    socket.send(
      JSON.stringify({
        msg: "snapshot_begin",
        environment: "paper",
        ts,
        symbols: ["BTCUSDT", "ETHUSDT"].map((symbol) => ({
          symbol,
          is_stale: false,
          source_time: ts,
        })),
      }),
    );
    for (const symbol of ["BTCUSDT", "ETHUSDT"] as const) {
      const fixture = marketFixture(symbol);
      for (const [type, payload] of [
        ["market.ticker", fixture.ticker.ticker],
        ["market.orderbook", fixture.orderbook.orderbook],
        [
          "market.kline",
          {
            ...fixture.candles.candles.at(-1),
            open_time: new Date(
              Math.floor(Date.now() / 60_000) * 60_000,
            ).toISOString(),
            is_closed: false,
          },
        ],
      ] as const)
        socket.send(
          JSON.stringify({
            type,
            payload,
            schema_version: "1",
            event_id: `snapshot-${sockets.length}-${symbol}-${type}`,
            timestamp_utc: ts,
            environment: "paper",
            source: "bybit",
          }),
        );
    }
    socket.send(JSON.stringify({ msg: "snapshot_end", ts }));
    socket.onMessage(() =>
      socket.send(
        JSON.stringify({ msg: "heartbeat", ts: new Date().toISOString() }),
      ),
    );
  });
  return { commands, sockets, requests };
}

test("UC-01: keyboard observation, pair selection, chart table and axe", async ({
  page,
}) => {
  await installBackend(page);
  await page.goto("/market");
  await expect(
    page.getByRole("heading", { name: "Рынок", exact: true }),
  ).toBeVisible();
  await page.keyboard.press("Tab");
  await expect(
    page.getByRole("link", { name: "Перейти к содержимому" }),
  ).toBeFocused();
  await page
    .getByRole("combobox", { name: "Инструмент", exact: true })
    .selectOption("ETHUSDT");
  await expect(
    page.getByRole("figure", { name: "Свечной график ETHUSDT, 1m" }),
  ).toBeVisible();
  await expect(page.getByRole("table").first()).toBeVisible();
  // A WS candle can render the chart before the selected pair's REST data.
  // Audit the loaded controls, not a disabled-to-enabled render in flight.
  for (const name of [
    "Обновить снимок",
    "Более старые свечи",
    "Обновить снимок публичных сделок",
  ]) {
    await expect(page.getByRole("button", { name, exact: true })).toBeEnabled();
  }
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
});

test("UC-02: confirmed journal, cancellation confirmation, real CSRF and logout purge", async ({
  page,
}) => {
  const backend = await installBackend(page, { anonymous: true });
  await page.goto("/orders");
  await expect(page).toHaveURL(/\/login$/);
  await expect(page.getByRole("navigation")).toHaveCount(0);
  await page.getByLabel("Логин", { exact: true }).fill("test-admin");
  await page.getByLabel("Пароль", { exact: true }).fill("fixture-password");
  await page.getByRole("button", { name: "Войти", exact: true }).click();
  await expect(page).toHaveURL("http://127.0.0.1:4173/");
  await page.goto("/orders");
  const reconciliationStatus = page.getByRole("cell", {
    name: "Ожидается сверка Требуется сверка fills",
    exact: true,
  });
  await expect(reconciliationStatus).toBeVisible();
  await page
    .getByRole("button", {
      name: `Отменить ${tradingFixture.orders.items[0].order_link_id}`,
      exact: true,
    })
    .click();
  expect(backend.commands).toHaveLength(0);
  await page.getByRole("button", { name: "Подтвердить действие" }).click();
  await expect(
    page.getByText(/Окончательный статус ожидает подтверждения/),
  ).toBeVisible();
  expect(backend.commands[0].csrf).toBe("e2e-csrf");
  await page.getByRole("button", { name: "Выйти", exact: true }).click();
  await expect(page).toHaveURL(/\/login$/);
  await expect(page.getByRole("navigation")).toHaveCount(0);
  await expect(reconciliationStatus).toHaveCount(0);
  expect(
    await page.evaluate(() => localStorage.getItem("bks-ui")),
  ).not.toContain("fixture-password");
  await page.goBack();
  await expect(page).toHaveURL(/\/login$/);
  await expect(page.getByRole("navigation")).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Войти", exact: true })).toBeVisible();
  await page.reload();
  await expect(page.getByRole("navigation")).toHaveCount(0);
});

test("UC-03: pause preserves independent cancel/close actions", async ({
  page,
}) => {
  const backend = await installBackend(page);
  await page.goto("/system");
  await page
    .getByRole("button", { name: "Пауза новых сделок", exact: true })
    .click();
  await expect(page.getByRole("dialog")).toContainText(
    "Защитные заявки сохраняются, позиции не закрываются",
  );
  expect(backend.commands).toHaveLength(0);
  await page.getByRole("button", { name: "Подтвердить действие" }).click();
  await expect(
    page.getByText(/Пауза новых входов подтверждена сервером/),
  ).toBeVisible();
  expect(backend.commands.map((command) => command.path)).toEqual([
    "/api/v1/trading/pause",
  ]);
});

test("UC-04: sequence gap marks recovery and reconnect takes a new snapshot", async ({
  page,
}) => {
  const backend = await installBackend(page);
  await page.goto("/market");
  await expect(
    page.getByRole("status").filter({ hasText: "Live" }),
  ).toBeVisible();
  const tradeRows = page
    .getByRole("region", { name: "Лента публичных сделок", exact: true })
    .getByRole("row");
  await expect(tradeRows).toHaveCount(4);
  const initialConnections = backend.sockets.length;
  backend.sockets.at(-1)!.send(JSON.stringify(tickerEvent("gap", 2)));
  await expect(
    page.getByRole("status").filter({ hasText: "Восстановление" }),
  ).toBeVisible();
  await expect
    .poll(() => backend.sockets.length)
    .toBeGreaterThan(initialConnections);
  await expect(
    page.getByRole("status").filter({ hasText: "Live" }),
  ).toBeVisible();
  await expect(tradeRows).toHaveCount(4);
});

test("UC-05: recorded decision recovers its exact historical context", async ({
  page,
}) => {
  const backend = await installBackend(page, { newerContext: true });
  await page.goto("/decisions");
  await page
    .getByRole("button", {
      name: `Открыть решение ${analysisFixture.decision.decision.decision_id}`,
      exact: true,
    })
    .click();
  const context = page.getByRole("region", {
    name: "Контекст принятого решения",
    exact: true,
  });
  await expect(context).toContainText("Deterministic context, no LLM.");
  await expect(context).not.toContainText("FUTURE NEWS");
  expect(backend.requests).toContain("/api/v1/context/snapshots/5");
  await expect(
    page.getByRole("region", { name: "Трасса решения", exact: true }),
  ).toContainText("Нет исполнений");
});

test("real account observation: isolated mainnet wallet, fees and mobile read-only state", async ({ page }) => {
  const backend = await installBackend(page, { observation: accountObservationFixture() });
  await page.goto("/portfolio");
  const account = page.getByRole("region", { name: "Реальный аккаунт Bybit · только чтение", exact: true });
  await expect(account).toContainText("Ненулевых остатков в торговом кошельке нет.");
  await expect(account).toContainText("REST: актуально");
  await expect(account).toContainText("Приватный WS: подключён");
  await expect(account.getByRole("row", { name: "BTCUSDT 0.1% 0.16%", exact: true })).toBeVisible();
  await expect(page.getByText("Портфель робота · PAPER · виртуальные средства", { exact: true })).toBeVisible();
  await account.getByRole("button", { name: "Обновить аккаунт", exact: true }).click();
  expect(backend.commands).toEqual([]);
  await page.setViewportSize({ width: 320, height: 800 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
});

test("a11y: 320px reflow, 200% text zoom and reduced motion", async ({
  page,
}) => {
  await installBackend(page);
  await page.setViewportSize({ width: 320, height: 800 });
  await page.goto("/portfolio");
  await expect(
    page.getByRole("heading", { name: "Портфель и PnL" }),
  ).toBeVisible();
  for (const name of ["Обновить портфель", "Экспорт CSV"]) {
    await expect(page.getByRole("button", { name, exact: true })).toBeEnabled();
  }
  await page.evaluate(async () => {
    document.documentElement.style.fontSize = "200%";
    await document.fonts.ready;
    await new Promise<void>((resolve) => {
      requestAnimationFrame(() => requestAnimationFrame(() => resolve()));
    });
  });
  await expect(page.locator("html")).toHaveCSS("font-size", "32px");
  await expect(page.locator("body")).toHaveCSS("color", "rgb(237, 242, 247)");
  await test.info().attach("reflow-render", {
    contentType: "application/json",
    body: JSON.stringify(
      await page.evaluate(() => ({
        rootFontSize: getComputedStyle(document.documentElement).fontSize,
        bodyColor: getComputedStyle(document.body).color,
        fontsStatus: document.fonts.status,
        viewportWidth: innerWidth,
        documentWidth: document.documentElement.scrollWidth,
      })),
    ),
  });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= window.innerWidth,
    ),
  ).toBe(true);
  expect(
    await page.evaluate(
      () => matchMedia("(prefers-reduced-motion: reduce)").matches,
    ),
  ).toBe(true);
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
});

test("a11y: short 320px viewport keeps focused controls and navigation visible", async ({
  page,
}) => {
  await installBackend(page);
  await page.setViewportSize({ width: 320, height: 320 });
  await page.goto("/market");
  await expect(
    page.getByRole("button", { name: "Обновить снимок", exact: true }),
  ).toBeEnabled();
  const instrument = page.getByRole("combobox", {
    name: "Инструмент",
    exact: true,
  });
  await instrument.focus();
  await expect(instrument).toBeInViewport({ ratio: 1 });
  await page.keyboard.press("End");
  await expect(instrument).toHaveValue("ETHUSDT");
  await expect(
    page.getByRole("figure", { name: "Свечной график ETHUSDT, 1m" }),
  ).toBeVisible();
  const settings = page
    .getByRole("navigation", { name: "Основная навигация", exact: true })
    .getByRole("link", { name: "Настройки", exact: true });
  await settings.focus();
  await expect(settings).toBeInViewport({ ratio: 1 });
  await page.keyboard.press("Enter");
  await expect(
    page.getByRole("heading", { name: "Настройки", exact: true }),
  ).toBeVisible();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= window.innerWidth,
    ),
  ).toBe(true);
});
