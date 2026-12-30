import { test, expect } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";

test.use({ channel: "chrome" });

test("login is a focused standalone page with no application or external assets", async ({ page }) => {
  const dependencies: string[] = [];
  page.on("request", (request) => {
    if (request.resourceType() !== "document") dependencies.push(request.url());
  });
  await page.setViewportSize({ width: 1440, height: 900 });
  await page.goto("/login");
  await expect(page).toHaveTitle("Вход");
  await expect(page.getByRole("heading", { name: "Вход", exact: true })).toBeVisible();
  await expect(page.getByRole("navigation")).toHaveCount(0);
  await expect(page.getByRole("link")).toHaveCount(0);
  await expect(page.locator("input")).toHaveCount(2);
  await expect(page.getByLabel("Логин", { exact: true })).toBeFocused();
  await expect(page.getByText(/BKS|Bybit|LLM|Ордера|Портфель/i)).toHaveCount(0);
  expect(dependencies).toEqual([]);
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await page.screenshot({ path: test.info().outputPath("login-desktop.png") });
});

for (const [status, text] of [
  [401, "Неверный логин или пароль."],
  [429, "Слишком много попыток. Подождите и попробуйте снова."],
  [503, "Вход временно недоступен. Попробуйте позже."],
] as const) {
  test(`login handles ${status} safely and clears the password while pending`, async ({ page }) => {
    let release!: () => void;
    const ready = new Promise<void>((resolve) => { release = resolve; });
    await page.route("**/api/v1/auth/login", async (route) => {
      await ready;
      await route.fulfill({ status, json: { message: "PRIVATE_PROVIDER_BODY" }, headers: { "cache-control": "no-store" } });
    });
    await page.goto("/login");
    await page.getByLabel("Логин", { exact: true }).fill("fixture-user");
    await page.getByLabel("Пароль", { exact: true }).fill("fixture-password");
    await page.getByRole("button", { name: "Войти", exact: true }).click();
    await expect(page.getByLabel("Пароль", { exact: true })).toHaveValue("");
    await expect(page.getByRole("button", { name: "Вход…", exact: true })).toBeDisabled();
    expect(await page.evaluate(() => JSON.stringify({ local: localStorage, session: sessionStorage }))).not.toContain("fixture-password");
    release();
    await expect(page.getByRole("alert")).toHaveText(text);
    await expect(page.getByLabel("Пароль", { exact: true })).toBeFocused();
    await expect(page.getByLabel("Логин", { exact: true })).toHaveValue("fixture-user");
    await expect(page.getByRole("button", { name: "Войти", exact: true })).toBeEnabled();
    await expect(page.getByText("PRIVATE_PROVIDER_BODY")).toHaveCount(0);
    await expect(page.getByRole("navigation")).toHaveCount(0);
  });
}

test("login posts only to the same origin and always replaces the location with root", async ({ page }) => {
  const submissions: { url: string; body: unknown; origin: string | undefined }[] = [];
  await page.route("**/api/v1/auth/login", async (route) => {
    const request = route.request();
    const headers = await request.allHeaders();
    submissions.push({ url: request.url(), body: request.postDataJSON(), origin: headers.origin });
    await route.fulfill({
      status: 200,
      json: { username: "fixture-user", csrf_token: "fixture-csrf", expires_at: new Date(Date.now() + 60_000).toISOString() },
      headers: { "set-cookie": "bks_admin_session=fixture-session; Path=/; HttpOnly; SameSite=Strict", "cache-control": "no-store" },
    });
  });
  await page.route("http://127.0.0.1:4173/", (route) => route.fulfill({
    contentType: "text/html", body: "<!doctype html><html lang='ru'><title>Сессия подтверждена</title><main>Сессия подтверждена</main></html>",
  }));
  await page.goto("/login?return=https%3A%2F%2Fexample.invalid");
  await page.getByLabel("Логин", { exact: true }).fill("fixture-user");
  await page.getByLabel("Пароль", { exact: true }).fill("fixture-password");
  await page.getByRole("button", { name: "Войти", exact: true }).click();
  await expect(page).toHaveURL("http://127.0.0.1:4173/");
  expect(submissions).toEqual([{
    url: "http://127.0.0.1:4173/api/v1/auth/login",
    body: { username: "fixture-user", password: "fixture-password" },
    origin: "http://127.0.0.1:4173",
  }]);
  expect(await page.evaluate(() => JSON.stringify({ local: localStorage, session: sessionStorage, cookies: document.cookie }))).not.toMatch(/fixture-password|fixture-csrf|fixture-session/);
});

test("login reflows at 320px, supports keyboard navigation and 200% text", async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 720 });
  await page.goto("/login");
  await expect(page.getByLabel("Логин", { exact: true })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(page.getByLabel("Пароль", { exact: true })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(page.getByRole("button", { name: "Войти", exact: true })).toBeFocused();
  await page.screenshot({ path: test.info().outputPath("login-mobile.png") });
  await page.evaluate(() => {
    for (const element of document.querySelectorAll<HTMLElement>("h1, p, label, input, button"))
      element.style.fontSize = `${parseFloat(getComputedStyle(element).fontSize) * 2}px`;
  });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await expect(page.getByRole("button", { name: "Войти", exact: true })).toBeInViewport();
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
  await page.screenshot({ path: test.info().outputPath("login-mobile-text-200.png"), fullPage: true });
});
