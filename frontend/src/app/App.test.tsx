import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";
import { describe, expect, it } from "vitest";
import { App } from "@/app/App";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeAll, beforeEach, vi } from "vitest";

beforeAll(async () => {
  // Compile the real lazy chunks before timing navigation assertions in jsdom.
  await Promise.all([
    import("@/pages/OverviewPage"),
    import("@/pages/MarketPage"),
    import("@/pages/SettingsPage"),
    import("@/pages/NotFoundPage"),
  ]);
});

beforeEach(() => {
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue({ ok: false, status: 503, json: async () => ({ message: "Сервис временно недоступен" }) }));
});
afterEach(() => vi.unstubAllGlobals());

function renderApp(initialPath = "/") {
  return render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: Infinity } } })}>
      <MemoryRouter initialEntries={[initialPath]}>
        <App />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe("маршрутизация", () => {
  it("показывает обзор по умолчанию с неподключёнными источниками", async () => {
    renderApp();

    expect(await screen.findByRole("heading", { name: "Обзор" })).toBeInTheDocument();
    // Неизвестные показатели и недоступные источники не становятся моками.
    expect(screen.getAllByText("Не подключено").length).toBeGreaterThanOrEqual(2);
  });

  it("переходит между разделами по навигации", async () => {
    const user = userEvent.setup();
    renderApp();

    await user.click(await screen.findByRole("link", { name: "Рынок" }));
    expect(await screen.findByRole("heading", { name: "Рынок" })).toBeInTheDocument();

    await user.click(screen.getByRole("link", { name: "Настройки" }));
    expect(await screen.findByRole("heading", { name: "Настройки" })).toBeInTheDocument();
  });

  it("показывает 404 на неизвестный маршрут", async () => {
    renderApp("/no-such-page");

    expect(await screen.findByRole("heading", { name: "Страница не найдена" })).toBeInTheDocument();
  });
});
