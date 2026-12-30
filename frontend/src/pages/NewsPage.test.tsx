import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "jest-axe";
import NewsPage from "@/pages/NewsPage";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { mockResponse } from "@/test/market";
import { operationsFixture, routeOperations } from "@/test/operations";
const clients: QueryClient[] = [];
beforeEach(() => {
  useAuthStore.getState().authorize({
    username: "test",
    csrf_token: "csrf",
    expires_at: new Date(Date.now() + 60_000).toISOString(),
  });
  useUiStore.setState({ tradingMode: "paper" });
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string) => routeOperations(url)),
  );
});
afterEach(() => {
  clients.splice(0).forEach((client) => client.clear());
  vi.unstubAllGlobals();
  useAuthStore.getState().clear();
});
function mount() {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false, gcTime: Infinity } },
  });
  clients.push(client);
  return {
    ...render(
      <QueryClientProvider client={client}>
        <main>
          <NewsPage />
        </main>
      </QueryClientProvider>,
    ),
    client,
  };
}
function optionalSourceFixture() {
  const fixture = operationsFixture();
  const base = fixture.sources.items[0];
  const source = (
    id: number,
    name: string,
    enabled: boolean,
    tags: string[],
  ) => ({
    ...base,
    id,
    name,
    enabled,
    tags,
  });
  const items = [
    source(1, "Рабочая лента", true, []),
    source(2, "Основной отключённый", false, []),
    source(3, "FRED", false, ["optional", "needs-credentials"]),
    source(4, "SEC", false, ["optional", "needs-configuration"]),
    source(5, "ForkLog", false, ["optional", "access-unavailable"]),
    source(6, "Будущий источник", false, [
      "optional",
      "future-status",
      "toString",
      "__proto__",
    ]),
    source(7, "Дополнительный включённый", true, [
      "optional",
      "needs-credentials",
    ]),
  ];
  return { ...fixture, sources: { ...fixture.sources, items } };
}

describe("context provenance and source administration", () => {
  it("hides only disabled optional sources and reveals known reasons without guessing unknown tags", async () => {
    const fixture = optionalSourceFixture();
    const fetch = vi.fn(async (url: string, init?: RequestInit) =>
      init?.method === "POST" || init?.method === "PATCH"
        ? mockResponse({}, 400)
        : url.includes("/context/sources")
          ? mockResponse(fixture.sources)
          : routeOperations(url),
    );
    vi.stubGlobal("fetch", fetch);
    const user = userEvent.setup();
    const view = mount();
    const registry = within(
      screen.getByRole("region", { name: "Реестр источников" }),
    );
    const checkbox = await registry.findByRole("checkbox", {
      name: "Показать дополнительные источники",
    });
    expect(checkbox).not.toBeChecked();
    expect(
      registry.getByRole("heading", { name: "Рабочая лента · Включён" }),
    ).toBeInTheDocument();
    expect(
      registry.getByRole("heading", {
        name: "Основной отключённый · Отключён",
      }),
    ).toBeInTheDocument();
    expect(
      registry.getByRole("heading", {
        name: "Дополнительный включённый · Включён",
      }),
    ).toBeInTheDocument();
    expect(
      registry.queryByRole("heading", { name: "FRED · Отключён" }),
    ).not.toBeInTheDocument();
    expect(
      registry.getByText(
        "Скрыто дополнительных источников на этой странице: 4.",
      ),
    ).toBeInTheDocument();

    await user.click(checkbox);
    expect(
      registry.getByText(
        "Скрыто дополнительных источников на этой странице: 0.",
      ),
    ).toBeInTheDocument();
    const row = (name: string) =>
      registry.getByRole("heading", { name }).closest("li")!;
    expect(row("FRED · Отключён")).toHaveTextContent(
      "Для подключения нужны учётные данные провайдера.",
    );
    expect(row("SEC · Отключён")).toHaveTextContent(
      "Для подключения нужна дополнительная настройка.",
    );
    expect(row("ForkLog · Отключён")).toHaveTextContent(
      "Источник сейчас недоступен для получения данных.",
    );
    expect(row("Будущий источник · Отключён")).not.toHaveTextContent(
      /нужны учётные данные|нужна дополнительная настройка|недоступен для получения/,
    );
    expect(row("Будущий источник · Отключён")).not.toHaveTextContent(
      /function toString|native code|\[object Object\]/,
    );
    expect(row("Дополнительный включённый · Включён")).not.toHaveTextContent(
      "Для подключения нужны учётные данные",
    );
    expect(await axe(view.container)).toHaveNoViolations();

    await user.click(checkbox);
    expect(
      registry.queryByRole("heading", { name: "FRED · Отключён" }),
    ).not.toBeInTheDocument();
    expect(
      registry.getByRole("heading", {
        name: "Дополнительный включённый · Включён",
      }),
    ).toBeInTheDocument();
    expect(
      fetch.mock.calls.some(([, init]) =>
        ["PATCH", "POST"].includes(init?.method ?? ""),
      ),
    ).toBe(false);
  });

  it("keeps a newly enabled optional source visible when additional sources are hidden again", async () => {
    const fixture = optionalSourceFixture();
    const fetch = vi.fn(async (url: string, init?: RequestInit) => {
      if (init?.method === "PATCH") {
        fixture.sources.items[2].enabled = true;
        return mockResponse({
          received_at: fixture.sources.received_at,
          is_stale: false,
          source: fixture.sources.items[2],
        });
      }
      return url.includes("/context/sources")
        ? mockResponse(fixture.sources)
        : routeOperations(url);
    });
    vi.stubGlobal("fetch", fetch);
    const user = userEvent.setup();
    mount();
    const registry = within(
      screen.getByRole("region", { name: "Реестр источников" }),
    );
    const checkbox = await registry.findByRole("checkbox", {
      name: "Показать дополнительные источники",
    });
    await user.click(checkbox);
    await user.click(registry.getByRole("button", { name: "Включить FRED" }));
    expect(fetch.mock.calls.some(([, init]) => init?.method === "PATCH")).toBe(
      false,
    );
    await user.click(
      within(screen.getByRole("dialog")).getByRole("button", {
        name: "Подтвердить действие",
      }),
    );
    await registry.findByRole("heading", { name: "FRED · Включён" });
    await user.click(checkbox);
    expect(
      registry.getByRole("heading", { name: "FRED · Включён" }),
    ).toBeInTheDocument();
    expect(
      registry.getByText(
        "Скрыто дополнительных источников на этой странице: 3.",
      ),
    ).toBeInTheDocument();
    const patch = fetch.mock.calls.find(([, init]) => init?.method === "PATCH");
    expect(patch?.[0]).toContain("/context/sources/3");
    expect(patch?.[1]?.body).toBe('{"enabled":true}');
    expect(patch?.[1]?.headers).toHaveProperty("X-CSRF-Token", "csrf");
  });

  it("paginates by the server page while counting only hidden sources on the current page", async () => {
    const fixture = operationsFixture();
    const base = fixture.sources.items[0];
    const first = Array.from({ length: 50 }, (_, index) => ({
      ...base,
      id: 100 + index,
      name: `Скрытый ${index}`,
      enabled: false,
      tags: ["optional"],
    }));
    const second = [
      { ...base, id: 200, name: "Страница два" },
      {
        ...base,
        id: 201,
        name: "Дополнительный со второй страницы",
        enabled: false,
        tags: ["optional"],
      },
    ];
    const fetch = vi.fn(async (url: string) =>
      url.includes("/context/sources")
        ? mockResponse({
            ...fixture.sources,
            items:
              new URL(url, location.href).searchParams.get("offset") === "50"
                ? second
                : first,
          })
        : routeOperations(url),
    );
    vi.stubGlobal("fetch", fetch);
    const user = userEvent.setup();
    mount();
    const registry = within(
      screen.getByRole("region", { name: "Реестр источников" }),
    );
    await registry.findByRole("checkbox", {
      name: "Показать дополнительные источники",
    });
    expect(
      registry.getByText(
        "Скрыто дополнительных источников на этой странице: 50.",
      ),
    ).toBeInTheDocument();
    expect(
      registry.getByText(
        "Дополнительные источники скрыты. Включите их показ выше.",
      ),
    ).toBeInTheDocument();
    expect(
      registry.queryByText("Источники не добавлены."),
    ).not.toBeInTheDocument();
    const next = registry.getByRole("button", { name: "Следующие источники" });
    expect(next).toBeEnabled();
    await user.click(next);
    await registry.findByRole("heading", { name: "Страница два · Включён" });
    expect(
      registry.getByText(
        "Скрыто дополнительных источников на этой странице: 1.",
      ),
    ).toBeInTheDocument();
    expect(
      registry.getByRole("button", { name: "Следующие источники" }),
    ).toBeDisabled();
    expect(
      registry.getByRole("button", { name: "Предыдущие источники" }),
    ).toBeEnabled();
    await user.click(
      registry.getByRole("checkbox", {
        name: "Показать дополнительные источники",
      }),
    );
    expect(
      registry.getByRole("heading", {
        name: "Дополнительный со второй страницы · Отключён",
      }),
    ).toBeInTheDocument();
    expect(fetch.mock.calls.some(([url]) => url.includes("offset=50"))).toBe(
      true,
    );
  });
  it("shows fact publication/observation, snapshot versions, health and safe external links", async () => {
    const view = mount();
    await screen.findByRole("heading", { name: "Verified platform update" });
    expect(screen.getByText(/Известно платформе с:/)).toBeInTheDocument();
    expect(screen.getByText(/Опубликовано:/)).toBeInTheDocument();
    const current = within(
      screen.getByRole("region", { name: "Текущий информационный фон" }),
    );
    expect(current.getByText(/Снимок #5/)).toHaveTextContent("BTCUSDT");
    expect(
      current.getByText("Deterministic context, no LLM."),
    ).toBeInTheDocument();
    const link = screen.getByRole("link", {
      name: "Official feed · первоисточник",
    });
    expect(link).toHaveAttribute("rel", "noopener noreferrer");
    expect(link).toHaveAttribute("href", "https://example.com/news");
    expect(await axe(view.container)).toHaveNoViolations();
  });
  it("renders external markup as text, rejects executable URLs, and groups actual duplicate clusters", async () => {
    const fixture = operationsFixture();
    const item = fixture.events.items[0];
    item.event.title = '<img src=x onerror="alert(1)">';
    item.event.summary = "<script>evil()</script>";
    item.evidence[0].url = "javascript:alert(1)";
    const duplicate = structuredClone(item);
    duplicate.event.id = 11;
    duplicate.revision_id = 2;
    fixture.events.items.push(duplicate);
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        url.includes("/context/events")
          ? mockResponse(fixture.events)
          : routeOperations(url),
      ),
    );
    const view = mount();
    await screen.findAllByRole("heading", {
      name: '<img src=x onerror="alert(1)">',
    });
    expect(view.container.querySelector("script,img")).toBeNull();
    expect(view.container.querySelector('a[href^="javascript:"]')).toBeNull();
    expect(
      screen.getByText("Группа дубликатов: 2 материалов"),
    ).toBeInTheDocument();
  });
  it("patches only enabled after confirmation, preserving redacted URLs and config", async () => {
    const fixture = operationsFixture();
    fixture.sources.items[0].config_redacted = true;
    const fetch = vi.fn(async (url: string, init?: RequestInit) =>
      init?.method === "PATCH"
        ? mockResponse({
            received_at: fixture.sources.received_at,
            is_stale: false,
            source: { ...fixture.sources.items[0], enabled: false },
          })
        : url.includes("/context/sources")
          ? mockResponse(fixture.sources)
          : routeOperations(url),
    );
    vi.stubGlobal("fetch", fetch);
    const user = userEvent.setup();
    mount();
    await user.click(
      await screen.findByRole("button", { name: "Отключить Official feed" }),
    );
    expect(fetch.mock.calls.some((call) => call[1]?.method === "PATCH")).toBe(
      false,
    );
    await user.click(
      within(screen.getByRole("dialog")).getByRole("button", {
        name: "Подтвердить действие",
      }),
    );
    await screen.findByText("Источник Official feed: отключён");
    const patch = fetch.mock.calls.find((call) => call[1]?.method === "PATCH");
    expect(patch?.[1]?.body).toBe('{"enabled":false}');
    expect(patch?.[1]?.headers).toHaveProperty("X-CSRF-Token", "csrf");
  });
  it("creates sources disabled and performs a separate bounded server check", async () => {
    const fixture = operationsFixture();
    const fetch = vi.fn(async (url: string, init?: RequestInit) =>
      init?.method === "POST"
        ? url.endsWith("/check")
          ? mockResponse({
              received_at: fixture.sources.received_at,
              is_stale: false,
              source_id: 1,
              status: "degraded",
              checked_at: fixture.sources.received_at,
              http_status: 503,
              item_count: 0,
              error_code: "http_error",
            })
          : mockResponse({
              received_at: fixture.sources.received_at,
              is_stale: false,
              source: {
                ...fixture.sources.items[0],
                name: "New feed",
                enabled: false,
              },
            })
        : routeOperations(url),
    );
    vi.stubGlobal("fetch", fetch);
    const user = userEvent.setup();
    mount();
    await screen.findByRole("button", { name: "Добавить источник" });
    await user.type(screen.getByLabelText("Название"), "New feed");
    await user.type(
      screen.getByLabelText("Публичный URL"),
      "https://example.org/rss",
    );
    await user.click(screen.getByRole("button", { name: "Добавить источник" }));
    await screen.findByText("Источник New feed: отключён");
    const create = fetch.mock.calls.find((call) => call[1]?.method === "POST");
    expect(JSON.parse(String(create?.[1]?.body))).toEqual({
      name: "New feed",
      kind: "rss",
      url: "https://example.org/rss",
      enabled: false,
      poll_interval_seconds: 300,
    });
    await user.click(
      screen.getByRole("button", { name: "Проверить Official feed" }),
    );
    expect(
      await screen.findByText(/Проверка источника: degraded/),
    ).toHaveTextContent("http_error");
  });
  it("shows missing context and delayed sources explicitly", async () => {
    const fixture = operationsFixture();
    Object.assign(fixture.snapshot, {
      snapshot: null,
      status: "unavailable",
      limitations: ["insufficient_data"],
      is_stale: true,
    });
    fixture.events.items = [];
    fixture.health.health.overall = "stale";
    fixture.health.health.sources[0].status = "stale";
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) => {
        const path = new URL(url, location.href).pathname;
        return path === "/api/v1/context/snapshot"
          ? mockResponse(fixture.snapshot)
          : path === "/api/v1/context/events"
            ? mockResponse(fixture.events)
            : path === "/api/v1/context/health"
              ? mockResponse(fixture.health)
              : routeOperations(url);
      }),
    );
    mount();
    await screen.findByText(/Контекст недоступен: снимок ещё не сформирован/);
    expect(screen.getByText(/Событий пока нет/)).toBeInTheDocument();
    expect(screen.getByText(/Official feed: stale/)).toBeInTheDocument();
  });
  it("does not show cached facts after a private authorization failure", async () => {
    const { client } = mount();
    await screen.findByRole("heading", { name: "Verified platform update" });
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => mockResponse({}, 403)),
    );
    await act(async () => {
      await client.invalidateQueries();
    });
    await waitFor(() =>
      expect(
        screen.queryByRole("heading", { name: "Verified platform update" }),
      ).not.toBeInTheDocument(),
    );
    expect(screen.getAllByText(/Не подключено: требуется вход/)).toHaveLength(
      6,
    );
    expect(
      screen.queryByRole("checkbox", {
        name: "Показать дополнительные источники",
      }),
    ).not.toBeInTheDocument();
  });
});
