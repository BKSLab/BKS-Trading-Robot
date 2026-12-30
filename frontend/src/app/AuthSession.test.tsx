import { type ReactNode } from "react";
import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { AuthSession } from "@/app/AuthSession";
import { StreamConnection } from "@/app/StreamConnection";
import { api } from "@/shared/api/client";
import { redirectToLogin } from "@/shared/config/auth-navigation";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { mockResponse } from "@/test/market";
import { FakeStreamSocket } from "@/test/stream";

vi.mock("@/shared/config/auth-navigation", () => ({
  redirectToLogin: vi.fn(), SESSION_CHANNEL: "bks-test-session",
}));

const session = () => ({
  username: "admin",
  csrf_token: "memory-only-csrf",
  expires_at: new Date(Date.now() + 60_000).toISOString(),
});
beforeEach(() => {
  vi.clearAllMocks();
  vi.stubGlobal("BroadcastChannel", undefined);
  useAuthStore.setState({ status: "checking", session: null, error: null });
  useUiStore.setState({ tradingMode: null });
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
  useAuthStore.getState().clear();
});
function mount(children?: ReactNode) {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  const result = render(
    <QueryClientProvider client={client}>
      <AuthSession>{children}</AuthSession>
    </QueryClientProvider>,
  );
  return { ...result, client };
}
describe("server session boundary", () => {
  it("restores the real cookie session and sends memory CSRF only on mutations", async () => {
    const fetch = vi.fn(async (url: string, init?: RequestInit) => {
      void init;
      return mockResponse(url.endsWith("/session") ? session() : {});
    });
    vi.stubGlobal("fetch", fetch);
    const { unmount, client } = mount();
    await waitFor(() =>
      expect(useAuthStore.getState().status).toBe("authorized"),
    );
    await api.post("/api/v1/trading/pause", { confirmed: true });
    const init = fetch.mock.calls[1]?.[1] as RequestInit | undefined;
    expect(init?.credentials).toBe("include");
    expect(init?.headers).toHaveProperty("X-CSRF-Token", "memory-only-csrf");
    expect(JSON.stringify(localStorage)).not.toContain("memory-only-csrf");
    unmount();
    client.clear();
  });
  it("purges all session records on 401 and cancels late responses", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        url.endsWith("/session")
          ? mockResponse(session())
          : mockResponse({}, 401),
      ),
    );
    const { client, unmount } = mount();
    await waitFor(() =>
      expect(useAuthStore.getState().status).toBe("authorized"),
    );
    client.setQueryData(["orders", "cached"], { private: true });
    client.setQueryData(["market", "BTCUSDT"], { private: true });
    client.setQueryData(["stream", "event"], { private: true });
    let finish!: (value: unknown) => void;
    const pending = client
      .fetchQuery({
        queryKey: ["account", "late"],
        queryFn: () =>
          new Promise((resolve) => {
            finish = resolve;
          }),
      })
      .catch(() => undefined);
    await act(async () => {
      await api.get("/api/v1/orders").catch(() => undefined);
    });
    finish({ private: true });
    await pending;
    expect(useAuthStore.getState().status).toBe("anonymous");
    expect(client.getQueryData(["orders", "cached"])).toBeUndefined();
    expect(client.getQueryData(["account", "late"])).toBeUndefined();
    expect(client.getQueryData(["market", "BTCUSDT"])).toBeUndefined();
    expect(client.getQueryData(["stream", "event"])).toBeUndefined();
    expect(redirectToLogin).toHaveBeenCalledOnce();
    unmount();
    client.clear();
  });
  it("purges private data when the backend environment changes", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => mockResponse(session())),
    );
    const { client, unmount } = mount();
    await waitFor(() =>
      expect(useAuthStore.getState().status).toBe("authorized"),
    );
    client.setQueryData(["trades", "paper"], ["private"]);
    act(() => useUiStore.setState({ tradingMode: "demo" }));
    expect(client.getQueryData(["trades", "paper"])).toBeUndefined();
    unmount();
    client.clear();
  });
  it("does not revoke a new session when an older request finishes with 401", async () => {
    let finish!: (response: Response) => void;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        url.endsWith("/session")
          ? mockResponse(session())
          : new Promise<Response>((resolve) => {
              finish = resolve;
            }),
      ),
    );
    const { client, unmount } = mount();
    await waitFor(() =>
      expect(useAuthStore.getState().status).toBe("authorized"),
    );
    const oldRequest = api.get("/api/v1/orders").catch(() => undefined);
    act(() =>
      useAuthStore
        .getState()
        .authorize({ ...session(), csrf_token: "new-session-csrf" }),
    );
    await act(async () => {
      finish(mockResponse({}, 401));
      await oldRequest;
    });
    expect(useAuthStore.getState().session?.csrf_token).toBe(
      "new-session-csrf",
    );
    unmount();
    client.clear();
  });

  it("never mounts private UI or a socket before server confirmation", async () => {
    let finish!: (response: Response) => void;
    vi.stubGlobal("fetch", vi.fn(() => new Promise<Response>((resolve) => { finish = resolve; })));
    const sockets: FakeStreamSocket[] = [];
    vi.stubGlobal("WebSocket", class extends FakeStreamSocket {
      constructor() { super(); sockets.push(this); }
    });
    const { client, unmount } = mount(<><StreamConnection /><nav>Private navigation</nav></>);
    expect(screen.getByRole("status")).toHaveTextContent("Проверка сессии");
    expect(screen.queryByRole("navigation")).not.toBeInTheDocument();
    expect(sockets).toHaveLength(0);
    await act(async () => finish(mockResponse(session())));
    expect(screen.getByRole("navigation")).toBeInTheDocument();
    expect(sockets).toHaveLength(1);
    await act(async () => {
      useAuthStore.getState().clear();
    });
    expect(screen.queryByRole("navigation")).not.toBeInTheDocument();
    expect(sockets[0].readyState).toBe(3);
    expect(redirectToLogin).toHaveBeenCalledOnce();
    unmount(); client.clear();
  });

  it("stores a neutral BFCache entry and rechecks a restored session before showing anything private", async () => {
    const fetch = vi.fn().mockResolvedValueOnce(mockResponse(session())).mockResolvedValueOnce(mockResponse({}, 401));
    vi.stubGlobal("fetch", fetch);
    const { client, unmount } = mount(<nav>Private navigation</nav>);
    await screen.findByRole("navigation");
    client.setQueryData(["market", "BTCUSDT"], "private");
    act(() => window.dispatchEvent(new PageTransitionEvent("pagehide", { persisted: true })));
    expect(screen.queryByRole("navigation")).not.toBeInTheDocument();
    expect(client.getQueryCache().getAll()).toHaveLength(0);
    await act(async () => window.dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true })));
    expect(screen.queryByRole("navigation")).not.toBeInTheDocument();
    expect(fetch).toHaveBeenCalledTimes(2);
    expect(redirectToLogin).toHaveBeenCalledOnce();
    unmount(); client.clear();
  });

  it("revokes the entire private tree when the shared stream reports 4401", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(session())));
    const sockets: FakeStreamSocket[] = [];
    vi.stubGlobal("WebSocket", class extends FakeStreamSocket {
      constructor() { super(); sockets.push(this); }
    });
    const { client, unmount } = mount(<><StreamConnection /><nav>Private navigation</nav></>);
    await screen.findByRole("navigation");
    client.setQueryData(["context", "snapshot"], "private");
    client.setQueryData(["stream", "event", "context.updated"], "private");
    client.setQueryData(["market", "BTCUSDT"], "private");
    act(() => sockets[0].onclose?.(new CloseEvent("close", { code: 4401 })));
    expect(useAuthStore.getState().status).toBe("anonymous");
    expect(screen.queryByRole("navigation")).not.toBeInTheDocument();
    expect(client.getQueryCache().getAll()).toHaveLength(0);
    expect(sockets[0].readyState).toBe(3);
    expect(redirectToLogin).toHaveBeenCalledOnce();
    unmount(); client.clear();
  });

  it("removes private UI and cache exactly when the session expires", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse(session())));
    const { client, unmount } = mount(<nav>Private navigation</nav>);
    await act(async () => {});
    expect(screen.getByRole("navigation")).toBeInTheDocument();
    client.setQueryData(["market", "BTCUSDT"], "private");
    act(() => vi.advanceTimersByTime(60_000));
    expect(screen.queryByRole("navigation")).not.toBeInTheDocument();
    expect(client.getQueryCache().getAll()).toHaveLength(0);
    expect(redirectToLogin).toHaveBeenCalledOnce();
    unmount(); client.clear();
  });

  it("fails closed with a generic retryable error", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValueOnce(mockResponse({ message: "PRIVATE_PROVIDER_BODY" }, 503)).mockResolvedValueOnce(mockResponse(session())));
    const { client, unmount } = mount(<nav>Private navigation</nav>);
    expect(await screen.findByRole("alert")).toHaveTextContent("Не удалось проверить сессию");
    expect(screen.queryByText("PRIVATE_PROVIDER_BODY")).not.toBeInTheDocument();
    expect(screen.queryByRole("navigation")).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Повторить" }));
    await screen.findByRole("navigation");
    unmount(); client.clear();
  });
});
