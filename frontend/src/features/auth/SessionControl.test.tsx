import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "jest-axe";
import { SessionControl } from "@/features/auth/SessionControl";
import { announceLogout } from "@/shared/config/auth-navigation";
import { useAuthStore } from "@/shared/config/auth-store";
import { mockResponse } from "@/test/market";

vi.mock("@/shared/config/auth-navigation", () => ({ announceLogout: vi.fn() }));
const clients: QueryClient[] = [];

beforeEach(() => {
  vi.clearAllMocks();
  useAuthStore.getState().authorize({
    username: "operator",
    csrf_token: "memory-only-csrf",
    expires_at: new Date(Date.now() + 60_000).toISOString(),
  });
});
afterEach(() => {
  clients.splice(0).forEach((client) => client.clear());
  vi.unstubAllGlobals();
  useAuthStore.getState().clear();
});

function mount() {
  const client = new QueryClient();
  clients.push(client);
  return {
    client,
    ...render(<QueryClientProvider client={client}><main><SessionControl /></main></QueryClientProvider>),
  };
}

describe("administrator session control", () => {
  it("logs out with CSRF and purges every session query, including market and streams", async () => {
    const fetch = vi.fn<(url: string, init?: RequestInit) => Promise<Response>>()
      .mockResolvedValue(new Response(null, { status: 204 }));
    vi.stubGlobal("fetch", fetch);
    const { client, container } = mount();
    expect(screen.getByText("Администратор: operator")).toBeInTheDocument();
    expect(screen.queryByLabelText("Пароль")).not.toBeInTheDocument();
    expect(await axe(container)).toHaveNoViolations();
    for (const key of ["orders", "market", "stream", "system"])
      client.setQueryData([key], ["private"]);
    await userEvent.setup().click(screen.getByRole("button", { name: "Выйти" }));
    await waitFor(() => expect(useAuthStore.getState().status).toBe("anonymous"));
    expect(fetch.mock.calls[0][0]).toBe("/api/v1/auth/logout");
    expect(fetch.mock.calls[0][1]?.headers).toHaveProperty("X-CSRF-Token", "memory-only-csrf");
    expect(client.getQueryCache().getAll()).toHaveLength(0);
    expect(announceLogout).toHaveBeenCalledOnce();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });

  it("keeps a failed logout actionable without revealing the response body", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse({ message: "PRIVATE_PROVIDER_BODY" }, 503)));
    mount();
    await userEvent.setup().click(screen.getByRole("button", { name: "Выйти" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Не удалось завершить сессию");
    expect(screen.queryByText("PRIVATE_PROVIDER_BODY")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Выйти" })).toBeEnabled();
    expect(useAuthStore.getState().status).toBe("authorized");
    expect(announceLogout).not.toHaveBeenCalled();
  });

  it("clears an already expired session when logout returns 401", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => mockResponse({}, 401)));
    const { client } = mount();
    client.setQueryData(["market"], "private");
    await userEvent.setup().click(screen.getByRole("button", { name: "Выйти" }));
    expect(useAuthStore.getState().status).toBe("anonymous");
    expect(client.getQueryCache().getAll()).toHaveLength(0);
    expect(announceLogout).toHaveBeenCalledOnce();
  });
});
