import { act, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { AppShell } from "@/app/layout/AppShell";
import SystemPage from "@/pages/SystemPage";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { mockResponse } from "@/test/market";
import { operationsFixture, routeOperations } from "@/test/operations";
import closeFixture from "@/test/fixtures/close-positions.json";

const clients: QueryClient[] = [];

beforeEach(() => {
  useAuthStore.getState().authorize({
    username: "test",
    csrf_token: "csrf",
    expires_at: new Date(Date.now() + 60_000).toISOString(),
  });
  useUiStore.setState({ tradingMode: "paper" });
});

afterEach(() => {
  clients.splice(0).forEach((client) => client.clear());
  vi.unstubAllGlobals();
  useAuthStore.getState().clear();
});

it.each(["session", "environment"] as const)(
  "discards private command receipts and dialogs when the %s changes",
  async (change) => {
    const fixture = operationsFixture();
    fixture.system.trading.entries_paused = true;
    fixture.system.trading.can_close_positions = true;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) =>
        init?.method === "POST"
          ? mockResponse({ ...closeFixture, received_at: new Date().toISOString() }, 202)
          : url.includes("/system/status")
            ? mockResponse(fixture.system)
            : routeOperations(url),
      ),
    );
    const client = new QueryClient({
      defaultOptions: { queries: { retry: false, gcTime: Infinity } },
    });
    clients.push(client);
    const user = userEvent.setup();
    render(
      <QueryClientProvider client={client}>
        <MemoryRouter initialEntries={["/system"]}>
          <Routes>
            <Route element={<AppShell />}>
              <Route path="system" element={<SystemPage />} />
            </Route>
          </Routes>
        </MemoryRouter>
      </QueryClientProvider>,
    );

    const close = await screen.findByRole("button", { name: "Закрыть позиции (PAPER)" });
    await waitFor(() => expect(close).toBeEnabled());
    await user.click(close);
    await user.click(screen.getByRole("button", { name: "Подтвердить действие" }));
    expect(await screen.findByText(/PAPER: запросов выхода/)).toHaveTextContent("cycle-protected");
    await user.click(close);
    expect(screen.getByRole("dialog")).toBeInTheDocument();

    act(() => {
      if (change === "session") useAuthStore.getState().clear();
      else useUiStore.setState({ tradingMode: "live" });
    });
    expect(screen.queryByText(/PAPER: запросов выхода/)).not.toBeInTheDocument();
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(screen.queryByText(/cycle-protected/)).not.toBeInTheDocument();

    act(() => {
      useUiStore.setState({ tradingMode: "paper" });
      useAuthStore.getState().authorize({
        username: "test",
        csrf_token: "new-csrf",
        expires_at: new Date(Date.now() + 120_000).toISOString(),
      });
    });
    await screen.findByRole("button", { name: "Закрыть позиции (PAPER)" });
    expect(screen.queryByText(/PAPER: запросов выхода/)).not.toBeInTheDocument();
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
  },
);
