import { StrictMode } from "react";
import { act, render, screen } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { StreamConnection } from "@/app/StreamConnection";
import { AppShell } from "@/app/layout/AppShell";
import { useUiStore } from "@/shared/config/ui-store";
import { FakeStreamSocket, snapshotBegin, snapshotEnd, tickerEvent } from "@/test/stream";

const queryClients: QueryClient[] = [];

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(new Date("2026-10-15T10:00:00Z"));
  useUiStore.setState({
    tradingMode: null, tradingStatus: "unknown", restConnection: "disconnected",
    wsConnection: "disconnected", lastMarketUpdateAt: null, wsError: null,
  });
});

afterEach(() => {
  for (const queryClient of queryClients.splice(0)) queryClient.clear();
  vi.clearAllTimers();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

function renderConnection(strict = false) {
  const sockets: FakeStreamSocket[] = [];
  vi.stubGlobal("WebSocket", class extends FakeStreamSocket {
    constructor() { super(); sockets.push(this); }
  });
  const queryClient = new QueryClient({ defaultOptions: { queries: { gcTime: Infinity } } });
  queryClients.push(queryClient);
  const content = (
    <QueryClientProvider client={queryClient}>
      <MemoryRouter>
        <StreamConnection />
        <AppShell />
      </MemoryRouter>
    </QueryClientProvider>
  );
  return { ...render(strict ? <StrictMode>{content}</StrictMode> : content), sockets, queryClient };
}

describe("stream integration with the shell", () => {
  it("shows an authoritative mode and WS freshness without inventing REST or trading status", () => {
    const { sockets, unmount } = renderConnection();
    const socket = sockets[0];
    expect(screen.getByText("режим неизвестен", { exact: false })).toBeInTheDocument();
    expect(screen.queryByText("PAPER")).not.toBeInTheDocument();
    act(() => {
      socket.open();
      snapshotBegin(socket, { environment: "testnet" });
      socket.receive(tickerEvent());
    });
    expect(useUiStore.getState().tradingMode).toBeNull();
    expect(useUiStore.getState().wsConnection).toBe("degraded");

    act(() => snapshotEnd(socket));
    expect(screen.getByText("TESTNET")).toBeInTheDocument();
    expect(screen.getByText("WS:", { exact: false })).toHaveTextContent("Подключено");
    expect(screen.getByText("REST:", { exact: false })).toHaveTextContent("Не подключено");
    expect(useUiStore.getState().tradingStatus).toBe("unknown");
    expect(screen.queryByText("Торговля активна")).not.toBeInTheDocument();

    act(() => socket.disconnect());
    expect(screen.getByText("WS:", { exact: false })).toHaveTextContent("Данные устарели");
    expect(screen.getByText("WS:", { exact: false })).toHaveTextContent("10:00:00 UTC");
    unmount();
  });

  it("owns one active socket under StrictMode and releases sockets and timers on unmount", () => {
    const { sockets, unmount } = renderConnection(true);
    expect(sockets).toHaveLength(2);
    expect(sockets[0].readyState).toBe(3);
    expect(sockets[0].onmessage).toBeNull();
    expect(sockets[1].readyState).toBe(0);
    unmount();
    expect(sockets.every((socket) => socket.readyState === 3 && socket.onmessage === null)).toBe(true);
    act(() => vi.advanceTimersByTime(60_000));
    expect(sockets).toHaveLength(2);
    expect(vi.getTimerCount()).toBe(0);
  });
});
