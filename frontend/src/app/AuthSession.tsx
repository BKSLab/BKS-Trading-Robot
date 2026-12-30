import { type ReactNode, useEffect, useLayoutEffect, useRef } from "react";
import { flushSync } from "react-dom";
import { useQueryClient } from "@tanstack/react-query";
import { authApi } from "@/shared/api/auth";
import { ApiError, onUnauthorized } from "@/shared/api/client";
import { purgePrivateQueries, purgeSessionQueries } from "@/shared/api/private-cache";
import { redirectToLogin, SESSION_CHANNEL } from "@/shared/config/auth-navigation";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";

function resetConnectionState() {
  useUiStore.setState({
    tradingMode: null,
    tradingStatus: "unknown",
    restConnection: "disconnected",
    wsConnection: "disconnected",
    lastMarketUpdateAt: null,
    wsError: null,
    wsPhase: "stopped",
  });
}

/** The private tree and its transports only exist after server confirmation. */
export function AuthSession({ children }: { children?: ReactNode }) {
  const client = useQueryClient();
  const status = useAuthStore((state) => state.status);
  const session = useAuthStore((state) => state.session);
  const retry = useRef<() => void>(() => undefined);

  useLayoutEffect(() => {
    if (status !== "authorized") document.title = "Вход";
  }, [status]);

  useEffect(() => {
    let controller: AbortController | null = null;
    const revoke = () => {
      controller?.abort();
      useAuthStore.getState().clear();
      purgeSessionQueries(client);
      resetConnectionState();
    };
    const verify = () => {
      controller?.abort();
      const current = new AbortController();
      controller = current;
      useAuthStore.getState().check();
      purgeSessionQueries(client);
      resetConnectionState();
      void authApi.session(current.signal).then((value) => {
        if (!current.signal.aborted && useAuthStore.getState().status === "checking")
          useAuthStore.getState().authorize(value);
      }).catch((error: unknown) => {
        if (current.signal.aborted || useAuthStore.getState().status !== "checking") return;
        if (error instanceof ApiError && error.status === 401) revoke();
        else useAuthStore.getState().fail(new Error("Не удалось проверить сессию"));
      });
    };
    retry.current = verify;
    const unsubscribe = onUnauthorized(revoke);
    const unsubscribeMode = useUiStore.subscribe((state, previous) => {
      if (state.tradingMode !== previous.tradingMode)
        purgePrivateQueries(client);
    });
    const channel = typeof BroadcastChannel === "undefined"
      ? null
      : new BroadcastChannel(SESSION_CHANNEL);
    if (channel) channel.onmessage = (event: MessageEvent<unknown>) => {
      if (event.data === "signed-out") revoke();
    };
    // A BFCache entry must contain the neutral boundary, never a private page.
    const hide = () => {
      controller?.abort();
      flushSync(() => useAuthStore.getState().check());
      purgeSessionQueries(client);
      resetConnectionState();
    };
    const restore = (event: PageTransitionEvent) => {
      if (event.persisted) verify();
    };
    window.addEventListener("pagehide", hide);
    window.addEventListener("pageshow", restore);
    verify();
    return () => {
      controller?.abort();
      unsubscribe();
      unsubscribeMode();
      channel?.close();
      window.removeEventListener("pagehide", hide);
      window.removeEventListener("pageshow", restore);
    };
  }, [client]);

  useEffect(() => {
    if (status === "anonymous") redirectToLogin();
  }, [status]);

  useEffect(() => {
    if (!session) return;
    const expire = () => {
      useAuthStore.getState().clear();
      purgeSessionQueries(client);
      resetConnectionState();
    };
    const remaining = Date.parse(session.expires_at) - Date.now();
    const timer = setTimeout(
      expire,
      Math.max(0, Math.min(remaining, 2_147_483_647)),
    );
    return () => clearTimeout(timer);
  }, [session, client]);
  if (status === "authorized") return children;
  return (
    <main className="grid min-h-screen place-content-center gap-4 p-6 text-center text-sm text-text-secondary">
      {status === "error" ? (
        <>
          <p role="alert">Не удалось проверить сессию. Попробуйте ещё раз.</p>
          <button
            type="button"
            className="justify-self-center rounded border border-border px-4 py-2 text-text-primary"
            onClick={() => retry.current()}
          >
            Повторить
          </button>
        </>
      ) : <p role="status">{status === "anonymous" ? "Переход ко входу…" : "Проверка сессии…"}</p>}
    </main>
  );
}
