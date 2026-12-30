import { useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { authApi } from "@/shared/api/auth";
import { ApiError } from "@/shared/api/client";
import { purgeSessionQueries } from "@/shared/api/private-cache";
import { announceLogout } from "@/shared/config/auth-navigation";
import { useAuthStore } from "@/shared/config/auth-store";

export function SessionControl() {
  const { status, session, clear } = useAuthStore();
  const client = useQueryClient();
  const [pending, setPending] = useState(false);
  const [failed, setFailed] = useState(false);
  async function logout() {
    setPending(true);
    setFailed(false);
    try {
      await authApi.logout();
      clear();
      purgeSessionQueries(client);
      announceLogout();
    } catch (reason) {
      if (reason instanceof ApiError && reason.status === 401) {
        clear();
        purgeSessionQueries(client);
        announceLogout();
      } else setFailed(true);
    } finally {
      setPending(false);
    }
  }
  if (status !== "authorized") return null;
  return (
    <div className="border-b border-border bg-bg-panel px-4 py-2 text-sm">
      <div className="flex flex-wrap items-center gap-3">
        <p>Администратор: {session?.username}</p>
        <button
          type="button"
          disabled={pending}
          onClick={() => void logout()}
          className="rounded border border-border px-3 py-1"
        >
          {pending ? "Выход…" : "Выйти"}
        </button>
      </div>
      {failed ? (
        <p role="alert" className="mt-2 text-warning">
          Не удалось завершить сессию. Попробуйте ещё раз.
        </p>
      ) : null}
    </div>
  );
}
