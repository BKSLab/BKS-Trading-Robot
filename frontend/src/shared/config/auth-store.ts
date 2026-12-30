import { create } from "zustand";
import { setCsrfToken } from "@/shared/api/client";
import type { AdminSession } from "@/shared/api/auth";

interface AuthState {
  status: "checking" | "authorized" | "anonymous" | "error";
  session: AdminSession | null;
  error: Error | null;
  check: () => void;
  authorize: (session: AdminSession) => void;
  clear: () => void;
  fail: (error: Error) => void;
}
// Deliberately no persist middleware: no password, CSRF or private data in storage.
export const useAuthStore = create<AuthState>((set) => ({
  status: "checking",
  session: null,
  error: null,
  check: () => {
    setCsrfToken(null);
    set({ status: "checking", session: null, error: null });
  },
  authorize: (session) => {
    setCsrfToken(session.csrf_token);
    set({ status: "authorized", session, error: null });
  },
  clear: () => {
    setCsrfToken(null);
    set({ status: "anonymous", session: null, error: null });
  },
  fail: (error) => {
    setCsrfToken(null);
    set({ status: "error", session: null, error });
  },
}));
