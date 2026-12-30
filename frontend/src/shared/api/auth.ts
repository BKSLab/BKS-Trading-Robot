import { z } from "zod";
import { api } from "@/shared/api/client";

const sessionSchema = z.object({
  username: z.string().min(1).max(200),
  csrf_token: z.string().min(1).max(2048),
  expires_at: z.string().datetime({ offset: true }),
});
export type AdminSession = z.infer<typeof sessionSchema>;
function accept(value: unknown): AdminSession {
  const session = sessionSchema.parse(value);
  if (Date.parse(session.expires_at) <= Date.now())
    throw new Error("Срок сессии истёк");
  return session;
}
export const authApi = {
  session: async (signal?: AbortSignal) =>
    accept(await api.get<unknown>("/api/v1/auth/session", { signal })),
  login: async (username: string, password: string) =>
    accept(
      await api.post<unknown>("/api/v1/auth/login", { username, password }),
    ),
  logout: () => api.post<void>("/api/v1/auth/logout"),
};
