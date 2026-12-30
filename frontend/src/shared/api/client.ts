import { z } from "zod";
import { API_BASE_URL } from "@/shared/config/env";

/** Стандартизированное тело ошибки backend — спецификация §6.3. */
const errorBodySchema = z.object({
  code: z.string().optional(),
  message: z.string().optional(),
  details: z.unknown().optional(),
  trace_id: z.string().optional(),
});

export type ApiErrorBody = z.infer<typeof errorBodySchema>;

/** Понятные пользователю тексты по кодам HTTP — спецификация §6.3. */
const STATUS_MESSAGES: Record<number, string> = {
  400: "Некорректный запрос",
  401: "Требуется повторная авторизация",
  403: "Недостаточно прав для этого действия",
  404: "Запрошенные данные не найдены",
  409: "Конфликт состояния: данные изменились, повторите запрос",
  422: "Ошибка в параметрах запроса",
  429: "Слишком много запросов, повторите позже",
  500: "Внутренняя ошибка сервера",
  503: "Сервис временно недоступен, повторите позже",
};

export class ApiError extends Error {
  readonly status: number;
  /** Машиночитаемый код ошибки из тела ответа (спецификация §6.3). */
  readonly code: string | null;
  /** Корреляционный идентификатор для поиска в журнале. */
  readonly traceId: string | null;
  readonly details: unknown;

  constructor(status: number, body: ApiErrorBody | null) {
    super(
      body?.message ??
        STATUS_MESSAGES[status] ??
        `Ошибка запроса (HTTP ${status})`,
    );
    this.name = "ApiError";
    this.status = status;
    this.code = body?.code ?? null;
    this.traceId = body?.trace_id ?? null;
    this.details = body?.details ?? null;
  }
}

/** Слушатели, которым нужно узнать о протухшей сессии. */
const unauthorizedHandlers = new Set<() => void>();
// Memory only: the session cookie is HttpOnly; CSRF is never persisted.
let csrfToken: string | null = null;
let authorizationRevision = 0;
export function setCsrfToken(token: string | null): void {
  if (token !== csrfToken) authorizationRevision++;
  csrfToken = token;
}

export function onUnauthorized(handler: () => void): () => void {
  unauthorizedHandlers.add(handler);
  return () => unauthorizedHandlers.delete(handler);
}

export function notifyUnauthorized(): void {
  setCsrfToken(null);
  for (const handler of unauthorizedHandlers) handler();
}

export function apiUrl(path: string): string {
  return `${API_BASE_URL}${path}`;
}

async function parseErrorBody(
  response: Response,
): Promise<ApiErrorBody | null> {
  const json: unknown = await response.json().catch(() => null);
  const parsed = errorBodySchema.safeParse(json);
  return parsed.success ? parsed.data : null;
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const requestRevision = authorizationRevision;
  const isFormData = init?.body instanceof FormData;
  const response = await fetch(apiUrl(path), {
    cache: "no-store",
    ...init,
    // Сессия живёт в httpOnly cookie — слать с каждым запросом (спецификация §7).
    credentials: "include",
    headers: {
      ...(!isFormData && { "Content-Type": "application/json" }),
      ...(init?.method && init.method !== "GET" && csrfToken
        ? { "X-CSRF-Token": csrfToken }
        : {}),
      ...init?.headers,
    },
  });

  if (response.status === 401 && requestRevision === authorizationRevision) {
    notifyUnauthorized();
  }

  if (!response.ok) {
    throw new ApiError(response.status, await parseErrorBody(response));
  }

  if (response.status === 204) {
    return undefined as T;
  }

  return response.json() as Promise<T>;
}

export const api = {
  get: <T>(path: string, init?: Pick<RequestInit, "signal">) =>
    request<T>(path, init),
  post: <T>(
    path: string,
    body?: unknown,
    init?: Pick<RequestInit, "headers" | "signal">,
  ) =>
    request<T>(path, {
      ...init,
      method: "POST",
      body: body !== undefined ? JSON.stringify(body) : undefined,
    }),
  patch: <T>(path: string, body: unknown) =>
    request<T>(path, { method: "PATCH", body: JSON.stringify(body) }),
  delete: <T>(path: string) => request<T>(path, { method: "DELETE" }),
};
