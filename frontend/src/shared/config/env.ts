function resolveApiBaseUrl(): string {
  const raw = import.meta.env.VITE_API_BASE_URL as string | undefined;
  const trimmed = raw?.trim();
  if (trimmed) {
    return trimmed.replace(/\/+$/, "");
  }
  return "";
}

/**
 * Базовый URL backend. Значение попадает в браузерный бандл —
 * секреты сюда никогда не добавлять (спецификация §7).
 */
export const API_BASE_URL: string = resolveApiBaseUrl();

/** Базовый путь API по спецификации §6. */
export const API_V1_PREFIX = "/api/v1";
