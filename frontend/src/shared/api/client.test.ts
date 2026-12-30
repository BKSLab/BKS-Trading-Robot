import { afterEach, describe, expect, it, vi } from "vitest";
import { ApiError, api, onUnauthorized } from "@/shared/api/client";

function mockResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("ApiError / нормализация ошибок (спецификация §6.3)", () => {
  it("извлекает code, message и trace_id из тела ответа", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        mockResponse(409, {
          code: "ORDER_STATE_CONFLICT",
          message: "Ордер уже отменён",
          trace_id: "trc_01ABC",
        }),
      ),
    );

    const error = await api.get("/api/v1/orders/1").catch((e: unknown) => e);
    expect(error).toBeInstanceOf(ApiError);

    const apiError = error as ApiError;
    expect(apiError.status).toBe(409);
    expect(apiError.code).toBe("ORDER_STATE_CONFLICT");
    expect(apiError.message).toBe("Ордер уже отменён");
    expect(apiError.traceId).toBe("trc_01ABC");
  });

  it("подставляет понятный текст по коду HTTP, если тело неразборчиво", async () => {
    vi.stubGlobal(
      "fetch",
      vi
        .fn()
        .mockResolvedValue(new Response("<html>oops</html>", { status: 503 })),
    );

    const error = (await api
      .get("/api/v1/system/status")
      .catch((e: unknown) => e)) as ApiError;
    expect(error).toBeInstanceOf(ApiError);
    expect(error.status).toBe(503);
    expect(error.message).toContain("временно недоступен");
    expect(error.traceId).toBeNull();
  });

  it("уведомляет слушателей при 401", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(mockResponse(401, { message: "Unauthorized" })),
    );
    const handler = vi.fn();
    const unsubscribe = onUnauthorized(handler);

    await api.get("/api/v1/account/summary").catch(() => undefined);
    expect(handler).toHaveBeenCalledOnce();

    unsubscribe();
  });
});
