import { afterEach, describe, expect, it, vi } from "vitest";
import { marketApi } from "@/shared/api/market";
import { marketFixture, mockResponse, routeMarketRequest } from "@/test/market";

afterEach(() => vi.unstubAllGlobals());

describe("market REST contract", () => {
  it("uses real singular market routes, Bybit interval notation and bounded limits", async () => {
    const fetch = vi.fn(async (input: string | URL | Request) => routeMarketRequest(input));
    vi.stubGlobal("fetch", fetch);
    await marketApi.candles("ETHUSDT", "240");
    await marketApi.orderbook("BTCUSDT", 50);
    await marketApi.trades("BTCUSDT");
    expect(fetch.mock.calls.map(([url]) => String(url))).toEqual([
      expect.stringContaining("/api/v1/market/ETHUSDT/candles?interval=240&limit=200"),
      expect.stringContaining("/api/v1/market/BTCUSDT/orderbook?depth=50"),
      expect.stringContaining("/api/v1/market/BTCUSDT/trades?limit=100"),
    ]);
  });
  it("forwards AbortSignal for pair and timeframe changes", async () => {
    const fetch = vi.fn(async (input: string | URL | Request) => routeMarketRequest(input));
    vi.stubGlobal("fetch", fetch);
    const controller = new AbortController();
    await marketApi.ticker("BTCUSDT", controller.signal);
    expect(fetch).toHaveBeenCalledWith(expect.any(String), expect.objectContaining({ signal: controller.signal }));
  });
  it("rejects numeric prices and responses from a different pair or interval", async () => {
    const fixture = marketFixture();
    const fetch = vi.fn().mockResolvedValueOnce(mockResponse({ ...fixture.ticker, ticker: { ...fixture.ticker.ticker, last_price: 1 } }))
      .mockResolvedValueOnce(mockResponse(marketFixture("ETHUSDT").ticker))
      .mockResolvedValueOnce(mockResponse(fixture.candles));
    vi.stubGlobal("fetch", fetch);
    await expect(marketApi.ticker("BTCUSDT")).rejects.toThrow("некорректные");
    await expect(marketApi.ticker("BTCUSDT")).rejects.toThrow("другому инструменту");
    await expect(marketApi.candles("BTCUSDT", "3")).rejects.toThrow("другому таймфрейму");
  });
});
