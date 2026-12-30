import { describe, expect, it } from "vitest";
import { activeOrders, chartExecutions, chartOrderLevels, journalEvents } from "@/features/overview/model/journal-projection";
import { candleFixture } from "@/test/market";
import { overviewFixture } from "@/test/overview";

describe("overview journal projection", () => {
  it("keeps PENDING_RECONCILIATION active even if raw order says FILLED", () => {
    const fixture = overviewFixture();
    expect(activeOrders(fixture.orders.items).map((item) => item.status)).toEqual(["PENDING_RECONCILIATION", "UNPROTECTED"]);
    expect(activeOrders([{ ...fixture.orders.items[0], status: "CANCELED" }])).toEqual([]);
  });

  it("maps actual executions to loaded candles and only infers entry/exit from explicit trade cycle fill ids", () => {
    const fixture = overviewFixture();
    const candles = [candleFixture("BTCUSDT", "1", -2), candleFixture("BTCUSDT", "1", -1), candleFixture()];
    const markers = chartExecutions([...fixture.executions.items, fixture.executions.items[0]], fixture.trades.items, "BTCUSDT", candles);
    expect(markers.map((marker) => marker.label)).toEqual(["Вход", "Выход"]);
    expect(new Set(markers.map((marker) => marker.id)).size).toBe(2);
    expect(chartExecutions(fixture.executions.items, [], "BTCUSDT", candles)[0].label).toBe("Покупка");
    expect(chartExecutions(fixture.executions.items, fixture.trades.items, "ETHUSDT", candles)).toEqual([]);
    expect(chartExecutions(fixture.executions.items, fixture.trades.items, "BTCUSDT", [])).toEqual([]);
  });

  it("labels TP/SL as requested and caps chart lines", () => {
    const fixture = overviewFixture();
    const levels = chartOrderLevels(fixture.orders.items, "BTCUSDT");
    expect(levels).toEqual(expect.arrayContaining([expect.objectContaining({ label: "TP запрошен", price: "66000", kind: "requested-protection" })]));
    expect(levels.some((level) => level.label.includes("подтвержд"))).toBe(false);
    expect(chartOrderLevels(Array.from({ length: 50 }, () => fixture.orders.items[0]), "BTCUSDT")).toHaveLength(10);
  });

  it("deduplicates durable facts without inventing signal/decision/risk events", () => {
    const fixture = overviewFixture();
    const events = journalEvents(fixture.orders.items, [...fixture.executions.items, fixture.executions.items[0]], fixture.trades.items);
    expect(events.filter((event) => event.id === "fill:exec-buy")).toHaveLength(1);
    expect(events.find((event) => event.id === "fill:exec-buy")?.relation).toContain("orderLinkId: link-pending");
    expect(events.find((event) => event.kind === "close")?.detail).toContain("PnL по журналу 0.28 USDT");
    expect(events.every((event) => ["order", "execution", "close"].includes(event.kind))).toBe(true);
    const many = Array.from({ length: 100 }, (_, index) => ({ ...fixture.executions.items[0], exec_id: String(index) }));
    expect(journalEvents([], many, [])).toHaveLength(20);
  });
});
