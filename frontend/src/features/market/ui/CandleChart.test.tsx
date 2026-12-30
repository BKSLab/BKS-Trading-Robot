import { StrictMode } from "react";
import { render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { CandleChart } from "@/features/market/ui/CandleChart";
import { candleFixture } from "@/test/market";
import { chartInstances, lightweightChartsMock } from "@/test/chart-mock";

vi.mock("lightweight-charts", async () => (await import("@/test/chart-mock")).lightweightChartsMock);
beforeEach(() => { chartInstances.length = 0; vi.clearAllMocks(); });

describe("Lightweight Charts adapter", () => {
  it("initializes candles/volume once and updates the latest bar without replacing the chart or viewport", () => {
    const bars = [candleFixture("BTCUSDT", "1", -1), { ...candleFixture(), is_closed: false }];
    const { rerender } = render(<CandleChart candles={bars} label="BTCUSDT, 1m" />);
    expect(chartInstances).toHaveLength(1);
    const instance = chartInstances[0];
    expect(instance.candles.setData).toHaveBeenCalledOnce();
    expect(instance.volume.setData).toHaveBeenCalledOnce();
    expect(instance.fitContent).toHaveBeenCalledOnce();
    const updated = [bars[0], { ...bars[1], close: "65003.1", volume: "0.2" }];
    rerender(<CandleChart candles={updated} label="BTCUSDT, 1m" />);
    expect(instance.candles.setData).toHaveBeenCalledOnce();
    expect(instance.candles.update).toHaveBeenCalledWith(expect.objectContaining({ close: 65003.1 }));
    expect(instance.volume.update).toHaveBeenCalledWith(expect.objectContaining({ value: 0.2 }));
    expect(instance.fitContent).toHaveBeenCalledOnce();
    expect(screen.getByRole("link", { name: "TradingView" })).toHaveAttribute("href", "https://www.tradingview.com/");
  });

  it("replaces a shifted bounded history without resetting the chosen viewport", () => {
    const first = [candleFixture("BTCUSDT", "1", -2), candleFixture("BTCUSDT", "1", -1)];
    const { rerender } = render(<CandleChart candles={first} label="BTCUSDT, 1m" />);
    rerender(<CandleChart candles={[first[1], candleFixture()]} label="BTCUSDT, 1m" />);
    expect(chartInstances[0].candles.setData).toHaveBeenCalledTimes(2);
    expect(chartInstances[0].fitContent).toHaveBeenCalledOnce();
  });

  it("releases chart and resize resources through the library lifecycle under StrictMode", () => {
    const { unmount } = render(<StrictMode><CandleChart candles={[candleFixture()]} label="BTCUSDT, 1m" /></StrictMode>);
    expect(chartInstances).toHaveLength(2);
    expect(chartInstances[0].remove).toHaveBeenCalledOnce();
    expect(chartInstances[1].remove).not.toHaveBeenCalled();
    unmount();
    expect(chartInstances[1].remove).toHaveBeenCalledOnce();
  });

  it("updates and removes confirmed execution markers and requested price lines without recreating the chart", () => {
    const candle = candleFixture();
    const markers = [{ id: "exec-buy", candleTime: candle.open_time, side: "Buy" as const, label: "Вход" }];
    const levels = [{ id: "tp", price: "66000", label: "TP запрошен", kind: "requested-protection" as const }];
    const { rerender, unmount } = render(<CandleChart candles={[candle]} label="BTCUSDT, 1m" markers={markers} levels={levels} />);
    const plugin = lightweightChartsMock.createSeriesMarkers.mock.results[0].value;
    expect(plugin.setMarkers).toHaveBeenCalledWith([expect.objectContaining({ id: "exec-buy", text: "Вход", position: "belowBar" })]);
    expect(chartInstances[0].candles.createPriceLine).toHaveBeenCalledWith(expect.objectContaining({ price: 66000, title: "TP запрошен" }));
    rerender(<CandleChart candles={[candle]} label="BTCUSDT, 1m" markers={[]} levels={[]} />);
    expect(plugin.setMarkers).toHaveBeenLastCalledWith([]);
    expect(chartInstances[0].candles.removePriceLine).toHaveBeenCalledOnce();
    expect(chartInstances).toHaveLength(1);
    unmount();
    expect(plugin.detach).toHaveBeenCalledOnce();
  });
});
