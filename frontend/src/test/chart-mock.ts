import { vi } from "vitest";

function series() {
  return { setData: vi.fn(), update: vi.fn(), createPriceLine: vi.fn((options: unknown) => options), removePriceLine: vi.fn(), priceScale: () => ({ applyOptions: vi.fn() }) };
}
function chart() {
  const candles = series();
  const volume = series();
  const fitContent = vi.fn();
  return { candles, volume, fitContent, remove: vi.fn(),
    addSeries: vi.fn((definition: { kind: string }) => definition.kind === "candle" ? candles : volume),
    timeScale: () => ({ fitContent }),
  };
}
export const chartInstances: ReturnType<typeof chart>[] = [];
export const lightweightChartsMock = {
  CandlestickSeries: { kind: "candle" }, HistogramSeries: { kind: "histogram" }, ColorType: { Solid: "solid" },
  LineStyle: { Dotted: 1, Dashed: 2 },
  createSeriesMarkers: vi.fn(() => ({ setMarkers: vi.fn(), detach: vi.fn() })),
  createChart: vi.fn(() => { const instance = chart(); chartInstances.push(instance); return instance; }),
};
