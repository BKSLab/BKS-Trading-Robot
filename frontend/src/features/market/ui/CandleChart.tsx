import { memo, useEffect, useRef } from "react";
import { CandlestickSeries, ColorType, createChart, createSeriesMarkers, HistogramSeries, LineStyle, type IChartApi, type IPriceLine, type ISeriesApi, type ISeriesMarkersPluginApi, type Time, type UTCTimestamp } from "lightweight-charts";
import type { Candle } from "@/shared/api/market";
import type { ChartExecutionMarker, ChartPriceLevel } from "@/features/market/model/chart-overlays";

const EMPTY_MARKERS: readonly ChartExecutionMarker[] = [];
const EMPTY_LEVELS: readonly ChartPriceLevel[] = [];

function candlePoint(candle: Candle) {
  return { time: Math.floor(Date.parse(candle.open_time) / 1000) as UTCTimestamp,
    open: Number(candle.open), high: Number(candle.high), low: Number(candle.low), close: Number(candle.close) };
}
function sameBar(a: Candle, b: Candle) {
  return a.open_time === b.open_time && a.open === b.open && a.high === b.high && a.low === b.low && a.close === b.close && a.volume === b.volume;
}

/** Canvas values are approximate; the sibling OHLCV table keeps exact strings. */
export const CandleChart = memo(function CandleChart({ candles, label, markers = EMPTY_MARKERS, levels = EMPTY_LEVELS }: {
  candles: readonly Candle[]; label: string; markers?: readonly ChartExecutionMarker[]; levels?: readonly ChartPriceLevel[];
}) {
  const container = useRef<HTMLDivElement>(null);
  const chart = useRef<IChartApi | null>(null);
  const series = useRef<ISeriesApi<"Candlestick"> | null>(null);
  const volume = useRef<ISeriesApi<"Histogram"> | null>(null);
  const previous = useRef<readonly Candle[]>([]);
  const markerPlugin = useRef<ISeriesMarkersPluginApi<Time> | null>(null);
  const priceLines = useRef<IPriceLine[]>([]);
  useEffect(() => {
    if (!container.current) return;
    const instance = createChart(container.current, {
      autoSize: true, height: 320,
      // Attribution is the visible link below. Keep the canvas subtree free of
      // focusable links because its values are exposed by the OHLCV table.
      layout: { background: { type: ColorType.Solid, color: "#19212c" }, textColor: "#b3c0ce", fontSize: 11, attributionLogo: false },
      grid: { vertLines: { color: "#222d3b" }, horzLines: { color: "#222d3b" } },
      timeScale: { timeVisible: true, secondsVisible: false, borderColor: "#344252" },
      rightPriceScale: { borderColor: "#344252", scaleMargins: { top: 0.1, bottom: 0.25 } },
      handleScroll: { vertTouchDrag: false },
      localization: { locale: "ru-RU" },
    });
    chart.current = instance;
    series.current = instance.addSeries(CandlestickSeries, {
      upColor: "#36c992", downColor: "#f46c75", wickUpColor: "#36c992", wickDownColor: "#f46c75", borderVisible: false,
    });
    volume.current = instance.addSeries(HistogramSeries, { priceFormat: { type: "volume" }, priceScaleId: "" });
    volume.current.priceScale().applyOptions({ scaleMargins: { top: 0.82, bottom: 0 } });
    return () => {
      markerPlugin.current?.detach();
      markerPlugin.current = null;
      for (const line of priceLines.current) series.current?.removePriceLine(line);
      priceLines.current = [];
      instance.remove();
      chart.current = null;
      series.current = volume.current = null;
      previous.current = [];
    };
  }, []);

  useEffect(() => {
    if (!series.current || !volume.current) return;
    const points = candles.map(candlePoint);
    if (points.some((point) => ![point.open, point.high, point.low, point.close].every(Number.isFinite))) return;
    const volumes = candles.map((candle, index) => ({ time: points[index].time, value: Number(candle.volume), color: points[index].close >= points[index].open ? "#36c99266" : "#f46c7566" }));
    if (volumes.some((point) => !Number.isFinite(point.value))) return;
    const old = previous.current;
    const canUpdate = old.length > 0 && candles.length >= old.length &&
      old.slice(0, -1).every((bar, index) => sameBar(bar, candles[index])) && old[0].open_time === candles[0]?.open_time;
    if (canUpdate) {
      for (let i = old.length - 1; i < candles.length; i++) {
        if (old[i] && sameBar(old[i], candles[i])) continue;
        series.current.update(points[i]);
        volume.current.update(volumes[i]);
      }
    } else {
      series.current.setData(points);
      volume.current.setData(volumes);
      if (old.length === 0 && points.length > 0) chart.current?.timeScale().fitContent();
    }
    previous.current = candles;
  }, [candles]);

  useEffect(() => {
    if (!series.current) return;
    if (markers.length > 0 && markerPlugin.current === null) markerPlugin.current = createSeriesMarkers(series.current, []);
    markerPlugin.current?.setMarkers(markers.map((marker) => ({ id: marker.id,
      time: Math.floor(Date.parse(marker.candleTime) / 1000) as UTCTimestamp,
      position: marker.side === "Buy" ? "belowBar" : "aboveBar", shape: marker.side === "Buy" ? "arrowUp" : "arrowDown",
      color: marker.side === "Buy" ? "#36c992" : "#f46c75", text: marker.label,
    })));
  }, [markers]);

  useEffect(() => {
    if (!series.current) return;
    for (const line of priceLines.current) series.current.removePriceLine(line);
    priceLines.current = levels.filter((level) => Number.isFinite(Number(level.price))).map((level) => series.current!.createPriceLine({
      price: Number(level.price), title: level.label, color: level.kind === "order" ? "#70b9f7" : "#f3c65c",
      lineStyle: level.kind === "order" ? LineStyle.Dotted : LineStyle.Dashed, lineWidth: 1, axisLabelVisible: true,
    }));
  }, [levels]);

  return (
    <figure id="market-chart" aria-label={`Свечной график ${label}`} className="min-w-0">
      <figcaption className="mb-2 flex flex-wrap items-center justify-between gap-2 text-xs text-text-secondary">
        <span>Свечи и объём · UTC. Точные значения — в таблице ниже.</span>
        <button type="button" onClick={() => chart.current?.timeScale().fitContent()} className="rounded border border-border px-3 py-2 text-text-primary">Показать весь график</button>
      </figcaption>
      <div ref={container} aria-hidden="true" className="h-80 w-full overflow-hidden rounded border border-border" />
      <p className="mt-2 text-[11px] text-text-secondary">
        TradingView Lightweight Charts™ · Copyright (с) 2025 TradingView, Inc.{" "}
        <a className="text-info underline underline-offset-2" href="https://www.tradingview.com/" target="_blank" rel="noreferrer">TradingView</a>
      </p>
    </figure>
  );
});
