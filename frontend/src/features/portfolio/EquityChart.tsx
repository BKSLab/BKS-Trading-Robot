import { useEffect, useId, useMemo, useRef, useState } from "react";
import { compareDecimal, formatDecimal } from "@/shared/lib/decimal";
import { utcDateTime } from "@/shared/lib/utc";
import {
  equityChange,
  equityScale,
  equitySeries,
  type EquityPoint,
} from "./equity-model";

const HEIGHT = 288,
  TOP = 28,
  BOTTOM = 60;

export function EquityChart({ points }: { points: readonly EquityPoint[] }) {
  const [page, setPage] = useState(0);
  const [selectedTime, setSelectedTime] = useState<number | null>(null);
  const [width, setWidth] = useState(900);
  const container = useRef<HTMLDivElement>(null);
  const id = useId();
  const { points: bounded, total } = useMemo(
    () => equitySeries(points),
    [points],
  );
  const hasPoints = bounded.length > 0;
  useEffect(() => {
    const element = container.current;
    if (!element || typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(([entry]) => {
      if (entry.contentRect.width > 0) setWidth(entry.contentRect.width);
    });
    observer.observe(element);
    return () => observer.disconnect();
  }, [hasPoints]);

  if (!hasPoints)
    return (
      <p className="py-5 text-sm text-text-secondary">
        История equity ещё не записана. Динамика стоимости счёта появится по
        фактическим наблюдениям.
      </p>
    );

  const first = bounded[0],
    last = bounded[bounded.length - 1];
  const change = bounded.length > 1 ? equityChange(first, last) : null;
  const direction = change ? compareDecimal(change.amount, "0") : 0;
  const scale = equityScale(bounded);
  const left = Math.min(
    126,
    Math.max(
      76,
      Math.max(...scale.labels.map((label) => label.length)) * 6.5 + 12,
    ),
  );
  const right = 16,
    plotWidth = Math.max(1, width - left - right),
    plotHeight = HEIGHT - TOP - BOTTOM;
  const start = Date.parse(first.time),
    end = Date.parse(last.time);
  const x = (time: number) =>
    left + (end === start ? 0.5 : (time - start) / (end - start)) * plotWidth;
  const y = (amount: string) => TOP + (1 - scale.position(amount)) * plotHeight;
  const found =
    selectedTime === null
      ? -1
      : bounded.findIndex((point) => Date.parse(point.time) >= selectedTime);
  const selectedIndex = found === -1 ? bounded.length - 1 : found;
  const selected = bounded[selectedIndex];
  const select = (index: number) =>
    setSelectedTime(
      Date.parse(
        bounded[Math.max(0, Math.min(bounded.length - 1, index))].time,
      ),
    );
  const timeTicks =
    start === end
      ? [start]
      : plotWidth > 500
        ? [start, (start + end) / 2, end]
        : [start, end];
  const lastPage = Math.max(0, Math.ceil(bounded.length / 25) - 1),
    current = Math.min(page, lastPage);
  const rows = bounded.slice(current * 25, current * 25 + 25);
  const maxDrawdown = bounded.reduce(
    (maximum, point) =>
      compareDecimal(point.drawdown_pct, maximum) > 0
        ? point.drawdown_pct
        : maximum,
    bounded[0].drawdown_pct,
  );

  return (
    <>
      <figure
        aria-label="Динамика стоимости счёта"
        aria-describedby={`${id}-description`}
        className="min-w-0"
      >
        <dl className="mb-3 flex flex-wrap gap-x-10 gap-y-3">
          <div>
            <dt className="text-xs text-text-secondary">
              Последняя записанная оценка
            </dt>
            <dd className="nums mt-1 text-2xl font-semibold">
              {formatDecimal(last.equity_usdt)}{" "}
              <span className="text-sm font-normal text-text-secondary">
                USDT
              </span>
            </dd>
            <dd className="mt-1 text-xs text-text-secondary">
              {utcDateTime(last.time)}
            </dd>
          </div>
          <div>
            <dt className="text-xs text-text-secondary">
              Изменение за отображаемый интервал
            </dt>
            <dd
              className={`nums mt-1 text-lg font-semibold ${direction > 0 ? "text-positive" : direction < 0 ? "text-negative" : "text-text-primary"}`}
            >
              {change ? (
                <>
                  {direction > 0 ? "+" : ""}
                  {formatDecimal(change.amount)} USDT{" "}
                  <span className="text-sm font-normal">
                    (
                    {change.percent === null
                      ? "процент не определён: начальная стоимость равна 0"
                      : `${compareDecimal(change.percent, "0") > 0 ? "+" : ""}${formatDecimal(change.percent)}%`}
                    )
                  </span>
                </>
              ) : (
                "Нужна ещё одна записанная точка"
              )}
            </dd>
          </div>
        </dl>
        <figcaption
          id={`${id}-description`}
          className="mb-3 space-y-1 text-xs text-text-secondary"
        >
          <p>
            Стоимость счёта учитывает текущие цены активов. Изменение рассчитано
            между первой и последней точками графика; процент округлён до двух
            знаков.
          </p>
          <p>
            {utcDateTime(first.time)} — {utcDateTime(last.time)}.{" "}
            {total > bounded.length
              ? `Показаны последние ${bounded.length} из ${total} записанных точек; расчёт относится только к отображаемому интервалу.`
              : `${bounded.length} записанных точек.`}
          </p>
        </figcaption>
        {scale.base !== null ? (
          <p className="mb-2 text-xs text-text-secondary">
            База шкалы: {formatDecimal(scale.base)} USDT. На оси — отклонение от
            базы в USDT.
          </p>
        ) : null}
        <div
          ref={container}
          className="h-72 w-full rounded border border-border bg-bg-panel"
        >
          <svg
            viewBox={`0 0 ${width} ${HEIGHT}`}
            preserveAspectRatio="none"
            className="h-full w-full touch-pan-y"
            role="img"
            aria-label="Стоимость счёта, USDT; время UTC"
            onPointerMove={(event) => {
              const rect = event.currentTarget.getBoundingClientRect();
              if (!rect.width) return;
              const pointer =
                ((event.clientX - rect.left) / rect.width) * width;
              let nearest = 0;
              for (let index = 1; index < bounded.length; index++)
                if (
                  Math.abs(x(Date.parse(bounded[index].time)) - pointer) <
                  Math.abs(x(Date.parse(bounded[nearest].time)) - pointer)
                )
                  nearest = index;
              select(nearest);
            }}
          >
            <text x={left} y="16" fill="#b3c0ce" fontSize="11">
              {scale.base === null ? "Стоимость, USDT" : "К базе, USDT"}
            </text>
          {scale.labels.map((label, index) => {
              const position = TOP + (index / 4) * plotHeight;
              return (
                <g key={index}>
                  <line
                    x1={left}
                    x2={width - right}
                    y1={position}
                    y2={position}
                    stroke="#344252"
                  />
                  <text
                    x={left - 10}
                    y={position + 4}
                    textAnchor="end"
                    fill="#b3c0ce"
                    fontSize="11"
                  >
                  {label}
                  </text>
                </g>
              );
            })}
            <polyline
              points={bounded
                .map(
                  (point) =>
                    `${x(Date.parse(point.time))},${y(point.equity_usdt)}`,
                )
                .join(" ")}
              fill="none"
              stroke="#70b9f7"
              strokeWidth="2.5"
              strokeLinejoin="round"
            />
            <line
              x1={x(Date.parse(selected.time))}
              x2={x(Date.parse(selected.time))}
              y1={TOP}
              y2={HEIGHT - BOTTOM}
              stroke="#b3c0ce"
              strokeDasharray="4 4"
            />
            <circle
              cx={x(Date.parse(selected.time))}
              cy={y(selected.equity_usdt)}
              r="4"
              fill="#70b9f7"
              stroke="#19212c"
              strokeWidth="2"
            />
            {timeTicks.map((time, index) => {
              const iso = new Date(time).toISOString();
              return (
                <g key={time}>
                  <line
                    x1={x(time)}
                    x2={x(time)}
                    y1={HEIGHT - BOTTOM}
                    y2={HEIGHT - BOTTOM + 5}
                    stroke="#b3c0ce"
                  />
                  <text
                    x={x(time)}
                    y={HEIGHT - BOTTOM + 19}
                    textAnchor={
                      timeTicks.length === 1
                        ? "middle"
                        : index === 0
                          ? "start"
                          : index === timeTicks.length - 1
                            ? "end"
                            : "middle"
                    }
                    fill="#b3c0ce"
                    fontSize="11"
                  >
                    <tspan x={x(time)}>{iso.slice(0, 10)}</tspan>
                    <tspan x={x(time)} dy="14">
                      {iso.slice(11, 19)}
                    </tspan>
                  </text>
                </g>
              );
            })}
            <text
              x={left + plotWidth / 2}
              y={HEIGHT - 5}
              textAnchor="middle"
              fill="#b3c0ce"
              fontSize="11"
            >
              Время, UTC
            </text>
          </svg>
        </div>
        <div
          role="group"
          aria-label="Выбранное наблюдение"
          id={`${id}-selected`}
          className="nums mt-3 flex flex-wrap items-baseline justify-between gap-2 text-sm"
        >
          <span className="text-text-secondary">
            {utcDateTime(selected.time)}
          </span>
          <span className="font-semibold">
            {formatDecimal(selected.equity_usdt)} USDT
          </span>
        </div>
        <label
          htmlFor={`${id}-point`}
          className="mt-3 block text-xs text-text-secondary"
        >
          Выбрать наблюдение
        </label>
        <input
          id={`${id}-point`}
          type="range"
          min={0}
          max={bounded.length - 1}
          step={1}
          value={selectedIndex}
          disabled={bounded.length === 1}
          aria-valuetext={`${utcDateTime(selected.time)} · ${formatDecimal(selected.equity_usdt)} USDT`}
          aria-describedby={`${id}-selected`}
          className="mt-1 w-full accent-info"
          onChange={(event) => select(Number(event.target.value))}
          onKeyDown={(event) => {
            const index =
              event.key === "Home"
                ? 0
                : event.key === "End"
                  ? bounded.length - 1
                  : ["ArrowLeft", "ArrowDown"].includes(event.key)
                    ? selectedIndex - 1
                    : ["ArrowRight", "ArrowUp"].includes(event.key)
                      ? selectedIndex + 1
                      : null;
            if (index !== null) {
              event.preventDefault();
              select(index);
            }
          }}
        />
      </figure>
      <details className="mt-4 rounded border border-border">
        <summary className="cursor-pointer px-3 py-2 text-sm font-medium">
          Подробности
        </summary>
        <div className="space-y-3 px-3 pb-3">
          <p className="text-xs text-text-secondary">
            Просадка: последняя записанная — {formatDecimal(last.drawdown_pct)}
            %; максимальная среди отображаемых точек —{" "}
            {formatDecimal(maxDrawdown)}%.
          </p>
          <div
            role="region"
            aria-label="Таблица equity и просадки"
            tabIndex={0}
            className="overflow-x-auto"
          >
            <table className="w-full text-sm">
              <caption className="sr-only">
                Фактические наблюдения equity и drawdown
              </caption>
              <thead>
                <tr>
                  {["Время UTC", "Equity USDT", "Drawdown %"].map((name) => (
                    <th
                      scope="col"
                      key={name}
                      className="border-b border-border px-3 py-2 text-left"
                    >
                      {name}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {rows.map((point) => (
                  <tr key={point.time}>
                    <th scope="row" className="px-3 py-2 text-left font-normal">
                      {utcDateTime(point.time)}
                    </th>
                    <td className="nums px-3 py-2">
                      {formatDecimal(point.equity_usdt)}
                    </td>
                    <td className="nums px-3 py-2">
                      {formatDecimal(point.drawdown_pct)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="flex flex-wrap items-center gap-3 text-sm">
            <button
              type="button"
              disabled={current === 0}
              onClick={() => setPage(current - 1)}
              className="rounded border border-border px-3 py-1"
            >
              Предыдущие точки
            </button>
            <span>
              {current + 1} / {lastPage + 1}
            </span>
            <button
              type="button"
              disabled={current === lastPage}
              onClick={() => setPage(current + 1)}
              className="rounded border border-border px-3 py-1"
            >
              Следующие точки
            </button>
          </div>
        </div>
      </details>
    </>
  );
}
