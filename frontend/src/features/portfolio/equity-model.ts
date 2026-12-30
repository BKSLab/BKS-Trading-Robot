import {
  addDecimal,
  compareDecimal,
  multiplyDecimal,
  subtractDecimal,
} from "@/shared/lib/decimal";
import type { PortfolioSummary } from "@/shared/api/portfolio";

export type EquityPoint = PortfolioSummary["equity_curve"][number];

function parts(input: string) {
  const value = /e/i.test(input) ? addDecimal(input, "0") : input;
  const [whole, fraction = ""] = value.split(".");
  return { units: BigInt(`${whole}${fraction}`), scale: fraction.length };
}

/** Half away from zero; displayed account changes never use floating point. */
export function decimalRatio(
  numerator: string,
  denominator: string,
  places: number,
): string | null {
  const a = parts(numerator),
    b = parts(denominator);
  if (b.units === 0n) return null;
  const top = a.units * 10n ** BigInt(b.scale + places),
    bottom = b.units * 10n ** BigInt(a.scale);
  const negative = top < 0n !== bottom < 0n;
  const absoluteTop = top < 0n ? -top : top,
    absoluteBottom = bottom < 0n ? -bottom : bottom;
  const units = (absoluteTop + absoluteBottom / 2n) / absoluteBottom;
  const digits = units.toString().padStart(places + 1, "0");
  return `${negative && units !== 0n ? "-" : ""}${digits.slice(0, -places)}.${digits.slice(-places)}`;
}

export function equitySeries(points: readonly EquityPoint[]) {
  const unique = [
    ...new Map(points.map((point) => [Date.parse(point.time), point])).values(),
  ].sort((a, b) => Date.parse(a.time) - Date.parse(b.time));
  return { points: unique.slice(-1000), total: unique.length };
}

export function equityChange(first: EquityPoint, last: EquityPoint) {
  const amount = subtractDecimal(last.equity_usdt, first.equity_usdt);
  return {
    amount,
    percent: decimalRatio(multiplyDecimal(amount, "100"), first.equity_usdt, 2),
  };
}

/** Compact axis labels; the summary, selection and table retain exact strings. */
export function axisAmount(value: string) {
  const normalized = /e/i.test(value) ? addDecimal(value, "0") : value;
  const rounded = decimalRatio(normalized, "1", 4)!;
  const useScientific =
    compareDecimal(rounded, "0") === 0 && compareDecimal(normalized, "0") !== 0;
  const [whole, fraction = ""] = (useScientific ? normalized : rounded).split(
    ".",
  );
  const sign = whole.startsWith("-") ? "-" : "";
  const absoluteWhole = whole.replace(/^[+-]/, ""),
    trimmedFraction = fraction.replace(/0+$/, "");
  const canonical = `${sign}${absoluteWhole}${trimmedFraction ? `.${trimmedFraction}` : ""}`;
  if (!useScientific && canonical.length <= 16)
    return `${sign}${absoluteWhole.replace(/\B(?=(\d{3})+(?!\d))/g, "\u202f")}${trimmedFraction ? `.${trimmedFraction}` : ""}`;
  const digits = `${absoluteWhole}${fraction}`.replace(/^0+/, "");
  if (!digits) return "0";
  const exponent =
    absoluteWhole === "0"
      ? -(fraction.search(/[1-9]/) + 1)
      : absoluteWhole.length - 1;
  return `≈${sign}${digits[0]}.${digits.slice(1, 4).padEnd(3, "0")}e${exponent >= 0 ? "+" : ""}${exponent}`;
}

export function equityScale(points: readonly EquityPoint[]) {
  let min = points[0].equity_usdt,
    max = min;
  for (const point of points) {
    if (compareDecimal(point.equity_usdt, min) < 0) min = point.equity_usdt;
    if (compareDecimal(point.equity_usdt, max) > 0) max = point.equity_usdt;
  }
  if (compareDecimal(min, max) === 0) {
    min = subtractDecimal(min, "1");
    max = addDecimal(max, "1");
  }
  const range = subtractDecimal(max, min);
  const ticks = ["1", "0.75", "0.5", "0.25", "0"].map((fraction) =>
    addDecimal(min, multiplyDecimal(range, fraction)),
  );
  const labels = ticks.map(axisAmount);
  const base = new Set(labels).size < labels.length ? min : null;
  return {
    ticks,
    base,
    labels:
      base === null
        ? labels
        : ticks.map((tick) => axisAmount(subtractDecimal(tick, base))),
    // Number is restricted to a normalized 0..1 plotting coordinate.
    position: (value: string) =>
      Number(decimalRatio(subtractDecimal(value, min), range, 8)),
  };
}
