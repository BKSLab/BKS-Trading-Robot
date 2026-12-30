// Exact decimal arithmetic for display/filtering. Number conversion belongs only
// at the canvas boundary; prices, spread, depth and notional use BigInt here.
function parts(value: string): { units: bigint; scale: number } {
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(value);
  if (!match || !(match[2] || match[3])) throw new Error("Invalid decimal");
  const exponent = Number(match[4] ?? 0);
  let scale = (match[3]?.length ?? 0) - exponent;
  if (!Number.isSafeInteger(exponent) || Math.abs(scale) > 100 || value.length > 128) throw new Error("Decimal is outside display limits");
  let units = BigInt(`${match[1] === "-" ? "-" : ""}${match[2] || "0"}${match[3] ?? ""}`);
  if (scale < 0) { units *= 10n ** BigInt(-scale); scale = 0; }
  return { units, scale };
}

function render(units: bigint, scale: number): string {
  const sign = units < 0n ? "-" : "";
  const digits = (units < 0n ? -units : units).toString().padStart(scale + 1, "0");
  if (scale === 0) return `${sign}${digits}`;
  const fraction = digits.slice(-scale).replace(/0+$/, "");
  return `${sign}${digits.slice(0, -scale)}${fraction ? `.${fraction}` : ""}`;
}

function aligned(left: string, right: string) {
  const a = parts(left), b = parts(right);
  const scale = Math.max(a.scale, b.scale);
  return { a: a.units * 10n ** BigInt(scale - a.scale), b: b.units * 10n ** BigInt(scale - b.scale), scale };
}

export function addDecimal(left: string, right: string): string {
  const { a, b, scale } = aligned(left, right);
  return render(a + b, scale);
}

export function subtractDecimal(left: string, right: string): string {
  const { a, b, scale } = aligned(left, right);
  return render(a - b, scale);
}

export function multiplyDecimal(left: string, right: string): string {
  const a = parts(left), b = parts(right);
  return render(a.units * b.units, a.scale + b.scale);
}

export function compareDecimal(left: string, right: string): number {
  const { a, b } = aligned(left, right);
  return a < b ? -1 : a > b ? 1 : 0;
}

export function formatDecimal(value: string): string {
  const parsed = parts(value);
  const [whole, fraction] = render(parsed.units, parsed.scale).split(".");
  return `${whole.replace(/\B(?=(\d{3})+(?!\d))/g, "\u202f")}${fraction ? `.${fraction}` : ""}`;
}
