import { describe, expect, it } from "vitest";
import { addDecimal, compareDecimal, formatDecimal, multiplyDecimal, subtractDecimal } from "@/shared/lib/decimal";

describe("exact market display arithmetic", () => {
  it("computes spread and cumulative depth without losing precision", () => {
    expect(subtractDecimal("65000.200000000000000002", "65000.100000000000000001")).toBe("0.100000000000000001");
    expect(addDecimal("0.100000000000000001", "0.2")).toBe("0.300000000000000001");
  });
  it("keeps notional values on the correct side of the large-print threshold", () => {
    expect(compareDecimal(multiplyDecimal("9999.999999999999999999", "1"), "10000")).toBe(-1);
    expect(compareDecimal(multiplyDecimal("10000", "1"), "10000")).toBe(0);
    expect(multiplyDecimal("0.00000001", "9007199254740993")).toBe("90071992.54740993");
  });
  it("supports exponent notation from WireDecimal and exact percentages", () => {
    expect(addDecimal("1E-8", "2e-8")).toBe("0.00000003");
    expect(multiplyDecimal("-0.01560000000000000001", "100")).toBe("-1.560000000000000001");
    expect(formatDecimal("6.500012E+4")).toBe("65\u202f000.12");
  });
  it("rejects invalid or unbounded decimal input", () => {
    for (const value of ["NaN", "Infinity", "", "1e1000000"]) expect(() => formatDecimal(value)).toThrow();
  });
});
