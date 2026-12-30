import { describe, expect, it } from "vitest";
import { csvCell, csvDocument } from "@/shared/lib/csv";
describe("audit CSV", () => {
  it("neutralizes spreadsheet formulas including leading controls and escapes quotes/newlines", () => {
    for (const value of [
      "=HYPERLINK(x)",
      " +1",
      "-1+2",
      "@SUM(A1)",
      "\t=cmd",
      "\r42",
      "\u0000=1",
    ])
      expect(csvCell(value)).toMatch(/^"'/);
    expect(csvCell('a,"b"\nc')).toBe('"a,""b""\nc"');
    expect(
      csvDocument([
        ["PnL", "-0.000001"],
        ["source", null],
      ]),
    ).toContain('"PnL","\'-0.000001"\r\n');
  });
});
