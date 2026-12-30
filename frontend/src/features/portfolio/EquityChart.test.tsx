import { act, fireEvent, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { axe } from "jest-axe";
import { EquityChart } from "./EquityChart";
import {
  axisAmount,
  equityChange,
  equityScale,
  type EquityPoint,
} from "./equity-model";

let resize: (width: number) => void;
const disconnect = vi.fn();
const point = (
  time: string,
  equity_usdt: string,
  drawdown_pct = "0",
): EquityPoint => ({ time, equity_usdt, drawdown_pct });
const points = [
  point("2026-10-13T10:00:00Z", "1000.000000000001"),
  point("2026-10-13T11:00:00Z", "1100.000000000002"),
  point("2026-10-15T10:00:00Z", "1050.000000000003", "4.545454545454545455"),
];

beforeEach(() => {
  disconnect.mockClear();
  vi.stubGlobal("PointerEvent", MouseEvent);
  vi.stubGlobal(
    "ResizeObserver",
    class {
      constructor(callback: ResizeObserverCallback) {
        resize = (width: number) =>
          callback(
            [{ contentRect: { width } } as ResizeObserverEntry],
            this as unknown as ResizeObserver,
          );
      }
      observe = vi.fn();
      disconnect = disconnect;
    },
  );
});
afterEach(() => vi.unstubAllGlobals());

it("keeps missing history and a single recorded valuation explicit", () => {
  const view = render(<EquityChart points={[]} />);
  expect(
    screen.getByText(/История equity ещё не записана/),
  ).toBeInTheDocument();
  expect(screen.queryByRole("figure")).not.toBeInTheDocument();
  view.rerender(<EquityChart points={[points[0]]} />);
  expect(
    screen.getByText("Нужна ещё одна записанная точка"),
  ).toBeInTheDocument();
  expect(
    screen.getByRole("slider", { name: "Выбрать наблюдение" }),
  ).toBeDisabled();
  expect(view.container.querySelectorAll("circle")).toHaveLength(1);
  expect(
    view.container.querySelector("polyline")?.getAttribute("points"),
  ).not.toMatch(/NaN|Infinity/);
});

it.each([
  [
    "100000000000000000000.000000000001",
    "100000000000000000000.000000000003",
    "0.000000000002",
    "0.00",
  ],
  ["100", "90", "-10", "-10.00"],
  ["3", "4", "1", "33.33"],
  ["200", "200.01", "0.01", "0.01"],
  ["0", "5", "5", null],
] as const)(
  "calculates an exact account change from %s to %s",
  (first, last, amount, percent) => {
    expect(
      equityChange(point(points[0].time, first), point(points[2].time, last)),
    ).toEqual({ amount, percent });
  },
);

it("uses distinct offset ticks for sub-cent changes instead of identical rounded scientific labels", () => {
  const closePoints = [
    point(points[0].time, "10000.000000000001"),
    point(points[2].time, "10000.000000000002"),
  ];
  const scale = equityScale(closePoints);
  expect(scale.base).toBe("10000.000000000001");
  expect(new Set(scale.labels).size).toBe(5);
  const view = render(<EquityChart points={closePoints} />);
  expect(screen.getByText(/База шкалы:/).textContent).toContain(
    "10\u202f000.000000000001 USDT",
  );
  expect(
    view.container.querySelector("polyline")?.getAttribute("points"),
  ).not.toMatch(/NaN|Infinity/);
  expect(axisAmount("10000.12345678")).toBe("10\u202f000.1235");
});

it("explains the observed account change and handles a zero base and flat series", () => {
  const view = render(
    <EquityChart
      points={[point(points[0].time, "0"), point(points[2].time, "5")]}
    />,
  );
  expect(
    screen.getByText(/процент не определён: начальная стоимость равна 0/),
  ).toBeInTheDocument();
  expect(
    screen.getByText(/между первой и последней точками графика/),
  ).toBeInTheDocument();
  view.rerender(
    <EquityChart
      points={[point(points[0].time, "7"), point(points[2].time, "7")]}
    />,
  );
  expect(screen.getByText("0 USDT", { exact: false })).toHaveTextContent(
    "0 USDT (0%)",
  );
  const coordinates = view.container
    .querySelector("polyline")!
    .getAttribute("points")!
    .split(" ")
    .map((pair) => pair.split(",").map(Number));
  expect(coordinates[0][1]).toBe(coordinates[1][1]);
  expect(coordinates.flat().every(Number.isFinite)).toBe(true);
});

it("uses the full measured width at 320px and 1800px with real irregular UTC spacing and one marker", () => {
  const view = render(<EquityChart points={points} />);
  const svg = screen.getByRole("img", {
    name: "Стоимость счёта, USDT; время UTC",
  });
  act(() => resize(320));
  expect(svg).toHaveAttribute("viewBox", "0 0 320 288");
  expect(svg).toHaveAttribute("preserveAspectRatio", "none");
  const coords = () =>
    view.container
      .querySelector("polyline")!
      .getAttribute("points")!
      .split(" ")
      .map((pair) => pair.split(",").map(Number));
  const narrow = coords();
  expect(narrow[2][0]).toBe(304);
  expect(
    (narrow[1][0] - narrow[0][0]) / (narrow[2][0] - narrow[0][0]),
  ).toBeCloseTo(1 / 48);
  expect(svg).toHaveTextContent("Стоимость, USDT");
  expect(svg).toHaveTextContent("Время, UTC");
  act(() => resize(1800));
  expect(svg).toHaveAttribute("viewBox", "0 0 1800 288");
  expect(coords()[2][0]).toBe(1784);
  expect(coords().flat().every(Number.isFinite)).toBe(true);
  expect(view.container.querySelectorAll("circle")).toHaveLength(1);
  view.unmount();
  expect(disconnect).toHaveBeenCalledOnce();
});

it("selects exact amounts and UTC timestamps by keyboard and hover, retaining selection through a new observation", async () => {
  const view = render(<EquityChart points={points} />);
  const user = userEvent.setup();
  const slider = screen.getByRole("slider", { name: "Выбрать наблюдение" });
  const selection = () =>
    screen.getByRole("group", { name: "Выбранное наблюдение" });
  await user.tab();
  expect(slider).toHaveFocus();
  await user.keyboard("{Home}{ArrowRight}");
  expect(selection()).toHaveTextContent("2026-10-13 11:00:00 UTC");
  expect(selection().textContent).toContain("1\u202f100.000000000002 USDT");
  expect(slider).toHaveAttribute(
    "aria-valuetext",
    "2026-10-13 11:00:00 UTC · 1\u202f100.000000000002 USDT",
  );
  const svg = screen.getByRole("img");
  act(() => resize(320));
  vi.spyOn(svg, "getBoundingClientRect").mockReturnValue({
    left: 20,
    width: 320,
  } as DOMRect);
  fireEvent.pointerMove(svg, { clientX: 324 });
  expect(selection().textContent).toContain("1\u202f050.000000000003 USDT");
  await user.keyboard("{Home}{ArrowRight}");
  view.rerender(
    <EquityChart points={[...points, point("2026-10-15T10:01:00Z", "1200")]} />,
  );
  expect(selection()).toHaveTextContent("2026-10-13 11:00:00 UTC");
  await user.keyboard("{End}");
  expect(selection().textContent).toContain("1\u202f200 USDT");
});

it("deduplicates UTC instants, sorts and limits the displayed interval to 1000 while keeping exact paginated details", async () => {
  const generated = Array.from({ length: 1005 }, (_, index) =>
    point(
      new Date(Date.UTC(2026, 9, 10, 0, index)).toISOString(),
      String(1000 + index),
      "0.123456789012345678",
    ),
  );
  const input = [...generated].reverse();
  input.push({ ...generated[1004], equity_usdt: "2004.000000000001" });
  const view = render(<EquityChart points={input} />);
  expect(
    screen.getByText(/Показаны последние 1000 из 1005/),
  ).toBeInTheDocument();
  expect(screen.getByText(/\+999.000000000001 USDT/)).toBeInTheDocument();
  expect(
    view.container
      .querySelector("polyline")!
      .getAttribute("points")!
      .split(" "),
  ).toHaveLength(1000);
  expect(view.container.querySelectorAll("circle")).toHaveLength(1);
  const details = screen.getByText("Подробности").closest("details")!;
  expect(details).not.toHaveAttribute("open");
  const user = userEvent.setup();
  await user.click(screen.getByText("Подробности"));
  const table = screen.getByRole("table");
  expect(within(table).getAllByRole("row")).toHaveLength(26);
  expect(within(table).getAllByRole("cell")[0].textContent).toBe("1\u202f005");
  expect(table).toHaveTextContent("0.123456789012345678");
  await user.click(screen.getByRole("button", { name: "Следующие точки" }));
  expect(within(table).getAllByRole("cell")[0].textContent).toBe("1\u202f030");
  view.rerender(<EquityChart points={[...input]} />);
  expect(details).toHaveAttribute("open");
  expect(within(table).getAllByRole("cell")[0].textContent).toBe("1\u202f030");
});

it("has accessible axes, selection and complete details without chart interaction", async () => {
  const view = render(
    <main>
      <EquityChart points={points} />
    </main>,
  );
  await userEvent.click(screen.getByText("Подробности"));
  expect(
    screen.getByRole("region", { name: "Таблица equity и просадки" }),
  ).toBeInTheDocument();
  expect(await axe(view.container)).toHaveNoViolations();
});
