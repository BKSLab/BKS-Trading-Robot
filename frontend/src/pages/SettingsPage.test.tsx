import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it } from "vitest";
import { axe } from "jest-axe";
import SettingsPage from "@/pages/SettingsPage";
import { useUiStore } from "@/shared/config/ui-store";
import { utcDateTime } from "@/shared/lib/utc";
afterEach(() =>
  useUiStore.setState({ timeZone: "UTC", density: "comfortable" }),
);
describe("display preferences", () => {
  it("persists only view preferences and shows local time alongside the audit UTC value", async () => {
    const user = userEvent.setup();
    const view = render(
      <main>
        <SettingsPage />
      </main>,
    );
    await user.selectOptions(
      screen.getByLabelText("Плотность интерфейса"),
      "compact",
    );
    await user.click(
      screen.getByLabelText("Показывать локальное время рядом с UTC"),
    );
    expect(useUiStore.getState().density).toBe("compact");
    expect(utcDateTime("2026-10-15T10:00:00Z")).toMatch(
      /^2026-10-15 10:00:00 UTC · локально/,
    );
    const stored = JSON.parse(localStorage.getItem("bks-ui") ?? "{}");
    expect(Object.keys(stored.state).sort()).toEqual(["density", "timeZone"]);
    expect(stored.state.timeZone).toBe("local");
    expect(await axe(view.container)).toHaveNoViolations();
  });
});
