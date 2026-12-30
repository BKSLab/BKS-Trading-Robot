import { render } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { describe, expect, it } from "vitest";
import { axe, toHaveNoViolations } from "jest-axe";
import { AppShell } from "@/app/layout/AppShell";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";

expect.extend(toHaveNoViolations);

/**
 * Спецификация §8: axe-проверка оболочки без критических нарушений
 * WCAG 2.2 AA. Ручная проверка NVDA/VoiceOver — на этапе T3.1.
 */
describe("доступность оболочки (axe)", () => {
  it("нет нарушений на каркасе", async () => {
    const { container } = render(
      <QueryClientProvider client={new QueryClient()}>
        <MemoryRouter initialEntries={["/"]}>
          <AppShell />
        </MemoryRouter>
      </QueryClientProvider>,
    );

    const results = await axe(container);
    expect(results.violations).toEqual([]);
  });
});
