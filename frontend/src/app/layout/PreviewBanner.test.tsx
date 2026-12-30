import { render, screen } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { PreviewBanner } from "@/app/layout/PreviewBanner";

afterEach(() => vi.unstubAllEnvs());

it.each([undefined, "false", "1"])(
  "does not label an ordinary build as a preview when the flag is %s",
  (value) => {
    vi.stubEnv("VITE_PREVIEW_MODE", value);
    render(<PreviewBanner />);
    expect(screen.queryByRole("note")).not.toBeInTheDocument();
  },
);

it("labels the synthetic market without classifying real news as test data", () => {
  vi.stubEnv("VITE_PREVIEW_MODE", "true");
  render(<PreviewBanner />);
  expect(
    screen.getByRole("note", { name: "Локальный предпросмотр" }),
  ).toHaveTextContent("Локальный предпросмотр · синтетический рынок · PAPER");
});
