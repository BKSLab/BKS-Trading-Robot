import { render, screen } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AppShell } from "@/app/layout/AppShell";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";

afterEach(() => vi.unstubAllEnvs());

function renderShell(initialPath = "/") {
  return render(
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter initialEntries={[initialPath]}>
        <AppShell />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe("AppShell", () => {
  it("labels preview data while preserving unknown backend and trading state", () => {
    vi.stubEnv("VITE_PREVIEW_MODE", "true");
    renderShell();

    expect(
      screen.getByRole("note", { name: "Локальный предпросмотр" }),
    ).toHaveTextContent("Локальный предпросмотр · синтетический рынок · PAPER");
    expect(
      screen.getByText("режим неизвестен", { exact: false }),
    ).toBeInTheDocument();
    expect(screen.queryByText("PAPER")).not.toBeInTheDocument();
    expect(screen.getByText("REST:", { exact: false })).toHaveTextContent(
      "Не подключено",
    );
  });

  it("рендерит верхнюю панель с названием, бейджем режима и статусом соединения", () => {
    renderShell();

    expect(screen.getByText("BKS Trading Robot")).toBeInTheDocument();
    expect(
      screen.getByText("режим неизвестен", { exact: false }),
    ).toBeInTheDocument();
    expect(screen.queryByText("PAPER")).not.toBeInTheDocument();
    expect(screen.getByText("REST:", { exact: false })).toHaveTextContent(
      "Не подключено",
    );
  });

  it("рендерит боковую навигацию со всеми разделами и skip-link", () => {
    renderShell();

    const nav = screen.getByRole("navigation", { name: "Основная навигация" });
    for (const label of [
      "Обзор",
      "Рынок",
      "Решения",
      "Ордера",
      "Портфель",
      "Новости",
      "Система",
      "Настройки",
    ]) {
      expect(nav).toHaveTextContent(label);
    }
    expect(
      screen.getByRole("link", { name: "Перейти к содержимому" }),
    ).toHaveAttribute("href", "#main-content");
  });

  it("отмечает текущий раздел через aria-current", () => {
    renderShell("/market");

    expect(screen.getByRole("link", { name: "Рынок" })).toHaveAttribute(
      "aria-current",
      "page",
    );
    expect(screen.getByRole("link", { name: "Обзор" })).not.toHaveAttribute(
      "aria-current",
    );
  });
});
