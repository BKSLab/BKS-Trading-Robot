import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "jest-axe";
import { TradeDetail } from "@/features/orders/TradeDetail";
import { ExecutionTable } from "@/features/orders/ExecutionTable";
import { tradeDetailsSchema } from "@/shared/api/trading";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";
import { mockResponse } from "@/test/market";
import backendFixture from "@/test/fixtures/trade-detail.json";
const clients: QueryClient[] = [];
beforeEach(() => {
  useAuthStore
    .getState()
    .authorize({
      username: "test",
      csrf_token: "csrf",
      expires_at: new Date(Date.now() + 60_000).toISOString(),
    });
  useUiStore.setState({ tradingMode: "paper" });
});
afterEach(() => {
  clients.splice(0).forEach((client) => client.clear());
  vi.unstubAllGlobals();
  useAuthStore.getState().clear();
});
function mount() {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  clients.push(client);
  return render(
    <QueryClientProvider client={client}>
      <main>
        <h1>Журнал</h1>
        <TradeDetail id="cycle-closed" onClose={() => undefined} />
      </main>
    </QueryClientProvider>,
  );
}
describe("complete trade cycle", () => {
  it("renders exact backend averages/fees and actual unprotected state independently of a paginated fill list", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        mockResponse({
          ...backendFixture,
          received_at: new Date().toISOString(),
        }),
      ),
    );
    const view = mount();
    await screen.findByText(/Все ссылки на исполнения подтверждены/);
    const region = screen.getByRole("region", { name: "Полные данные сделки" });
    expect(region).toHaveTextContent(/65\s000\.12/);
    expect(region).toHaveTextContent(/65\s300\.12/);
    expect(region).toHaveTextContent("0.02 USDT");
    expect(region).toHaveTextContent("Не защищено");
    expect(region).toHaveTextContent("Связь с решением не записана");
    expect(await axe(view.container)).toHaveNoViolations();
  });
  it("does not present incomplete journal PnL or unverified association as confirmed protection", async () => {
    const data = structuredClone(backendFixture);
    data.fills_complete = false;
    Object.assign(data, { entry_avg_price: null, exit_avg_price: null });
    data.protection[0].state = "PROTECTED";
    data.protection[0].association_verified = false;
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => mockResponse(data)),
    );
    mount();
    await screen.findByText(/Журнал неполон/);
    const region = screen.getByRole("region", { name: "Полные данные сделки" });
    expect(region).toHaveTextContent("Не подтверждён");
    expect(region).not.toHaveTextContent("0.28");
    expect(region).toHaveTextContent("Требуется проверка связи защиты");
  });
  it("bounds execution rendering to 50 rows and deduplicates actual exec IDs", async () => {
    const user = userEvent.setup();
    const fill = tradeDetailsSchema.parse(backendFixture).entry_fills[0];
    const items = Array.from({ length: 120 }, (_, index) => ({
      ...fill,
      exec_id: `execution-${index}`,
    }));
    render(<ExecutionTable items={[...items, items[0]]} />);
    expect(screen.getAllByRole("row")).toHaveLength(51);
    expect(screen.getByText("execution-0")).toBeInTheDocument();
    await user.click(
      screen.getByRole("button", { name: "Следующие исполнения" }),
    );
    await user.click(
      screen.getByRole("button", { name: "Следующие исполнения" }),
    );
    await waitFor(() => expect(screen.getAllByRole("row")).toHaveLength(21));
    expect(screen.getByText("execution-119")).toBeInTheDocument();
  });
});
