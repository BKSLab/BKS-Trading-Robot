import { z } from "zod";
import { api } from "@/shared/api/client";
import { tradingMetadataSchema } from "@/shared/api/trading";
const decimal = z
  .string()
  .max(128)
  .regex(/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/);
const time = z.string().datetime({ offset: true });
export const portfolioSchema = tradingMetadataSchema.extend({
  start: time,
  end: time,
  method: z.literal("closed_cycles_v1"),
  balances: z
    .array(
      z.object({
        asset: z.string().min(1).max(100),
        free: decimal,
        locked: decimal,
        value_usdt: decimal.nullable(),
        price_time: time.nullable(),
        is_stale: z.boolean(),
      }),
    )
    .max(1000),
  equity_usdt: decimal.nullable(),
  realized_pnl: decimal,
  fees_paid_usdt: decimal.nullable(),
  fees_complete: z.boolean(),
  closed_trades: z.number().int().nonnegative(),
  win_rate: decimal.nullable(),
  average_win: decimal.nullable(),
  average_loss: decimal.nullable(),
  profit_factor: decimal.nullable(),
  equity_curve: z
    .array(z.object({ time, equity_usdt: decimal, drawdown_pct: decimal }))
    .max(10000),
  max_drawdown_pct: decimal.nullable(),
  history_complete: z.boolean(),
});
export type PortfolioSummary = z.infer<typeof portfolioSchema>;
export type PortfolioPeriod =
  | { period: "day" | "7d" | "30d" }
  | { period: "custom"; start: string; end: string };
export const portfolioApi = {
  summary: async (period: PortfolioPeriod, signal?: AbortSignal) => {
    const params = new URLSearchParams(period);
    return portfolioSchema.parse(
      await api.get<unknown>(`/api/v1/account/summary?${params}`, { signal }),
    );
  },
};
