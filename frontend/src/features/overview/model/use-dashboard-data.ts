import {
  useCallback,
  useEffect,
  useMemo,
  useState,
  useSyncExternalStore,
} from "react";
import { useQuery } from "@tanstack/react-query";
import { ApiError } from "@/shared/api/client";
import {
  tradingApi,
  tradingQueryKeys,
  type BalancesResponse,
  type ExecutionsResponse,
  type OrdersResponse,
  type TradeCyclesResponse,
  type TradingMetadata,
} from "@/shared/api/trading";
import { useUiStore } from "@/shared/config/ui-store";
import { useAuthStore } from "@/shared/config/auth-store";

const PRIVATE_STALE_MS = 30_000;
export type DashboardPanelState =
  | "loading"
  | "ready"
  | "empty"
  | "stale"
  | "disconnected"
  | "error"
  | "not_authorized";
export interface DashboardResource<T> {
  data: T | undefined;
  state: DashboardPanelState;
  metadata: TradingMetadata | null;
  error: Error | null;
}
function unauthorized(error: Error | null) {
  return (
    error instanceof ApiError && (error.status === 401 || error.status === 403)
  );
}
function subscribeVisibility(callback: () => void) {
  document.addEventListener("visibilitychange", callback);
  return () => document.removeEventListener("visibilitychange", callback);
}
function visible() {
  return document.visibilityState !== "hidden";
}

function useResource<T extends TradingMetadata & { items: unknown[] }>(
  data: T | undefined,
  fetching: boolean,
  error: Error | null,
  now: number,
): DashboardResource<T> {
  const stale =
    data !== undefined &&
    (data.is_stale ||
      now - Date.parse(data.source_time ?? data.received_at) >=
        PRIVATE_STALE_MS ||
      error !== null);
  return useMemo(() => {
    if (unauthorized(error))
      return {
        data: undefined,
        state: "not_authorized",
        metadata: null,
        error,
      };
    if (!data)
      return {
        data: undefined,
        state: fetching ? "loading" : error ? "error" : "disconnected",
        metadata: null,
        error,
      };
    return {
      data,
      state: stale ? "stale" : data.items.length === 0 ? "empty" : "ready",
      metadata: data,
      error,
    };
  }, [data, fetching, error, stale]);
}

export function useDashboardData() {
  const authStatus = useAuthStore((state) => state.status);
  const authorized = authStatus === "authorized";
  const environment = useUiStore((state) => state.tradingMode);
  const pageVisible = useSyncExternalStore(
    subscribeVisibility,
    visible,
    () => true,
  );
  const [clock, setClock] = useState(() => Date.now());
  const options = {
    enabled: authorized,
    staleTime: 10_000,
    refetchOnWindowFocus: true,
    refetchIntervalInBackground: false,
    refetchInterval: (query: { state: { error: Error | null } }) =>
      pageVisible && !unauthorized(query.state.error)
        ? 15_000
        : (false as const),
    retry: (failureCount: number, error: Error) =>
      !(
        error instanceof ApiError &&
        error.status >= 400 &&
        error.status < 500
      ) && failureCount < 1,
  };
  const ordersQuery = useQuery({
    ...options,
    queryKey: tradingQueryKeys.orders(environment),
    queryFn: ({ signal }) => tradingApi.orders(signal),
  });
  const executionsQuery = useQuery({
    ...options,
    queryKey: tradingQueryKeys.executions(environment),
    queryFn: ({ signal }) => tradingApi.executions(signal),
  });
  const tradesQuery = useQuery({
    ...options,
    queryKey: tradingQueryKeys.trades(environment),
    queryFn: ({ signal }) => tradingApi.trades(signal),
  });
  const balancesQuery = useQuery({
    ...options,
    queryKey: tradingQueryKeys.balances(environment),
    queryFn: ({ signal }) => tradingApi.balances(signal),
  });
  const matches = useCallback(
    (value: TradingMetadata | undefined) =>
      authorized &&
      value !== undefined &&
      (environment === null || value.environment === environment),
    [environment, authorized],
  );
  const ordersData = matches(ordersQuery.data) ? ordersQuery.data : undefined;
  const executionsData = matches(executionsQuery.data)
    ? executionsQuery.data
    : undefined;
  const tradesData = matches(tradesQuery.data) ? tradesQuery.data : undefined;
  const balancesData = matches(balancesQuery.data)
    ? balancesQuery.data
    : undefined;
  const deadlineKey = [ordersData, executionsData, tradesData, balancesData]
    .map((data) =>
      data
        ? Date.parse(data.source_time ?? data.received_at) + PRIVATE_STALE_MS
        : 0,
    )
    .join(",");
  useEffect(() => {
    const upcoming = deadlineKey
      .split(",")
      .map(Number)
      .filter((deadline) => deadline > Date.now());
    if (upcoming.length === 0) return;
    const timer = setTimeout(
      () => setClock(Date.now()),
      Math.min(...upcoming) - Date.now() + 1,
    );
    return () => clearTimeout(timer);
  }, [deadlineKey, clock]);
  const referenceTime = Math.max(
    clock,
    ordersQuery.dataUpdatedAt,
    executionsQuery.dataUpdatedAt,
    tradesQuery.dataUpdatedAt,
    balancesQuery.dataUpdatedAt,
  );
  const authError =
    authStatus === "anonymous" || authStatus === "error"
      ? new ApiError(401, null)
      : null;
  const orders = useResource(
    ordersData,
    ordersQuery.isFetching || authStatus === "checking",
    authError ?? ordersQuery.error,
    referenceTime,
  );
  const executions = useResource(
    executionsData,
    executionsQuery.isFetching || authStatus === "checking",
    authError ?? executionsQuery.error,
    referenceTime,
  );
  const trades = useResource(
    tradesData,
    tradesQuery.isFetching || authStatus === "checking",
    authError ?? tradesQuery.error,
    referenceTime,
  );
  const balances = useResource(
    balancesData,
    balancesQuery.isFetching || authStatus === "checking",
    authError ?? balancesQuery.error,
    referenceTime,
  );
  const { refetch: refreshOrders } = ordersQuery;
  const { refetch: refreshExecutions } = executionsQuery;
  const { refetch: refreshTrades } = tradesQuery;
  const { refetch: refreshBalances } = balancesQuery;
  const refresh = useCallback(() => {
    if (authorized)
      void Promise.allSettled([
        refreshOrders(),
        refreshExecutions(),
        refreshTrades(),
        refreshBalances(),
      ]);
  }, [
    authorized,
    refreshOrders,
    refreshExecutions,
    refreshTrades,
    refreshBalances,
  ]);
  // Stable response data drives overlays/event projections, independently of quote ticks.
  const data = useMemo(
    () => ({
      orders: orders.data,
      executions: executions.data,
      trades: trades.data,
    }),
    [orders.data, executions.data, trades.data],
  );
  return {
    orders,
    executions,
    trades,
    balances,
    data,
    refresh,
    refreshing:
      ordersQuery.isFetching ||
      executionsQuery.isFetching ||
      tradesQuery.isFetching ||
      balancesQuery.isFetching,
  };
}

export type DashboardOrders = DashboardResource<OrdersResponse>;
export type DashboardExecutions = DashboardResource<ExecutionsResponse>;
export type DashboardTrades = DashboardResource<TradeCyclesResponse>;
export type DashboardBalances = DashboardResource<BalancesResponse>;
