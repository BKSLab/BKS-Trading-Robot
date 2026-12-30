import { useEffect, useState } from "react";
import { useQuery, type QueryKey } from "@tanstack/react-query";
import { ApiError } from "@/shared/api/client";
import { useAuthStore } from "@/shared/config/auth-store";
import { useUiStore } from "@/shared/config/ui-store";

export function usePrivateResource<
  T extends {
    received_at: string;
    is_stale: boolean;
    source_time?: string | null;
    environment?: string;
  },
>(
  key: QueryKey,
  load: (signal: AbortSignal) => Promise<T>,
  options?: { refetchInterval?: (data: T | undefined) => number | false },
) {
  const status = useAuthStore((state) => state.status);
  const environment = useUiStore((state) => state.tradingMode);
  const [clock, setClock] = useState(() => Date.now());
  const query = useQuery({
    queryKey: [...key, environment],
    queryFn: ({ signal }) => load(signal),
    enabled: status === "authorized",
    staleTime: 10_000,
    refetchOnWindowFocus: true,
    refetchIntervalInBackground: false,
    refetchInterval: (current) =>
      status === "authorized" &&
      !(
        current.state.error instanceof ApiError &&
        [401, 403].includes(current.state.error.status)
      )
        ? (options?.refetchInterval?.(current.state.data) ?? 15_000)
        : false,
    retry: (count, error) =>
      !(
        error instanceof ApiError &&
        error.status >= 400 &&
        error.status < 500
      ) && count < 1,
  });
  useEffect(() => {
    const timer = setInterval(() => {
      if (document.visibilityState !== "hidden") setClock(Date.now());
    }, 5_000);
    return () => clearInterval(timer);
  }, []);
  const notAuthorized =
    status !== "authorized" ||
    (query.error instanceof ApiError &&
      [401, 403].includes(query.error.status));
  const mismatch =
    query.data?.environment !== undefined &&
    environment !== null &&
    query.data.environment !== environment;
  const data = notAuthorized || mismatch ? undefined : query.data;
  const error = mismatch
    ? new Error("Режим ответа отличается от активного режима backend")
    : query.error;
  const stale =
    data !== undefined &&
    (data.is_stale ||
      error !== null ||
      Math.max(clock, query.dataUpdatedAt) -
        Date.parse(data.source_time ?? data.received_at) >=
        30_000);
  return {
    data,
    error,
    stale,
    referenceTime: Math.max(clock, query.dataUpdatedAt),
    loading:
      status === "checking" || (status === "authorized" && query.isPending),
    notAuthorized,
    authChecking: status === "checking",
    refreshing: query.isFetching,
    refresh: query.refetch,
  };
}
