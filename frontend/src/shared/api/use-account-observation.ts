import { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { accountObservationApi, accountObservationKey } from "@/shared/api/account-observation";
import { ApiError } from "@/shared/api/client";
import { useAuthStore } from "@/shared/config/auth-store";

// Observation has its own live environment even while the robot runs in paper.
// The account query family is purged by AuthSession on session or mode changes.
export function useAccountObservation() {
  const status = useAuthStore((state) => state.status);
  const [clock, setClock] = useState(() => Date.now());
  const query = useQuery({
    queryKey: accountObservationKey,
    queryFn: ({ signal }) => accountObservationApi.get(signal),
    enabled: status === "authorized",
    staleTime: 10_000,
    refetchOnWindowFocus: true,
    refetchIntervalInBackground: false,
    refetchInterval: (current) =>
      status !== "authorized" ||
      current.state.data?.enabled === false ||
      (current.state.error instanceof ApiError && [401, 403].includes(current.state.error.status))
        ? false
        : 15_000,
    retry: (count, error) =>
      !(error instanceof ApiError && error.status >= 400 && error.status < 500) && count < 1,
  });
  useEffect(() => {
    const timer = setInterval(() => {
      if (document.visibilityState !== "hidden") setClock(Date.now());
    }, 5_000);
    return () => clearInterval(timer);
  }, []);
  const notAuthorized = status !== "authorized" ||
    (query.error instanceof ApiError && [401, 403].includes(query.error.status));
  const data = notAuthorized ? undefined : query.data;
  const restStale = data !== undefined && (
    query.error !== null || data.last_sync === null ||
    Math.max(clock, query.dataUpdatedAt) - Date.parse(data.last_sync) >= 90_000
  );
  const stale = restStale || data?.is_stale === true;
  return {
    data,
    error: query.error,
    stale,
    restStale,
    notAuthorized,
    loading: status === "checking" || (status === "authorized" && query.isPending),
    refreshing: query.isFetching,
    refresh: query.refetch,
  };
}
