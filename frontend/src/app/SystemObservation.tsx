import { useEffect } from "react";
import { systemApi } from "@/shared/api/system";
import { usePrivateResource } from "@/shared/api/use-private-resource";
import { useUiStore } from "@/shared/config/ui-store";
export function SystemObservation() {
  const resource = usePrivateResource(
    ["system-private", "status"],
    systemApi.status,
  );
  const { data, stale, notAuthorized, error } = resource;
  useEffect(() => {
    if (!data || stale || notAuthorized) {
      useUiStore.setState({
        restConnection: error ? "degraded" : "disconnected",
        tradingStatus: "unknown",
      });
      return;
    }
    useUiStore.setState({
      tradingMode: data.environment,
      restConnection: "connected",
      tradingStatus: data.trading.entries_paused ? "paused" : "unknown",
    });
  }, [data, stale, notAuthorized, error]);
  return null;
}
