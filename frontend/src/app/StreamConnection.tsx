import { useEffect } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { StreamClient } from "@/shared/api/ws";
import { notifyUnauthorized } from "@/shared/api/client";
import { projectMarketBatch } from "@/shared/api/market-stream";
import { useUiStore } from "@/shared/config/ui-store";

/** One transport per provider; StrictMode/HMR cleanup owns sockets and timers. */
export function StreamConnection() {
  const queryClient = useQueryClient();
  useEffect(() => {
    const stream = new StreamClient({
      queryClient,
      onStatus: (status) => useUiStore.getState().setStreamStatus(status),
      onBatch: (events) => projectMarketBatch(queryClient, events),
      onUnauthorized: notifyUnauthorized,
    });
    stream.start();
    return () => stream.stop();
  }, [queryClient]);
  return null;
}
