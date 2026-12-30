import { type ReactNode, useState } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { BrowserRouter } from "react-router-dom";
import { ErrorBoundary } from "@/app/ErrorBoundary";
import { StreamConnection } from "@/app/StreamConnection";
import { AuthSession } from "@/app/AuthSession";
import { SystemObservation } from "@/app/SystemObservation";

export function AppProviders({ children }: { children: ReactNode }) {
  // Клиент на запрос провайдера: не шарится между тестами и вкладками HMR.
  const [queryClient] = useState(
    () =>
      new QueryClient({
        defaultOptions: {
          queries: {
            // Торговые команды не должны повторяться бесконечно (спецификация §6.3).
            retry: (failureCount, error) => {
              const status = (error as { status?: number }).status;
              if (
                status !== undefined &&
                status >= 400 &&
                status < 500 &&
                status !== 429
              ) {
                return false;
              }
              return failureCount < 2;
            },
            refetchOnWindowFocus: false,
          },
        },
      }),
  );

  return (
    <ErrorBoundary>
      <QueryClientProvider client={queryClient}>
        <AuthSession>
          <SystemObservation />
          <StreamConnection />
          <BrowserRouter>{children}</BrowserRouter>
        </AuthSession>
      </QueryClientProvider>
    </ErrorBoundary>
  );
}
