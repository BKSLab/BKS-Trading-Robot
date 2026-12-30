import type { QueryClient, QueryKey } from "@tanstack/react-query";

const PRIVATE_FAMILIES = new Set([
  "orders",
  "executions",
  "trades",
  "account",
  "portfolio",
  "context",
  "news",
  "decisions",
  "analysis",
  "llm",
  "system-private",
]);
export function isPrivateQuery(query: { queryKey: QueryKey }): boolean {
  return PRIVATE_FAMILIES.has(String(query.queryKey[0]));
}
export function purgePrivateQueries(client: QueryClient): void {
  // Cancellation aborts outstanding GETs before they can repopulate a revoked session.
  void client.cancelQueries({ predicate: isPrivateQuery });
  client.removeQueries({ predicate: isPrivateQuery });
  client.getMutationCache().clear();
}

/** The whole application, including market and stream data, belongs to a session. */
export function purgeSessionQueries(client: QueryClient): void {
  void client.cancelQueries();
  client.removeQueries();
  client.getMutationCache().clear();
}
