import backendFixture from "@/test/fixtures/operations-context.json" with { type: "json" };
import { mockResponse } from "@/test/market";
export function operationsFixture() {
  const offset = Date.now() - Date.parse("2026-10-15T10:00:00Z");
  return JSON.parse(
    JSON.stringify(backendFixture).replace(
      /2026-10-15T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|\+00:00)/g,
      (time) => new Date(Date.parse(time) + offset).toISOString(),
    ),
  ) as typeof backendFixture;
}
export function routeOperations(input: string | URL | Request): Response {
  const url = new URL(
    typeof input === "string"
      ? input
      : input instanceof URL
        ? input.href
        : input.url,
    location.href,
  );
  const paths: Record<string, keyof typeof backendFixture> = {
    "/api/v1/system/status": "system",
    "/api/v1/events": "audit",
    "/api/v1/context/sources": "sources",
    "/api/v1/context/events": "events",
    "/api/v1/context/snapshot": "snapshot",
    "/api/v1/context/snapshots": "snapshots",
    "/api/v1/context/trends": "trends",
    "/api/v1/context/health": "health",
  };
  if (url.pathname === "/api/v1/system/metrics")
    return mockResponse(operationsFixture().metrics);
  return paths[url.pathname]
    ? mockResponse(operationsFixture()[paths[url.pathname]])
    : mockResponse({}, 404);
}
