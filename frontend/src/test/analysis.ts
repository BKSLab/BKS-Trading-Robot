import backendFixture from "@/test/fixtures/analysis-decisions.json";
import { mockResponse } from "@/test/market";
import { routeOperations } from "@/test/operations";
export function analysisFixture() {
  const offset = Date.now() - Date.parse("2026-10-15T10:00:00Z");
  return JSON.parse(
    JSON.stringify(backendFixture).replace(
      /2026-10-15T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|\+00:00)/g,
      (time) => new Date(Date.parse(time) + offset).toISOString(),
    ),
  ) as typeof backendFixture;
}
export function routeAnalysis(input: string | URL | Request): Response {
  const url = new URL(
    typeof input === "string"
      ? input
      : input instanceof URL
        ? input.href
        : input.url,
    location.href,
  );
  const fixture = analysisFixture();
  if (url.pathname === "/api/v1/decisions")
    return mockResponse(fixture.decisions);
  if (
    url.pathname ===
    `/api/v1/decisions/${fixture.decision.decision.decision_id}`
  )
    return mockResponse(fixture.decision);
  if (url.pathname === "/api/v1/analysis/runs")
    return mockResponse(fixture.runs);
  if (
    url.pathname ===
    `/api/v1/analysis/runs/${fixture.run.analysis.analysis_run_id}`
  )
    return mockResponse(fixture.run);
  if (url.pathname === "/api/v1/analysis/mock")
    return mockResponse(fixture.mock);
  if (url.pathname === "/api/v1/context/snapshots/5")
    return routeOperations("/api/v1/context/snapshot");
  return routeOperations(input);
}
