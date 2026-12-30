import { defineConfig, devices } from "@playwright/test";
import { tmpdir } from "node:os";
import path from "node:path";

const artifacts =
  process.env.BKS_E2E_ARTIFACTS ?? path.join(tmpdir(), "bks-trading-robot-e2e");
export default defineConfig({
  testDir: "./e2e",
  tsconfig: "./tsconfig.e2e.json",
  timeout: 30_000,
  expect: { timeout: 7_000 },
  fullyParallel: true,
  forbidOnly: !!process.env.CI,
  retries: 0,
  workers: process.env.CI ? 2 : undefined,
  outputDir: path.join(artifacts, "results"),
  reporter: [
    ["list"],
    ["json", { outputFile: path.join(artifacts, "report.json") }],
  ],
  use: {
    baseURL: "http://127.0.0.1:4173",
    colorScheme: "dark",
    reducedMotion: "reduce",
    serviceWorkers: "block",
    trace: "retain-on-failure",
    screenshot: "only-on-failure",
  },
  projects: [{ name: "chromium", use: { ...devices["Desktop Chrome"] } }],
  webServer: {
    command: "npm run dev -- --host 127.0.0.1 --port 4173 --strictPort",
    url: "http://127.0.0.1:4173",
    reuseExistingServer: false,
    timeout: 30_000,
    env: { VITE_API_BASE_URL: "" },
  },
});
