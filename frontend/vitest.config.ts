import { defineConfig, mergeConfig } from "vitest/config";
import viteConfig from "./vite.config.ts";

export default defineConfig((environment) =>
  mergeConfig(
    viteConfig(environment),
    defineConfig({
      test: {
        // Keep jsdom/axe workers bounded on the development laptop and CI.
        maxWorkers: 2,
        environment: "jsdom",
        setupFiles: ["./src/test/setup.ts"],
        exclude: ["**/node_modules/**", "**/dist/**", "e2e/**"],
        css: false,
      },
    }),
  ),
);
