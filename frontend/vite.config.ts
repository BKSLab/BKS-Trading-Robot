import path from "node:path";
import { defineConfig, loadEnv } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";

// https://vite.dev/config/
export default defineConfig(({ mode }) => {
  const configured = loadEnv(mode, process.cwd(), "VITE_").VITE_API_BASE_URL?.trim();
  const api = configured ? new URL(configured) : null;
  if (
    api && (
      !["http:", "https:"].includes(api.protocol) ||
      api.username ||
      api.password
    )
  )
    throw new Error(
      "VITE_API_BASE_URL must be an HTTP(S) URL without credentials",
    );
  const extraConnections = api
    ? ` ${api.origin} ${api.protocol === "https:" ? "wss:" : "ws:"}//${api.host}`
    : "";
  const csp = `default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'${extraConnections}; object-src 'none'; base-uri 'self'; form-action 'self'`;
  return {
    plugins: [
      react(),
      tailwindcss(),
      {
        name: "standalone-login-page",
        configureServer(server) {
          server.middlewares.use((request, _response, next) => {
            if (request.url?.split("?")[0] === "/login") request.url = "/login.html";
            next();
          });
        },
      },
      {
        name: "production-content-security-policy",
        apply: "build",
        transformIndexHtml: () => [
          {
            tag: "meta",
            attrs: { "http-equiv": "Content-Security-Policy", content: csp },
            injectTo: "head-prepend",
          },
        ],
      },
    ],
    resolve: {
      alias: {
        "@": path.resolve(import.meta.dirname, "./src"),
      },
    },
    server: {
      proxy: {
        "/api": { target: api?.origin ?? "http://localhost:8000", ws: true },
        "^/ws/strategies(?:\\?|$)": { target: api?.origin ?? "http://localhost:8000", ws: true },
        "/health": { target: api?.origin ?? "http://localhost:8000" },
      },
    },
  };
});
