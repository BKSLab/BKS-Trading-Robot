# Frontend acceptance

Use `dev-pipeline` and `frontend-design`. Test fixtures are isolated from product code. The application reads actual backend REST/WS contracts; all browser tests intercept API traffic and never send exchange commands.

```powershell
cd frontend
npm ci
npm run lint
npm test
npm run build
npm run test:e2e:check
```

`test:e2e:check` compiles and lists scenarios; it does **not** execute a browser. Playwright is pinned to `1.64.1`, axe to `4.13.0`. JSON/trace/screenshot artifacts use `BKS_E2E_ARTIFACTS` or the operating-system temporary directory.

## Authentication browser checks

Run `npm run test:e2e -- e2e/auth.spec.ts --workers=1` for the six standalone login scenarios. They check that `/login` loads no app assets, clears the password before the response, handles 401/429/503 safely, posts to the same origin, redirects only to `/`, and supports keyboard use, 320 CSS px, and 200% text. The terminal scenario additionally covers login, logout, browser Back, and reload; component tests exercise session expiry, cache/transport cleanup, and BFCache restoration.

All browser specs use installed Google Chrome via `channel: "chrome"` and fake credentials. The Vite fixture server does not replace the production Nginx access gate: verify anonymous HTML, assets, API, and WebSocket access separately against the deployed proxy.

## LLM analysis browser checks

`/llm` provides snapshot selection, six recorded model responses, run history, and a separate mandatory risk result. `/decisions` retains the explicit MOCK workflow. Run `npm run test:e2e -- e2e/llm.spec.ts --workers=1` for the four LLM scenarios; they explicitly use installed Google Chrome via `channel: "chrome"`.

- Admin session and CSRF: start a run, observe running → completed, read structured responses, and distinguish the model proposal from the accepted action.
- Provider failure: show a safe explanation, hide the raw provider body, and revoke access on logout.
- Active run: stop polling and remove private outputs after logout.
- Accessibility: keyboard controls, axe, 320 CSS px, 200% text scaling, and desktop/mobile screenshots.

These tests intercept REST/WS with isolated fixtures. They do not verify the real backend, provider availability, paid usage, or exchange execution. A real API/LLM smoke check is separate. Reports, screenshots, and traces stay under the external artifacts directory, outside Git. On 2026-10-16 all 17 scenarios (6 login + 7 terminal + 4 LLM) passed in installed Chrome. This supersedes earlier browser-skipped entries below for automated fixture scenarios; manual screen-reader, exchange, and long-running checks remain open.

The isolated Docker route uses the [official Playwright image](https://playwright.dev/docs/docker), Linux `npm ci`, no host ports/mounts or privileges, and no runtime network:

```powershell
# From repository root, after the checks above pass.
docker build -f frontend/Dockerfile.e2e -t bks-frontend-e2e frontend
docker run --name bks-frontend-e2e-check --network none --shm-size=1g --init bks-frontend-e2e
docker cp bks-frontend-e2e-check:/tmp/bks-trading-robot-e2e "$env:TEMP/bks-trading-robot-e2e"
docker rm bks-frontend-e2e-check
```

The local Docker browser run was **not executed**: both pulls of `mcr.microsoft.com/playwright:v1.64.1-noble` failed with `failed to copy: local error: tls: bad record MAC`. Manifest lookup succeeded. TLS verification was not weakened. The earlier Windows Edge launch was rejected by automatic tool policy; that launch method was not retried. CI browser jobs are prepared, but external CI was not triggered during implementation.

## Frontend Spec §12 acceptance matrix

| #   | Criterion                                                   | Automated evidence                                                                                            | Remaining acceptance                                                                                                                                              |
| --- | ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1   | Navigation and loading/empty/error/stale/auth states        | AppShell, Market, Overview, Orders, Portfolio, News, Decisions, System component tests                        | Real browser navigation/reflow: skipped, Docker image unavailable                                                                                                 |
| 2   | BTC/ETH REST + WS freshness                                 | StreamClient/projection/Market integration tests, pair/interval races                                         | Browser delivery/render latency: skipped                                                                                                                          |
| 3   | Candles, executions, tables and UTC units agree             | CandleChart, OHLCV table, journal projection, full-cycle DTO tests                                            | Actual canvas visual review: skipped                                                                                                                              |
| 4   | FILLED requires executions; partial/reconciliation distinct | Trading schema + Orders/TradeDetail regressions                                                               | Real exchange acceptance needs its own environment/credentials                                                                                                    |
| 5   | External news cannot execute HTML/scripts                   | News XSS and safe-link tests; production CSP                                                                  | Browser CSP/contrast review: skipped                                                                                                                              |
| 6   | Reconnect does not duplicate events                         | Fake WS sequence/gap/dedup/replay/cleanup tests                                                               | UC-04 browser scenario prepared, runtime skipped                                                                                                                  |
| 7   | LIVE is explicit and cannot be selected locally             | Unknown-mode shell, WS environment purge, LIVE command-block tests                                            | Visual LIVE review: skipped                                                                                                                                       |
| 8   | Pause, cancellation and closing are independent             | Distinct confirmations; close idempotency + protection-conflict regression                                    | UC-03 browser scenario prepared, runtime skipped                                                                                                                  |
| 9   | Stale data retains source/receipt times                     | Stream/Market/private-resource stale tests                                                                    | Screen reader delivery: skipped                                                                                                                                   |
| 10  | Keyboard and screen reader use without chart                | DOM/axe tests for all substantive pages, accessible tables, native dialogs                                    | NVDA + Chrome/Firefox and VoiceOver + Safari: skipped; not available                                                                                              |
| 11  | Exact context/version behind a decision                     | MOCK/STUB/NO_TRADE contracts and exact snapshot-ID regression                                                 | UC-05 browser scenario prepared, runtime skipped. Trade→decision link is explicitly absent when backend returns `decision_id:null`; the stub never creates orders |
| 12  | Memory/render work stays bounded                            | Bounded WS buffers/tables; 2-symbol synthetic render test, foreground/background commits, no tick-driven REST | Long browser heap/FPS soak: skipped; jsdom timing is not browser FPS                                                                                              |

The matrix is partial acceptance. Component tests and compile/list results do not close the manual checks. Root documentation tracks the remaining acceptance in `docs/OPEN_QUESTIONS.md`.

## Manual checklist — all pending/skipped in this environment

- [ ] NVDA + Chrome/Firefox: skip link focuses main; headings and table headers are logical; all forms and commands work by keyboard.
- [ ] VoiceOver + Safari: repeat navigation, table reading, source links, and independent confirmation dialogs.
- [ ] Dialog: initial focus on Back, Tab remains inside, Escape cancels before submission, focus returns to trigger; rapid confirmation does not duplicate a POST.
- [ ] Stream: quotes/prints do not cause continuous announcements; reconnect/stale warning announces once and retains actual source timestamps.
- [ ] 320 CSS px and 200% browser zoom: no document horizontal scrolling; labeled tables may scroll locally.
- [ ] `prefers-reduced-motion` and forced colors: focus remains visible, price direction and critical statuses remain clear without color.
- [ ] Visual contrast and real Lightweight Charts canvas/overlays; all plotted values have an accessible table/text alternative.
- [ ] Long running two-pair stream: inspect heap/DOM count, background throttling, reconnects and render latency; save measurements outside the repository.

Portfolio method is `closed_cycles_v1`: server aggregates all durable CLOSED cycles in the requested UTC half-open period. Fees are separate server facts; unknown/unevaluated fees and undefined ratios remain unavailable. Equity/drawdown uses recorded observations only. CSV retains Decimal strings and neutralizes spreadsheet formulas. Per-cycle detail uses complete backend fills and averages, independently of journal pagination.
