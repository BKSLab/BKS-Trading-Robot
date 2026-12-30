# T4.4 — source access evidence

## Current working set — 2026-10-15, 17:37 UTC

The default catalog now contains **nine verified public sources**, not every
installed parser. A complete production-registry smoke after the transport and
parser fixes returned HTTP 200 and `partial=false` for all nine:

| Source | Accepted items | Notes |
| --- | ---: | --- |
| Bybit announcements | 5 | Public operational/news notices after relevance filters. |
| Federal Reserve FOMC | 57 | Official calendar structure; no invented decision times. |
| Alternative.me | 2 | Bitcoin index observations, not Ethereum sentiment. |
| Ethereum Foundation | 642 | The 1000-item profile limit admits the current complete feed. |
| CoinDesk | 20 | Five deliberately excluded sections out of 25 feed records. |
| The Block | 20 | Complete validated editorial batch. |
| Cointelegraph | 30 | Complete validated editorial batch. |
| Decrypt | 37 | Current editorial batch; videos are intentionally outside text collection. |
| ForkLog | 15 | Crypto relevance, guarded OneLiners and `/news/ai/` routes. |

**CoinDesk/ForkLog access was repaired.** DNS, TCP and TLS worked; both our
transport and stock HTTPX stalled while reading uncompressed HTTP 200 XML.
Advertising supported gzip delivered complete responses in 0.4–1.0 seconds on
Windows and Docker, with the same User-Agent, TLS and address checks. Production
now requests gzip; compressed-wire and decoded-body caps, truncated-stream
rejection, SSRF and cancellation cleanup remain enforced. CoinDesk's robots
request timed out in this last smoke; its official RSS endpoint still completed.

Five profiles are now **optional**, excluded from default seed and hidden in
the UI while disabled unless “Показать дополнительные источники” is selected:

| Profile | Confirmed limitation | Why retain an optional parser |
| --- | --- | --- |
| BLS | Calendar, documented RSS and anonymous official API returned HTTP 403 from this environment. Provider-side denial is proven; a WAF/geographic cause is not established. | Official calendar could provide release-risk windows if access becomes available. No impersonation or challenge bypass was attempted. |
| GDELT | One sequential, non-parallel production-registry request at 17:34:44 UTC still returned HTTP 429 after 13.406 s, `Retry-After` absent. DNS/TCP worked; the former 8-second smoke budget could end before the HTTP code. | Optional secondary discovery. It is not treated as permanently down or as a source of publisher dates. No more retries were made. |
| CoinGecko Demo | Keyless `/coins/markets` actually returned 200 / BTC+ETH without authentication. However the [official keyless guide](https://docs.coingecko.com/docs/keyless-public-api) calls this mode unsuitable for scheduled polling. The installed scheduled profile therefore still uses an owner-supplied Demo key. | Asset market context, not news. No key was searched for, no account was created, and no keyless scheduler was enabled. |
| FRED | Official API requires a key and a separately approved safe credential transport. The configured FEDFUNDS series is monthly macro context. | Useful optional statistics; not a prerequisite for the free editorial collector. CSV is a different, unimplemented download contract, not an authentication bypass. |
| SEC | Real client identification/contact and relevant issuer CIKs are missing. The current Apple sample is a technical example, not crypto ETF monitoring. | Optional primary filings after owner setup; no fabricated identity or irrelevant issuer feed is put in the working set. |

`source_catalog()` selects the nine defaults; `source_catalog(include_optional=True)`
returns all 14 installed profiles with explicit prerequisite tags. Existing rows,
owner settings and article history are not deleted or silently rewritten by seed.
Use `python -m scripts.seed_context_sources --include-optional` only when these
additional profiles are wanted. An enabled owner-configured source always remains
visible even if tagged optional. The ordinary smoke command now checks defaults
with a 20-second request budget; an optional selector can still be requested
explicitly with `--source`. No scheduler is started by seed or source checks.

The final backend/frontend images are deployed in the isolated Docker preview.
Authenticated API checks at **17:44:34–17:44:42 UTC** returned and persisted
`healthy` for all nine defaults, with the item counts above. Five existing rows
were explicitly tagged optional using audited repository updates; Ethereum's
existing 20-item setting was explicitly raised to 1000. URLs, credential
references, enabled flags and other owner configuration were preserved. These
operator updates are separate from the seed's insert-only behavior. Context
history remained 4 raw items / 4 events / 0 jobs. Collection is still disabled;
the checks did not ingest articles. Frontend and backend readiness returned 200.

Final validation: **567 backend tests passed**, **9 NewsPage tests passed**
(including accessibility checks), backend Ruff/mypy (201 source files), frontend
lint and TypeScript/Vite build passed. No commit or push was performed.

## Initial access snapshot — 2026-10-15, 09:40–09:52 UTC

Checked **2026-10-15 UTC** using the production `NewsFetcher` (public DNS/IP
validation, pinned TCP destination, original TLS host, redirect checks and
bounded responses). These results describe this machine's access at that time;
they do not guarantee future availability. **All nine original catalog sources remained
disabled. No source was enabled or updated in the application database.**

| Source / priority | Status / UTC check | Official endpoint | Limitations |
| --- | --- | --- | --- |
| Bybit announcements / P0 | Available: HTTP 200, 20 parsed items; 09:40 | [Announcements API](https://api.bybit.com/v5/announcements/index?locale=en-US&limit=20) | Public REST, one bounded latest page; no historical backfill. `/robots.txt` was not published (404/410). |
| Federal Reserve FOMC / P0 | Available: HTTP 200, 57 parsed meetings; 09:40 and 09:52 after the section-context fix | [Official calendar](https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm) | Only the installed Federal Reserve HTML parser/host is allowed. Year, month, day range, special-meeting labels and links remain raw; no time, timezone or decision is inferred. Robots was not published (404/410). Layout drift is an explicit parse failure; unknown section headings cannot inherit the previous year's context. |
| BLS / P0 | Unavailable: actual ICS HTTP 403; 09:44 | [Official ICS download](https://www.bls.gov/schedule/news_release/bls.ics) | Both robots and the actual ICS request returned 403 from this machine. No alternate host, user-agent impersonation or challenge bypass was attempted. Generic ICS parser is installed and fixture-tested; retain disabled until an authorized smoke succeeds. |
| Alternative.me / P1 | Available: HTTP 200, 2 parsed values; 09:40 | [F&G API](https://api.alternative.me/fng/?limit=2) | Daily published metric, not a market signal or a trade instruction. Attribution beside displayed data is required by the API rules. Original value, classification, timestamp and update interval remain raw. Robots was not published (404/410). |
| CoinGecko Demo / P1 | Not attempted: required Demo key not supplied; 09:44 | [Coin markets API](https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&ids=bitcoin%2Cethereum&per_page=2&page=1) | `credential_ref=COINGECKO_DEMO_API_KEY`; an explicitly injected provider supplies the `x-cg-demo-api-key` header only to `https://api.coingecko.com:443`. No keys were searched for or displayed. Crawler robots disallows the path; this is not treated as a revocation of the documented API contract. Authenticated availability and the owner's API plan/terms remain unverified. |
| GDELT DOC 2.0 / P1 | Unavailable: actual API deadline exceeded (8 s); 09:44 | [Bounded article-list query](https://api.gdeltproject.org/api/v2/doc/doc?query=(bitcoin%20OR%20ethereum)&mode=artlist&format=json&maxrecords=25&timespan=1h&sort=datedesc) | Initial robots request also timed out; the subsequent bounded check reported robots not published, then the API timed out. Query is capped at 25 results over one hour; full article text is not fetched. No higher-rate retries or alternate endpoint bypass. |
| FRED / P2 | Disabled scaffold; no request; 09:40 | [Series observations](https://api.stlouisfed.org/fred/series/observations?series_id=FEDFUNDS&file_type=json&sort_order=desc&limit=2) | Official v1 authentication requires `api_key` in the query. This integration forbids query credentials, so it refuses with `fred_requires_query_credential_unsupported`. A key and an explicitly approved safe transport are prerequisites; no undocumented header authentication was invented. |
| Ethereum Foundation blog / P2 | Unavailable: feed deadline exceeded (8 s); 09:40 | [Official XML feed](https://blog.ethereum.org/feed.xml) | Robots allowed the feed. RSS/Atom parser is installed, but live feed availability was not established from this machine. No HTML scraping fallback or full-article fetch. |
| SEC EDGAR / P2 | Disabled scaffold; no request; 09:40 | [Official submissions JSON example](https://data.sec.gov/submissions/CIK0000320193.json) | SEC requires an identifying User-Agent with the owner's real organization/contact. None was provided; it refuses with `sec_identified_user_agent_required`. The sample CIK is a technical API example, not a configured ETF universe. No fake identity or alternate host was used. |

Technical documentation/access rules were checked at the official pages:
[Bybit announcement schema](https://bybit-exchange.github.io/docs/v5/announcement),
[Fed calendar](https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm)
and [disclaimer](https://www.federalreserve.gov/disclaimer.htm),
[BLS reuse information](https://www.bls.gov/bls/linksite.htm),
[Alternative.me API and attribution rules](https://alternative.me/crypto/fear-and-greed-index/#api),
[CoinGecko Demo header authentication](https://docs.coingecko.com/demo/reference/authentication),
[GDELT DOC documentation](https://blog.gdeltproject.org/gdelt-doc-2-0-api-debuts/),
[FRED authentication](https://fred.stlouisfed.org/docs/api/api_key.html),
[EF official blog](https://blog.ethereum.org/), and
[SEC APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces)
and [fair access / declared User-Agent](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data).
This evidence does not automatically set `terms_checked_at` or
`robots_policy_checked_at` in the registry. The owner must assess applicable
access and redistribution terms before enabling a source.

From `backend/`, repeat a bounded, read-only check explicitly:

```powershell
.venv/Scripts/python.exe -m scripts.smoke_context_sources --allow-network
.venv/Scripts/python.exe -m scripts.smoke_context_sources --allow-network --source fomc_calendar
```

The command reads no application database or `.env` file. It performs at most
one attempt per robots/endpoint request, allows at most two redirects, caps
each response at 2 MiB and each request at twenty seconds (the original snapshot
above used eight). It prints only the
source, URL, UTC time, access result and counts. Response bodies and credential
values are never printed or stored. For an owner-supplied process environment
key, add `--with-coingecko-credential`; only the explicitly named
`COINGECKO_DEMO_API_KEY` variable can populate the known reference mapping.
Without `--allow-network`, the command exits before making any request.
The production scheduler gets the same single-reference provider from the
nullable `settings.news.coingecko_demo_api_key` secret setting. An unknown DB
`credential_ref` never triggers an environment or file lookup.

For HTML collection robots denial prevents the request. For the documented
REST, ICS and syndication endpoints robots is recorded as crawler information;
the API/download terms and the endpoint's actual HTTP response determine
access. An endpoint 403, authentication failure or timeout stays a failed
check. The command never tries to bypass it.

`source_catalog(include_optional=True)` defines 14 disabled rows and fixed installed parser
selectors in `parser_config.adapter`. `SourceAdapterRegistry.adapters_by_kind()`
fits the scheduler's existing adapter mapping. Generic JSON/RSS/ICS rows without
a selector continue using format adapters, so adding another such source
requires a registry row rather than application code. Additional HTML domains
require an explicitly reviewed parser and allowlist.

The seed command still uses `ON CONFLICT DO NOTHING` by source name. **Rerunning
it preserves existing owner changes, URLs, empty legacy `parser_config`,
credentials, enabled flags and health fields. It does not upgrade old seed rows.**
For an existing registry, an owner must deliberately copy the corresponding
catalog URL/kind/parser selector into the intended disabled row before its
smoke/enable decision. No data migration or automatic baseline rewrite is
included. The new seed configs apply only to newly inserted rows.

Fixture contracts in `backend/tests/fixtures/news/` are small synthetic payloads
matching the verified API/HTML structures. Unit and pinned-transport integration
tests cover all three confirmed sources, BLS timezone preservation, API error
envelopes, unavailable prerequisites, unknown selectors and credential isolation
across 302/303/307 redirects (including changed host, scheme and port).
Normalization and event-time interpretation are handled separately by the
context pipeline. Publisher admission does not establish independent reporting
or semantic equivalence of paraphrased stories.

## Individual parsers for all nine original sources — 2026-10-15

The original generic JSON/RSS/ICS wrappers were replaced with individual
provider parsers in `backend/src/infrastructure/news/providers/`. FOMC already
had its own `FOMCCalendarExtractor` and retains that contract. The registry now
routes every one of the 14 catalog selectors to source-specific rules. Common
code supplies bounded transport, JSON decoding, dates and canonical identities;
it does not guess a provider's payload schema. Generic owner-added rows without
a selector retain the existing format adapters.

| Original source | Parser and data-quality contract | Latest evidence / remaining limit |
| --- | --- | --- |
| Bybit | API result, announcement type, official article ID, `publishTime`, sanitized title/excerpt/tags. `dateTimestamp` is not substituted for publication. Campaigns and irrelevant product/listing notices are filtered; explicit service impact is distinguished from market news. | HTTP 200 at 16:52:45 UTC, 10,245 bytes, 20 input rows. Cached-response replay retained 5 relevant rows, `partial=false`, all ordinary market news. Relevance filtering is intentional, not a parse error. |
| FOMC | Installed official-page extractor validates section/year/meeting structure and retains raw date ranges without guessing decision times. | Existing HTTP 200 / 57-meeting evidence above remains applicable; no new request in this pass. |
| BLS | Dedicated calendar identity, UID, release title, UTC or explicit TZID, date-only precision, official release URL and original `ical`. Floating, ambiguous/nonexistent local times and unsupported recurrence are rejected. | Actual ICS HTTP 403 on this pass; no bypass or retry. The dedicated schema fixture remains provisional pending a successful live calendar response. |
| Alternative.me | Envelope/name/error, integer 0–100, known provider label, explicit epoch and update interval. This is a Bitcoin index, not an Ethereum sentiment score. | HTTP 200 at 16:53:23 UTC, 303 bytes; both cached observations parsed, `partial=false`. |
| CoinGecko | Bitcoin/Ethereum IDs and matching symbols, clean name, finite nonnegative price/cap/volume, explicit `last_updated`; exact Decimal values. Missing/null fields are unavailable, never zero. | Fixture/mocked transport only; no key supplied and no live request. Existing header/origin isolation is retained. |
| GDELT | Article-list envelope, public canonical URL/domain consistency, clean headline and provider observation time; explicit promotional prefixes filtered. No full text or mobile/social URL is fetched. | One bounded 20-second API attempt timed out. Fixture-only schema evidence. `seendate`/`source_seen_at` do not become `published_at`; an unknown publication date stays unknown. |
| FRED | Dedicated offline FEDFUNDS observations parser validates units, period, vintage dates and exact numeric values. Missing `.`/null is rejected; period is preserved separately from unknown publication time. | No request. Live fetch still explicitly refuses query credentials until an approved credential transport and a key are supplied. Parser implementation does not remove this access prerequisite. |
| Ethereum Foundation | Official English RSS channel, dated post URLs, verified category taxonomy, explicit publication date, short excerpt; author optional, no full encoded body. Navigation, explicit promotion and unrelated AI content are excluded. | HTTP 200 after the same-host `/feed.xml` → `/en/feed.xml` redirect, 530,294 bytes / 642 entries. Cached replay accepted all 642 with no invalid records. The catalog deliberately caps each poll at 20, so its batch reports `partial=true` for this larger feed. |
| SEC EDGAR | Dedicated offline column-array parser validates CIK, accession, form, filing date, timezone-aware acceptance time and safe primary-document identity. | No request. Real identifying User-Agent/contact and relevant issuer CIKs are still required. The Apple sample CIK is a technical example, not an ETF universe. |

Small synthetic fixtures cover valid records, schema drift, HTML noise, bad
dates/values, duplicates, partial results and origin checks. FRED/SEC tests use
small inline synthetic payloads. Official contracts were also checked at
[FRED observations](https://fred.stlouisfed.org/docs/api/fred/series_observations.html)
and [CoinGecko markets](https://docs.coingecko.com/demo/reference/coins-markets).
Bybit, Alternative.me and Ethereum responses used for offline replays are
temporary local artifacts, not committed article archives. No source was enabled
and scheduled collection was not started. These parsers reduce structural noise;
they do not establish the truth or trading value of every report.

The backend was rebuilt and deployed to the isolated Docker preview after
verification. Authenticated source checks at **17:11:58–17:11:59 UTC** returned
Bybit `healthy` / 5 items, Alternative.me `healthy` / 2, and Ethereum HTTP 200 /
20 items with `degraded: partial_batch` because of the configured 20-item cap.
Those check timestamps/results were persisted; all real source rows remained
disabled. Checks did not ingest articles or start the scheduler. Ethereum's
current capped configuration therefore does not yet meet the API's healthy-check
requirement for enabling collection.

The deployed private registry lists all 14 installed selectors (18 rows including
the four synthetic preview sources). Its display allowlist now includes the five
editorial publishers; unknown selectors and legacy secret-bearing extras remain
redacted. Validation passed: 538 targeted provider/context/transport/scheduler/API
tests, followed by all 30 source API tests after adding the display regression;
whole-backend Ruff and mypy (201 source files). Docker backend/frontend readiness
returned HTTP 200 after the final rebuild. No commit or push was performed.

## Individual editorial feed parsers — 2026-10-15

Five publishers were added to the original nine sources. Each has a separate
installed parser and small synthetic fixture. Common code only handles bounded
XML, dates, permitted origins, excerpts and batch status. Feed and article
identities, routes, GUIDs, taxonomy and editorial exclusions belong to each parser.
No full articles are downloaded or retained, including RSS `content:encoded`.

The integrated production-registry check started at **16:18:20 UTC**, with one
attempt per request, 20-second request budgets, two redirects at most and 2 MiB
per response. It accessed no application DB or `.env` and enabled no sources.

| Publisher / selector | Feed | Integrated result | Parser-specific contract |
| --- | --- | --- | --- |
| CoinDesk / `coindesk_rss` | [Official RSS](https://www.coindesk.com/arc/outboundfeeds/rss/) | Deadline exceeded; robots allowed. **Live schema unverified.** | Provisional CoinDesk channel, dated editorial routes, GUID/category/author; explicit sponsored and press-release labels excluded. Fixture coverage does not establish live compatibility. |
| The Block / `the_block_rss` | [Official RSS](https://www.theblock.co/rss.xml) | HTTP 200, 33,064 bytes, 20 items, `partial=false`; robots allowed. | Verified channel `The Block`; current `/news/<section>/<dated-slug-id>` and legacy `/post/<id>/<slug>`, UUID GUID, repeated categories, short description. |
| Cointelegraph / `cointelegraph_rss` | [Official RSS](https://cointelegraph.com/rss) | HTTP 200, 52,159 bytes, 30 items, `partial=false`; robots allowed. | Verified `Cointelegraph.com News`; canonical permalink GUID, `/news`, `/markets`, `/magazine`, author and timezone-aware updated date. |
| Decrypt / `decrypt_rss` | [Official RSS](https://decrypt.co/feed) | HTTP 200, 39,917 bytes, 36 items, `partial=false`; robots allowed. | Verified `Decrypt` channel; numeric article ID must agree with the WordPress GUID, categories and author retained. |
| ForkLog / `forklog_rss` | [Official RSS](https://forklog.com/feed) | Deadline exceeded; robots allowed. **Live schema unverified.** | Synthetic WordPress contract; `/news/<slug>`, crypto relevance, explicit promotional categories and non-article navigation excluded; excerpt footer removed. |

Explicit promotional/prediction exclusions are fixture-tested; the successful
live Cointelegraph/Decrypt sample contained no such labels. General editorial
classification and paraphrase clustering remain separate context-layer concerns.
The new sources begin disabled. Their profiles are added idempotently, without
rewriting existing owner settings or enabling scheduled collection.

The updated backend was also deployed to the isolated Docker preview. Its
idempotent catalog seed inserted 14 disabled real sources alongside the four
existing synthetic fixtures; a second seed inserted zero rows. Authenticated
admin checks through the deployed API reported `healthy` for The Block (20),
Cointelegraph (30) and Decrypt (36), persisting their check metadata. These checks
do not ingest articles or enable scheduled collection. CoinDesk/ForkLog were not
re-probed from the UI after their bounded integrated timeouts.
