These are small, synthetic contract fixtures, not archived source articles or
responses. Field names follow the official API documentation and the FOMC HTML
structure checked on 2026-10-15. Access results and documentation links are in
`docs/source-evidence.md` at the repository root. Raw source date labels remain
uninterpreted for the original format-level fixtures; normalization belongs to
the context pipeline.

`publishers/` contains small synthetic RSS fixtures for five individually
maintained parsers. The Block, Cointelegraph and Decrypt structures were checked
against actual bounded feed responses on 2026-10-15. CoinDesk and ForkLog feed
requests timed out; those two fixtures describe provisional contracts and do not
constitute live compatibility evidence. Full articles and captured feed bodies
are not committed.

`providers/` contains source-specific synthetic contracts for Bybit, BLS,
Alternative.me, CoinGecko, GDELT and Ethereum Foundation. Bybit, Alternative.me
and Ethereum structures were checked against actual bounded responses on
2026-10-15. BLS returned 403 and GDELT timed out; those contracts remain
provisional. CoinGecko had no configured key. FRED/SEC use small inline synthetic
payloads in their individual test modules, with live access still explicitly
blocked by unmet prerequisites. Missing measurements never become zero, and
provider observation times are not manufactured publication times.
