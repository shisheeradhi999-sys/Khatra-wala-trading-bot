# HAISE Narrative Intelligence V1 — Validation

**Validation date:** 2026-11-28 (Australia/Sydney)  
**Mode:** paper/research only; `LIVE_TRADING_ENABLED=false`

## Implementation

- Added an isolated SQLite sidecar at `data/narrative_intelligence.sqlite3`. The original `haise.db` remains the market-data source and is queried read-only by the narrative market adapter. No production schema migration, portfolio reset, or history rewrite was made.
- Registered primary hypothesis A before the collection workers start. Hypotheses B–F are also recorded as exploratory, with protocol hashes. They are research backlog entries, not results.
- Added authenticated API routes for narrative status, configured sources, catalysts, topic counts, hypotheses, and forward outcomes; added the Narrative Intelligence dashboard page and source manager.
- Added Telegram command handlers for `/narratives`, `/catalysts`, `/trending`, `/narrativeedge`, and `/socialstatus`. Exact-mint research alerts use the existing rate-limited, deduplicated Telegram notifier.
- Bluesky ingestion is constrained to explicitly configured public handles. The Jetstream v1 time cursor is stored monotonically in the sidecar; reconnect delivery is at-least-once and deduplicated by post URI.
- Matches retain publication, local detection, rule-processing completion, discovery-age, and market-mark timestamps. Exact base58 mint matches are distinguished from exploratory name/ticker matches; symbol collisions are suppressed as ambiguous.
- Market marks require a timestamped normalized SOL price or a validated Pump curve observation. Raw SOL/token amount division is not used as a narrative price. Pump curve quote reserves are not classified as DEX liquidity, and no quote or mark implies sellability.
- The sidecar has a 100,000-row / 250 MiB event cap and suspends work below the 50 GiB free-disk guard.

## Verified runtime — previous deployment snapshot

- Exactly one listener was present on `127.0.0.1:8000` after deployment: PID 27048. The project lifecycle script verified the process association and active database path: `haise.db` in the existing project folder.
- Authenticated health returned `ok`; the PumpPortal crawler was `receiving_and_persisting`, and its persisted event count rose from 3 after startup to 21 during verification. The event loop lag was 0.0015 seconds at the final check.
- The app remained in paper mode, `paused=false` (restored to its pre-deployment state through the guarded resume endpoint), all global emergency/reconciliation guards were clear, and `live_enabled=false`.
- The narrative worker was running. The sidecar was about 0.11 MiB and C: had about 175.4 GiB free.
- Telegram was configured, its poller was running, and the latest poll had no reported error. Narrative command dispatch and deduplicated alert behavior were tested with a mock transport; no test message was sent to a real chat.
- The authenticated React page was opened in the browser. Its panels rendered, the status refresh worked, the primary preregistration expanded to show its protocol, and the browser reported zero console errors.
- No HAISE-named scheduled task was found. No watchdog or recovery task was installed or recreated.

## Provider evidence and current limits

- **CoinDesk RSS:** the running app successfully fetched and persisted 15 topic-relevant feed entries. All 15 were stale under the five-minute freshness rule at collection time; the dashboard therefore shows zero fresh catalysts and zero token matches. The provider's `healthy` state means the feed request succeeded, not that the feed contained fresh items.
- **Bluesky Jetstream:** the deployed consumer is waiting for configured public accounts (`source_count=0`), so it is not currently receiving account-scoped posts. A prior bounded read-only connectivity probe received 159 raw events in five seconds, but that broad probe was not persisted and does not count as production social collection. The consumer intentionally does not subscribe to the unfiltered network stream.
- **X:** no requests are made. X's current developer pricing lists Posts Read at $0.005 per resource fetched, so it is not a free source. [X Developer Platform pricing](https://developer.x.com/?lang=en)
- Bluesky Jetstream supports collection and account filters over a public WebSocket; the deployed consumer filters to the accounts explicitly added in the dashboard. [Bluesky Jetstream documentation](https://github.com/bluesky-social/bps-website/blob/main/docs/jetstream.mdx)
- The RSS integration retains titles, short excerpts, publication timestamps, and source links; it does not copy full articles. [CoinDesk RSS feed](https://www.coindesk.com/arc/outboundfeeds/rss/)

## Research result

There is **no narrative edge result yet**. At validation, the sidecar held 15 stale news items, zero fresh items, zero social sources, zero token matches, and zero measured forward outcomes. Hypotheses A–F are all marked `awaiting_prospective_coverage`; no probability, calibrated score, executable return, or sellability claim is produced.

The following remain unavailable or unverified: X ingestion without paid usage; broad Bluesky engagement/repost counts; image/OCR and meme-similarity understanding; source expertise/authenticity; broad-platform organic attention; time-aligned developer/holder/buyer evidence attached to each event; a matched random/ordinary-discovery outcome cohort; route-level exit feasibility and executable sellability. B–F cannot be evaluated as specified until their required evidence and prospective sample exist.

**One user action is required to start account-scoped Bluesky collection:** add public handles in the dashboard after checking their official cross-links. No handles were guessed or added automatically.

## Verification results — previous deployment checkpoint

- Full Python suite: **354 passed**.
- Ruff: **all checks passed** for `src` and `tests`.
- Python compilation: passed.
- React TypeScript build and Vite production build: passed. Vite emitted its existing large-chunk advisory (about 1.01 MiB minified JS); it did not fail the build.
- Isolated tests cover provider payload parsing, stale/future timestamps, duplicate events, symbol collisions, exact mint matching, cursor monotonicity, price-source validation, missing sellability, preregistration, on-demand market reads, stale-event suppression, and Telegram command dispatch.

## Continuation verification — 2026-11-28

### Timing and evidence detail added

- The authenticated `/narratives/edge` response now reports per-provider publication-to-local-receipt latency (sample count, minimum, median, mean, maximum), along with stale and total event counts. Only finite, nonnegative timestamp differences are included; the response documents that this is feed arrival delay, not execution latency.
- Matched event records now expose horizon observations with timestamps and explicit mark/executability status. They include rule-processing delay and time since token discovery/source creation only when both timestamps are available and ordered. First executable entry/exit remain explicitly null because this system has no executable fills.
- Each match now includes an evidence-availability breakdown for token association, source identity, originality, engagement, developer/holder risk, buyers, liquidity/depth, prior appreciation, and sellability. Unavailable checks remain unavailable rather than turning into scores.
- The Narrative Intelligence page now displays event/fresh/match counts and per-provider min/median/max delay in hours. The presentation labels stale feed items and says that marks do not establish executable returns or sellability.

### Measured sidecar data at deployment

- Sidecar: `data/narrative_intelligence.sqlite3`, 110,592 bytes.
- CoinDesk RSS: 15 stored items; 15 stale; 0 fresh; measured publication-to-local-receipt latency was 43,794.887 seconds minimum (12.17 hours), 70,814.887 seconds median (19.67 hours), and 145,468.887 seconds maximum (40.41 hours). Mean was 83,330.220 seconds (23.15 hours).
- Token matches: 0. Unique matched mints: 0. Forward market marks/outcomes: 0. No narrative edge or profitability result is available.
- Bluesky Jetstream: `waiting_for_configured_accounts`, with 0 configured public accounts and 0 ingested production events. A prior broad connectivity probe is not counted as persisted collection. Account-scoped collection requires the user to add public handles in the dashboard.
- Telegram after deployment: configured; poller, hourly summary and daily summary tasks were running; no last poll error type was reported. This status is not a newly sent Telegram delivery test.

### Runtime and verification after deployment

- Backend was deployed using `restart_windows.ps1 -NoBrowser -NoPrompt`. It gracefully stopped the verified old listener and did not force-kill a process. Exactly one verified listener remained on port 8000: PID 16664, instance `4ae550774b2040d3840ec6514d252435`; the active database remained the existing project `haise.db`.
- Authenticated `/status`, `/narratives/status`, and `/narratives/edge` checks succeeded. Health was `ok`; PumpPortal was `receiving_and_persisting` with 32 newly persisted events at the latest status check. Narrative worker was running. Paper state was restored to the known pre-restart unpaused state through the guarded resume endpoint after confirming `killed=false`, `reconcile_required=false`, `consecutive_loss_shutdown=false`, a healthy position monitor, and `live_enabled=false`. Live trading remained disabled.
- The authenticated browser page was refreshed and opened to Narrative Intelligence. The new latency panel rendered the measured values, all page panels loaded, and the outcomes refresh control successfully reloaded the evidence. No credentials were entered into or displayed by the page.
- Python suite: **355 passed** (including 26 focused narrative/Telegram tests). Ruff: all checks passed. TypeScript compilation and Vite production build passed. The existing Vite large-chunk advisory remains (about 1.01 MB minified JS).

### Remaining limits

The feed is successfully polled but far too delayed to support an early-catalyst hypothesis; all current entries fail the freshness gate. No Bluesky account sources are configured, so fresh account-scoped social data is not being collected. There are still no token matches, aligned outcomes, matched discovery controls, executable sellability evidence, or basis to estimate narrative-driven performance. Hypotheses A–F remain `awaiting_prospective_coverage`; this is a data-coverage limitation, not evidence that any hypothesis works or fails.

