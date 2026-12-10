# HAISE Narrative Sources and Latency Review — 2026-11-28

## Outcome

The existing narrative collector now uses Bluesky's current Jetstream v2 live-tail endpoint with account DID filters. Five domain-bound public accounts were resolved and enabled in the existing narrative store. A real fresh post from WIRED was subsequently received and persisted with a measured publication-to-local-detection delay of 4.227 seconds (one observation only). It contained no exact mint match, so no token outcome or narrative trading edge has been measured.

## Enabled public Bluesky sources

| Handle | Public DID | Coverage | Identity check |
|---|---|---|---|
| [`decrypt.co`](https://bsky.app/profile/decrypt.co) | `did:plc:iqoyar2mdkpg6mskhmri3nr6` | Crypto reporting | Domain-bound Bluesky handle resolved to this DID |
| [`techcrunch.com`](https://bsky.app/profile/techcrunch.com) | `did:plc:vtpyqvwce4x6gpa5dcizqecy` | Technology, startups, AI | Domain-bound handle resolved to this DID |
| [`theverge.com`](https://bsky.app/profile/theverge.com) | `did:plc:7exlcsle4mjfhu3wnhcgizz6` | Technology and internet culture | Domain-bound handle resolved to this DID |
| [`wired.com`](https://bsky.app/profile/wired.com) | `did:plc:inz4fkbbp7ms3ixufw6xuvdi` | Technology, science, culture | Domain-bound handle resolved to this DID |
| [`simonwillison.net`](https://bsky.app/profile/simonwillison.net) | `did:plc:kft6lu4trxowqmter2b6vg6z` | AI and software | Domain-bound handle resolved to this DID |

Bluesky documents use of a website domain as an account handle as a verification method. This checks control of the corresponding domain and its DID binding; it does not certify the accuracy of an individual post, expertise, or token association. Profiles were active within the inspected date range (Nov. 24–28), but none had a post within the five-minute freshness window at inspection. `solana.com` and `coindesk.com` were excluded as inactive; `helius.dev` did not resolve as a Bluesky handle.

## Implementation and runtime verification

- Replaced the old Jetstream v1 subscription endpoint and filters with the documented v2 endpoint, event envelope, `collections`, `kinds`, `dids`, and timestamp cursor. Kept v1 payload parsing for compatibility.
- The live application reported `bluesky_jetstream=connected`, five configured sources, zero provider errors, and zero received Bluesky events during the initial 181-second observation. A later read-only check observed one received event and one fresh stored narrative event, confirming end-to-end receipt and persistence.
- The fresh event was from `wired.com`: [public post](https://bsky.app/profile/did:plc:inz4fkbbp7ms3ixufw6xuvdi/post/3n3ehcmitux2v). Published `2026-11-28T21:05:31.030+11:00`; Jetstream event time `2026-11-28T21:05:33.205227+11:00`; local detection `2026-11-28T21:05:35.256855+11:00`; publication-to-detection latency `4.227 s`. This is a single measurement, not a stable latency estimate. It had no exact mint match.
- Authenticated narrative status after receipt reported 16 stored events: 15 legacy CoinDesk RSS events, all stale, plus the one fresh Bluesky event. There was 1 fresh event, 0 exact-mint token matches, 0 unique matched mints, and 0 outcome marks at 1/5/15/30/60 seconds. The 60-second narrative hypothesis remains awaiting prospective coverage.
- Recorded CoinDesk RSS publication-to-receipt latency: 15 stale observations; min 43,794.887 s, median 70,814.887 s, mean 83,330.220 s, max 145,468.887 s. RSS is not suitable as an actionable early catalyst feed under the current freshness requirement.
- The PumpPortal crawler was independently healthy and had persisted 25 chain events since the current application process started. These are token-chain events, not social events or narrative matches.
- Current runtime was authenticated and verified: one HAISE listener on `127.0.0.1:8000`, health `ok`, paper mode, `paused=false`, `live_enabled=false`, research cycle succeeding. No wallet credentials or transaction capability were used.

## Other free-source feasibility

| Source | Finding | Current status |
|---|---|---|
| Telegram public announcement channels | Telegram's Bot API can deliver channel posts to a bot that is a member of the channel. It does not give this bot arbitrary access to public channels. A channel owner/admin would need to add the bot. No announcement-channel membership is configured. | Not integrated; no posts or latency verified |
| Reddit | Reddit's official Data API requires OAuth and eligible access, imposes current rate limits, and requires removal of deleted content. No Reddit OAuth configuration exists. Unauthenticated scraping was not used. | Not integrated; credentials/access unavailable |
| Binance announcements WebSocket | Official documentation requires an API key and signed connection parameters. No Binance API credentials are configured, and this is not an anonymous public feed. | Not integrated; no connection tested |
| CoinDesk RSS | Existing feed is operational as a source but its persisted events are stale and measured latency is many hours. | Available, unsuitable for early-catalyst action |

No paid subscriptions, API calls requiring paid access, scraping, or new credentials were used.

## Historical ML maintenance error

The `outputs/ml_lab/maintenance.json` record contains only `status=failed_ModuleNotFoundError` and a timestamp. The maintenance runner stored the exception class only; its subprocess stdout and stderr were discarded. No traceback or `ModuleNotFoundError.name` exists in the current reports or logs, so the original missing module cannot be recovered or truthfully identified. Existing local imports for the ML pipeline dependencies were checked and succeeded; no dependency changes or retraining were performed.

The maintenance runner now records a bounded set of traceback frame paths/line numbers and, for `ModuleNotFoundError`, the missing module name. It omits exception text to avoid persisting credential-bearing URLs or other sensitive message contents. A regression test verifies this behavior. This makes a future recurrence diagnosable; it does not retroactively resolve the old failure.

## Database and quality checks

The main database was checked during a graceful writer shutdown using SQLite's online backup API to create a consistent temporary snapshot that included committed WAL state. `PRAGMA integrity_check` returned `ok`; the snapshot contained 20 tables. The temporary snapshot was removed after verification. The original `haise.db` and its history were not reset or deleted. The application has since resumed writing normally; the verified snapshot is a checkpoint, not a claim that the live database has been frozen.

## Tests

- Full suite after implementation: **358 passed**.
- Focused narrative and diagnostic tests: **19 passed**.
- Ruff checks over `src`, `tests`, and `tools`: passed.
- Ruff formatting check over `src`, `tests`, and `tools`: passed.
- Python compilation of `src`, `tools`, and `tests`: passed.

## Readiness

Bluesky account resolution, WebSocket connection, fresh post receipt, and persistence are verified. One event had 4.227-second publication-to-detection latency; this sample is too small to characterize typical latency. Exact-mint matching, horizon coverage, and any predictive effect remain unverified. The narrative system remains research-only; observed prices are marks, not executable proceeds. The prospective hypothesis has not met its sample or coverage thresholds, and no profitability claim is supported.

## Official references

- [Bluesky Jetstream documentation](https://github.com/bluesky-social/bps-website/blob/main/docs/jetstream.mdx)
- [Bluesky domain-handle verification guide](https://bsky.social/about/blog/4-28-2023-domain-handle-tutorial)
- [Telegram Bot API](https://core.telegram.org/bots/api)
- [Reddit Data API Wiki](https://support.reddithelp.com/hc/en-us/articles/16160319875092-Reddit-Data-API-Wiki)
- [Binance announcements WebSocket API documentation](https://developers.binance.com/en/docs/products/announcements/general-info)
