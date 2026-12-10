# HAISE AI HUNTER PRO — Final Intelligence and Profitability Upgrade Audit

**Audit date:** 25 November 2026 (Australia/Sydney)  
**Deployment:** existing Windows 11 instance at `http://127.0.0.1:8000/`  
**Release decision:** **NOT PRODUCTION READY FOR PROFITABILITY OR LIVE EXECUTION.** Read-only research is running. Live trading is disabled, strict paper entries are paused, and current risk evidence rejects or withholds eligibility.

This audit reconciles the complete “FINAL AUTONOMOUS INTELLIGENCE AND PROFITABILITY UPGRADE” requirements with source code, the active SQLite database, authenticated API results, tests, and the running Windows process. Historical reports were retained; this dated snapshot supersedes their earlier counts.

## Evidence snapshot

- `status_windows.ps1 -Port 8000` verified the HAISE listener, its PID record, instance identity, and the active database path. The last controlled restart used authenticated graceful shutdown and left the server running. At 03:13 UTC, status was `receiving_and_persisting` with 53 fresh PumpPortal events persisted by the current process.
- Authenticated local API probes succeeded for `/status`, `/configuration`, `/providers/health`, `/research/shortlist`, `/research/strategy-comparison`, `/research/ranking-comparison`, `/research/missed-opportunities`, and `/research/portfolios`.
- SQLite was read through a read-only connection. `PRAGMA integrity_check` returned `ok`; the verified absolute database is `C:\Users\shish\Documents\Codex\2026-11-22\haise-ai-hunter-pro-complete-autonomous\haise.db`. An online backup completed at `backups\haise-before-final-research-telegram-20261125.sqlite3` before deployment.
- The current read-only database snapshot contained 75,625 research episodes, 371,940 horizon outcomes, 13,266 token rows, 13,599 chain events, 21,560 token observations, three research portfolio accounts, three initialization ledger rows, no strict positions, no tracked wallets, and no paper orders. Outcome rows comprised 145,012 observed, 8,388 pending, and 218,540 unavailable across all modes and horizons. Counts grow while the scanner runs.
- There were 6,785 forward discovery-baseline episodes and 4,290 forward strategy-evaluation episodes for each of ten strategies (42,900 evaluations total). All ten had zero strategy signal episodes. These are evaluations of observed candidates, not simulated orders.
- The fresh forward shortlist returned three entries; none met the configured score threshold of 70. The highest displayed score was 0 with `UNKNOWN` risk and ten missing-evidence items. Every row had `strict_entry_eligible=false`.
- The 60-minute missed-opportunity query examined 5,366 outcomes, excluded 526 for integrity issues, and returned 20 gross 2× mark-based cases. These are retrospective marks, not executable trades or profits.
- Three separate paper research accounts exist at 0.3, 0.6, and 1.0 SOL. Each remained at its initial balance with zero realized P/L and zero open positions.
- Current provider health after the latest restart: PumpPortal, DexScreener, Jupiter, pump-curve RPC and RugCheck healthy; the separate token-risk provider unconfigured; Helius DAS configured but not periodically probed. These are point-in-time health states, not a completeness or uptime guarantee.
- A refreshed Telegram status report was sent to the configured recipient after the last controlled restart at a 46-event snapshot; Telegram confirmed delivery. It disclosed the fail-closed state, research counts, balances, blockers, watchdog, and commands. Inbound command handling after that restart was not live-tested.

## Requirement-by-requirement status

Status meanings: **IMPLEMENTED AND VERIFIED** means evidence from the live app/database or an applicable regression test supports the stated behavior. **IMPLEMENTED BUT UNVERIFIED** means code exists, but the real-world state or lifecycle has not been observed. **INCOMPLETE** means a material requested capability is absent or only partially implemented. **BLOCKED** means safe verification depends on missing account-specific evidence, external capability, or sufficient observations.

| Requirement | Status | Actual evidence and limitation |
|---|---|---|
| Preserve the existing app, SQLite history, credentials, and live-off safety | **IMPLEMENTED AND VERIFIED** | Existing database retained; online backup verified; no secrets printed; `/configuration` confirmed `live_trading_enabled=false`; launcher forces paper mode. |
| Continuous Pump.fun discovery and persisted forward observations | **IMPLEMENTED AND VERIFIED** | PumpPortal stream is read-only; at 03:13 UTC the current process was receiving and had persisted 53 real events since the latest restart. |
| Pump.fun migration and PumpSwap discovery | **IMPLEMENTED BUT UNVERIFIED** | Migration observations and PumpPortal integration exist. A continuous live migration/PumpSwap event was not observed in this audit window. |
| Direct coverage of Raydium, Meteora, Orca, and every supported venue | **INCOMPLETE** | DexScreener enrichment provides indexed-market coverage; independent real-time adapters for every named venue are not demonstrated. |
| Real-time price, liquidity, volume, buyer activity, and source timestamps | **IMPLEMENTED BUT UNVERIFIED** | Provider adapters and time-provenanced observations are present. Current fresh candidates still have important missing evidence; broad field coverage is not established. |
| Duplicate prevention, stale/future anchor rejection, provenance, and integrity exclusions | **IMPLEMENTED AND VERIFIED** | Research comparisons enforce timestamps and provenance; shortlist excludes stale/future anchors; missed-opportunity query reported 526 integrity exclusions. |
| Ten independent strategy-specific forward evaluators | **IMPLEMENTED AND VERIFIED** | SQLite has 4,290 forward evaluation episodes per strategy: bonding-curve progression, buyer-growth acceleration, early-launch momentum, liquidity breakout, migration momentum, momentum continuation, momentum heuristic, pullback recovery, smart-money confirmation, and volume acceleration. No combination grants permission. |
| Strategy signal episodes and forward profitability comparison | **IMPLEMENTED BUT UNVERIFIED** | Comparison endpoint runs and returns matched-discovery, deterministic-random, and no-trade comparisons. Signal count is zero for every strategy, so all are correctly `insufficient_evidence`; no profitability claim is supported. |
| Strategy profitability leaderboard | **INCOMPLETE** | The dashboard exposes strategy cohort comparisons, but there are no strategy signal trades and no evidence-backed ordering by net profitability. A fabricated or arbitrary “best strategy” ranking is intentionally not shown. |
| Independent 0.3, 0.6, and 1.0 SOL research books | **IMPLEMENTED BUT UNVERIFIED** | Separate account rows exist at the requested starting sizes, but no entry/exit has been executed in these books. Their balances are unchanged; ledger currently contains only the three initialization entries. They are not three validated profitable strategy portfolios. |
| Research-only entry scoring and risk-aware ranking | **IMPLEMENTED AND VERIFIED** | Fresh shortlist returns three candidates, all below score threshold and strict-ineligible; top candidate has score 0, `UNKNOWN` risk, and ten missing-evidence fields. Score is not a probability of return. |
| Adaptive entry/exit selection and automatic strategy promotion | **INCOMPLETE** | Deterministic strategy evaluation and fixed paper position rules exist, but there is no statistically supported adaptive parameter update or out-of-sample strategy promotion. Zero signals and incomplete market outcomes make automatic adaptation unsafe and uninformative. |
| Horizon research at 1, 5, 15, 30, and 60 minutes | **IMPLEMENTED BUT UNVERIFIED** | All five outcome horizons exist in SQLite, but unavailable and pending outcomes remain substantial. Outcome marks use observations and costs; they are not executable liquidation evidence. |
| High-upside research watchlist | **IMPLEMENTED AND VERIFIED** | Dashboard and shortlist endpoint expose a fresh-only ranked watchlist and rejection/missing evidence. Seven fresh candidates were present; none met threshold; no “high-upside” candidate is currently supported by the score. |
| Missed-opportunity analysis | **IMPLEMENTED AND VERIFIED** | 60-minute ≥2× discovery-mark analysis ran against 5,272 outcomes, excluding 526 integrity failures. Returned marks are retrospective and do not establish sellability or attainable profit. |
| Feature/performance correlations without look-ahead | **IMPLEMENTED BUT UNVERIFIED** | Correlation and chronological research endpoints exist. Current sample does not establish predictive value; no threshold or model should be promoted from these results. |
| Public-wallet add/remove and activity interface | **IMPLEMENTED BUT UNVERIFIED** | API/dashboard support and tests exist. The live wallet list is empty, so no wallet holdings, transaction histories, realized profitability, or alerts have been verified. |
| Smart-money tracking, realized performance, and wallet clusters | **BLOCKED** | The smart-money strategy evaluator exists, but no public wallets are configured and the database has no tracked-wallet records. Reliable realized P/L requires sufficiently complete transaction and fee histories. |
| Developer history, funding graph, insider/bundle/wash-trading evidence | **INCOMPLETE** | Evidence-based fields and some creator observations exist, but historical launches, graph coverage, and independent corroboration are not sufficient to support broad classifications. Common funding/trading alone is not treated as malicious. |
| Mandatory authority, holder, liquidity, and risk gates fail closed | **IMPLEMENTED AND VERIFIED** | Current shortlist has zero strict-eligible candidates; missing evidence remains a rejection/blocker. No gate was relaxed to make an entry. |
| Token-specific sellability using unsigned non-broadcast simulation | **BLOCKED** | Solana provides `simulateTransaction`, but meaningful sell simulation needs the actual holder’s token account/balance and a valid route/instruction context. PumpPortal’s documented local transaction builder requires a public key. No funded wallet or holder authority was used; a quote or generic unsigned simulation would not prove that a real holder can sell. See [Solana RPC HTTP methods](https://solana.com/docs/rpc/http) and [PumpPortal Local Transaction API](https://pumpportal.fun/local-trading-api/trading-api/). |
| Strict paper execution, fees, exits, partial fills, and recovery | **IMPLEMENTED BUT UNVERIFIED** | Lifecycle, cost/failure and recovery tests pass in isolated fixtures. The live strict strategy is disabled and paused; there are no real-data positions to exercise a complete live-observation entry/exit lifecycle. |
| Paper balances and reconciliation | **IMPLEMENTED AND VERIFIED** | API/database show A=0.300, B=0.600, C=1.000 SOL, zero realized P/L, zero open positions, no orders. These are simulated balances only. |
| Telegram allowlisting, remote status/research commands, and button keyboard | **IMPLEMENTED BUT UNVERIFIED** | Command authorization, `/start` keyboard, confirmations, and response behavior are regression-tested. The actual outbound final status message was delivered. A user-originated inbound command was not independently observed after restart. |
| Telegram pause, resume, and emergency-stop controls | **IMPLEMENTED BUT UNVERIFIED** | Explicit `CONFIRM` is required; command authorization and fail-safe transitions are covered by tests. The active application remains paused. No live Telegram state-changing command was issued during this audit. |
| Telegram category/quiet-hour filtering and blocked-token spam suppression | **IMPLEMENTED AND VERIFIED** | Validated local preferences route and delivery filter tests pass. Current setting is all supported categories with quiet hours disabled. Critical risk notifications have a global persistent cooldown; hourly summaries aggregate blocked-token updates. |
| Telegram hourly summaries and daily performance reports | **IMPLEMENTED BUT UNVERIFIED** | Background schedule/formatting and delivery tests pass, including realized P/L, fees, max drawdown and strategy summaries. A scheduled hourly/daily delivery was not observed live. |
| Purple dashboard and major research panels | **IMPLEMENTED BUT UNVERIFIED** | Premium purple terminal rendered; navigation click-through worked. The in-app browser had no authenticated dashboard session, so data panels could not be loaded there. Authenticated APIs were verified directly. No authentication dialog was automated or secret entered. |
| SQLite persistence, backup, restart recovery | **IMPLEMENTED AND VERIFIED** | SQLite `integrity_check=ok`; online backup completed; authenticated graceful restart preserved the same absolute database and paper pause state. |
| Automatic process recovery after a crash | **IMPLEMENTED BUT UNVERIFIED** | A current-user hidden Task Scheduler task now checks the service every minute (10-year repetition), honors the explicit-stop marker, only starts when no port listener exists, and never kills a process. The task ran with result 0 and left the verified server untouched. An actual crash/relaunch was deliberately not induced while keeping the service deployed. A hung/unverified listener is left untouched for manual recovery. |
| Current provider connectivity and paid-service safety | **IMPLEMENTED BUT UNVERIFIED** | Point-in-time health before final restart showed five read-only providers healthy. Separate risk provider is unconfigured; Helius DAS is not periodically probed. No paid tier was enabled or charge incurred. |
| Full automated QA and static checks | **IMPLEMENTED AND VERIFIED** | `run_tests_windows.ps1 -WithLint`: 210 pytest tests passed; Windows process-identity and watchdog checks passed; Ruff check and format passed. `compileall` passed; `pip check` found no broken requirements. |

## Telegram operations

The delivered status listed the available read-only commands: `/status`, `/scanner`, `/top`, `/opportunities`, `/missed`, `/strategies`, `/portfolio`, `/balance`, `/profit`, `/positions`, `/trades`, `/performance`, `/providers`, `/risk`, `/risks`, `/wallets`, `/killlist`, `/report`, `/settings`, and `/alerts`. `/start` returns the button keyboard. State controls require `/pause CONFIRM`, `/resume CONFIRM`, `/stop CONFIRM`, or `/unkill CONFIRM`; `/reconcile <note>` is a separate operator-reviewed reconciliation path. Allowlisted chat/user IDs remain required. The sent report confirmed the simulated balances and blockers. Outbound Telegram delivery is verified; post-restart inbound polling and scheduled hourly/daily delivery remain unverified.

## Recovery-task operation

- Task name: `HAISE AI HUNTER PRO Recovery Port 8000`.
- Current-user interactive, hidden task; one-minute check; bounded retry backoff up to 30 minutes.
- `.\stop_windows.ps1 -Port 8000 -NoPrompt` performs graceful stop and suppresses automatic restart with an operator marker.
- `.\start_windows.ps1 -Port 8000 -NoBrowser` manually starts and clears that marker.
- `.\restart_windows.ps1 -Port 8000 -NoBrowser -NoPrompt` gracefully restarts and re-enables recovery.
- `.\uninstall_watchdog_windows.ps1 -Port 8000` removes only the task whose action matches this project.
- The task requires the configured Windows user to be logged in. It does not recover a hung server or an unknown owner; it never kills/replaces an unverified listener.

## Remaining blockers and decision

1. No strategy produced a qualifying forward signal. There is not enough evidence to publish strategy profitability or turn on autonomous strict paper entries.
2. Risk coverage is incomplete: the extra token-risk provider is not configured; Helius DAS remains unprobed on the latest periodic health snapshot; holder and liquidity coverage can vary by RPC/provider.
3. Sellability cannot be proven without a specific holder-account simulation context. No quote is represented as sellability.
4. No public wallet addresses are tracked, so smart-money performance and cluster analysis cannot be verified.
5. Wallet/developer history and direct venue coverage are incomplete; inbound Telegram and scheduled Telegram delivery were not live-observed after restart.
6. An authenticated browser session is not established. Visual styling/navigation were inspected, but authenticated browser data interaction remains unverified.
7. The recovery task is installed and ran once, but an actual server crash was not induced; hung-process recovery remains manual by design.

**Conclusion:** HAISE is usable as a read-only market research collector with forward strategy-evaluation records, relative ranking, missed-opportunity marks, SQLite recovery, and Telegram monitoring. The database and current controls are intact. It is not a demonstrated profitable paper-trading system: all ten strategies have zero signals, all three books are unchanged, and strict entry remains paused/disabled. Keep `LIVE_TRADING_ENABLED=false`.

## Current operational and paper-research update — 25 November 2026 (Sydney)

### Verified running state

- Existing HAISE service remains running on `127.0.0.1:8000`; authenticated launcher/status checks verified listener PID `41068`, matching project PID metadata, and the active SQLite database at `C:\Users\shish\Documents\Codex\2026-11-22\haise-ai-hunter-pro-complete-autonomous\haise.db`.
- Health was `ok`; PumpPortal was `receiving_and_persisting` with 143 persisted token events at the final operational check (approximately 16:30 Sydney). The live event count is cumulative and continues to increase.
- `LIVE_TRADING_ENABLED=false`; paper mode; `migration_momentum` is marked `unvalidated_experimental_paper_only`; paused=false; killed=false; reconcile_required=false. Position monitor reported healthy with no open positions. Strict gates were not relaxed.
- Paper strategy evaluation continues, but no strict position was forced. Current provider capabilities report strict entry as unavailable.

### Research integrity and current evidence

A research-summary regression was fixed before this snapshot: non-signal strategy evaluations are excluded from strategy-signal performance, and discovery-baseline marks are not counted repeatedly as strategy outcomes. Research source and regression test: `src/haise_hunter/research.py` and `tests/test_shadow_research.py`.

- Stored counts: 51,000 forward-live strategy evaluations, 0 forward-live strategy signal episodes, 23,640 historical strategy evaluations, 9,646 unique mints. Strategy comparison remains `insufficient_evidence`; there are no demonstrated strategy returns or proven profitable signals.
- Independent virtual books remain untouched: A starts/equity 0.300 SOL, B 0.600 SOL, C 1.000 SOL; each has zero realized/unrealized P/L and no positions. These are research balances, not funded wallets.
- Forward discovery-baseline mark counts at 1/5/15/30/60 minutes were 439/589/681/696/602. Source-checked gross median marks were approximately -0.02%/-0.36%/-2.36%/-4.70%/-6.24%. Cost-model net estimates exist for only 31/47/59/65/56 marks; their respective medians were approximately -4.28%/-1.60%/-4.91%/-67.13%/-82.10%. These are partial modelled marks, not fills or executable returns; the strategy itself has zero signal episodes, and the comparison remains withheld for insufficient evidence. The checked samples reported zero invalid gross ratios and zero unverified extreme-return flags.
- Sellability and strict-entry blockers remain: no token-specific unsigned exit transaction simulation is performed; available bounded history does not establish complete creator launch outcomes or fee-reconciled realized performance; current free market feeds do not verify LP identity and full withdrawal history; wallet clustering/wash-trade evidence is partial; PumpPortal per-token trade subscriptions remain disabled. Missing evidence continues to reject strict entries.

### Providers and Telegram

At the authenticated provider health snapshot, PumpPortal, DexScreener, Jupiter, Pump-curve RPC, and RugCheck reported healthy. Helius DAS was configured but not probed; a separate token-risk provider was unconfigured. RPC reads were configured as read-only. The provider health snapshot is point-in-time and does not prove every token-specific mandatory RPC method succeeded.

The Telegram poller and hourly/daily summary tasks reported running; a one-time operational status message was confirmed delivered to the configured recipient. The message labeled all books as paper-only and listed the current commands: `/start`, `/help`, `/status`, `/balance`, `/profit`, `/opportunities`, `/missed`, `/strategies`, `/positions`, `/trades`, `/wallets`, `/risk`, `/providers`, `/report`, plus authorized `/pause CONFIRM`, `/resume CONFIRM`, and `/stop CONFIRM` controls. No chat IDs, bot identity, token, API response body, or secret-bearing URL was included in the report.

### Watchdog and credential-log remediation

The recovery task was initially absent in the current Windows Task Scheduler session. After installation, its state later became disabled; the project scripts contain no `Disable-ScheduledTask` call, and the Task Scheduler Operational event log was unavailable, so the actor/cause could not be established. The task action was verified against this project's PowerShell executable, watchdog script, working directory, port, hidden setting, and one-minute repetition before it was re-enabled. It completed scheduled runs at 16:26 and 16:27, then again at 16:30; observed idle result was 0 and it remained enabled/Ready with the same verified listener PID `41068`. The watchdog does not force-stop a process. One visible PowerShell window existed at the time of inspection; it was not attributed to the hidden scheduled action or closed.

The final credential scan found two older local error logs containing configured Solana RPC fallback URLs (not the Telegram bot token). Sixteen occurrences were redacted in place without changing `.env` or deleting the log files. A follow-up scan of 170 local log files found zero matches for configured credentials or Telegram-token patterns. No screenshot or accessibility snapshot was taken in this session. Secret redaction and Telegram diagnostic regression tests are in `src/haise_hunter/security_logging.py`, `src/haise_hunter/telegram.py`, `tests/test_security_logging.py`, and `tests/test_settings_and_telegram.py`.

### Verification and unresolved limits

- Full suite on the current source: 217 passed. Ruff check, formatting check, compilation, and `pip check` passed. After the final log-only sanitization, the focused security-logging tests passed (4 passed); no source changes followed the 217-test full run.
- The application was left running with live trading disabled and fresh PumpPortal events persisting. No strict trade, real transaction, wallet signing, or SOL expenditure occurred.
- Still unverified/unavailable: token-specific sell simulation, full creator realized-history evidence, LP ownership/withdrawal history, conclusive wallet-cluster and wash-trade analysis, and an Helius DAS probe. These are explicit evidence blockers; none is treated as a safety pass.

### Opportunity selection and feature-association snapshot — 25 November 2026

- The authenticated forward-live shortlist returned 8 fresh ranked baseline candidates from 1,000 scored records; 992 records were stale and excluded. Zero fresh candidates met the configured score threshold of 70. The current top score was 47.11, with risk classification `UNKNOWN`, risk score 100, five missing-evidence fields, 12 strict blockers, and a pending one-minute mark. All shortlist entries are explicitly research-only and strict-entry-ineligible.
- The ranking comparison had 979 pre-anchor-scored discovery baselines and zero records at or above the 70 threshold. Cost-qualified sample counts for scored baselines were 27/49/63/65/57 at 1/5/15/30/60 minutes; the threshold cohort had zero samples at every horizon. Every threshold comparison therefore remains `insufficient_sample_for_comparison`; the ranking engine has not demonstrated improved outcomes.
- Exploratory correlations use features timestamped at or before each anchor and future outcomes only. Net-return samples were 30/46/60/64/56 across the same horizons. Opportunity score had Spearman rho approximately -0.21 at 5 minutes (n=46), -0.17 at 30 minutes (n=64), and -0.11 at 60 minutes (n=56). These small observational associations are exploratory, non-causal, and not validated; they do not justify promoting a strategy.
- Retrospective 60-minute missed-mark analysis returned 10 marks with gross-return fraction >=1.0 (at least a 2x marked price ratio), after 28 integrity exclusions. The largest included gross-return fractions were 91.61, 77.40, and 69.86; these were source-cross-checked, but `sellability_verified` was false. They are retrospective marks, not attainable fills, strategy signals, or evidence of executable profits.

## Superseding strategy-engine and watchdog verification — 25 November 2026 (Australia/Sydney)

This post-deployment addendum supersedes older report statements claiming no forward strategy signals had ever occurred, the experimental books were untouched, or a HAISE watchdog/recovery task was installed. It is a snapshot of the existing live SQLite database and running local service; no database rows were fabricated or reset.

### Root cause of the zero-signal state

The zero-signal condition was produced by a mix of pipeline defects and genuinely unavailable inputs:

- Market enrichment captured its evaluation time before provider network requests completed. A valid observation retrieved afterward could be newer than that earlier timestamp and be rejected as future/stale. That left freshness and dependent strategy features missing.
- With PumpPortal token-trade subscriptions disabled, empty rolling trade windows were represented as numeric zeroes. Strategies treated “not subscribed/no coverage” as measured lack of buyers or trades.
- Research signal generation and strict paper-entry eligibility had been coupled in earlier evaluation logic. A strategy could not be observed independently when global risk coverage was incomplete. That hid research behavior behind mandatory execution blockers.
- Walk-forward and strategy-comparison queries omitted anchor_source from a bounded ORM load. Integrity validation accessed the unloaded field asynchronously and could raise MissingGreenlet, so the historical diagnostic path did not reliably finish.

### Corrections now deployed

- Enrichment timestamps are anchored after provider retrieval, allowing fresh observations to be evaluated with their actual source timestamp.
- Disabled/unobserved trade-stream features are persisted as unavailable, with subscription/completeness provenance. The evaluator no longer treats absent buyer data as zero buyers.
- signal_detected remains independent from paper_entry_candidate. Research can record a signal while strict entry continues to require every original safety gate. No risk requirement was relaxed.
- The walk-forward and comparison query loads now include anchor_source; regression tests exercise their timestamp-integrity paths.
- Thresholds were not lowered. Chronological threshold research preserved existing runtime values and did not promote a strategy.

### Live evidence and per-strategy diagnostics

At a read-only SQLite snapshot, haise.db contained about 94,250 research episode records, including 68,310 forward-live records. Each of the ten strategies had 6,036 forward evaluation episodes. Six unique forward strategy_signal episodes were persisted: five early_launch_momentum and one momentum_heuristic. Zero passed strict-entry eligibility.

The authenticated latest-per-mint strategy diagnostic examined 80 tokens. It showed one current research signal for each of momentum_heuristic and early_launch_momentum; all five respective research conditions were observed as passed. Neither was a strict-entry candidate.

Condition-level results in that latest 80-token window:

- momentum_heuristic: 1 signal; 1 fully evaluable, 65 partial, 14 unavailable. Activity passed/failed/unavailable: 13/5/62; buy pressure: 5/10/65; positive price momentum: 4/11/65; liquidity: 7/41/32; freshness: 66/0/14.
- early_launch_momentum: 1 signal; 15 fully evaluable, 65 partial. The first-seen window passed for 31 and failed for 49; activity: 13/5/62; buy pressure: 6/9/65; momentum: 4/11/65; freshness: 66/0/14. Its age field means time since local discovery; actual launch age remains unknown where source creation evidence is absent.
- volume_acceleration: 0 signals; comparable baseline and recent-volume acceleration inputs unavailable for all 80.
- smart_money_confirmation: 0 signals; wallet history, fee-reconciled realized performance, distinct-wallet evidence and freshness unavailable for all 80.
- migration_momentum: 0 signals; migration observed for 2, not observed for 78; the post-migration window failed for 79 and was unavailable for 1.
- liquidity_breakout: 0 signals; comparable liquidity growth unavailable for all 80.
- buyer_growth_acceleration: 0 signals; verified buyer growth unavailable for all 80 because no trade subscription was configured.
- momentum_continuation: 0 signals; 15-minute buyer breadth unavailable for all 80.
- bonding_curve_progression: 0 signals; curve state verified for 46 and in-window progress passed for 8, but acceleration unavailable for all 80.
- pullback_recovery: 0 signals; minimum distinct price observations failed for 66 and were unavailable for 14; pullback and recovery measurements were unavailable for all 80.

These latest-window counts classify each condition separately and can overlap. They are not trade outcomes or profitability statistics.

### Independent experimental books and strict portfolio

The momentum research signal with a fresh positive price and liquidity anchor opened independent paper-only positions in books A, B and C. The five early-launch episodes did not create book positions because their anchors lacked positive verified liquidity. The latest authenticated portfolio snapshot showed:

- A (0.30 SOL start): equity 0.299191 SOL, unrealized mark P/L −0.000809 SOL; one open hypothetical position.
- B (0.60 SOL start): equity 0.598512 SOL, unrealized mark P/L −0.001488 SOL; one open hypothetical position.
- C (1.00 SOL start): equity 0.997589 SOL, unrealized mark P/L −0.002411 SOL; one open hypothetical position.
- All three had zero realized P/L and zero closed positions. Liquidation values are modeled; sellability_verified=false. These are not executable profits.
- Strict paper portfolio: 1.00 SOL reference, zero positions, zero exposure and zero realized/unrealized P/L.

### Profitability research conclusion

Forward chronological walk-forward evaluation used 313 training and 138 out-of-sample eligible observations, kept same-time cohorts together, prevented look-ahead, and left configured thresholds unchanged. Reviewed out-of-sample median net marks for liquidity, volume, momentum and holder-concentration thresholds were worse than baseline; freshness was equal to baseline. Candidate score, risk score and reliable launch age still lacked sufficient training evidence. Strategy return comparisons remain insufficient-sample; no positive net edge is demonstrated, and no strategy was promoted.

### Deployment and watchdog verification

The running HAISE listener and health identity were verified as PID 42192 on port 8000, using the project's Python environment. The authenticated storage endpoint reported the active database as C:/Users/shish/Documents/Codex/2026-11-22/haise-ai-hunter-pro-complete-autonomous/haise.db; its SQLite instance lock was held by this instance. Authentication diagnostics confirmed that the effective control token matched the saved dotenv value without printing either secret. The strict portfolio endpoint verified zero open exposure. LIVE_TRADING_ENABLED=false.

A post-deployment observation lasting 315 seconds across 21 samples found zero HAISE scheduled-task hits, zero watchdog/recovery process hits, zero new visible PowerShell/Command Prompt windows and zero health failures. PumpPortal remained receiving_and_persisting; persisted event count increased from 29 to 54 during the watch and was 65 at the final status check. No replacement watchdog, startup task or recovery service was installed.

The full suite passed: 226 tests in 23.28 seconds. Ruff, formatting (95 files), Windows process-identity/PID-reuse checks and manual-restart-policy checks all passed. No live transaction capability was enabled or used.

### Supplemental scheduled-task inventory

After the 315-second observation, the Windows Task Scheduler inventory was checked across all 223 registered tasks. The scan inspected task names and paths plus action executables, arguments and working directories for the project root and HAISE watchdog/recovery references. It found zero HAISE- or project-related tasks.
