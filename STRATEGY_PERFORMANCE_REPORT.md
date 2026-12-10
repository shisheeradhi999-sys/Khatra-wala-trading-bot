# HAISE AI HUNTER PRO — Strategy Evaluation and Performance

**Updated:** 24 November 2026, 10:53 UTC.

The application exposes eight independent deterministic strategy evaluators. Their scores are not combined to grant trade permission. The latest live strategy endpoint reported 100 token evaluations, zero qualifying signals and zero paper-entry candidates. PAPER_ENTRY_STRATEGY=disabled and the portfolio remains paused.

The replay/backtest implementation uses chronological point-in-time observations and configured simulated execution costs. Existing isolated tests cover order lifecycle, fees/slippage, failure handling, portfolio accounting and recovery. Synthetic test scenarios are not added to the real observation or performance database.

## Performance evidence

There is no adequate completed forward paper sample or sufficiently representative, independently validated market history from which to claim net returns, win rate, expectancy, profit factor, maximum drawdown, or strategy predictive value. Existing replay is descriptive research only; it is not a profitability claim. No strategy has been automatically promoted.

No candidate was forced into a position. The current portfolio API reports a 1 SOL reference, zero realized and unrealized P/L, zero open exposure and zero positions/orders. Continue read-only scanning until a candidate passes every mandatory risk and execution check.

**Safety:** LIVE_TRADING_ENABLED=false; no real SOL, funded wallet, signature or broadcast was used. See [Final Completion Report](FINAL_COMPLETION_REPORT.md).

## Final return-integrity and ranking snapshot — 24 November 2026 16:48 UTC

- Source code now computes raw gross return as `mark / anchor - 1` without clamping. The exact 100× price-multiple boundary is `gross_return_fraction > 99`; a greater move requires chain-verified anchor and mark provenance to enter comparative statistics.
- Gross ratios below −1 are mathematically invalid and excluded without rewriting their stored value. Net values below −1 can remain valid model outputs when estimated fees/impact exceed near-zero proceeds. Timestamp conflicts and future/out-of-window marks are retained but excluded from comparisons.
- Global persisted snapshot: 20,215 observed horizon rows; 17,397 source-cross-checked, 2,554 provenance-incomplete, 244 extreme unverified, and 20 pool/launch timestamp conflicts. 264 rows exceed a 100× price multiple; the largest raw gross fraction is 30,892,498,257.850845 at 15m and carries the pool/launch timestamp conflict status. None was clamped or deleted.
- No gross outcome is below −100%; 83 net estimates are below −100% due modeled costs. These are not executable P/L.
- In the analyzed forward-live 1m window, raw observations n=1,620; comparable returns n=1,575; integrity exclusions n=45. Comparable gross median −0.032%; net estimate median −4.55% from n=137; positive-net share 32.8%. Median modeled fees 0.000632 SOL and median modeled slippage 0.001483 SOL, each from 137 comparable in-domain cost estimates.
- Ranking versus discovery baseline has no score-threshold cohort (ranked n=0). Available baseline net medians: 1m n=53/−5.24%; 5m n=80/−6.46%; 15m n=82/−40.74%; 30m n=81/−40.37%; 60m n=65/−65.74%. All states are insufficient sample for the configured comparison. These are historical mark-based research estimates, not predicted or executable profits.
- Strict paper strategy is disabled and paused; all three independent simulated books remain unchanged at 0.3, 0.6 and 1.0 SOL with zero realized P/L and zero open positions. No strategy was promoted.
- Research summary now analyzes a bounded 20,000-episode window while reporting total episode counts. The aggregate endpoint returns in about 4.0 seconds after the grouping/load refactor; endpoint health does not validate profitability.

## 25 November 2026 live forward-research audit

The current SQLite snapshot contains 4,290 forward evaluation episodes for each of ten separate strategies (42,900 total) and zero signal episodes. The comparison API is operational, but status is `insufficient_evidence`; there is no profitability leaderboard backed by signal trades and no strategy is promoted. Three candidates appeared in the fresh relative shortlist, none reached the configured score threshold, and the highest score was 0 with unknown risk and ten missing-evidence fields. The 60-minute missed-opportunity view is mark-based and excludes integrity failures; it does not represent executable P/L.

Books A/B/C each retain 0.3/0.6/1.0 simulated SOL starting balance, zero realized P/L, and zero positions. No entries were forced. See the [complete upgrade audit](FINAL_AUTONOMOUS_INTELLIGENCE_PROFITABILITY_AUDIT.md) for database counts, outcome coverage, provider health and remaining blockers.

## Superseding live strategy status — 25 November 2026

The previous zero-forward-signal statement is superseded. After fixing fresh-observation time anchoring, representing disabled trade-stream metrics as unavailable, and separating research signals from strict execution eligibility, the active database recorded six unique forward strategy signal episodes: five early-launch momentum and one observed momentum heuristic. In the latest-per-mint set, each of those strategies had one current signal with all research conditions passed. Zero signal episodes passed strict-entry eligibility.

The remaining eight strategies have no persisted forward signal: volume acceleration lacks comparable windows; smart-money evidence is unavailable; migration-window conditions were not met; liquidity growth, buyer breadth, trade-stream buyer growth, curve acceleration, and multi-observation pullback/recovery inputs are unavailable or unmet. See the condition-by-condition counts and exact reasons in [the superseding strategy-engine audit](FINAL_AUTONOMOUS_INTELLIGENCE_PROFITABILITY_AUDIT.md).

The momentum hypothesis opened one modeled position in each independent 0.3, 0.6 and 1.0 SOL research book. All positions remain open, realized P/L is zero, modeled unrealized marks were negative at the latest portfolio query, and sellability is unverified. Strict portfolio positions and exposure remain zero. Chronological training/OOS research did not find a threshold that improved net marks over baseline; no profitability edge is established and no strategy was promoted.
