# Professional Trader Intelligence Validation — 2026-11-27

## Scope

This addendum records the professional-source catalog, public OHLCV chart analysis, deterministic research workers, wallet-evidence reporting, Telegram commands, React chart view, tests, and deployment completed in the existing HAISE installation. It does not replace earlier reports or change historical portfolios.

## Implemented

- Added a provenance-first catalog of seven public references to persistent application state. Four entries contain explicit programmable research hypotheses; the remaining references are marked reference-only where complete rules or rights were not established. Source claims are not counted as HAISE results.
- Added a read-only GeckoTerminal API v2 OHLCV adapter with bounded requests, shared throttling, short caching, retries, response-size validation, and provider-health measurement. Pool orientation is checked against DexScreener metadata before candles are requested.
- Added timestamp and OHLC validation, duplicate removal, future/developing-bar exclusion, stale-data status, and deterministic indicator/pattern summaries. Insufficient history remains null or explicitly unavailable.
- Persists completed candles and derived summaries into the existing observation history with source, interval, currency, observation time, and idempotent fingerprints. No schema migration or production database reset was performed.
- Added the authenticated token technical-analysis API and research-knowledge API. Liquidity is explicitly not treated as sellability proof.
- Added deterministic evidence workers for professional-source coverage, chart observations, and smart-money evidence. They report inspected persisted evidence and gaps; they are not LLM agents or fabricated conversations.
- Added read-only Telegram commands `/knowledge`, `/smartmoney`, `/charts`, `/patterns`, and `/research`; existing chat authorization remains in force. Wallet results explicitly withhold a skill ranking where complete trade costs and lifetime histories are unavailable.
- Extended the existing React application with a technical-analysis view, timeframe selection, candlestick chart, indicator summary, and pattern-status presentation.

## Verification performed

- Complete Python test suite: **307 passed**.
- Ruff check: passed. Ruff format check: **108 files already formatted**.
- Python source compilation: passed.
- React production build: passed previously in this same implementation run. Vite reported a large JavaScript chunk advisory; build output was still generated successfully.
- SQLite read-only `PRAGMA quick_check`: returned **`ok`**. This was run without modifying the database. HAISE remained responsive during the scan.
- Authenticated local APIs returned the seven persisted knowledge references, eleven evidence workers, provider health, and public-wallet status.
- GeckoTerminal public OHLCV was requested from a real indexed DEX pool. Eight real completed 1-minute bars were received and persisted on the first request. Repeating the request persisted zero duplicates. The most recent source bar was 1,170.61 seconds old at inspection, so analysis correctly returned `stale`; RSI(14), Bollinger(20), and other history-dependent values remained unavailable.
- The bounded background candle collector completed against two tokens, persisted six candle observations, and reported zero provider errors on its latest completed cycle. The observation count alone does not establish that every bar was fresh enough for strategy use.
- After graceful deployment, one HAISE listener (PID 3272) was verified on port 8000 using the existing lifecycle scripts and the same SQLite file at `C:\Users\shish\Documents\Codex\2026-11-22\haise-ai-hunter-pro-complete-autonomous\haise.db`. The live health endpoint returned HTTP 200 in 120 ms; PumpPortal was `receiving_and_persisting`, with 37 events persisted since this process started at the last check.
- Telegram polling, hourly summary, and daily summary tasks were running. A recent delivery timestamp was present. New command and authorization behavior passed local handler tests, but no new inbound user command was observed after deployment.
- No HAISE scheduled tasks were present at the deployment check. No watchdog or recovery task was installed.
- `LIVE_TRADING_ENABLED=false`; paper entries remained paused after the graceful restart. No live order, signature, broadcast, funded wallet, subscription, portfolio reset, or database deletion was performed.
- Measured free space on C: was **198.00 GiB** at the check.

## Current limits and research conclusions

- The adapter supports 1m, 5m, 15m, 1h, 4h, and 1d bars. It does not claim support for 5s, 15s, 30s, or 3m. GeckoTerminal data is limited to indexed DEX pools; Pump.fun bonding-curve reserves are not converted into OHLCV or DEX liquidity.
- The verified live sample was sparse and stale at the inspected token. It is insufficient to evaluate MACD, Bollinger, RSI(14), multi-timeframe confirmation, or any pattern's predictive value for that token. A live candle chart is descriptive evidence, not a validated strategy.
- No technical/chart strategy backtest, feature-ablation study, matched-random experiment, or model retraining was performed or claimed. These data were not sufficient to validate an edge; no strategy was qualified or promoted.
- The active public-wallet watchlist contained **zero** wallets. Consequently no wallet leaderboard, realized-skill estimate, smart-money convergence test, or wallet-feature uplift could be verified. The system deliberately does not infer profitable skill from incomplete observations.
- Continuous automated internet source discovery is not implemented. The application persists a bounded, manually reviewed source catalog and identifies this limitation in the API; it does not pretend to crawl the web.
- The browser was visually checked at the local authentication screen. The authenticated data APIs were verified directly. An authenticated UI click-through was not performed because it would require entering the local control credential into browser automation, which this validation avoided to keep credentials out of screenshots and automation output.
- The active Telegram poller and outbound delivery state were observed, but a fresh inbound command was not witnessed. The new commands were tested through the existing authorized command handler with isolated fixtures.

## Sources cataloged

- [Bollinger Band Rules](https://www.bollingerbands.com/bollinger-band-rules) — official author-maintained page.
- [Foundations of Technical Analysis](https://www.nber.org/system/files/working_papers/w7613/w7613.pdf) — NBER working paper; U.S. equity evidence, not a Solana result.
- [The Improved R2 Strategy](https://tradingmarkets.com/recent/the_improved_r2_strategy_84_correct_with_just_6_rules_-674361) — author article; reported historical results were not independently verified here.
- [GeckoTerminal API v2 documentation](https://api.geckoterminal.com/docs/index.html) — public DEX OHLCV interface.
- Steve Nison, Linda Bradford Raschke, Mark Minervini, and Wyckoff references remain labeled as limited/reference-only where complete rules or reuse rights were not established.

## Historical chart-rule replay — v2

The previous completion note accurately said that no historical chart strategy had been tested. That gap has now been addressed with a bounded replay over the existing, pinned `Slinky21/Pumpfun_v2_dataset` corpus. Version 1 of the assistant-generated candle artifact and report was preserved. Version 2 corrects epoch-second conversion to floor fractional timestamps instead of rounding, and retains first/last source trade times.

- Source: 30 pinned Parquet shards, 34,542,882 manifest rows, 5.80 GB compressed, revision `c4ee64e1e85ef2db1d2272f6fbaab76136175d94`, CC-BY-4.0 attribution retained in the JSON report.
- Coverage: 388,376 launches, 318,435 tokens with observed trade candles, and 1,302,462 one-minute candles from 2026-09-30 through 2026-10-08 UTC. Missing minute bars were not interpolated. Buy/sell direction was not inferred for rows with unknown side.
- Process: disk-backed temporary DuckDB tables, one thread, 1 GiB memory limit, bounded spill directory, and 16 hash partitions. The production SQLite database and paper ledgers were not read or modified by the experiment.
- Rules fixed before replay: prior-20-bar breakout, 20-bar/two-standard-deviation upper Bollinger close, and Wilder RSI(2) at or below 10. Decisions use only the completed signal bar; entries use the first observed price in the next minute; exits use the last observed price in the fifth minute after entry. Incomplete/gapped outcomes remain unknown.
- Samples are one first signal per token per rule. The test split is the final 20% of launch timestamps (through 2026-10-08 03:30 UTC), not a separate market regime. The paired random baseline uses a deterministic eligible minute on the same token and UTC day, the same warmup/holding rule and non-overlapping window. No-trade is zero before costs.
- Reported cost treatment uses the dataset's combined protocol/creator fee-bps field as a proxy, not verified buy and sell fees. Additional 250 and 500 bps per-side slippage values are sensitivities, not measured price impact. Consequently all outcomes remain price-mark research, not executable portfolio P/L.

| Prespecified rule, held-out test | Signals / fee-proxy marks | Mean / median mark return after fee proxy | Matched-random mean | Paired strategy-minus-random mean (95% token bootstrap interval) | 250 bps per-side sensitivity mean | Profit factor |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Prior-20 breakout | 181 / 132 | -4.48% / -8.60% | -3.11% | -0.10% (-10.27% to +10.50%) | -9.14% | 0.74 |
| Upper Bollinger(20,2) | 176 / 134 | -1.79% / -7.71% | -1.32% | -2.67% (-10.85% to +6.17%) | -6.58% | 0.89 |
| RSI(2) oversold | 485 / 274 | +0.37% / -8.81% | -3.25% | +8.53% (-2.33% to +24.24%) | -4.52% | 1.02 |

The strategy means also have wide 95% token-bootstrap intervals crossing zero: breakout -11.68% to +4.23%, Bollinger -10.02% to +7.43%, RSI -7.52% to +12.15%. The paired intervals are unadjusted for three comparisons. RSI's small positive average is not robust: its median is negative, profit factor is close to one, 211 of 485 signals lack a contiguous exit mark, and the cost-stress means are negative at both tested slippage levels. None meets the profitability or execution qualification requirements; no strategy was promoted.

The extreme marks were not clamped. The maximum held-out mark is +1,319.59% and the minimum is -99.379%. Nine largest positive/negative examples were reconciled to the pinned raw trade rows after signature/mint/slot/transaction-index deduplication. Recomputed `(SOL lamports / 1e9) / (token raw units / 1e6)` exactly matched each stored mark. For these nine examples, the exit-minute final row was never an identified sell: its side was either buy or unknown. Thus the extreme upward mark is consistent with observed price data, but neither it nor any of the other marks proves that a position could have been sold. The raw-source reconciliation and uncapped tails are saved in the v2 JSON artifact.

The dashboard now has an authenticated historical chart-rule replay panel and API at `/research/candle-replay`. It displays the held-out rule metrics, matched-random comparison and token-bootstrap intervals while labeling the output as exploratory marks. The offline replay artifacts are `outputs/ml_lab/technical_research/pumpfun_v2_1m_trade_price_candles_v2.parquet` and `outputs/ml_lab/technical_research/pumpfun_v2_1m_candle_rules_v2.json`.

## v2 deployment and final verification

- Complete Python test suite: **318 passed**. Ruff checks passed, **263 Python files** were already formatted, and `compileall` passed.
- React/TypeScript production build passed. Vite still reports the existing large JavaScript chunk advisory (about 1.01 MB uncompressed); the build completes successfully.
- The report-serving endpoint was verified through authenticated HTTP on the running service and returned `report_available`, 318,435 tokens, 1,302,462 candles, all three rule result sets, and `qualified=false`. The localhost dashboard root returned HTTP 200 and references a built asset.
- A browser tab loaded the local dashboard and confirmed its authentication screen. The authenticated view was not opened because the computer-use workflow prohibits automating authentication; the control token was not put into a browser, screenshot, accessibility snapshot, or console log. Thus the dashboard panel was verified by production build and authenticated API response, but not by an authenticated visual click-through.
- After tests, the existing service was gracefully restarted through `restart_windows.ps1`; the prior server PID exited without a force kill. Exactly one listener is now verified on port 8000: server PID **22644**, instance `0bd41d2a8bca4e9bb854dc4207a752c0`. The authenticated active database path remains the same `haise.db`.
- Runtime checks after restart: PumpPortal `receiving_and_persisting`, with fresh event counts increasing from 17 to 47 during observation; `/status` reported paper-only and `paused=true`. `LIVE_TRADING_ENABLED=false`. The GeckoTerminal collector was enabled, requested two tokens, persisted two closed candles in its last completed cycle, and had zero cycle errors. Market enrichment requested 30 tokens and had completed successfully. These are observed status fields, not a claim that every token has a current pool or complete candle history.
- `/research/knowledge` returned seven persisted source records; `/research/agents` returned eleven evidence workers. Telegram poller, hourly summary, and daily summary tasks were all running. Authorized handler behavior is covered by tests; no fresh inbound Telegram command was observed after this restart.
- The public wallet watchlist has **0 tracked wallets**, so HAISE has not evaluated or ranked any wallet's realized skill. No smart-money edge is established.
- A read-only SQLite `PRAGMA quick_check(1)` against the active database returned **`ok`** while the service remained responsive. This validation did not modify the DB, WAL, balances, or historical records.
- HAISE-specific scheduled tasks after deployment: **0**. No watchdog or automatic recovery task was installed. C: had **199.24 GiB free** at the final storage check.
- No strict or experimental paper position was opened by this historical replay; all three source-backed strategies remain unqualified. Existing paper entries were still paused at verification. No private key, live trade, signed/broadcast transaction, subscription, watchdog, scheduled task, database reset, or portfolio reset was used.

