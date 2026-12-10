# HAISE AI HUNTER PRO — Integration Test Report

**Current validation:** 24 November 2026, 10:53 UTC.

## Passed

- Complete Python suite: **156 passed**.
- Ruff lint and format checks passed; 73 Python files passed format verification.
- python -m compileall -q src tools work passed.
- pip check returned no broken requirements.
- PowerShell 5.1 launcher/listener identity tests passed for parent-child mismatch, PID reuse and instance mismatch.
- Dashboard inline JavaScript node --check passed.
- Authenticated local endpoints for health, status, configuration, providers, RPC, storage, portfolio, positions, orders, opportunities, tokens/events, audit, kill list, wallets, strategies and backtest were exercised successfully during this deployment validation.
- The live PumpPortal crawler persisted real discovery events; latest process count 62.
- Helius and PublicNode basic RPC health passed. PublicNode failover was separately verified for getSlot.
- Helius DAS getAssetsByOwner returned a genuine 73-item indexed response.
- DexScreener, Jupiter and RugCheck read-only provider probes were healthy.
- SQLite active file and online backup passed PRAGMA quick_check.
- Existing paused=true, paper-only state survived graceful stop/restart.

## Limited or not verified

- PublicNode does not support all holder/supply methods: largest-account lookup returned HTTP 403, so it is not a complete fallback for mandatory risk checks.
- Real token risk analysis is verified to fail closed; it blocked a candidate on holder concentration, liquidity and missing sellability evidence.
- Dashboard HTML and API controls were checked, but no full visual browser click-through was completed.
- Telegram outbound delivery is confirmed by the user's earlier test and authenticated test endpoint; no inbound command was received and verified after this latest restart.
- No real forward paper trade was generated because zero candidates qualified. Fixture tests are isolated and not included in live performance.
- PostgreSQL, Docker runtime, formal SAST, penetration test and comprehensive mainnet history coverage remain unverified.

Current active app: http://127.0.0.1:8000/. Active database: project-root haise.db. Read-only, paper-only; LIVE_TRADING_ENABLED=false.
## Final integration run — 24 November 2026 16:48 UTC

Latest results supersede earlier snapshots where they differ.

- `.\run_tests_windows.ps1 -WithLint`: **200 passed**; Windows process-identity fallback tests passed (record match, PID reuse rejection, instance mismatch rejection); Ruff checks passed and all 93 source/test/tool files were formatted.
- `python -m compileall -q src tests`, `python -m pip check`, and Node `--check` on the dashboard inline JavaScript passed.
- Graceful restart verified listener PID 37704, authenticated instance identity, active SQLite path, paused paper state, and `LIVE_TRADING_ENABLED=false`. The final backup `backups\haise-20261125-034533.sqlite3` was created through SQLite's online backup API and passed the backup integrity check.
- PumpPortal WebSocket connected, disconnected twice (connection close and upstream HTTP 502), automatically reconnected, and persisted 21 events since the final restart. Scanner state was `receiving_and_persisting` at the final status check.
- Authenticated read-only API probes passed for `/configuration`, `/providers/health`, `/rpc/health`, `/research/summary`, `/research/shortlist`, `/research/ranking-comparison`, `/research/portfolios`, and `/readiness`. Root page returned HTTP 200. Research summary latency was about 4.0 seconds; no event-loop lag was recorded in the final log tail.
- Current providers: PumpPortal/DexScreener healthy; Jupiter and Pump curve RPC within configured freshness; Helius and PublicNode RPC healthy. RugCheck and Helius DAS were not probed in this just-restarted process; the token-risk provider URL is unconfigured. Ankr is disabled.
- Strict paper remains paused/disabled with zero positions and orders. Three research books remain at their 0.3/0.6/1.0 SOL starting balances. No live execution occurred.
- One Telegram deployment status notification was accepted by Telegram and delivery confirmation returned true. No credential or chat identifier was emitted.
- The aggregate research endpoint's earlier HTTP 500 was fixed by including the required anchor fields in the explicit async ORM load set and covered by a fresh-session regression test. Final authenticated call returned successfully.

Authenticated browser rendering remains unverified because the computer-use policy forbids automating the dashboard authentication dialog. This is distinct from the authenticated HTTP API checks above.
