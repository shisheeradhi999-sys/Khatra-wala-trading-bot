# Architecture

HAISE AI HUNTER PRO is the existing async Python application. The modules below are maintained in place; the project was not rebuilt.

| Component | Implementation |
|---|---|
| FastAPI service and dashboard | `src/haise_hunter/api.py`, `src/haise_hunter/static/dashboard.html` |
| PumpPortal read-only crawler | `crawler.py` — persistent WebSocket, reconnect/backoff, duplicate event fingerprints, free discovery subscriptions |
| Data integrations | `providers.py`, `rpc.py`, `http_policy.py`, `provider_health.py` — DexScreener, Jupiter quote-only, optional RugCheck, configurable token-risk contract, Solana RPC pool |
| Event analysis | `engine.py`, `market.py`, `strategy.py`, `rug_detection.py`, `risk.py` |
| Developer and wallet evidence | `models.py`, `engine.py`, `risk.py`, `api.py` — evidence provenance, observed-trade estimates, co-trade associations; incomplete chain coverage remains explicit |
| Persistent controls | `control.py`, kill-list models/review routes, Telegram allowlist and command handlers |
| Paper execution and positions | `trading.py`, `analytics.py`, `backtesting.py`; no signer/live adapter is accepted in this release |
| Persistence | SQLAlchemy async models/migrations with SQLite default and PostgreSQL dialect support; `database_maintenance.py` provides online SQLite backup/restore |
| Windows operations | `install_windows.ps1`, `start_windows.ps1`, `stop_windows.ps1`, `restart_windows.ps1`, `status_windows.ps1`, `run_tests_windows.ps1`, `backup_windows.ps1`, `restore_windows.ps1` |

Data flow: crawler observations are deduplicated and persisted as chain events and source-tagged token observations. Market windows and strategy evaluations derive from events already received. Risk checks gather independent provider/RPC observations and fail closed for mandatory unknowns. The autonomous entry gate checks verified risk evidence, the individually selected strategy, portfolio limits, pause/kill state and paper-mode guards. Paper positions are marked by an independent DexScreener poll loop as well as event processing. Stale/unavailable marks do not manufacture exits; repeated poll failures pause new entries while keeping the status visible.

The authenticated `/backtest` endpoint replays persisted point-in-time observations chronologically for each strategy separately and reports a 70/30 chronological split. It uses configured fee/slippage/failure assumptions and an explicitly approximate liquidity impact model. It does not join current token state into historical observations, moves the CPU-bound replay off the event loop, and caches the result for 60 seconds. Incomplete stream coverage, unknown source timestamps, unavailable risk evidence, sparse observations and unsellable routes remain limitations.

Every score is an evidence/rule summary, not a probability. No module can guarantee a positive return. Live trading remains locked off.
