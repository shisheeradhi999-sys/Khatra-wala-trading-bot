# HAISE AI HUNTER PRO

## Windows 11 quick start (read-only and paper mode)

From PowerShell in this project directory:

```powershell
.\install_windows.ps1
.\start_windows.ps1
```

The installer preserves an existing `.env`; if none exists, it creates a local config and random API control token. The launcher forces `LIVE_TRADING_ENABLED=false`, paper mode on, metered PumpPortal trade streams off, empty wallet-key material, and a `127.0.0.1` bind. It starts a hidden background process and opens `http://127.0.0.1:8000/`.

To connect the dashboard, copy `API_CONTROL_TOKEN` from the local `.env` into the dashboard control-token box. The default `PAPER_ENTRY_STRATEGY=disabled` means discovery and analysis run without simulated positions. To simulate a selected strategy, stop the service, select a documented strategy in `.env`, and restart; mandatory risk and portfolio gates remain active.

```powershell
.\status_windows.ps1
.\run_tests_windows.ps1 -WithLint
.\backup_windows.ps1
.\restart_windows.ps1
.\stop_windows.ps1
```

Restore only into a new database file; the helper refuses to overwrite the configured database:

```powershell
.\stop_windows.ps1
.\restore_windows.ps1 -Backup .\backups\haise-YYYYMMDD-HHMMSS.sqlite3 -OutputPath .\work\recovered.sqlite3
```

See [Windows Quick Start](WINDOWS_QUICK_START.md), [Configuration Guide](CONFIGURATION_GUIDE.md), and the [production readiness report](outputs/HAISE_AI_HUNTER_PRO_Production_Readiness_Report.md). This project is not approved for live trading.

An async Solana token discovery, risk review, paper trading, and operations service. The default configuration is **paper trading** with live execution disabled. This is infrastructure, not a promise of profitability; meme tokens can lose all value and execution can fail.

## Included components

- Persistent PumpPortal crawler for new tokens, migrations, and optional token/account trade streams. It keeps one socket, restores subscriptions after reconnect, deduplicates events, and backs off after errors.
- Persistent, provenance-tagged token observations plus bounded rolling market features (volume, buyer/seller counts, acceleration, liquidity changes, and cross-side wallet activity), opportunity ranking, creator history/reputation records, and tracked-wallet realized-PnL estimates.
- Solana RPC checks for mint/freeze authority, classic Token Program, supply, sampled wallet-owner concentration, creator SOL balance, and creator token holdings. Unknown critical checks block a candidate from trading.
- Read-only DexScreener pool/liquidity observations and Jupiter Swap API v2 round-trip quote routes. Jupiter quotes are informational and do not prove a sell transaction will succeed.
- Persistent evidence-backed kill list with confidence, source, review state, expiry, manual overrides, and high-confidence provider findings.
- Risk-limited paper execution and position manager, FastAPI status/control endpoints, optional Telegram commands, and SQLite by default (PostgreSQL supported).
- Dormant PumpPortal Local Transaction code is not available in this development release. Startup and signer guards reject live mode; a separately reviewed and approved release would be required before enabling any signing or submission path.

These checks reduce known risks but cannot prove sellability or make a token safe. DexScreener liquidity is an indexer observation converted from USD using its highest-liquidity wrapped-SOL price pair; it is not an on-chain locked-liquidity check. Holder concentration samples the 20 largest token accounts and aggregates their parsed wallet owners; it does not enumerate all token accounts. Wallet-cluster inference and creator history/performance require an additional trusted provider. Tracked-wallet PnL is an estimate based on streamed trades and does not capture unobserved activity, MEV, taxes, or exact fees.

## Run locally

Requires Python 3.12+.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e .
Copy-Item .env.example .env
uvicorn haise_hunter.api:app --reload
```

The API listens at `http://localhost:8000`; OpenAPI docs are at `/docs`. The local configuration defaults to Solana's shared public mainnet RPC endpoint for read-only checks; it is rate-limited and is not production infrastructure. The app's RPC pool allows read methods only. DexScreener observations use its documented public API. Jupiter quote requests work without an API key at its documented keyless rate; the health probe uses an order quote without a `taker`, so no transaction is built or submitted. `RISK_PROBE_AMOUNT_SOL` controls quote size and cannot exceed `MAX_POSITION_SOL`. Optional `RUGCHECK_ENABLED=true` requests the documented free cached single-token report, paced by `RUGCHECK_MIN_INTERVAL_S`; reports may be stale and do not prove sellability or safety. It is disabled by default and never sends a refresh request or uses paid access. To opt into metered PumpPortal trade subscriptions, configure `PUMPPORTAL_API_KEY` and set `PUMPPORTAL_SUBSCRIBE_TRADES=true`; account streams additionally use comma-separated `TRACKED_WALLETS`. When token streams are enabled, each new token is subscribed until the configured cap is reached, after which the oldest unpinned subscription is replaced. Open positions stay subscribed. The crawler can receive free new-token and migration data without trade subscriptions.

For Windows, use `install_windows.ps1` and `start_windows.ps1` as described in [Windows Quick Start](WINDOWS_QUICK_START.md). The default launcher starts a hidden background service; use `stop_windows.ps1` for an authenticated graceful shutdown. Use `start_windows.ps1 -Foreground` for interactive troubleshooting.

Set `API_CONTROL_TOKEN` to a long random secret before exposing the service; send it as `Authorization: Bearer <token>` on control, kill-list, and developer evidence write requests, and on sensitive data reads and the event WebSocket. Health and basic status remain public. Docker binds to localhost by default. Telegram commands are ignored unless a bot token and allowed chat IDs are configured. By default, only the owner of an allowed private chat may issue commands. Group chats also require explicit `TELEGRAM_ALLOWED_USER_IDS`.

## Run with Docker

Copy `.env.example` to `.env`, set desired read-only data sources, then run `docker compose up --build`. SQLite data is stored in the named `hunter-data` volume. For a local PostgreSQL service, define `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, and `DATABASE_URL=postgresql+asyncpg://<user>:<url-encoded-password>@postgres:5432/<db>` in `.env`, then run `docker compose -f compose.yaml -f compose.postgres.yaml up --build`. Versioned upgrades `0002_position_strategy_id` and `0003_position_management_evidence` run on startup. PostgreSQL runtime behavior still needs a local integration run.

## Modes and safety gates

- `PAPER_TRADING=true` and `LIVE_TRADING_ENABLED=false` are the defaults. Paper positions use the configured 1 SOL reference portfolio and have no on-chain effect. This development release rejects startup if `LIVE_TRADING_ENABLED=true`; the dormant signing code has not passed transaction-instruction security review and is not approved for use.
- Token event observations retain explicit field availability, source and observation timestamps. A missing source timestamp is reported as unavailable rather than substituted with ingest time. Recent market windows replay from up to 20,000 stored chain events during restart. The deterministic rug-behavior checks block stale data, large reported liquidity drops, and sustained sell pressure; a wallet seen on both trade sides is a warning only, not a wash-trading or maliciousness finding.
- Eight independent evaluators report momentum, early-launch, volume-acceleration, smart-money, migration, liquidity-breakout, buyer-growth, and momentum-continuation signals separately. They do not combine their scores. Automated paper entry is disabled by default; set `PAPER_ENTRY_STRATEGY` to one evaluator to select it. Selection still requires that evaluator's complete conditions and the full independent risk gate to pass. Several strategies remain ineligible until trustworthy source data exists.
- Paper position controls use configurable stop loss, partial take profit, full take profit, trailing drawdown, maximum holding time, and fresh-observation liquidity deterioration thresholds. Each simulated partial exit is persisted with remaining cost basis. An independent timer now polls fresh DexScreener marks for open paper positions; unavailable/stale marks abstain, and repeated failures pause new entries.
- The protected dashboard at `/` displays discoveries, ranked opportunities, persisted events/windows, token observations, audit history, per-strategy evaluations and historical replay, paper performance, wallet observations, kill-list status, safe runtime settings, provider/position-monitor health, and pause/resume/emergency controls. Enter the API control token for an in-memory browser session; the page does not persist it in local storage.
- Entries require an unpaused system, available risk budget, minimum score, no active kill-list match, and verified mint/freeze authorities, holder concentration, migration/liquidity evidence, sellability simulation, and price impact within the configured slippage bound. RugCheck is supplemental cached evidence and never clears those requirements. The built-in sources do not verify actual sellability, funding graphs, complete insider attribution, historical creator profitability, liquidity-provider identity, or withdrawal intent. Without a trusted HTTPS `TOKEN_RISK_PROVIDER_URL` implementing the [risk-provider contract](docs/risk-provider-contract.md), entries abstain. High-confidence evidence-backed entities can be added to the persistent kill list; shared trades alone do not establish a relationship or maliciousness.
- Paper PnL estimates include configurable adverse slippage, swap fees, network fees, and a configurable modeled failed-transaction rate. A failed paper transaction creates no position and records an estimated network fee; this is a simulator assumption, not an observed chain failure. PumpPortal's current Local API fee and on-chain fees/slippage can differ. Live wallet PnL remains estimated until reconciled against wallet balances and transaction metadata.
- A global kill switch is available at `POST /control/kill` or Telegram `/panic`; it suspends buys and automatic exits. A pause blocks new entries while position exits continue. Telegram commands include `/start`, `/status`, `/scanner`, `/opportunities`, `/top`, `/risks`, `/positions`, `/balance`, `/portfolio`, `/performance`, `/strategies`, `/wallets`, `/killlist`, `/pause`, `/resume`, and `/panic`. Bot API connectivity is not verified until a bot token is configured.
- Telegram event alerts are sent only to configured `TELEGRAM_ALLOWED_CHAT_IDS`, are disabled when no bot credentials are configured, and are rate-limited per token and globally. No real Bot API alert was sent or verified in this development run.
- Never copy smart-wallet trades automatically. Wallet statistics are descriptive and do not constitute a signal by themselves.

## HTTP interface

- `GET /`, `/health`, `/status`, `/configuration`, `/rpc/health`, `/providers/health`, `/tokens`, `/tokens/{mint}`, `/tokens/{mint}/observations`, `/tokens/{mint}/market-windows`, `/events`, `/opportunities`, `/strategies`, `/backtest`, `/performance`, `/audit`, `/positions`, `/orders`, `/portfolio`, `/wallets`, `/wallet-associations`, `/kill-list`, `/kill-list/{id}/audit`, `/wallet-history/{address}`
- `POST /control/pause`, `/control/resume`, `/control/kill`, `/control/unkill`, `/control/shutdown` (shutdown pauses entries and drains service tasks)
- `POST /control/reconcile` records an operator reconciliation note for an ambiguous live transaction
- `POST /kill-list` to add an evidence-backed entity; `POST /kill-list/{id}/review` to update review/override state
- `POST /developers/{address}/evidence` to add sourced, reviewable developer evidence
- `WS /ws/events` streams incoming discovery events; configure a control token before exposing event/risk data outside localhost.

The API applies per-process IP request limits (120 requests/minute generally and 20/minute for control/write routes). This limiter is not distributed across replicas. Behind a reverse proxy, configure trusted network boundaries; the application does not trust forwarded client-IP headers by default.

For an ambiguous live transaction, inspect `GET /orders`, reconcile its signature and wallet balances, then submit one outcome for every ambiguous order to `POST /control/reconcile`. A filled buy outcome needs actual `cost_sol` and `token_amount`; a filled sell needs the actual `realized_pnl_sol`. After recording the note and outcomes, clear the emergency switch separately. The service will not infer whether a timed-out transaction filled.

## PumpPortal notes

The integration follows official documentation reviewed in the prior validation. PumpPortal provides a single data WebSocket; metered trade subscriptions remain disabled. A prior read-only run received 3 frames, but the latest current-run read probe failed DNS and received 0 frames. The previous event count is historical and is not evidence of current provider health. See the [current integration report](outputs/HAISE_AI_HUNTER_PRO_Current_Validation_Report.md). The service may disconnect or return incomplete/stale data.

Optional RugCheck data uses its documented [`GET /v1/tokens/{id}/report`](https://fluxrpc.com/docs/rugcheck/getTokenReport) endpoint. Free reports can be cached; freshness is recorded as unknown. The adapter validates the returned mint and keeps risk flags and selected report fields, but does not use a report as proof of sellability or safety. `work/rugcheck_readonly_probe.py` performs a read-only check against the latest persisted launch without printing token or wallet addresses.

- [Official real-time data API](https://pumpportal.fun/data-api/real-time/)
- [Official FAQ: reconnects and limits](https://pumpportal.fun/FAQ/)
- [Official fees](https://pumpportal.fun/fees/)
- [Official Local Transaction API](https://pumpportal.fun/local-trading-api/trading-api/)

## Operational boundaries

The score is a transparent evidence-weighted heuristic, not a trained AI model or probability of profit. Bounded address-history retrieval exists, but there is no continuous historical backfill, transaction-derived developer PnL engine, on-chain transaction sell simulator, configured enriched risk provider, or audited wallet-clustering model. SQLite persistence and restart were exercised with read-only discovery; PostgreSQL uses SQLAlchemy's portable JSON types and `asyncpg`, but no server was available for runtime integration. Lack of evidence is treated as unknown rather than as malicious behavior. A wallet is not blacklisted for profitability, losses, or co-activity; kill-list entries need a reason and supporting evidence and remain reviewable. The remaining requirements, validation evidence, limitations, and security findings are recorded in the reports under `outputs/`.

"# Khatra-wala-trading-bot" 
"# Khatra-wala-trading-bot" 
