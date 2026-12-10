# HAISE AI HUNTER PRO deployment and operations

This guide deploys the existing service in read-only discovery and paper mode. It does not enable live trading, load a wallet, sign a transaction, or spend SOL. Keep `LIVE_TRADING_ENABLED=false`; this development release rejects `true` at startup.

## Windows development run

For the guarded background launcher, run:

```powershell
.\install_windows.ps1
.\start_windows.ps1
```

The installer preserves an existing `.env`. If it creates one, it generates a random local API control token and leaves provider credentials empty. The launcher overrides the process environment to keep live trading off, paper trading on, metered PumpPortal trade streams off, wallet key material empty, and the server bound to localhost. Use `status_windows.ps1`, `restart_windows.ps1`, and `stop_windows.ps1` for service control. `run_tests_windows.ps1 -WithLint` runs the local tests and Ruff checks. The backup and restore scripts use SQLite's online backup API and restore only to a new destination.

HAISE no longer installs or runs a watchdog, scheduled recovery task, startup entry, or automatic restart service. If HAISE exits or Windows restarts, launch it manually with `.\start_windows.ps1 -Port 8000 -NoBrowser`; use `.\status_windows.ps1 -Port 8000` to inspect it and `.\stop_windows.ps1 -Port 8000 -NoPrompt` for authenticated graceful shutdown. Provider and WebSocket reconnection within a running process remains enabled.

For a manual development setup, use Python 3.12 or newer from the repository root:

Use Python 3.12 or newer from the repository root:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
Copy-Item .env.example .env
```

Edit `.env` locally. Set a long random `API_CONTROL_TOKEN` before exposing the control API. Configure only read-only provider URLs and credentials you are authorized to use. Leave `PUMPPORTAL_SUBSCRIBE_TRADES=false` unless metered streaming has been separately approved. Do not put a wallet seed phrase or private key in `.env`; `SOLANA_KEYPAIR_JSON` must remain empty.

RugCheck's documented cached single-token report can be enabled with `RUGCHECK_ENABLED=true`. It uses a throttled, read-only GET without requesting a paid refresh; the provider may return cached information, so freshness remains unknown and this source does not establish sellability. Disable it by default if you do not want token mints sent to this third-party provider.

For a foreground debug run, use:

```powershell
.\start_windows.ps1 -Foreground
```

The dashboard is at `http://127.0.0.1:8000/`, health at `/health`, and OpenAPI docs at `/docs`. Sensitive API routes require `Authorization: Bearer <API_CONTROL_TOKEN>`. Health and basic status are public. Never expose the development server directly to the public internet.

## Docker operation

The default Compose file binds the API to `127.0.0.1` and persists SQLite in the `hunter-data` named volume. A PostgreSQL overlay exists in `compose.postgres.yaml`, but PostgreSQL server startup, migrations, pooling, and recovery have not been runtime-verified in this environment.

```powershell
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
docker compose logs --tail 100 hunter
```

Use the PostgreSQL overlay only after setting its database credentials and URL in `.env`:

```powershell
docker compose -f compose.yaml -f compose.postgres.yaml up --build -d
```

Keep `.env` out of source control. Restrict its filesystem permissions and rotate provider and Telegram credentials if they are exposed.

## SQLite backup and restore

The packaged utility uses SQLite's online backup API, validates the destination with `PRAGMA integrity_check`, and refuses to overwrite an existing destination. The source must already exist, and the destination directory must exist.

For a local database:

```powershell
python -m haise_hunter.database_maintenance backup .\haise.db .\backups\haise-2026-11-23.db
python -m haise_hunter.database_maintenance restore .\backups\haise-2026-11-23.db .\haise-restored.db
```

With Docker, create the backup inside the persistent volume, then copy it to a protected host directory:

```powershell
docker compose exec -T hunter python -m haise_hunter.database_maintenance backup /app/data/haise.db /app/data/haise-backup.db
New-Item -ItemType Directory -Force .\backups | Out-Null
docker compose cp hunter:/app/data/haise-backup.db .\backups\haise-backup.db
```

Before restoring a Docker database, stop the service and copy the backup into the volume under a new name; restore to a new destination first, validate application startup and position/order records, then arrange a controlled file replacement while the app is stopped. Preserve the original database until the recovered instance is verified. The utility intentionally does not overwrite an existing database.

## PostgreSQL backup and restore

Use `pg_dump` in custom format and `pg_restore` into a fresh database. For Compose, run PostgreSQL tools in the database container or from a trusted host with client tools installed. Protect dump files as database secrets because they include application records, wallet addresses, Telegram state, and risk evidence. Validate a restore in an isolated database before relying on it. No PostgreSQL server was available for this development validation, so these steps are operational guidance, not a tested backup claim.

## Restart and recovery checks

On startup the app initializes ORM tables, applies idempotent migration revisions, restores recent market windows from up to 20,000 persisted chain events, restores Telegram polling offset, and re-subscribes open position mints. Inspect `/health`, `/status`, `/rpc/health`, and authenticated `/providers/health`. A disconnected crawler or failed mandatory risk provider means the data is unavailable; do not treat it as safe.

Use `/orders` to inspect ambiguous order states. In this release, live mode is locked off and new positions are paper positions; do not copy historical or imported `mode=live` records into a claim of current live execution. Restart tests verify local persistence, not production failover or PostgreSQL crash recovery.

## Telegram controls

Configure `TELEGRAM_BOT_TOKEN`, allowed chat IDs, and (for group chats) allowed user IDs through the local setup UI. All commands are restricted to the configured chat/user allowlist and command rate bounds. Read commands include `/status`, `/scanner`, `/top`, `/missed`, `/risks`, `/positions`, `/portfolio`, `/performance`, `/strategies`, `/wallets`, and `/killlist`; `/start` returns the button keyboard. State-changing commands require `CONFIRM` where specified. A real deployment-status report was delivered to the configured chat on 25 November 2026; inbound handling and scheduled hourly/daily deliveries were not independently exercised after the final restart.

## Troubleshooting

- **No crawler events:** check DNS/network availability and `/status`; free create/migration streams are separate from the metered trade stream. Reconnect behavior cannot recover events missed while disconnected.
- **Risk entries blocked:** inspect `/opportunities`, `/tokens/{mint}/observations`, `/providers/health`, and risk evidence. Missing mandatory data is supposed to abstain. A Jupiter quote is not sellability proof.
- **HTTP 401/503:** configure `API_CONTROL_TOKEN` and pass the bearer token. Never paste it into logs or a support request.
- **SQLite startup or migration issue:** preserve a copy of the database before experimenting; inspect `schema_migrations` and check a restore copy first.
- **High memory or slow event processing:** the event queue, in-memory market windows, and per-process health/rate-limit state are bounded, but this service has not passed a long-duration production load test.
- **Security alert:** keep the service local, pause paper entry, rotate exposed credentials, preserve logs and DB evidence, and review the source provider's account activity.

## Current deployment boundary

The complete automated test suite and local static checks pass. A bounded real PumpPortal discovery probe, sampled public RPC/market requests, and localhost launcher smoke check succeeded; provider uptime/coverage, PostgreSQL runtime, Telegram delivery, browser deployment, distributed rate limits, long-duration load, and production backup restoration remain unverified. `pip-audit` reported no known third-party issues but skipped the local project package. Paper returns from this code are simulation outputs, not evidence of a profitable live strategy.

## 25 November 2026 audit addendum

The current requirement-by-requirement verification is maintained in [FINAL_AUTONOMOUS_INTELLIGENCE_PROFITABILITY_AUDIT.md](../FINAL_AUTONOMOUS_INTELLIGENCE_PROFITABILITY_AUDIT.md). The live process has a verified SQLite backup, receives read-only PumpPortal events, and is covered by 210 automated tests plus Windows PowerShell 5.1 process-identity and manual process-identity checks. No local recovery task is installed or supported. Live trading remains disabled; strict paper remains paused, with no strategy signals or positions. Current provider health and research counts should be taken from the authenticated live endpoints rather than the historical snapshots above.
