# HAISE cloud migration: preparation status

**Status as of 2026-11-26: BLOCKED before cloud provisioning. No cloud resources were created and no files or credentials were transferred.** The existing local installation remains the only verified instance.

## Current local state

- Active SQLite database: `haise.db` in the project root, 4,471,959,552 bytes, with a 75,705,032-byte WAL. Do not copy only the main file while the service is running.
- Research/model tree: `outputs/ml_lab`, 2,667,498,778 bytes.
- SQLite backups: 41 files, 37,175,967,744 bytes (34.62 GiB).
- Current C: free space: 31,891,791,872 bytes (29.70 GiB), below the requested 30 GiB floor.
- Local `http://127.0.0.1:8000/health` returned HTTP 200 at the end of this preparation. It has not been stopped because cloud state is not yet verified.
- `.env` contains local credentials. Its values were not printed or copied. `LIVE_TRADING_ENABLED=false` is set in the local configuration.
- No local backup was deleted, no database was vacuumed, and no watchdog or scheduled recovery task was installed.

## Preparation completed

- Added an OCI Compose target with the existing FastAPI app, persistent SQLite/data/model/backup mounts, internal-only Uvicorn, HTTPS reverse proxy, log rotation, health checks, and an explicit `LIVE_TRADING_ENABLED=false` override.
- Added `Dockerfile.cloud`, which installs the app and bounded ML dependencies and places the existing ML subprocess environment at the path expected by `ml_runtime`.
- Added `.dockerignore` so backups, SQLite files, credentials, caches, and datasets are never sent in a Docker build context.
- Added `HAISE_ML_DATABASE_PATH` support. This is required because the current cloud persistent DB path is `/data/haise.db`, while the previous ML subprocess only accepted `<project>/haise.db`; without this fix, cloud forward learning would silently exit.
- Added a 30 GiB free-space floor plus a 5 GiB research scratch reserve. Dataset downloads stop if they would cross 30 GiB free. Training, refresh, and preprocessing are refused below 35 GiB free.
- Verified the guard in the actual isolated ML Python environment: refresh reports `deferred_low_storage`; direct training and preprocessing exit before doing the work. No new download or training ran.
- Added a preparation guide at [cloud/oci/README.md](cloud/oci/README.md).

## Verification completed

- Full local test suite: **240 passed**.
- Ruff on changed Python files: passed; formatting check: passed.
- OCI Compose YAML parsed, and the paper-only override was asserted.
- Local health endpoint: HTTP 200.

## Not verified / not done

- Cloud account, VM, DNS/HTTPS, deployment, data transfer, remote SQLite integrity, Telegram delivery, cloud restart recovery, and cloud browser access: **not performed**.
- Docker is not installed, so the image could not be built or run locally.
- No AWS/Azure/GCP/OCI/Fly/Render credentials or cloud CLI are configured, and the project has no Git remote. The project’s `.env` remains local.
- The all-backup SQLite integrity scan was interrupted after it proved too slow for this preparation window. No result was inferred from that incomplete scan.
- The React frontend has not been created; the existing dashboard remains the current UI.

## $0 hosting assessment

OCI Always Free is the closest fit found for the current footprint: up to 2 OCPUs / 12 GiB on A1 and 200 GB total boot plus block-volume storage. The current 42.6 GB installation fits by capacity. OCI can reclaim an Always Free VM if its 7-day 95th-percentile CPU, network, and A1 memory utilization are all below 20%, so it does not guarantee uninterrupted operation. Its signup process usually requires card verification and may place a temporary authorization hold; Oracle states the card is not charged unless the account is upgraded. See [Always Free resource limits](https://docs.oracle.com/en-us/iaas/Content/FreeTier/freetier_topic-Always_Free_Resources.htm) and [OCI signup requirements](https://docs.oracle.com/en-us/iaas/Content/GSG/Tasks/signingup_topic_Sign_Up_for_Free_Oracle_Cloud_Promotion.htm).

Other examined free options do not meet this use: Render free web services spin down and have ephemeral filesystems, while Fly.io’s current $5/month allowance is smaller than a 64 GB persistent volume at its published volume rate, before compute. See [Render Free limits](https://render.com/docs/free) and [Fly pricing](https://fly.io/docs/about/pricing/).

## Blocking input

To continue without charges, the account owner must create or sign in to an OCI account, choose its home region, and leave an authenticated OCI Console browser session available. Do not send a password, private key, card number, `.env`, or API token in chat. The A1 reclaim risk and signup verification hold must be acceptable; otherwise a reliable always-on deployment requires a paid plan, which has not been authorized. A public hostname is also needed for HTTPS; an existing domain can be used, or a free IP-derived DNS hostname can be considered with its third-party DNS dependency disclosed.

Until that blocker is cleared, HAISE cannot be truthfully described as cloud-hosted or independent of the laptop. The local instance and all data remain preserved.
