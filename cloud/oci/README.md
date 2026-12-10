# OCI Always Free deployment preparation

This is a deployment target for the existing HAISE application, not a replacement project. It is not deployed yet. The local HAISE service, database, artifacts, backups, and credentials remain authoritative until a cloud copy has been imported and independently verified.

## Resource envelope and limits

The proposed target is one Ubuntu OCI Ampere A1 instance in the account's home region, limited to 2 OCPUs and 12 GiB RAM, with at most 200 GB total boot plus block storage. The current project footprint is about 42.6 GB, including about 34.6 GB of old SQLite backups, so a 150 GB data volume plus the smallest eligible boot volume leaves room for growth while staying inside the documented storage allowance.

OCI may reclaim an Always Free instance when its 7-day 95th-percentile CPU, network, and (for A1) memory utilization are all below 20%. Therefore this is a $0-capacity option, not an uptime guarantee. If continuous availability is mandatory, this free tier may not satisfy the requirement. Account enrollment usually requires phone/card verification and may place a temporary card authorization hold. Do not upgrade the account or provision resources without an Always Free eligible label.

The VM must have a hostname with valid public DNS so Caddy can obtain HTTPS certificates. The application port remains private to the Compose network; only ports 80/443 are public. Restrict SSH at the cloud firewall to an administrator source IP, or use the OCI browser console. Do not expose SQLite, Uvicorn port 8000, or the Docker socket publicly.

## Data layout

- `/srv/haise/state/haise.db`: imported SQLite database and its persistent control state.
- `/srv/haise/ml_lab/`: pinned datasets, model artifacts, research marks, and training history.
- `/srv/haise/caddy-data` and `/srv/haise/caddy-config`: TLS certificate state.
- `/etc/haise/runtime.env`: secret-bearing application environment; mode `0600`, owned by root. Never add this file to the source tree, logs, or migration manifest.
- `/etc/haise/edge.env`: only `PUBLIC_HOSTNAME=<validated DNS name>`; mode `0600`.

The cloud service hard-overrides `LIVE_TRADING_ENABLED=false`, uses one SQLite writer, rotates Docker logs, and keeps market-data/training outputs on persistent storage. It installs the existing Python app and its optional bounded ML dependencies from `pyproject.toml`; the ML runtime path matches the existing `ml_runtime` launcher. No database migration or local process shutdown should occur until the cloud copy passes integrity and restart-recovery checks.

## Required migration sequence

1. Create an OCI account and confirm the home region and Always Free resource quotas. Do not upgrade to a paid account.
2. Provision only the A1 and block-volume resources described above, then create a DNS hostname and HTTPS route.
3. Transfer the existing source, the entire `outputs/ml_lab` tree, all approved backups, and a transaction-consistent SQLite snapshot over an authenticated encrypted channel. Keep `.env` separate from source and set it on the VM with restrictive permissions.
4. Compare SHA-256 manifests, run SQLite `integrity_check` on the imported snapshot, compare model/dataset manifests and row counts, start cloud HAISE, and verify authenticated dashboard/Telegram/provider and research recovery.
5. Observe cloud event persistence and scheduled learning on the cloud service. Only after these checks should the local service be gracefully stopped. Do not delete any local files until a separate approval of the exact cleanup list.

No commands in this folder create an account, charge a card, delete local data, install a watchdog, or start live trading.
