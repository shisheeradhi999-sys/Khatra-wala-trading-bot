# Installation guide

## Requirements

- Windows 11 and PowerShell.
- Python 3.12 or newer available through `py -3` or `python`.
- Network access for the first package installation and whichever read-only data providers you configure.

## Install the existing project

```powershell
Set-Location 'C:\Users\shish\Documents\Codex\2026-11-22\haise-ai-hunter-pro-complete-autonomous'
.\install_windows.ps1
```

This creates `.venv`, installs the project and development dependencies, and creates `.env` only if it does not already exist. A newly created `.env` gets a random API control token. The installer preserves any existing `.env`; inspect it locally to ensure `LIVE_TRADING_ENABLED=false`, `PAPER_TRADING=true`, and `SOLANA_KEYPAIR_JSON=`. Never add a seed phrase or main-wallet key.

The lower-level manual path is `py -3 -m venv .venv`, `.\.venv\Scripts\python.exe -m pip install -e ".[dev]"`, then copy `.env.example` to `.env` only if `.env` is absent and set a random `API_CONTROL_TOKEN`.

## Run and inspect

Use `WINDOWS_QUICK_START.md` for start, stop, restart, dashboard, paper strategy, tests, backup and restore commands. The standard launcher binds only to loopback, disables live mode and metered trade subscriptions, and never loads signing material.

## Deployment boundary

SQLite is the default and has automated migration and backup/restore coverage. PostgreSQL dependencies and DDL are present, but no PostgreSQL server was available for this validation. Docker is optional for local use and was not available in the validation environment. The service is not production-ready for autonomous live execution.
