# Windows 11 quick start

Run these commands from PowerShell in the existing HAISE project directory:

```powershell
Set-Location 'C:\Users\shish\Documents\Codex\2026-11-22\haise-ai-hunter-pro-complete-autonomous'
.\install_windows.ps1
.\start_windows.ps1
```

The installer requires Python 3.12 or newer and installs the existing project into `.venv`. It does not overwrite `.env`; if no `.env` exists, it copies the safe example and creates a random `API_CONTROL_TOKEN`. It does not create or request any wallet credential. Dependency installation may need internet access.

To check PowerShell script syntax, cryptographic token conversion, and installer encoding without changing project files, run `.\install_windows.ps1 -CheckOnly`.

The launcher runs a hidden local service on `http://127.0.0.1:8000/`. It forces `LIVE_TRADING_ENABLED=false`, paper mode on, the metered PumpPortal trade stream off, `SOLANA_KEYPAIR_JSON` empty, and localhost binding. It opens the dashboard in the default browser. If PowerShell blocks the script, a current-shell-only option is `Set-ExecutionPolicy -Scope Process Bypass`; do not change the machine-wide policy for this project.

Connect the dashboard by placing the local token on the clipboard without printing it:

```powershell
$tokenLine = Get-Content .env | Where-Object { $_ -match '^API_CONTROL_TOKEN=' } | Select-Object -First 1
$tokenLine.Substring('API_CONTROL_TOKEN='.Length) | Set-Clipboard
Remove-Variable tokenLine
```

Paste it into the dashboard password field. Do not paste the token into logs, chats or screenshots.

The Windows launcher uses `.env` as the control-token source ahead of an inherited shell value, restores the parent shell's prior token, and verifies authenticated `/configuration` before reporting startup success. A running build applies a changed `.env` token on its next authenticated request. The shutdown script tries the process token and `.env` token without logging either; if a legacy process still has a different token, it asks for that active token with hidden input. If authentication still fails, it leaves the service running. `restart_windows.ps1` will not start a second instance unless graceful shutdown succeeds.

The dashboard never stores the token in browser storage. Read-only status and health endpoints do not require it. Authenticated controls and intelligence endpoints do.

Useful operations:

```powershell
.\status_windows.ps1
.\run_tests_windows.ps1 -WithLint
.\backup_windows.ps1
.\restart_windows.ps1
.\stop_windows.ps1
```

`status_windows.ps1` checks the port listener and its HAISE identity; it does not trust a PID file by itself. Startup refuses an unidentified listener. A verified `.runtime\haise-<port>.pid` JSON record keeps the Uvicorn listener/server PID separate from its Python launcher PID and includes the active database path. Previous PID records are retained as `.previous.*` or `.archive.*` files. If a responsive current-version instance has a stale PID record, run `.epair_windows_pid.ps1 -Port 8000` after checking its status. The repair requires the health PID, OS listener, authenticated process identity, and storage path to agree; it refuses old or unresponsive instances without changing the record. Start, stop, restart, and metadata repair are serialized per project and port, and the SQLite lock prevents a second current-version process from opening the same database.

Run the disposable Windows PowerShell 5.1 lifecycle regression check with:

```powershell
.\tools\windows_lifecycle_smoke.ps1
```

The lifecycle smoke also checks launcher/listener PID separation, PID reuse, and a TCP listener that accepts but never answers health. The HTTP health probe is capped at 1.2 seconds; provider-monitor tasks have hard async deadlines and cannot wait indefinitely on external providers.

If a legacy process rejects the current and inherited tokens, `stop_windows.ps1` requests the older token through hidden input. If that token is irretrievable, first verify the actual database path in the PID record. The exceptional `recover_windows.ps1` path pauses paper entries, makes a consistent SQLite backup, and requires typing the exact verified PID phrase before stopping only that HAISE process. It refuses when process identity or database provenance cannot be verified. Do not guess the database path for a legacy PID record; supply `-DatabasePath` only after confirming it.

Graceful stop saves the pause flag. After a restart, connect the dashboard and select **Resume** if you want paper entries to continue. The default strategy is `PAPER_ENTRY_STRATEGY=disabled`; discovery and risk checks can run without creating paper positions. To select one paper strategy, edit `.env` while stopped and restart. Mandatory evidence and portfolio gates still apply, and an unconfigured risk provider means candidates remain blocked.

Backups are created under `backups\` and are ignored by Git. Restore into a fresh path and validate it before changing `DATABASE_URL`:

```powershell
.\stop_windows.ps1
.\restore_windows.ps1 -Backup .\backups\haise-YYYYMMDD-HHMMSS.sqlite3 -OutputPath .\work\recovered.sqlite3
```

For foreground troubleshooting, run `.\start_windows.ps1 -Foreground` and press Ctrl+C. Current provider reachability is not guaranteed; check the dashboard provider-health section and the newest `.runtime\haise-8000-*.err.log`. New launches create timestamped logs so previous diagnostics are preserved. Current code does not use live SOL or sign or broadcast a transaction.
