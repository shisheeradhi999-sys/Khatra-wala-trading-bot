# Windows shutdown authentication remediation

## Final deployment reconciliation — 24 November 2026

The earlier reported processes were absent in this execution session, so no old process was killed or assumed to own the database. Stale PID metadata was safely archived, the root SQLite database was backed up before launch, and one HAISE instance was then started on port 8000. The current listener is verified as PID `26108`; the active database is the project-root `haise.db`. The PID record matches the verified listener. Port 8018 is stopped with no listener or PID record. Authenticated health/storage checks and `.env` token-match diagnostics passed. The instance remains paper-only with live trading disabled. The 15-minute stability run completed successfully; see [Final Completion Report](FINAL_COMPLETION_REPORT.md) for database and provider evidence. The service was left running.

## Historical pre-deployment follow-up: dashboard 401 diagnostics

- The dashboard sends the entered value as `Authorization: Bearer …`; it keeps the value in page memory and does not use browser storage. The API requires the Bearer scheme and compares token contents with `hmac.compare_digest`. Thus a 401 means the specific running process rejected the submitted token; it does not establish that the user changed `.env`.
- `ControlTokenResolver` detects a `.env` rotation after process startup. A distinct startup case is possible when the process environment overrides `.env` at launch: the resolver then uses the loaded setting until `.env` changes. The new `/health.control_auth` object reports only configuration booleans, never either token, so an updated dashboard can distinguish a loaded-setting/file mismatch.
- Dashboard API requests now time out after 10 seconds, health-based 401 diagnosis is bounded to 2 seconds, and automatic refreshes cannot overlap. Timed-out control requests are reported as uncertain; the UI tells the operator to check state before retrying.
- A read-only request to port 8000 `/portfolio` using the current project `.env` token returned HTTP 401; its response body was suppressed. This confirms that the responding endpoint rejected the current file token, but does not establish what token it accepts or prove which process owns the port. The endpoint's `/health` response lacks current identity/auth diagnostics. Port 8018's `/portfolio` request timed out. No secret was printed or regenerated. No running server was restarted. Active database paths remain unknown, so recovery is not safe yet.
- At that pre-deployment checkpoint, **98 tests passed**. Ruff, formatting, compilation, and Node syntax validation passed. A disposable JavaScript harness verified safe 401 guidance. The latest full suite is 103 passed in the deployment report above.

## 24 November 2026 follow-up: confirmed parent/listener mismatch and stalled health

### Read-only findings on the reported services

- Port 8018's PID file contains `25692`; Windows process metadata shows PID 25692 is the project's `.venv\Scripts\python.exe` process and its child PID 15592 is the base Python interpreter. Both command lines contain this project and `--port 8018`; PID 15592 owns the `127.0.0.1:8018` listener. This confirms the Python launcher/child process split. The PID file captured the launcher PID while the child is the Uvicorn listener.
- Port 8000's PID file contains `2132`, which was absent on a later process check. `netstat` identifies listener PID 28444. A read-only HTTP probe returns only `status=ok` and `crawler=reconnecting`; its OpenAPI document lacks the authenticated `/storage` diagnostics and the newer process identity fields. Windows did not expose PID 28444's executable path or command line in this session, so the updated scripts correctly refuse to assert it is this checkout or infer its database path.
- Port 8018's `/health` timed out in a bounded local probe. Its log records startup completion and recurring provider failures, plus one earlier successful health request; it does not contain a Python stack trace explaining the later stall. The current source's provider calls use async clients, and background health/position probe tasks now have hard deadlines. An event-loop lag monitor records recent scheduling delays. These changes make the current build bounded and observable, but they do not establish the cause of the already-running process's hang.
- The two running services do not expose verifiable authenticated storage provenance. No active database path can be safely attributed to either instance from the available health/storage endpoints; the root `haise.db` or another candidate must not be assumed. `status_windows.ps1` and `repair_windows_pid.ps1` were run read-only for both ports. They refused identity verification and SHA-256 checks confirmed both PID files remained unchanged. Neither service was started, stopped, or killed.

### Fixes and verification

- New PID records use separate `process_id`/`listener_pid` (the verified Uvicorn server) and `launcher_pid` fields. A provisional record no longer presents the `Start-Process` wrapper PID as the listener. Startup has a bounded health-probe deadline and leaves the process alone if identity cannot be verified.
- Process details include parent PID and creation time. Parent/child reconciliation requires a live ancestry chain with non-reused PID timing. Status, stop, restart, and recovery target the verified listener/server PID; they never terminate its launcher ancestor automatically.
- PID updates retain the replaced record as `.previous.*`; stale or stopped records are archived as `.archive.*`. `repair_windows_pid.ps1` backs up the prior metadata and updates it only when the OS listener, HAISE health identity, authenticated process identity, and database path agree.
- Health requests from Windows scripts have a 1.2-second deadline. Read-only provider probes are wrapped in async deadlines; the health handler itself does not call external providers. The bounded health-monitor regression test simulates providers that never return.
- The full Python suite passes **98 tests**. Ruff lint/format and `compileall` pass. Windows PowerShell 5.1 check-only parsed 12 root scripts. The disposable PowerShell 5.1 lifecycle smoke passed parent/listener PID separation, PID-reuse rejection, stalled-health refusal, no-overwrite repair, duplicate-start refusal, same-SQLite exclusion, authenticated restart/persistence, HTTP 401 safety, and graceful shutdown.

### Exact current limitation

The 8018 process can only be reconciled safely after its health endpoint responds with the current identity/storage diagnostics, or after an operator independently verifies its active SQLite path for the explicit recovery procedure. The 8000 process similarly requires verifiable process identity and active storage provenance. Do not run a second instance against either database until those paths are confirmed. No automatic termination was attempted.

### PowerShell checks for the two current ports

Run these first. The repair commands are fail-closed: with the currently observed legacy/unresponsive responses they report why they cannot repair, and they leave the PID files and processes unchanged.

```powershell
Set-Location 'C:\Users\shish\Documents\Codex\2026-11-22\haise-ai-hunter-pro-complete-autonomous'
.\status_windows.ps1 -Port 8000
.\status_windows.ps1 -Port 8018
Get-NetTCPConnection -State Listen -LocalPort 8000,8018 -ErrorAction SilentlyContinue |
    Select-Object LocalAddress, LocalPort, OwningProcess
netstat -ano -p tcp | Select-String ':8000\s|:8018\s'
foreach ($id in @(2132, 28444, 25692, 15592)) {
    $p = Get-CimInstance Win32_Process -Filter "ProcessId = $id" -ErrorAction SilentlyContinue
    if ($p) {
        $cmd = [string]$p.CommandLine
        [pscustomobject]@{
            PID = $p.ProcessId
            ParentPID = $p.ParentProcessId
            Executable = if ($p.ExecutablePath) { Split-Path -Leaf $p.ExecutablePath } else { 'unavailable' }
            IsProjectCommand = [bool]($cmd -match 'haise-ai-hunter-pro-complete-autonomous')
            IsUvicornApp = [bool]($cmd -match 'haise_hunter\.api:app')
            Port8000 = [bool]($cmd -match '--port\s+8000(?:\s|$)')
            Port8018 = [bool]($cmd -match '--port\s+8018(?:\s|$)')
        }
    }
}
.\repair_windows_pid.ps1 -Port 8000
.\repair_windows_pid.ps1 -Port 8018
```

Only run `.\repair_windows_pid.ps1` again after that port's `/health` exposes the current HAISE identity and authenticated `/storage` returns the active absolute database path. For a healthy, verified instance, use `.\stop_windows.ps1 -Port <port>` and then `.\start_windows.ps1 -Port <port> -NoBrowser`; do not start another instance while either current listener remains unverified. The current 8018 process is not eligible for automated recovery because health and storage provenance are unavailable.

## 24 November 2026 continuation: PID ownership, restart, and token recovery

This section supersedes the earlier lifecycle-test totals below. It records the current check of the user's reported PID/port issue, the repaired scripts, and the latest validation.

### Confirmed findings

- The original `start_windows.ps1`, `stop_windows.ps1`, `restart_windows.ps1`, and `status_windows.ps1` still used the old PID-file flow and did not call the newer shared lifecycle helper. Startup could therefore trust stale/reused PID records, and stop/status did not consistently reconcile the OS port owner with the HAISE instance.
- In a disposable Windows PowerShell 5.1 run, `Start-Process` returned a launcher PID different from Uvicorn's health PID. The actual process image was the Python base executable used by the project's virtual environment, while this managed shell denied command-line inspection. Identity checks now resolve both executable paths through the exact project venv Python and require the process PID, HAISE service name, project fingerprint, health response, and command-line route/port where Windows exposes the command line.
- The reported PIDs `25692` and `28444`, plus the stale project PID `2132`, were not running in this execution session. Ports 8000 and 8018 returned no row in `Get-NetTCPConnection` or `netstat`; direct local bind probes said they were unavailable but could not reveal an owner. The provided `netsh` excluded-port query was unavailable in this managed Windows shell. The original PC's port owner/reservation is therefore still unverified; no process was terminated.
- The previous project-root database mismatch remains unresolved for the old service: the configured project database is the absolute root `haise.db` and it currently passes SQLite `quick_check` with zero `positions` rows; `.runtime/windows-auth-lifecycle-test.db` is a separate fixture with one row. No active HAISE server was available to ask for its actual database path. The prior API's one-position response cannot be attributed to the root file.
- The user's reported PumpPortal `HTTP 502` was not reproduced here because this execution environment failed DNS before the WebSocket handshake. A 502 alone does not identify whether PumpPortal, its upstream gateway, or a network intermediary generated it.

### Changes and verification

- Replaced all four lifecycle entry points with calls to `windows_lifecycle.ps1`; added a per-project/per-port Windows mutex, listener lookup through `Get-NetTCPConnection` and `netstat`, a bind-availability fallback, atomic JSON PID records, process/project identity checks, authenticated storage probes, and parent-environment restoration. An unidentified port owner causes a fail-closed refusal. No script force-stops a process after auth failure.
- PID records now include the verified Uvicorn PID, process instance, project fingerprint, executable, and active database path/file identity. `/health` returns startup and process identity; authenticated `/storage` returns the database path, identity, and position count.
- Added a cross-process SQLite instance lock. A second disposable HAISE process pointing to the same DB failed startup with the lock error; the first process continued and stopped gracefully.
- Added `recover_windows.ps1` as a manual last resort for a legacy server whose accepted token cannot be recovered. It requires verified HAISE identity and an exact database path, persists `paused=true`, makes an online SQLite backup, then requires the operator to type the exact verified PID phrase before stopping only that process handle. It was parser-checked but intentionally not exercised against a live service. If the active DB path cannot be established, it refuses.
- Added `tools/windows_lifecycle_smoke.ps1`. Under Windows PowerShell 5.1 it verified unrelated port conflict refusal, reused and stale PID handling, authenticated start, wrong-token HTTP 401 without shutdown, duplicate-start reuse, rejection of a second same-database instance, token fallback during authenticated restart, exact disposable DB path, marker-row persistence, environment restoration, and graceful stops. The test uses only a temporary SQLite DB and local loopback traffic.
- At the prior 24 November checkpoint, Python suite: **94 passed**. Later Windows follow-up recorded **96 passed**; the latest auth/UI follow-up supersedes both with **98 passed**. Ruff check/format and compilation pass; Windows PowerShell 5.1 parsed 12 root scripts.

### Safe Windows commands

```powershell
Set-Location 'C:\Users\shish\Documents\Codex\2026-11-22\haise-ai-hunter-pro-complete-autonomous'
.\status_windows.ps1 -Port 8000
```

If status says the port is unavailable but the owner PID is unknown, inspect the listener on the user's Windows machine before starting another copy:

```powershell
Get-NetTCPConnection -State Listen -LocalPort 8000 -ErrorAction SilentlyContinue |
    Select-Object LocalAddress, LocalPort, OwningProcess
netstat -ano -p tcp | Select-String ':8000\s'
foreach ($id in @(25692, 28444)) {
    Get-Process -Id $id -ErrorAction SilentlyContinue | Select-Object Id, ProcessName, Path
    $p = Get-CimInstance Win32_Process -Filter "ProcessId = $id" -ErrorAction SilentlyContinue
    if ($p) {
        $cmd = [string]$p.CommandLine
        [pscustomobject]@{
            PID = $p.ProcessId
            ParentPID = $p.ParentProcessId
            Executable = if ($p.ExecutablePath) { Split-Path -Leaf $p.ExecutablePath } else { 'unavailable' }
            IsProjectCommand = [bool]($cmd -match 'haise-ai-hunter-pro-complete-autonomous')
            IsUvicornApp = [bool]($cmd -match 'haise_hunter\.api:app')
        }
    }
}
netsh interface ipv4 show excludedportrange protocol=tcp
```

Do not stop a PID unless its executable, command line, HAISE health PID, project fingerprint, and port match this project. If port 8000 is free, use `.\start_windows.ps1 -Port 8000 -NoBrowser`. If it is unavailable, choose a free port only after `.\status_windows.ps1 -Port 8018`; the launcher still refuses unidentified owners.

Normal shutdown/restart:

```powershell
.\stop_windows.ps1 -Port 8000
.\restart_windows.ps1 -Port 8000 -NoBrowser
```

If a legacy process rejects every configured token, `stop_windows.ps1` offers hidden input for the token that process currently accepts. If that token is lost, first verify the active DB path in `.runtime\haise-8000.pid` or obtain it from the instance operator. Then run `.\recover_windows.ps1 -Port 8000 -BackupPath .\backups\pre-recovery.sqlite3` (add `-DatabasePath 'C:\exact\active\haise.db'` only when a legacy PID record has no database path). The recovery script pauses paper entries and creates a consistent backup before asking for the exact PID confirmation. Do not run it if the database path is unknown.

All tests remained read-only or paper-only. `LIVE_TRADING_ENABLED=false`; no wallet key, real SOL, signing, or transaction broadcast was used.

**Date:** 24 November 2026  
**Safety:** `LIVE_TRADING_ENABLED=false`; no wallet key, live transaction, or real SOL was used.

## Urgent live-environment follow-up

- Port 8000 had no listening socket. `.runtime/haise-8000.pid` referred to a stopped process, and no Python service process was visible. CIM command-line inspection was denied by the local environment, so no process was stopped based on an unverified PID.
- The current PowerShell process had no inherited `API_CONTROL_TOKEN`; `.env` contained a configured token. The protected probe could not reach a server on port 8000, so no running process was available for comparison with `.env`. The old in-memory token cannot be recovered from a stopped process.
- Launching on port 8000 failed with Windows `WinError 10048`. `Get-NetTCPConnection` and `netstat -ano` did not identify a listener or owner. This bind conflict/reservation remains unresolved; no unrelated process was stopped.
- A local run on port 8018 authenticated `/portfolio` using the current `.env` token and completed a graceful restart. The API returned one paper position before and after. However, after the tool command ended, later checks found no listener and a stopped PID. A read-only `PRAGMA quick_check` of the project-root `haise.db` returned `ok` but found zero rows in `positions`; a separate runtime test fixture contains one row. The API/database provenance mismatch is unresolved, so persistence of that API-reported row in the project-root DB is not claimed.
- A separate Windows PowerShell 5.1 regression run on disposable port 8021 passed the authenticated startup probe, authenticated `/portfolio`, graceful restart, post-restart authentication, and graceful stop.
- Startup logs recorded PumpPortal DNS/handshake failures and Solana RPC, DexScreener, and Jupiter probe failures. API health can pass without fresh external market data; fresh market data was not verified.
- The managed command environment did not keep the detached app process available across later command invocations. No HAISE service is currently verified as running from this environment.
## Diagnosis

`/portfolio` and `/control/shutdown` are both protected by the same Bearer-token middleware. The application loads settings at process startup, so a legacy process can keep accepting the pre-rotation token after `API_CONTROL_TOKEN` changes in `.env`. The previous Windows shutdown flow also preferred an inherited PowerShell `API_CONTROL_TOKEN` and only consulted `.env` when the inherited value was absent. After rotation, that allowed the dashboard, service process, and shutdown script to hold different tokens; the resulting HTTP 401 was expected authentication behavior.

The dashboard keeps its entered token in page memory, so an already-open page can also continue sending the old token until it is refreshed and authenticated again. The exact token accepted by the user's earlier service cannot be determined from this workspace: port 8000 has no listener and its recorded PID is stopped. The authenticated probe did not reach an HTTP server. Therefore the code-level mismatch is verified, while the precise token held by the previously running desktop process is not independently observable here.

## Changes made

- Added `ControlTokenResolver` so the updated API process notices a changed `.env` token on the next protected request. It never logs the token.
- Added a shared Windows PowerShell token loader that reads inherited and `.env` values without outputting them, and a hidden secure-input prompt for an older service whose active token no longer matches either source.
- Updated `start_windows.ps1` to prefer `.env`, pass that token to the child, restore the parent environment, and verify authenticated `/configuration` before reporting success.
- Updated `stop_windows.ps1` to try configured token candidates, identify HTTP 401, then offer hidden input for a legacy token. It verifies that the endpoint confirmed both shutdown and pause, waits for graceful process exit, and never force-kills the service.
- Updated `restart_windows.ps1` so it starts a replacement only after graceful shutdown succeeds. `-NoPrompt` is available for non-interactive operation; in that mode a mismatch safely fails and leaves the service running.
- Updated the Windows quick-start guidance.

The automated lifecycle checks used disposable SQLite databases. The urgent live run did not reset or delete project data. The API reported one position across restart, but the project-root SQLite file later showed zero rows; runtime database provenance remains unresolved.

## Verification performed

| Check | Result |
| --- | --- |
| Complete automated test suite | **89 passed at this earlier checkpoint; superseded by 98 passed on 24 November 2026** |
| Ruff lint | **Passed** |
| Ruff formatting check | **50 files already formatted** |
| Python compilation (`src`, `tests`) | **Passed** |
| Windows PowerShell 5.1 parse of start/stop/restart/helper scripts | **Passed** |
| Windows PowerShell 5.1 token loader | **Loaded candidate(s); values suppressed** |
| Disposable local startup and authenticated `/portfolio` | **Passed** |
| Disposable authenticated graceful restart and post-restart `/portfolio` | **Passed** |
| Windows PowerShell 5.1 lifecycle: authenticated startup probe, `/portfolio`, restart, re-authentication, stop | **Passed** |
| Disposable graceful stop; pause confirmation | **Passed** |
| Launcher restores caller's pre-existing token environment | **Passed** |
| Live trading remains disabled during lifecycle test | **Passed** |
| Token mismatch/HTTP 401 leaves service running; later matching-token graceful stop | **Passed in the prior disposable mismatch probe for this task** |

Automated lifecycle instances ran on ports 8018, 8020, and 8021 using disposable SQLite databases, then stopped cleanly. Ports 8020 and 8021 were exercised under Windows PowerShell 5.1. In the urgent API test, port 8018 authenticated and restarted gracefully during the command; subsequent tool calls found no listener. Its API reported one position before and after, but the project-root database inspection did not match, so existing-position persistence remains unverified.

## Launch and use on the Windows host

The managed command environment did not keep its detached child process available across tool calls, so no service is currently verified running from that environment. On the Windows host, launch from PowerShell with:

```powershell
Set-Location 'C:\Users\shish\Documents\Codex\2026-11-22\haise-ai-hunter-pro-complete-autonomous'
.\status_windows.ps1 -Port 8000
.\start_windows.ps1 -Port 8018 -NoBrowser
.\status_windows.ps1 -Port 8018
Start-Process 'http://127.0.0.1:8018/'
```

Port 8018 avoids the unresolved 8000 bind error seen here. The launcher now tests authenticated `/configuration` before claiming startup succeeded. Authenticate the dashboard with the current `.env` token. Copy it without displaying it in the terminal:

```powershell
$tokenLine = Get-Content .env | Where-Object { $_ -match '^API_CONTROL_TOKEN=' } | Select-Object -First 1
$tokenLine.Substring('API_CONTROL_TOKEN='.Length) | Set-Clipboard
Remove-Variable tokenLine
```

To gracefully stop or restart on port 8018:

```powershell
.\stop_windows.ps1 -Port 8018
.\restart_windows.ps1 -Port 8018 -NoBrowser
```

If shutdown authentication fails, the script leaves the service running and does not force-kill it. Port 8000 failed with `WinError 10048` and no owner was identified. Do not terminate any process based only on that error. Before moving back to port 8000, identify the port owner/reservation, stop port 8018 gracefully to avoid two processes sharing a database, then run `.\start_windows.ps1 -Port 8000`.

Paper entries remain paused after graceful shutdown until explicitly resumed. No live transaction is enabled.

## Remaining limitations

The former port-8000 process is stopped in this environment; its in-memory token cannot be recovered or compared. A new service accepted the current `.env` token during an in-command test, but no service is verified as running now. Port 8000's `WinError 10048` bind conflict remains unresolved. The root `haise.db` passed `quick_check` and was not reset or deleted, but its position count did not match the API's one-position response; the actual runtime DB provenance needs confirmation before claiming existing-position recovery.
