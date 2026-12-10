[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)][ValidateRange(1024, 65535)][int]$Port,
    [string]$DatabasePath,
    [string]$BackupPath,
    [switch]$AllowUnresponsiveHealth
)

$ErrorActionPreference = 'Stop'
$repoRoot = [System.IO.Path]::GetFullPath((Split-Path -Parent $MyInvocation.MyCommand.Path))
. (Join-Path $repoRoot 'windows_auth.ps1')
. (Join-Path $repoRoot 'windows_lifecycle.ps1')

if ([Console]::IsInputRedirected) {
    throw 'Emergency recovery requires an interactive PowerShell confirmation; no process was changed.'
}
$pythonExe = Join-Path $repoRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) { throw 'Project Python environment is missing.' }

$listeners = @(Get-HaisePortListeners -Port $Port)
if ($listeners.Count -ne 1) {
    throw "Port $Port did not resolve to exactly one local listener; no process was changed."
}
$observation = Get-HaiseAppObservation -RepoRoot $repoRoot -Port $Port
$manualUnresponsiveRecovery = $false
$processInfo = $null
$serverCreationTime = $null
if (-not $observation.Verified) {
    if (-not $AllowUnresponsiveHealth) {
        throw "HAISE process identity could not be verified ($($observation.Reason)); no process was changed. To consider the separately confirmed legacy recovery path, provide -AllowUnresponsiveHealth and a verified absolute -DatabasePath."
    }
    if (-not $DatabasePath) {
        throw 'Unresponsive-health recovery requires an operator-verified absolute -DatabasePath; no process was changed.'
    }
    $listenerPid = [int]$listeners[0].ProcessId
    if ($listenerPid -le 0) { throw 'The OS listener PID is unavailable; no process was changed.' }
    $processInfo = Get-HaiseProcessDetails -ProcessId $listenerPid
    if (-not (Test-HaiseUnresponsiveServerProcess -Process $processInfo -RepoRoot $repoRoot -Port $Port)) {
        throw 'Unresponsive listener executable, command line, project root, loopback host, module, or port could not be verified; no process was changed.'
    }
    $legacyHealth = Get-HaiseHealthSnapshot -Port $Port
    if ($legacyHealth -and $legacyHealth.service -eq 'haise-ai-hunter-pro' -and
        ([int]$legacyHealth.pid -ne $listenerPid -or
            [string]$legacyHealth.project_fingerprint -ne (Get-HaiseProjectFingerprint -RepoRoot $repoRoot))) {
        throw 'Responsive HAISE identity fields conflict with the OS listener; no process was changed.'
    }
    $observation = [pscustomobject]@{
        Verified=$true
        Reason='operator-confirmed legacy/unresponsive service matched the OS listener command line and project executable'
        Listeners=$listeners
        Health=$legacyHealth
        Process=$processInfo
    }
    $manualUnresponsiveRecovery = $true
    $serverCreationTime = $processInfo.CreationTime
}
$targetPid = if ($manualUnresponsiveRecovery) { [int]$observation.Listeners[0].ProcessId } else { [int]$observation.Health.pid }
$instanceId = if ($observation.Health) { [string]$observation.Health.instance_id } else { $null }
$fingerprint = Get-HaiseProjectFingerprint -RepoRoot $repoRoot
$pidPath = Join-Path $repoRoot ".runtime\haise-$Port.pid"
$record = Read-HaisePidRecord -Path $pidPath
if ($record.project_fingerprint -and $record.project_fingerprint -ne $fingerprint) {
    throw 'PID record belongs to another project; no process was changed.'
}
if ($record.instance_id -and $instanceId -and $record.instance_id -ne $instanceId) {
    throw 'PID record belongs to another application instance; no process was changed.'
}
$recordedPidValue = if ($record.process_id) { $record.process_id } elseif ($record) { $record.launcher_pid } else { $null }
$recordedPid = 0
if ($recordedPidValue -and [int]::TryParse([string]$recordedPidValue, [ref]$recordedPid) -and
    $recordedPid -ne $targetPid) {
    $recordedProcess = Get-HaiseProcessDetails -ProcessId $recordedPid
    if ($recordedProcess -and (Test-HaiseProcessAncestor -AncestorProcessId $recordedPid -DescendantProcessId $targetPid)) {
        Write-Output "PID record PID $recordedPid is a verified launcher ancestor. Only listener/server PID $targetPid can be targeted below."
    }
    elseif ($recordedProcess) {
        Write-Output "PID record PID $recordedPid is not the verified server PID and is not its ancestor. It will be left untouched; recovery targets only verified listener PID $targetPid."
    }
}
if ($record.database_path) {
    $recordDatabasePath = [System.IO.Path]::GetFullPath([string]$record.database_path)
    if ($DatabasePath -and [System.IO.Path]::GetFullPath($DatabasePath) -ine $recordDatabasePath) {
        throw 'Provided database path does not match this instance PID record; no process was changed.'
    }
    $DatabasePath = $recordDatabasePath
}
elseif (-not $DatabasePath) {
    throw 'This legacy PID record has no database provenance. Supply the verified active -DatabasePath; no process was changed.'
}

$DatabasePath = [System.IO.Path]::GetFullPath($DatabasePath)
if (-not (Test-Path -LiteralPath $DatabasePath -PathType Leaf)) {
    throw 'The verified active SQLite database file was not found; no process was changed.'
}
if ($manualUnresponsiveRecovery) {
    $databaseCheck = @'
import sqlite3, sys
from pathlib import Path
from urllib.parse import quote

path = Path(sys.argv[1]).expanduser().resolve(strict=True)
uri = f"file:{quote(path.as_posix(), safe='/:')}?mode=ro"
with sqlite3.connect(uri, uri=True, timeout=2) as db:
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    required = {"system_state", "positions", "trade_orders"}
    if not required.issubset(tables):
        raise SystemExit("database does not have the required HAISE control/position schema")
    if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
        raise SystemExit("database integrity check failed")
'@
    & $pythonExe -c $databaseCheck $DatabasePath
    if ($LASTEXITCODE -ne 0) { throw 'The supplied database failed read-only HAISE schema/integrity verification; no process was changed.' }
    $activeLockPath = Join-Path (Split-Path -Parent $DatabasePath) ('.' + (Split-Path -Leaf $DatabasePath) + '.haise.lock')
    if (Test-Path -LiteralPath $activeLockPath -PathType Leaf) {
        try {
            $lockMetadata = Get-Content -LiteralPath $activeLockPath -Raw | ConvertFrom-Json -ErrorAction Stop
        }
        catch { throw 'A HAISE database lock file exists but its owner could not be verified; no process was changed.' }
        if ([int]$lockMetadata.pid -ne $targetPid) {
            throw "The supplied database lock belongs to PID $($lockMetadata.pid), not verified server PID $targetPid; no process was changed."
        }
    }
}
if (-not $BackupPath) {
    $BackupPath = Join-Path $repoRoot ('.runtime\recovery-backup-{0}-{1}.sqlite3' -f $Port, (Get-Date -Format 'yyyyMMdd-HHmmss'))
}
if (-not [System.IO.Path]::IsPathRooted($BackupPath)) { $BackupPath = Join-Path $repoRoot $BackupPath }
$BackupPath = [System.IO.Path]::GetFullPath($BackupPath)
if ([System.IO.Path]::GetFullPath($DatabasePath) -ieq $BackupPath) {
    throw 'Backup destination must differ from the active database; no process was changed.'
}
if (Test-Path -LiteralPath $BackupPath) { throw 'Backup destination already exists; no file was overwritten and no process was changed.' }
$backupDirectory = Split-Path -Parent $BackupPath
if (-not (Test-Path -LiteralPath $backupDirectory -PathType Container)) {
    New-Item -ItemType Directory -Path $backupDirectory -Force | Out-Null
}

$recordedListenerPid = [int]$listeners[0].ProcessId
if ($recordedListenerPid -gt 0 -and $recordedListenerPid -ne $targetPid) {
    throw 'The OS listener PID differs from the verified HAISE process PID; no process was changed.'
}
$processInfo = Get-HaiseProcessDetails -ProcessId $targetPid
if ($manualUnresponsiveRecovery) {
    if (-not (Test-HaiseUnresponsiveServerProcess -Process $processInfo -RepoRoot $repoRoot -Port $Port)) {
        throw 'Unresponsive listener identity checks failed; no process was changed.'
    }
}
elseif (-not (Test-HaiseProcessIdentity -Process $processInfo -Health $observation.Health -RepoRoot $repoRoot -Port $Port)) {
    throw 'Executable, process, or project identity checks failed; no process was changed.'
}
$serverCreationTime = if ($serverCreationTime) { $serverCreationTime } else { $processInfo.CreationTime }

Write-Output "Verified HAISE instance: PID $targetPid, port $Port, instance $instanceId."
Write-Output "Database to preserve: $DatabasePath"
Write-Output "Backup destination: $BackupPath"
Write-Output 'Pausing paper entries in the verified SQLite database before taking the backup.'
$pauseProgram = @'
import asyncio
from haise_hunter.control import get_flag, set_flag
from haise_hunter.database import close_database

async def main():
    await set_flag("paused", True)
    if not await get_flag("paused"):
        raise RuntimeError("pause state did not persist")
    await close_database()

asyncio.run(main())
'@
$previousDatabaseUrl = [Environment]::GetEnvironmentVariable('DATABASE_URL', 'Process')
$activeDatabaseUrl = 'sqlite+aiosqlite:///' + $DatabasePath.Replace('\', '/')
try {
    [Environment]::SetEnvironmentVariable('DATABASE_URL', $activeDatabaseUrl, 'Process')
    & $pythonExe -c $pauseProgram
    if ($LASTEXITCODE -ne 0) { throw 'Could not persist paused state; the service was not stopped.' }
}
finally {
    [Environment]::SetEnvironmentVariable('DATABASE_URL', $previousDatabaseUrl, 'Process')
    $pauseProgram = $null
}

Write-Output 'The service remains running and paused while SQLite creates a consistent online backup.'
Push-Location $repoRoot
try {
    & $pythonExe -m haise_hunter.database_maintenance backup $DatabasePath $BackupPath
    if ($LASTEXITCODE -ne 0 -or -not (Test-Path -LiteralPath $BackupPath -PathType Leaf)) {
        throw 'SQLite online backup failed; the service was not stopped.'
    }
}
finally { Pop-Location }

$confirmedText = if ($manualUnresponsiveRecovery) {
    "STOP HAISE PID $targetPid DATABASE $DatabasePath"
}
else { "STOP HAISE PID $targetPid" }
Write-Output 'Review the verified PID and database path above. This is an emergency force-stop only after the backup.'
$confirmation = Read-Host -Prompt "Type exactly '$confirmedText' to stop only this verified HAISE process"
if ($confirmation -cne $confirmedText) {
    throw "Confirmation did not match. Backup is preserved at $BackupPath; service was not stopped."
}

if ($manualUnresponsiveRecovery) {
    $finalListeners = @(Get-HaisePortListeners -Port $Port)
    $finalProcessInfo = Get-HaiseProcessDetails -ProcessId $targetPid
    if ($finalListeners.Count -ne 1 -or [int]$finalListeners[0].ProcessId -ne $targetPid -or
        -not (Test-HaiseUnresponsiveServerProcess -Process $finalProcessInfo -RepoRoot $repoRoot -Port $Port) -or
        -not $finalProcessInfo.CreationTime -or [DateTime]$finalProcessInfo.CreationTime -ne [DateTime]$serverCreationTime) {
        throw "Listener/process identity changed after backup; backup is preserved at $BackupPath and no process was stopped."
    }
}
else {
    $finalObservation = Get-HaiseAppObservation -RepoRoot $repoRoot -Port $Port
    if (-not $finalObservation.Verified -or
        [int]$finalObservation.Health.pid -ne $targetPid -or
        [string]$finalObservation.Health.instance_id -ne $instanceId -or
        [string]$finalObservation.Health.project_fingerprint -ne $fingerprint) {
        throw "HAISE identity changed after backup; backup is preserved at $BackupPath and no process was stopped."
    }
    $finalProcessInfo = Get-HaiseProcessDetails -ProcessId $targetPid
    if (-not (Test-HaiseProcessIdentity -Process $finalProcessInfo -Health $finalObservation.Health -RepoRoot $repoRoot -Port $Port)) {
        throw "Process identity changed after backup; backup is preserved at $BackupPath and no process was stopped."
    }
}
$processHandle = [System.Diagnostics.Process]::GetProcessById($targetPid)

try {
    $processHandle.Kill()
    if (-not $processHandle.WaitForExit(15000)) {
        throw "Verified PID $targetPid did not exit. Backup is preserved at $BackupPath. No other process was targeted."
    }
}
finally { $processHandle.Dispose() }

Write-Output "Stopped only verified HAISE server/listener PID $targetPid after explicit confirmation. SQLite backup preserved at $BackupPath."
if (Test-Path -LiteralPath $pidPath -PathType Leaf) {
    $archivedPidRecord = Archive-HaisePidRecordIfOwned -Path $pidPath -Fingerprint $fingerprint
    Write-Output "Previous PID metadata was preserved at $archivedPidRecord. Any launcher ancestor was not terminated."
}
