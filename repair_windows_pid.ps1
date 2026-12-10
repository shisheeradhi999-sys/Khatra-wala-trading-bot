[CmdletBinding()]
param([ValidateRange(1024, 65535)][int]$Port = 8000)

$ErrorActionPreference = 'Stop'
$repoRoot = [System.IO.Path]::GetFullPath((Split-Path -Parent $MyInvocation.MyCommand.Path))
. (Join-Path $repoRoot 'windows_auth.ps1')
. (Join-Path $repoRoot 'windows_lifecycle.ps1')

$lifecycleLock = Enter-HaiseLifecycleLock -RepoRoot $repoRoot -Port $Port
try {
    $fingerprint = Get-HaiseProjectFingerprint -RepoRoot $repoRoot
    $pidPath = Join-Path $repoRoot ".runtime\haise-$Port.pid"
    $existingRecord = Read-HaisePidRecord -Path $pidPath
    if ($existingRecord.project_fingerprint -and $existingRecord.project_fingerprint -ne $fingerprint) {
        throw 'PID record belongs to a different project; it was not changed.'
    }

    $observation = Get-HaiseAppObservation -RepoRoot $repoRoot -Port $Port
    if (-not $observation.Verified -or $observation.Listeners.Count -ne 1) {
        throw "Listener and service identity are not verified ($($observation.Reason)); PID metadata was not changed."
    }
    $listenerPid = [int]$observation.Listeners[0].ProcessId
    if ($listenerPid -le 0 -or [int]$observation.Health.pid -ne $listenerPid) {
        throw 'Health PID does not match the single verified OS listener PID; metadata was not changed.'
    }

    $authenticated = Get-HaiseAuthenticatedData -RepoRoot $repoRoot -Port $Port
    if ([int]$authenticated.Storage.process.pid -ne $listenerPid -or
        [string]$authenticated.Storage.process.instance_id -ne [string]$observation.Health.instance_id) {
        throw 'Authenticated process identity differs from the verified listener; metadata was not changed.'
    }
    $database = $authenticated.Storage.database
    if (-not $database.path -or -not [System.IO.Path]::IsPathRooted([string]$database.path)) {
        throw 'The active database path is unavailable or not absolute; metadata was not changed.'
    }
    $databasePath = [System.IO.Path]::GetFullPath([string]$database.path)
    if (-not (Test-Path -LiteralPath $databasePath -PathType Leaf)) {
        throw 'The authenticated database file does not exist; metadata was not changed.'
    }

    $launcherPid = 0
    $oldPidValue = if ($existingRecord.process_id) { $existingRecord.process_id } elseif ($existingRecord) { $existingRecord.launcher_pid } else { $null }
    $oldPid = 0
    if ($oldPidValue -and [int]::TryParse([string]$oldPidValue, [ref]$oldPid) -and $oldPid -ne $listenerPid) {
        $oldProcess = Get-HaiseProcessDetails -ProcessId $oldPid
        if ($oldProcess -and (Test-HaiseProcessAncestor -AncestorProcessId $oldPid -DescendantProcessId $listenerPid)) {
            $launcherPid = $oldPid
        }
    }

    $preservedCopy = $null
    if (Test-Path -LiteralPath $pidPath -PathType Leaf) {
        $preservedCopy = "$pidPath.pre-repair.$([DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ'))"
        if (Test-Path -LiteralPath $preservedCopy) {
            $preservedCopy = "$preservedCopy.$([Guid]::NewGuid().ToString('N'))"
        }
        [System.IO.File]::Copy($pidPath, $preservedCopy, $false)
    }

    Write-HaiseRuntimePidRecord -RepoRoot $repoRoot -Port $Port -Observation $observation `
        -Storage $authenticated.Storage -State 'running' -LauncherProcessId $launcherPid
    Write-Output "Reconciled PID metadata to verified listener/server PID $listenerPid on port $Port."
    if ($launcherPid -gt 0) { Write-Output "Verified launcher ancestor PID: $launcherPid (not a listener PID)." }
    if ($preservedCopy) { Write-Output "Original PID file preserved at: $preservedCopy" }
    Write-Output "Authenticated active SQLite/database path: $databasePath"
    Write-Output 'No process, database, or log was stopped, deleted, or reset.'
}
finally {
    Exit-HaiseLifecycleLock -Lock $lifecycleLock
}
