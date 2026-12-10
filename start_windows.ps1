[CmdletBinding()]
param(
    [switch]$CheckOnly,
    [switch]$Foreground,
    [ValidateRange(1024, 65535)][int]$Port = 8000,
    [switch]$NoBrowser
)

$ErrorActionPreference = 'Stop'
$repoRoot = [System.IO.Path]::GetFullPath((Split-Path -Parent $MyInvocation.MyCommand.Path))
. (Join-Path $repoRoot 'windows_auth.ps1')
. (Join-Path $repoRoot 'windows_lifecycle.ps1')

if ($PSVersionTable.PSVersion.Major -lt 5 -or
    ($PSVersionTable.PSVersion.Major -eq 5 -and $PSVersionTable.PSVersion.Minor -lt 1)) {
    throw 'Windows PowerShell 5.1 or later is required.'
}
$pythonExe = Join-Path $repoRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) {
    throw 'Project Python environment not found. Run .\install_windows.ps1 first.'
}
if ($CheckOnly) {
    $listeners = @(Get-HaisePortListeners -Port $Port)
    $databaseConfiguration = Get-HaiseDatabaseUrl -RepoRoot $repoRoot
    $tokens = @(Get-HaiseControlTokenCandidates -RepoRoot $repoRoot -FileFirst)
    if ($tokens.Count -eq 0) { throw 'API_CONTROL_TOKEN is not configured; startup authentication cannot be verified.' }
    $tokens = @()
    Write-Output "Preflight passed for $pythonExe; service will bind to 127.0.0.1:$Port in paper-only mode."
    Write-Output "Database configuration source: $($databaseConfiguration.Source); database URL and any credentials are suppressed."
    if ($listeners.Count -eq 0) { Write-Output 'Port status: currently free.' }
    else {
        $ids = ($listeners | ForEach-Object { [string]$_.ProcessId }) -join ', '
        Write-Output "Port status: occupied by PID(s) $ids; ownership will be verified before reuse."
    }
    return
}

# Foreground mode blocks until the operator stops it, so it does not hold the
# lifecycle mutex for the server lifetime. The SQLite advisory lock prevents
# a second instance from sharing the same database.
if ($Foreground) {
    Invoke-HaiseStart -RepoRoot $repoRoot -Port $Port -Foreground -NoBrowser:$NoBrowser
    return
}

$lifecycleLock = Enter-HaiseLifecycleLock -RepoRoot $repoRoot -Port $Port
try {
    Invoke-HaiseStart -RepoRoot $repoRoot -Port $Port -NoBrowser:$NoBrowser
}
finally {
    Exit-HaiseLifecycleLock -Lock $lifecycleLock
}
