[CmdletBinding()]
param([string]$Destination)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$pythonExe = Join-Path $repoRoot ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) { throw "Run .\install_windows.ps1 first." }
$databaseUrl = $env:DATABASE_URL
$envFile = Join-Path $repoRoot ".env"
if (-not $databaseUrl -and (Test-Path -LiteralPath $envFile)) {
    $line = Get-Content -LiteralPath $envFile | Where-Object { $_ -match '^DATABASE_URL=' } | Select-Object -Last 1
    if ($line) { $databaseUrl = $line.Substring('DATABASE_URL='.Length).Trim().Trim('"', "'") }
}
if (-not $databaseUrl) { $databaseUrl = "sqlite+aiosqlite:///./haise.db" }
if ($databaseUrl -notmatch '^sqlite\+aiosqlite:///') { throw "This script backs up SQLite only. PostgreSQL requires pg_dump." }
$databasePath = $databaseUrl.Substring('sqlite+aiosqlite:///'.Length)
if (-not [System.IO.Path]::IsPathRooted($databasePath)) { $databasePath = Join-Path $repoRoot $databasePath }
if (-not (Test-Path -LiteralPath $databasePath -PathType Leaf)) { throw "Configured SQLite database was not found: $databasePath" }
if (-not $Destination) {
    $backupDir = Join-Path $repoRoot "backups"
    New-Item -ItemType Directory -Path $backupDir -Force | Out-Null
    $Destination = Join-Path $backupDir ("haise-{0}.sqlite3" -f (Get-Date -Format "yyyyMMdd-HHmmss"))
}
if (-not [System.IO.Path]::IsPathRooted($Destination)) { $Destination = Join-Path $repoRoot $Destination }
$destinationDir = Split-Path -Parent $Destination
if (-not (Test-Path -LiteralPath $destinationDir)) { New-Item -ItemType Directory -Path $destinationDir -Force | Out-Null }
Push-Location $repoRoot
try {
    & $pythonExe -m haise_hunter.database_maintenance backup $databasePath $Destination
    if ($LASTEXITCODE -ne 0) { throw "SQLite backup failed." }
}
finally { Pop-Location }
