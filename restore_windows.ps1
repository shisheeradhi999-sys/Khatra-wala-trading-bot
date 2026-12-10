[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)][string]$Backup,
    [Parameter(Mandatory = $true)][string]$OutputPath,
    [int]$Port = 8000
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$pythonExe = Join-Path $repoRoot ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) { throw "Run .\install_windows.ps1 first." }
$pidPath = Join-Path $repoRoot ".runtime\haise-$Port.pid"
if (Test-Path -LiteralPath $pidPath) { throw "Stop the service with .\stop_windows.ps1 before restoring database state." }
if (-not [System.IO.Path]::IsPathRooted($Backup)) { $Backup = Join-Path $repoRoot $Backup }
if (-not [System.IO.Path]::IsPathRooted($OutputPath)) { $OutputPath = Join-Path $repoRoot $OutputPath }
if (-not (Test-Path -LiteralPath $Backup -PathType Leaf)) { throw "Backup file not found: $Backup" }
$outputDir = Split-Path -Parent $OutputPath
if (-not (Test-Path -LiteralPath $outputDir)) { New-Item -ItemType Directory -Path $outputDir -Force | Out-Null }
Push-Location $repoRoot
try {
    & $pythonExe -m haise_hunter.database_maintenance restore $Backup $OutputPath
    if ($LASTEXITCODE -ne 0) { throw "Restore failed. The original database was not overwritten." }
}
finally { Pop-Location }
Write-Output "Restored into a new file only: $OutputPath. The configured database was not replaced. Update DATABASE_URL manually only after validating the recovered copy."
