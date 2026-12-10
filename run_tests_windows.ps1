[CmdletBinding()]
param([switch]$WithLint)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$pythonExe = Join-Path $repoRoot ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) { throw "Run .\install_windows.ps1 first." }
Push-Location $repoRoot
try {
    & $pythonExe -m pytest -q
    if ($LASTEXITCODE -ne 0) { throw "The test suite failed with exit code $LASTEXITCODE." }
    $windowsPowerShell = Join-Path $env:WINDIR 'System32\WindowsPowerShell\v1.0\powershell.exe'
    if (-not (Test-Path -LiteralPath $windowsPowerShell -PathType Leaf)) {
        throw 'Windows PowerShell 5.1 was not found; process-identity regression checks could not run.'
    }
    & $windowsPowerShell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $repoRoot 'tools\test_windows_process_identity.ps1')
    if ($LASTEXITCODE -ne 0) { throw "Windows process-identity checks failed with exit code $LASTEXITCODE." }
    & $windowsPowerShell -NoProfile -ExecutionPolicy Bypass -File (Join-Path $repoRoot 'tools\test_windows_manual_recovery_policy.ps1')
    if ($LASTEXITCODE -ne 0) { throw "Windows manual-restart policy checks failed with exit code $LASTEXITCODE." }
    if ($WithLint) {
        & (Join-Path $repoRoot ".venv\Scripts\ruff.exe") check src tests tools work
        if ($LASTEXITCODE -ne 0) { throw "Ruff lint failed with exit code $LASTEXITCODE." }
        & (Join-Path $repoRoot ".venv\Scripts\ruff.exe") format --check src tests tools work
        if ($LASTEXITCODE -ne 0) { throw "Ruff format check failed with exit code $LASTEXITCODE." }
    }
}
finally { Pop-Location }
