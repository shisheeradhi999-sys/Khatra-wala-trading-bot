$ErrorActionPreference = 'Stop'
$toolsPath = Split-Path -Parent $MyInvocation.MyCommand.Path
$repoRoot = [System.IO.Path]::GetFullPath((Split-Path -Parent $toolsPath))

$removedScripts = @(
    'watchdog_windows.ps1',
    'install_watchdog_windows.ps1',
    'uninstall_watchdog_windows.ps1',
    'tools\test_windows_watchdog.ps1'
)
foreach ($relative in $removedScripts) {
    $path = Join-Path $repoRoot $relative
    if (Test-Path -LiteralPath $path) { throw "Removed recovery script unexpectedly exists: $relative" }
}

$scripts = @(
    'start_windows.ps1',
    'stop_windows.ps1',
    'restart_windows.ps1',
    'windows_lifecycle.ps1'
)
$forbidden = 'Register-ScheduledTask|New-ScheduledTask|Start-ScheduledTask|schtasks\.exe|watchdog'
foreach ($relative in $scripts) {
    $path = Join-Path $repoRoot $relative
    $content = [System.IO.File]::ReadAllText($path)
    if ([regex]::IsMatch($content, $forbidden, [System.Text.RegularExpressions.RegexOptions]::IgnoreCase)) {
        throw "Automatic recovery code is still referenced by $relative."
    }
}

Write-Output 'Manual-restart policy checks passed: launch scripts contain no watchdog or scheduled recovery installation paths.'
