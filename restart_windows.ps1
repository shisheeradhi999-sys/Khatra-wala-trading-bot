[CmdletBinding()]
param(
    [ValidateRange(1024, 65535)][int]$Port = 8000,
    [switch]$NoBrowser,
    [switch]$NoPrompt
)

$ErrorActionPreference = 'Stop'
$repoRoot = [System.IO.Path]::GetFullPath((Split-Path -Parent $MyInvocation.MyCommand.Path))
. (Join-Path $repoRoot 'windows_auth.ps1')
. (Join-Path $repoRoot 'windows_lifecycle.ps1')

$lifecycleLock = Enter-HaiseLifecycleLock -RepoRoot $repoRoot -Port $Port
try {
    Invoke-HaiseStop -RepoRoot $repoRoot -Port $Port -NoPrompt:$NoPrompt
    Invoke-HaiseStart -RepoRoot $repoRoot -Port $Port -NoBrowser:$NoBrowser
}
finally {
    Exit-HaiseLifecycleLock -Lock $lifecycleLock
}
