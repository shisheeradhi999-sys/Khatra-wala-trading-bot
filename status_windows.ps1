[CmdletBinding()]
param([ValidateRange(1024, 65535)][int]$Port = 8000)

$ErrorActionPreference = 'Stop'
$repoRoot = [System.IO.Path]::GetFullPath((Split-Path -Parent $MyInvocation.MyCommand.Path))
. (Join-Path $repoRoot 'windows_auth.ps1')
. (Join-Path $repoRoot 'windows_lifecycle.ps1')

Invoke-HaiseStatus -RepoRoot $repoRoot -Port $Port
