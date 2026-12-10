[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$repoRoot = [System.IO.Path]::GetFullPath((Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)))
. (Join-Path $repoRoot 'windows_auth.ps1')

$runtimeRoot = [System.IO.Path]::GetFullPath((Join-Path $repoRoot '.runtime'))
if (-not (Test-Path -LiteralPath $runtimeRoot -PathType Container)) {
    New-Item -ItemType Directory -Path $runtimeRoot -Force | Out-Null
}
$testRoot = [System.IO.Path]::GetFullPath((Join-Path $runtimeRoot ("identity-test-" + [Guid]::NewGuid().ToString('N'))))
$testPort = 58473
$testPid = 58473
$instanceId = [Guid]::NewGuid().ToString('N')
$started = [DateTimeOffset]::UtcNow

try {
    New-Item -ItemType Directory -Path (Join-Path $testRoot '.venv\Scripts') -Force | Out-Null
    New-Item -ItemType Directory -Path (Join-Path $testRoot '.runtime') -Force | Out-Null
    $fakePython = Join-Path $testRoot '.venv\Scripts\python.exe'
    [System.IO.File]::WriteAllBytes($fakePython, [byte[]]@())

    $fingerprint = Get-HaiseProjectFingerprint -RepoRoot $testRoot
    $record = [pscustomobject]@{
        schema_version = 1
        service = 'haise-ai-hunter-pro'
        process_id = $testPid
        listener_pid = $testPid
        launcher_pid = 58472
        port = $testPort
        instance_id = $instanceId
        project_fingerprint = $fingerprint
        executable_path = [System.IO.Path]::GetFullPath($fakePython)
        command_line_verified = $true
        state = 'running'
        started_at = $started.ToString('o')
    }
    $recordPath = Join-Path $testRoot ".runtime\haise-$testPort.pid"
    Write-HaisePidRecord -Path $recordPath -Record $record
    $health = [pscustomobject]@{
        status = 'ok'
        service = 'haise-ai-hunter-pro'
        pid = $testPid
        instance_id = $instanceId
        project_fingerprint = $fingerprint
        started_at = $started.ToString('o')
    }
    $process = [pscustomobject]@{
        ProcessId = $testPid
        Name = 'python'
        ExecutablePath = $null
        CommandLine = $null
        CreationTime = $started.LocalDateTime
    }

    if (-not (Test-HaiseProcessIdentity -Process $process -Health $health -RepoRoot $testRoot -Port $testPort)) {
        throw 'Expected an identity match when executable and command line access are unavailable.'
    }

    $reusedPid = $process.PSObject.Copy()
    $reusedPid.CreationTime = $started.AddMinutes(1).LocalDateTime
    if (Test-HaiseProcessIdentity -Process $reusedPid -Health $health -RepoRoot $testRoot -Port $testPort) {
        throw 'A reused PID with a different creation time was incorrectly accepted.'
    }

    $wrongInstance = $health.PSObject.Copy()
    $wrongInstance.instance_id = [Guid]::NewGuid().ToString('N')
    if (Test-HaiseProcessIdentity -Process $process -Health $wrongInstance -RepoRoot $testRoot -Port $testPort) {
        throw 'A health instance that does not match the PID record was incorrectly accepted.'
    }

    Write-Output 'Windows process identity fallback tests passed (record match, PID reuse rejection, instance mismatch rejection).'
}
finally {
    $resolvedTestRoot = [System.IO.Path]::GetFullPath($testRoot)
    $requiredPrefix = $runtimeRoot.TrimEnd('\') + '\identity-test-'
    if (-not $resolvedTestRoot.StartsWith($requiredPrefix, [System.StringComparison]::OrdinalIgnoreCase)) {
        throw 'Refusing to clean up an identity test directory outside .runtime.'
    }
    if (Test-Path -LiteralPath $resolvedTestRoot -PathType Container) {
        Remove-Item -LiteralPath $resolvedTestRoot -Recurse -Force
    }
}
