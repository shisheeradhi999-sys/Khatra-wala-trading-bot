[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$repoRoot = [System.IO.Path]::GetFullPath((Split-Path -Parent $PSScriptRoot))
$pythonExe = Join-Path $repoRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) { throw 'Project virtual environment is missing.' }
if ($PSVersionTable.PSVersion.Major -lt 5 -or
    ($PSVersionTable.PSVersion.Major -eq 5 -and $PSVersionTable.PSVersion.Minor -lt 1)) {
    throw 'Run this integration check under Windows PowerShell 5.1 or later.'
}

. (Join-Path $repoRoot 'windows_auth.ps1')
. (Join-Path $repoRoot 'windows_lifecycle.ps1')

# Cover the Python launcher/server parent-child mismatch without acting on any
# real process or PID. The record must identify the listener as server PID.
$fakeStarted = [DateTime]'2026-11-24T00:00:00Z'
$fakeProcesses = @{
    '28444' = [pscustomobject]@{ ProcessId=28444; ParentProcessId=111; CreationTime=$fakeStarted; ExecutablePath='C:\python.exe'; CommandLine='launcher' }
    '15592' = [pscustomobject]@{ ProcessId=15592; ParentProcessId=28444; CreationTime=$fakeStarted.AddSeconds(1); ExecutablePath='C:\python.exe'; CommandLine='uvicorn' }
    '111' = [pscustomobject]@{ ProcessId=111; ParentProcessId=0; CreationTime=$fakeStarted.AddMinutes(-1); ExecutablePath='C:\powershell.exe'; CommandLine='powershell' }
}
$fakeLookup = { param($id) $fakeProcesses[[string]$id] }.GetNewClosure()
if (-not (Test-HaiseProcessAncestor -AncestorProcessId 28444 -DescendantProcessId 15592 -ProcessLookup $fakeLookup)) {
    throw 'Launcher/server parent-child relationship was not recognized.'
}
$reusedParentProcesses = @{
    '28444' = [pscustomobject]@{ ProcessId=28444; ParentProcessId=111; CreationTime=$fakeStarted.AddSeconds(5); ExecutablePath='C:\other.exe'; CommandLine='unrelated' }
    '15592' = [pscustomobject]@{ ProcessId=15592; ParentProcessId=28444; CreationTime=$fakeStarted.AddSeconds(1); ExecutablePath='C:\python.exe'; CommandLine='uvicorn' }
    '111' = [pscustomobject]@{ ProcessId=111; ParentProcessId=0; CreationTime=$fakeStarted.AddMinutes(-1); ExecutablePath='C:\powershell.exe'; CommandLine='powershell' }
}
$reusedLookup = { param($id) $reusedParentProcesses[[string]$id] }.GetNewClosure()
if (Test-HaiseProcessAncestor -AncestorProcessId 28444 -DescendantProcessId 15592 -ProcessLookup $reusedLookup) {
    throw 'A reused parent PID was incorrectly accepted as the listener ancestor.'
}
$pidTestRoot = Join-Path ([System.IO.Path]::GetTempPath()) ('haise-pid-record-' + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $pidTestRoot -Force | Out-Null
try {
    $fakeObservation = [pscustomobject]@{
        Listeners = @([pscustomobject]@{ ProcessId=15592 })
        Health = [pscustomobject]@{ pid=15592; instance_id='test-instance'; started_at=$fakeStarted.ToString('o') }
        Process = [pscustomobject]@{ ExecutablePath='C:\python.exe'; CommandLine='uvicorn' }
    }
    $fakeStorage = [pscustomobject]@{
        database=[pscustomobject]@{ path=(Join-Path $pidTestRoot 'actual.db'); file_identity=$null }
    }
    Write-HaiseRuntimePidRecord -RepoRoot $pidTestRoot -Port 18443 -Observation $fakeObservation `
        -Storage $fakeStorage -State 'running' -LauncherProcessId 28444
    $fakeRecord = Read-HaisePidRecord -Path (Join-Path $pidTestRoot '.runtime\haise-18443.pid')
    if ([int]$fakeRecord.process_id -ne 15592 -or [int]$fakeRecord.listener_pid -ne 15592 -or
        [int]$fakeRecord.launcher_pid -ne 28444) {
        throw 'PID record did not keep launcher PID separate from actual server/listener PID.'
    }
}
finally {
    $resolvedPidTestRoot = [System.IO.Path]::GetFullPath($pidTestRoot)
    if ($resolvedPidTestRoot.StartsWith([System.IO.Path]::GetFullPath([System.IO.Path]::GetTempPath()), [System.StringComparison]::OrdinalIgnoreCase)) {
        Remove-Item -LiteralPath $resolvedPidTestRoot -Recurse -Force -ErrorAction SilentlyContinue
    }
}
Write-Output 'PASS: mismatched launcher/listener PIDs are distinguished; reused ancestor PID is rejected'

# An accepted TCP connection that never sends HTTP must not make health checks
# wait for the remote-provider retry horizon or hang forever.
$hungHealthListener = New-Object System.Net.Sockets.TcpListener([System.Net.IPAddress]::Loopback, 0)
$hungHealthListener.Start()
$hungHealthPort = [int]$hungHealthListener.LocalEndpoint.Port
$hungPidPath = Join-Path $repoRoot ('.runtime\haise-' + $hungHealthPort + '.pid')
$hungPidCreated = $false
try {
    $healthTimer = [System.Diagnostics.Stopwatch]::StartNew()
    $hungHealth = Get-HaiseHealthSnapshot -Port $hungHealthPort
    $healthTimer.Stop()
    if ($hungHealth -or $healthTimer.Elapsed.TotalSeconds -gt 4) {
        throw 'A hung health endpoint was not bounded to a short local timeout.'
    }
    Write-Output 'PASS: hung health endpoint probe returned within its hard timeout'
    if (Test-Path -LiteralPath $hungPidPath) { throw 'Hung-health test port unexpectedly has existing PID metadata.' }
    [System.IO.File]::WriteAllText($hungPidPath, 'test-owned-sentinel')
    $hungPidCreated = $true
    $hungStartError = $null
    $hungStartTimer = [System.Diagnostics.Stopwatch]::StartNew()
    try { & (Join-Path $repoRoot 'start_windows.ps1') -Port $hungHealthPort -NoBrowser }
    catch { $hungStartError = $_.Exception.Message }
    $hungStartTimer.Stop()
    if (-not $hungStartError -or $hungStartError -notmatch 'ownership could not be verified' -or
        $hungStartTimer.Elapsed.TotalSeconds -gt 4 -or
        (Get-Content -LiteralPath $hungPidPath -Raw) -ne 'test-owned-sentinel' -or
        -not (Get-Process -Id $PID -ErrorAction SilentlyContinue)) {
        throw 'Startup against a hung/unverified listener changed process or PID metadata, or exceeded its probe bound.'
    }
}
finally {
    if ($hungPidCreated -and (Test-Path -LiteralPath $hungPidPath -PathType Leaf)) {
        if ((Get-Content -LiteralPath $hungPidPath -Raw) -eq 'test-owned-sentinel') {
            Remove-Item -LiteralPath $hungPidPath -Force
        }
    }
    if ($hungHealthListener) { $hungHealthListener.Stop() }
}
Write-Output 'PASS: startup refused hung unverified listener quickly and preserved its PID metadata'

$tcp = New-Object System.Net.Sockets.TcpListener([System.Net.IPAddress]::Loopback, 0)
$tcp.Start()
$port = [int]$tcp.LocalEndpoint.Port
$tcp.Stop()
$databasePath = Join-Path ([System.IO.Path]::GetTempPath()) ('haise-lifecycle-' + [Guid]::NewGuid().ToString('N') + '.db')
$databaseUrl = 'sqlite+aiosqlite:///' + $databasePath.Replace('\', '/')
$expectedDatabase = [System.IO.Path]::GetFullPath($databasePath)
$pidPath = Join-Path $repoRoot ('.runtime\haise-' + $port + '.pid')
$pidArtifactPrefix = Split-Path -Leaf $pidPath
if (@(Get-ChildItem -LiteralPath (Join-Path $repoRoot '.runtime') -Filter ($pidArtifactPrefix + '*') -ErrorAction SilentlyContinue).Count -gt 0) {
    throw 'Random test port unexpectedly has pre-existing PID metadata; refusing to overwrite it.'
}
$pidArtifactsBefore = @()
$environmentNames = @(
    'DATABASE_URL', 'API_CONTROL_TOKEN', 'LIVE_TRADING_ENABLED', 'PAPER_TRADING',
    'PUMPPORTAL_SUBSCRIBE_TRADES', 'SOLANA_KEYPAIR_JSON', 'API_HOST', 'API_PORT'
)
$previousEnvironment = @{}
foreach ($name in $environmentNames) {
    $previousEnvironment[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
}
$unrelatedListener = $null
$secondPort = $null
$completed = $false

try {
    [Environment]::SetEnvironmentVariable('DATABASE_URL', $databaseUrl, 'Process')
    [Environment]::SetEnvironmentVariable('API_CONTROL_TOKEN', 'wrong-parent-sentinel', 'Process')
    [Environment]::SetEnvironmentVariable('LIVE_TRADING_ENABLED', 'true', 'Process')
    [Environment]::SetEnvironmentVariable('PAPER_TRADING', 'false', 'Process')
    [Environment]::SetEnvironmentVariable('PUMPPORTAL_SUBSCRIBE_TRADES', 'true', 'Process')
    [Environment]::SetEnvironmentVariable('SOLANA_KEYPAIR_JSON', 'non-secret-sentinel', 'Process')
    [Environment]::SetEnvironmentVariable('API_HOST', '0.0.0.0', 'Process')
    [Environment]::SetEnvironmentVariable('API_PORT', '1', 'Process')
    $expectedRunnerEnvironment = @{}
    foreach ($name in $environmentNames) {
        $expectedRunnerEnvironment[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
    }

    # A listener owned by this PowerShell process must never be treated as HAISE.
    $unrelatedListener = New-Object System.Net.Sockets.TcpListener([System.Net.IPAddress]::Loopback, $port)
    $unrelatedListener.Start()
    $blocked = $false
    try { & (Join-Path $repoRoot 'start_windows.ps1') -Port $port -NoBrowser }
    catch { $blocked = $_.Exception.Message -match 'already listening|ownership could not be verified' }
    if (-not $blocked -or -not (Get-Process -Id $PID -ErrorAction SilentlyContinue)) {
        throw 'Port conflict was not safely refused or the unrelated process was affected.'
    }
    Write-Output 'PASS: unrelated port owner was left running'
    $unrelatedListener.Stop()
    $unrelatedListener = $null

    # Reuse of the current PowerShell PID must remove only the stale PID record.
    [System.IO.File]::WriteAllText($pidPath, [string]$PID)
    $startOutput = (& (Join-Path $repoRoot 'start_windows.ps1') -Port $port -NoBrowser 2>&1 | Out-String)
    if ($startOutput -notmatch 'reused by a different process') { throw 'PID-reuse scenario was not detected.' }
    if (-not (Get-Process -Id $PID -ErrorAction SilentlyContinue)) { throw 'PID reuse handling affected the test PowerShell process.' }
    Write-Output 'PASS: reused PID record was archived without changing its process'

    $authenticated = Get-HaiseAuthenticatedData -RepoRoot $repoRoot -Port $port
    $actualDatabase = [System.IO.Path]::GetFullPath([string]$authenticated.Storage.database.path)
    if ($actualDatabase -ine $expectedDatabase) { throw 'Active instance reported a different database path.' }
    if ($authenticated.Configuration.mode.live_trading_enabled -ne $false -or
        $authenticated.Configuration.mode.paper_trading -ne $true) {
        throw 'Safe runtime configuration was not confirmed by the API.'
    }
    $activePidRecord = Read-HaisePidRecord -Path $pidPath
    if ([int]$activePidRecord.process_id -ne [int]$authenticated.Storage.process.pid -or
        [int]$activePidRecord.listener_pid -ne [int]$authenticated.Storage.process.pid -or
        [int]$activePidRecord.launcher_pid -le 0) {
        throw 'Runtime PID record does not contain the actual listener/server PID and separate launcher PID.'
    }
    $mismatchedRecord = [pscustomobject]($activePidRecord | Select-Object *)
    $mismatchedRecord.process_id = 2147483000
    $mismatchedRecord.listener_pid = 2147483000
    Write-HaisePidRecord -Path $pidPath -Record $mismatchedRecord
    $repairOutput = (& (Join-Path $repoRoot 'repair_windows_pid.ps1') -Port $port 2>&1 | Out-String)
    $repairedRecord = Read-HaisePidRecord -Path $pidPath
    $repairedStorage = Get-HaiseAuthenticatedData -RepoRoot $repoRoot -Port $port
    if ([int]$repairedRecord.process_id -ne [int]$repairedStorage.Storage.process.pid -or
        [System.IO.Path]::GetFullPath([string]$repairedRecord.database_path) -ine $expectedDatabase -or
        $repairOutput -notmatch 'Original PID file preserved at') {
        throw 'Safe PID repair did not restore verified listener PID/database metadata and preserve the old record.'
    }
    Write-Output 'PASS: mismatched PID metadata repaired only after health, listener, auth, and database identity agreed'
    foreach ($name in $environmentNames) {
        if ([Environment]::GetEnvironmentVariable($name, 'Process') -cne $expectedRunnerEnvironment[$name]) {
            throw "Launcher did not restore caller environment variable $name."
        }
    }
    Write-Output 'PASS: authenticated startup, LIVE_TRADING_ENABLED=false, paper mode, exact DB path, and parent environment restoration'

    $initialInstanceId = [string]$authenticated.Storage.process.instance_id
    $duplicateOutput = (& (Join-Path $repoRoot 'start_windows.ps1') -Port $port -NoBrowser 2>&1 | Out-String)
    $afterDuplicate = Get-HaiseHealthSnapshot -Port $port
    if ($duplicateOutput -notmatch 'already verified' -or
        [string]$afterDuplicate.instance_id -ne $initialInstanceId) {
        throw 'Repeated startup did not reuse the already verified instance.'
    }
    Write-Output 'PASS: duplicate start reused the same process instance'

    $secondSocket = New-Object System.Net.Sockets.TcpListener([System.Net.IPAddress]::Loopback, 0)
    $secondSocket.Start()
    $secondPort = [int]$secondSocket.LocalEndpoint.Port
    $secondSocket.Stop()
    $secondStartError = $null
    try { & (Join-Path $repoRoot 'start_windows.ps1') -Port $secondPort -NoBrowser }
    catch { $secondStartError = $_.Exception.Message }
    $secondListeners = @(Get-HaisePortListeners -Port $secondPort)
    $secondErrorLogs = @(Get-ChildItem -LiteralPath (Join-Path $repoRoot '.runtime') -Filter ("haise-$secondPort-*.err.log") -File -ErrorAction SilentlyContinue)
    $secondErrorLog = $secondErrorLogs | Sort-Object LastWriteTime -Descending | Select-Object -First 1
    $secondLogText = if ($secondErrorLog) { Get-Content -LiteralPath $secondErrorLog.FullName -Raw } else { '' }
    if (-not $secondStartError -or $secondListeners.Count -gt 0 -or
        $secondLogText -notmatch 'DatabaseAlreadyInUseError|already locked by another HAISE instance') {
        throw 'A second HAISE process did not fail closed on the same SQLite database.'
    }
    Write-Output 'PASS: second instance using the same SQLite file was rejected by the database lock'

    # Verify an HTTP 401 does not stop the verified local process.
    $unauthorizedStatus = $null
    try {
        Invoke-RestMethod -Uri "http://127.0.0.1:$port/storage" -Headers @{ Authorization = 'Bearer wrong-token-sentinel' } -TimeoutSec 3 | Out-Null
    }
    catch { $unauthorizedStatus = Get-HaiseHttpStatusCode -ErrorRecord $_ }
    if ($unauthorizedStatus -ne 401 -or -not (Get-Process -Id ([int]$authenticated.Storage.process.pid) -ErrorAction SilentlyContinue)) {
        throw 'Unauthorized request did not return 401 while leaving the service process alive.'
    }
    Write-Output 'PASS: HTTP 401 left the application process running'

    $markerSql = "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('CREATE TABLE lifecycle_marker (value TEXT)'); c.execute('INSERT INTO lifecycle_marker(value) VALUES (?)', ('persisted',)); c.commit(); c.close()"
    & $pythonExe -c $markerSql $databasePath
    if ($LASTEXITCODE -ne 0) { throw 'Could not write marker to the disposable database.' }

    # Parent process token is deliberately wrong; shutdown must try the .env token.
    $restartOutput = (& (Join-Path $repoRoot 'restart_windows.ps1') -Port $port -NoBrowser -NoPrompt 2>&1 | Out-String)
    if ($restartOutput -notmatch 'Gracefully stopped verified HAISE listener') {
        throw 'Restart did not perform authenticated graceful shutdown.'
    }
    $afterRestart = Get-HaiseAuthenticatedData -RepoRoot $repoRoot -Port $port
    if ([System.IO.Path]::GetFullPath([string]$afterRestart.Storage.database.path) -ine $expectedDatabase) {
        throw 'Active database path changed after restart.'
    }
    $verifySql = "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); r=c.execute('SELECT COUNT(*) FROM lifecycle_marker WHERE value=?', ('persisted',)).fetchone()[0]; print(r); c.close()"
    $markerCount = (& $pythonExe -c $verifySql $databasePath | Out-String).Trim()
    if ($LASTEXITCODE -ne 0 -or $markerCount -ne '1') { throw 'Disposable DB marker did not survive restart.' }
    Write-Output 'PASS: authenticated restart preserved data and reported the same active DB path'

    & (Join-Path $repoRoot 'stop_windows.ps1') -Port $port -NoPrompt
    if (@(Get-HaisePortListeners -Port $port).Count -ne 0) { throw 'Listener remains after graceful stop.' }
    [System.IO.File]::WriteAllText($pidPath, '2147483000')
    $staleOutput = (& (Join-Path $repoRoot 'start_windows.ps1') -Port $port -NoBrowser 2>&1 | Out-String)
    if ($staleOutput -notmatch 'Archived stale PID record') { throw 'Stopped-PID record was not detected and archived as stale.' }
    if (@(Get-ChildItem -LiteralPath (Split-Path -Parent $pidPath) -Filter ((Split-Path -Leaf $pidPath) + '.archive.*')).Count -eq 0) {
        throw 'Stale PID metadata archive was not preserved.'
    }
    & (Join-Path $repoRoot 'stop_windows.ps1') -Port $port -NoPrompt
    Write-Output 'PASS: stale PID cleanup and final graceful stop'
    $completed = $true
}
finally {
    if ($unrelatedListener) { $unrelatedListener.Stop() }
    $listeners = @(Get-HaisePortListeners -Port $port)
    if ($listeners.Count -eq 1) {
        $health = Get-HaiseHealthSnapshot -Port $port
        if ($health -and $health.service -eq 'haise-ai-hunter-pro') {
            try { & (Join-Path $repoRoot 'stop_windows.ps1') -Port $port -NoPrompt }
            catch { Write-Output 'WARNING: disposable service cleanup did not complete; no force-stop was attempted.' }
        }
    }
    if ($secondPort) {
        $secondListeners = @(Get-HaisePortListeners -Port $secondPort)
        if ($secondListeners.Count -eq 1) {
            $secondObservation = Get-HaiseAppObservation -RepoRoot $repoRoot -Port $secondPort
            if ($secondObservation.Verified) {
                try {
                    $secondStorage = Get-HaiseAuthenticatedData -RepoRoot $repoRoot -Port $secondPort
                    if ([System.IO.Path]::GetFullPath([string]$secondStorage.Storage.database.path) -ieq $expectedDatabase) {
                        & (Join-Path $repoRoot 'stop_windows.ps1') -Port $secondPort -NoPrompt
                    }
                }
                catch { Write-Output 'WARNING: second disposable instance was not gracefully stopped; no force-stop was attempted.' }
            }
        }
    }
    if ($completed -and @(Get-HaisePortListeners -Port $port).Count -eq 0) {
        $runtimeDirectory = Join-Path $repoRoot '.runtime'
        foreach ($artifact in @(Get-ChildItem -LiteralPath $runtimeDirectory -Filter ($pidArtifactPrefix + '*') -File -ErrorAction SilentlyContinue)) {
            if ($artifact.FullName -notin $pidArtifactsBefore) {
                Remove-Item -LiteralPath $artifact.FullName -Force
            }
        }
        $databaseDirectory = Split-Path -Parent $databasePath
        $databaseName = Split-Path -Leaf $databasePath
        $lockPath = Join-Path $databaseDirectory ('.' + $databaseName + '.haise.lock')
        foreach ($candidate in @($databasePath, "$databasePath-wal", "$databasePath-shm", $lockPath)) {
            if (Test-Path -LiteralPath $candidate -PathType Leaf) { Remove-Item -LiteralPath $candidate -Force }
        }
    }
    foreach ($name in $previousEnvironment.Keys) {
        [Environment]::SetEnvironmentVariable($name, $previousEnvironment[$name], 'Process')
    }
}
