function Get-HaiseHealthSnapshot {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][int]$Port)
    $response = $null
    $reader = $null
    try {
        $request = [System.Net.HttpWebRequest]::Create("http://127.0.0.1:$Port/health")
        $request.Method = 'GET'
        $request.Proxy = $null
        $request.Timeout = 1200
        $request.ReadWriteTimeout = 1200
        $response = $request.GetResponse()
        if ([int]$response.StatusCode -ne 200) { return $null }
        $reader = New-Object System.IO.StreamReader($response.GetResponseStream())
        $body = $reader.ReadToEnd()
        if ($body.Length -gt 65536) { return $null }
        return ($body | ConvertFrom-Json -ErrorAction Stop)
    }
    catch { return $null }
    finally {
        if ($reader) { $reader.Dispose() }
        if ($response) { $response.Dispose() }
    }
}

function Get-HaiseAppObservation {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][string]$RepoRoot, [Parameter(Mandatory = $true)][int]$Port)
    $listeners = @(Get-HaisePortListeners -Port $Port)
    if ($listeners.Count -ne 1) {
        return [pscustomobject]@{ Verified=$false; Reason=if($listeners.Count -eq 0){'no listener'}else{'multiple listeners'}; Listeners=$listeners; Health=$null; Process=$null }
    }
    $listener = $listeners[0]
    if ([int]$listener.ProcessId -le 0) {
        $health = Get-HaiseHealthSnapshot -Port $Port
        $healthPid = 0
        $healthHasPid = $health -and [int]::TryParse([string]$health.pid, [ref]$healthPid) -and $healthPid -gt 0
        $healthProcess = if ($healthHasPid) { Get-HaiseProcessDetails -ProcessId $healthPid } else { $null }
        if ($healthHasPid -and (Test-HaiseProcessIdentity -Process $healthProcess -Health $health -RepoRoot $RepoRoot -Port $Port)) {
            $reconciledListener = [pscustomobject]@{
                LocalAddress = $listener.LocalAddress
                LocalPort = $listener.LocalPort
                ProcessId = $healthPid
                Source = 'health-pid-reconciled-owner-unavailable'
            }
            return [pscustomobject]@{
                Verified = $true
                Reason = 'HAISE health PID, executable, command line, and project fingerprint verified; Windows owner PID was unavailable'
                Listeners = @($reconciledListener)
                Health = $health
                Process = $healthProcess
            }
        }
        return [pscustomobject]@{
            Verified = $false
            Reason = 'port is unavailable but Windows did not expose the owning PID'
            Listeners = $listeners
            Health = $health
            Process = $null
        }
    }
    $process = Get-HaiseProcessDetails -ProcessId $listener.ProcessId
    $health = Get-HaiseHealthSnapshot -Port $Port
    $verified = Test-HaiseProcessIdentity -Process $process -Health $health -RepoRoot $RepoRoot -Port $Port
    return [pscustomobject]@{
        Verified = [bool]$verified
        Reason = if ($verified) { 'verified HAISE listener' } elseif (-not $process) { 'listener PID is not inspectable' } elseif (-not $health) { 'health endpoint unavailable' } else { 'listener identity did not match this project' }
        Listeners = $listeners
        Health = $health
        Process = $process
    }
}

function Get-HaiseAuthenticatedData {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][string]$RepoRoot, [Parameter(Mandatory = $true)][int]$Port)
    $candidates = @(Get-HaiseControlTokenCandidates -RepoRoot $RepoRoot -FileFirst)
    if ($candidates.Count -eq 0) { throw 'No API_CONTROL_TOKEN is configured; authenticated startup verification is impossible.' }
    $lastStatus = $null
    try {
        foreach ($candidate in $candidates) {
            $headers = @{ Authorization = "Bearer $candidate" }
            try {
                $configuration = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/configuration" -Headers $headers -TimeoutSec 5
                if ($configuration.mode.live_trading_enabled -ne $false) {
                    throw 'The service did not confirm LIVE_TRADING_ENABLED=false; refusing lifecycle verification.'
                }
                $storage = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/storage" -Headers $headers -TimeoutSec 5
                return [pscustomobject]@{ Configuration=$configuration; Storage=$storage }
            }
            catch {
                $lastStatus = Get-HaiseHttpStatusCode -ErrorRecord $_
                if ($lastStatus -eq 401) { continue }
                if ($lastStatus) { throw "Authenticated service verification failed with HTTP $lastStatus; no process was stopped." }
                throw 'Authenticated service verification failed; no process was stopped. Inspect the redacted local logs.'
            }
            finally { $headers = $null }
        }
        if ($lastStatus -eq 401) { throw 'No configured API_CONTROL_TOKEN candidate was accepted with HTTP 401; no process was stopped.' }
        throw 'Authenticated service verification failed; no process was stopped.'
    }
    finally {
        $candidates = @()
    }
}

function Write-HaiseRuntimePidRecord {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)][string]$RepoRoot,
        [Parameter(Mandatory = $true)][int]$Port,
        [Parameter(Mandatory = $true)]$Observation,
        [Parameter(Mandatory = $true)]$Storage,
        [Parameter(Mandatory = $true)][string]$State,
        [Parameter()][int]$LauncherProcessId = 0
    )
    $listener = $Observation.Listeners[0]
    $serverPid = 0
    if (-not [int]::TryParse([string]$Observation.Health.pid, [ref]$serverPid) -or
        $serverPid -le 0 -or [int]$listener.ProcessId -ne $serverPid) {
        throw 'Refusing to write a PID record unless the health PID matches the verified listener PID.'
    }
    $record = [pscustomobject]@{
        schema_version = 2
        service = 'haise-ai-hunter-pro'
        port = $Port
        process_id = $serverPid
        listener_pid = $serverPid
        launcher_pid = if ($LauncherProcessId -gt 0) { $LauncherProcessId } else { $null }
        instance_id = [string]$Observation.Health.instance_id
        project_fingerprint = Get-HaiseProjectFingerprint -RepoRoot $RepoRoot
        executable_path = [string]$Observation.Process.ExecutablePath
        command_line_verified = [bool]$Observation.Process.CommandLine
        started_at = [string]$Observation.Health.started_at
        state = $State
        database_path = [string]$Storage.database.path
        database_file_identity = $Storage.database.file_identity
        updated_at = [DateTime]::UtcNow.ToString('o')
    }
    $path = Join-Path $RepoRoot ".runtime\haise-$Port.pid"
    Write-HaisePidRecord -Path $path -Record $record
}

function Archive-HaisePidRecordIfOwned {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][string]$Path, [Parameter(Mandatory = $true)][string]$Fingerprint)
    $record = Read-HaisePidRecord -Path $Path
    if (-not $record) { return $false }
    if ($record.project_fingerprint -and $record.project_fingerprint -ne $Fingerprint) {
        throw 'PID record belongs to a different project fingerprint; it was left untouched.'
    }
    $archivePath = "$Path.archive.$([DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ'))"
    if (Test-Path -LiteralPath $archivePath) {
        $archivePath = "$archivePath.$([Guid]::NewGuid().ToString('N'))"
    }
    [System.IO.File]::Move($Path, $archivePath)
    return $archivePath
}

function Invoke-HaiseStart {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)][string]$RepoRoot,
        [Parameter(Mandatory = $true)][ValidateRange(1024, 65535)][int]$Port,
        [switch]$Foreground,
        [switch]$NoBrowser
    )
    $RepoRoot = [System.IO.Path]::GetFullPath($RepoRoot)
    $pythonExe = [System.IO.Path]::GetFullPath((Join-Path $RepoRoot '.venv\Scripts\python.exe'))
    if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) { throw 'Project Python environment is missing; run install_windows.ps1.' }
    $runtimePath = Join-Path $RepoRoot '.runtime'
    New-Item -ItemType Directory -Path $runtimePath -Force | Out-Null
    $pidPath = Join-Path $runtimePath "haise-$Port.pid"
    $fingerprint = Get-HaiseProjectFingerprint -RepoRoot $RepoRoot

    $listeners = @(Get-HaisePortListeners -Port $Port)
    if ($listeners.Count -gt 0) {
        $observation = Get-HaiseAppObservation -RepoRoot $RepoRoot -Port $Port
        if (-not $observation.Verified) {
            $pidList = ($listeners | ForEach-Object { if ([int]$_.ProcessId -gt 0) { [string]$_.ProcessId } else { 'unknown' } }) -join ','
            throw "Port $Port is unavailable (listener owner PID(s): $pidList), but ownership could not be verified as this HAISE project. No process was changed."
        }
        $authenticated = Get-HaiseAuthenticatedData -RepoRoot $RepoRoot -Port $Port
        if ([int]$authenticated.Storage.process.pid -ne [int]$observation.Health.pid -or
            [string]$authenticated.Storage.process.instance_id -ne [string]$observation.Health.instance_id) {
            throw 'Authenticated storage diagnostics did not match the verified listener instance; no process was changed.'
        }
        $existingActiveRecord = Read-HaisePidRecord -Path $pidPath
        if ($existingActiveRecord.project_fingerprint -and $existingActiveRecord.project_fingerprint -ne $fingerprint) {
            throw 'Existing PID record belongs to another project; it was not overwritten.'
        }
        $activeLauncherPid = 0
        $oldActivePid = if ($existingActiveRecord.launcher_pid) { $existingActiveRecord.launcher_pid } elseif ($existingActiveRecord.process_id) { $existingActiveRecord.process_id } else { $null }
        if ($oldActivePid -and [int]::TryParse([string]$oldActivePid, [ref]$activeLauncherPid) -and
            $activeLauncherPid -ne [int]$observation.Health.pid -and
            (Test-HaiseProcessAncestor -AncestorProcessId $activeLauncherPid -DescendantProcessId ([int]$observation.Health.pid))) {
            # Preserve a verified launcher relationship separately from the server PID.
        }
        else { $activeLauncherPid = 0 }
        Write-HaiseRuntimePidRecord -RepoRoot $RepoRoot -Port $Port -Observation $observation -Storage $authenticated.Storage -State 'running' -LauncherProcessId $activeLauncherPid
        Write-Output "HAISE AI HUNTER PRO is already verified on 127.0.0.1:$Port (listener PID $($observation.Listeners[0].ProcessId)); no duplicate was started."
        if (-not $NoBrowser) { Start-Process "http://127.0.0.1:$Port/" }
        return
    }

    $childDatabaseConfiguration = Get-HaiseDatabaseUrl -RepoRoot $RepoRoot

    $existingRecord = Read-HaisePidRecord -Path $pidPath
    if ($existingRecord) {
        if ($existingRecord.project_fingerprint -and $existingRecord.project_fingerprint -ne $fingerprint) {
            throw 'The existing PID record belongs to a different project fingerprint; it was left untouched.'
        }
        $recordedPid = 0
        $recordedPidValue = if ($existingRecord.process_id) { $existingRecord.process_id } else { $existingRecord.launcher_pid }
        if (-not [int]::TryParse([string]$recordedPidValue, [ref]$recordedPid) -or $recordedPid -le 0) {
            throw 'The existing PID record is malformed; it was left untouched.'
        }
        $recordedProcess = Get-HaiseProcessDetails -ProcessId $recordedPid
        if (-not $recordedProcess) {
            $archived = Archive-HaisePidRecordIfOwned -Path $pidPath -Fingerprint $fingerprint
            Write-Output "Archived stale PID record for stopped PID $recordedPid at $archived; no process or logs were changed."
        }
        elseif (-not $recordedProcess.ExecutablePath) {
            throw "Recorded PID $recordedPid is active but its executable path cannot be verified; refusing to start a duplicate."
        }
        elseif (@(Get-HaisePythonExecutablePaths -RepoRoot $RepoRoot) -contains [System.IO.Path]::GetFullPath($recordedProcess.ExecutablePath) -and
            $recordedProcess.CommandLine -and
            $recordedProcess.CommandLine -match '(?i)haise_hunter\.api:app' -and
            $recordedProcess.CommandLine -match "(?i)--port\s+$Port(?:\s|$)") {
            throw "Recorded HAISE process PID $recordedPid is active but is not listening on port $Port; refusing to start a duplicate or stop it automatically."
        }
        else {
            $archived = Archive-HaisePidRecordIfOwned -Path $pidPath -Fingerprint $fingerprint
            Write-Output "PID $recordedPid was reused by a different process; archived only the stale project PID record at $archived and left that process untouched."
        }
    }

    $tokenCandidates = @(Get-HaiseControlTokenCandidates -RepoRoot $RepoRoot -FileFirst)
    if ($tokenCandidates.Count -eq 0) { throw 'API_CONTROL_TOKEN is not configured; refusing to start an unauthenticated dashboard.' }
    $childToken = $tokenCandidates[0]
    $tokenCandidates = @()
    if ($Foreground) {
        $previousEnvironment = Set-HaiseChildEnvironment -Port $Port -ControlToken $childToken -DatabaseUrl $childDatabaseConfiguration.Url
        try {
            Push-Location $RepoRoot
            try { & $pythonExe -m uvicorn haise_hunter.api:app --host 127.0.0.1 --port $Port }
            finally { Pop-Location }
        }
        finally {
            Restore-HaiseParentEnvironment -Previous $previousEnvironment
            $previousEnvironment = $null
            $childToken = $null
        }
        return
    }

    $logStamp = [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ')
    $stdoutPath = Join-Path $runtimePath "haise-$Port-$logStamp.out.log"
    $stderrPath = Join-Path $runtimePath "haise-$Port-$logStamp.err.log"
    if ((Test-Path -LiteralPath $stdoutPath) -or (Test-Path -LiteralPath $stderrPath)) {
        $logStamp = [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ') + '.' + [Guid]::NewGuid().ToString('N')
        $stdoutPath = Join-Path $runtimePath "haise-$Port-$logStamp.out.log"
        $stderrPath = Join-Path $runtimePath "haise-$Port-$logStamp.err.log"
    }
    $previousEnvironment = Set-HaiseChildEnvironment -Port $Port -ControlToken $childToken -DatabaseUrl $childDatabaseConfiguration.Url
    try {
        $process = Start-Process -FilePath $pythonExe -ArgumentList @(
            '-m', 'uvicorn', 'haise_hunter.api:app', '--host', '127.0.0.1', '--port', [string]$Port
        ) -WorkingDirectory $RepoRoot -WindowStyle Hidden -PassThru -RedirectStandardOutput $stdoutPath -RedirectStandardError $stderrPath
    }
    finally {
        Restore-HaiseParentEnvironment -Previous $previousEnvironment
        $previousEnvironment = $null
        $childToken = $null
    }

    $provisional = [pscustomobject]@{
        schema_version=2; service='haise-ai-hunter-pro'; port=$Port; process_id=$null
        listener_pid=$null; launcher_pid=[int]$process.Id
        instance_id=$null; project_fingerprint=$fingerprint; executable_path=$pythonExe
        command_line_verified=$false; state='starting'; database_path=$null; database_file_identity=$null
        updated_at=[DateTime]::UtcNow.ToString('o')
    }
    Write-HaisePidRecord -Path $pidPath -Record $provisional
    $healthy = $false
    $observation = $null
    # Database migrations can take longer than the HTTP health probe deadline
    # on a multi-gigabyte local SQLite corpus. Keep this startup wait bounded,
    # but do not report a failed launch while the owned process is still applying
    # a migration under its database lock.
    $startupDeadline = [DateTime]::UtcNow.AddMinutes(5)
    while ([DateTime]::UtcNow -lt $startupDeadline) {
        $currentListeners = @(Get-HaisePortListeners -Port $Port)
        if ($currentListeners.Count -gt 1) { throw "Multiple listeners appeared on port $Port; no process was stopped." }
        if ($currentListeners.Count -eq 1) {
            $health = Get-HaiseHealthSnapshot -Port $Port
            $candidatePid = 0
            $healthHasPid = $health -and [int]::TryParse([string]$health.pid, [ref]$candidatePid) -and $candidatePid -gt 0
            if ($healthHasPid) {
                $processInfo = Get-HaiseProcessDetails -ProcessId $candidatePid
                $listenerPidMatches = $currentListeners[0].ProcessId -le 0 -or
                    [int]$currentListeners[0].ProcessId -eq $candidatePid
                if ($listenerPidMatches -and
                    (Test-HaiseProcessIdentity -Process $processInfo -Health $health -RepoRoot $RepoRoot -Port $Port)) {
                    if ($currentListeners[0].ProcessId -le 0) {
                        $currentListeners[0].ProcessId = $candidatePid
                        $currentListeners[0].Source = 'health-pid-reconciled-owner-unavailable'
                    }
                    $healthy = $true
                    $observation = [pscustomobject]@{ Verified=$true; Listeners=$currentListeners; Health=$health; Process=$processInfo }
                    break
                }
            }
        }
        elseif (-not (Get-Process -Id $process.Id -ErrorAction SilentlyContinue)) { break }
        Start-Sleep -Milliseconds 250
    }
    if (-not $healthy) {
        if (-not (Get-Process -Id $process.Id -ErrorAction SilentlyContinue) -and
            @(Get-HaisePortListeners -Port $Port).Count -eq 0) {
            [void](Archive-HaisePidRecordIfOwned -Path $pidPath -Fingerprint $fingerprint)
        }
        Write-Output "Startup was not verified on port $Port. Inspect $stderrPath and $stdoutPath. No process was force-stopped."
        throw 'HAISE did not pass listener ownership and health identity checks.'
    }

    # The app can pass its lightweight health probe before its database-backed
    # configuration/storage diagnostics are responsive. Retry only these local
    # read-only checks for a bounded window; a transient startup timeout must
    # not leave an apparently failed launch with a live server and provisional
    # PID metadata. Never accept a changed listener or instance during retries.
    $authenticated = $null
    $lastVerificationErrorType = 'TimeoutException'
    $verificationDeadline = [DateTime]::UtcNow.AddSeconds(45)
    while ([DateTime]::UtcNow -lt $verificationDeadline) {
        $currentObservation = Get-HaiseAppObservation -RepoRoot $RepoRoot -Port $Port
        if ($currentObservation.Listeners.Count -ne 1 -or
            [int]$currentObservation.Listeners[0].ProcessId -ne [int]$observation.Health.pid) {
            throw 'The listener changed during authenticated startup verification; no process was stopped.'
        }
        if ($currentObservation.Verified -and
            [string]$currentObservation.Health.instance_id -ne [string]$observation.Health.instance_id) {
            throw 'The HAISE instance identity changed during authenticated startup verification; no process was stopped.'
        }
        if ($currentObservation.Verified) {
            try {
                $candidateAuthenticated = Get-HaiseAuthenticatedData -RepoRoot $RepoRoot -Port $Port
                if ([int]$candidateAuthenticated.Storage.process.pid -ne [int]$observation.Health.pid -or
                    [string]$candidateAuthenticated.Storage.process.instance_id -ne [string]$observation.Health.instance_id) {
                    throw 'Authenticated storage diagnostics did not match the process started by this launcher.'
                }
                $authenticated = $candidateAuthenticated
                break
            }
            catch {
                $lastVerificationErrorType = $_.Exception.GetType().Name
                $httpStatus = Get-HaiseHttpStatusCode -ErrorRecord $_
                if ($httpStatus -eq 401 -or $_.Exception.Message -match 'HTTP 401') {
                    throw 'Authenticated startup verification rejected the configured control token; the HAISE process remains running and was not stopped.'
                }
            }
        }
        Start-Sleep -Milliseconds 750
    }
    if (-not $authenticated) {
        throw "Authenticated startup verification did not complete within 45 seconds ($lastVerificationErrorType); the HAISE process remains running and was not stopped."
    }
    Write-HaiseRuntimePidRecord -RepoRoot $RepoRoot -Port $Port -Observation $observation -Storage $authenticated.Storage -State 'running' -LauncherProcessId ([int]$process.Id)
    Write-Output "HAISE AI HUNTER PRO is running in read-only discovery and paper mode at http://127.0.0.1:$Port/ (listener PID $($observation.Health.pid); launcher PID $($process.Id))."
    Write-Output "Database configuration source: $($childDatabaseConfiguration.Source)."
    if ($authenticated.Storage.database.path) {
        Write-Output "Verified active database path: $($authenticated.Storage.database.path)"
    }
    Write-Output "New logs: $stdoutPath ; $stderrPath (existing logs were preserved)."
    if (-not $NoBrowser) { Start-Process "http://127.0.0.1:$Port/" }
}

function Invoke-HaiseStop {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)][string]$RepoRoot,
        [Parameter(Mandatory = $true)][ValidateRange(1024, 65535)][int]$Port,
        [switch]$NoPrompt
    )
    $RepoRoot = [System.IO.Path]::GetFullPath($RepoRoot)
    $fingerprint = Get-HaiseProjectFingerprint -RepoRoot $RepoRoot
    $pidPath = Join-Path $RepoRoot ".runtime\haise-$Port.pid"
    $record = Read-HaisePidRecord -Path $pidPath
    if ($record.project_fingerprint -and $record.project_fingerprint -ne $fingerprint) {
        throw 'PID record belongs to another project; refusing to stop or modify anything.'
    }
    $listeners = @(Get-HaisePortListeners -Port $Port)
    if ($listeners.Count -eq 0) {
        if ($record) {
            $recordPid = 0
            $recordPidValue = if ($record.process_id) { $record.process_id } else { $record.launcher_pid }
            [void][int]::TryParse([string]$recordPidValue, [ref]$recordPid)
            $recordedProcess = if ($recordPid -gt 0) { Get-HaiseProcessDetails -ProcessId $recordPid } else { $null }
            if ($recordedProcess) {
                if (-not $recordedProcess.ExecutablePath) { throw "Recorded PID $recordPid is active but cannot be identified; it was left untouched." }
                $expectedPythonPaths = @(Get-HaisePythonExecutablePaths -RepoRoot $RepoRoot)
                if ($expectedPythonPaths -contains [System.IO.Path]::GetFullPath($recordedProcess.ExecutablePath) -and
                    $recordedProcess.CommandLine -and $recordedProcess.CommandLine -match '(?i)haise_hunter\.api:app') {
                    throw "HAISE-like PID $recordPid is active without a listener on port $Port; it was left untouched."
                }
                $archived = Archive-HaisePidRecordIfOwned -Path $pidPath -Fingerprint $fingerprint
                Write-Output "PID $recordPid was reused by a different process; archived the stale PID metadata at $archived. The process was not touched."
                return
            }
            $archived = Archive-HaisePidRecordIfOwned -Path $pidPath -Fingerprint $fingerprint
            Write-Output "No listener exists on port $Port; archived the stale PID metadata at $archived. Logs and databases were untouched."
            return
        }
        Write-Output "No listener or PID record exists for port $Port. Nothing was stopped."
        return
    }
    if ($listeners.Count -ne 1) { throw "Port $Port has multiple listening PIDs; refusing ambiguous shutdown." }
    # A busy but live application can briefly exceed the short health-probe
    # timeout. Retry only that read-only probe; re-enumerate the listener on
    # every attempt so a reused PID or changed process is never trusted from
    # an earlier observation.
    $observation = $null
    for ($attempt = 1; $attempt -le 3; $attempt++) {
        $candidateObservation = Get-HaiseAppObservation -RepoRoot $RepoRoot -Port $Port
        $observation = $candidateObservation
        if ($candidateObservation.Verified -or
            $candidateObservation.Reason -ne 'health endpoint unavailable' -or
            $candidateObservation.Listeners.Count -ne 1) {
            break
        }
        if ($attempt -lt 3) { Start-Sleep -Milliseconds (250 * $attempt) }
    }
    if (-not $observation.Verified) {
        throw "Port $Port listener PID $($listeners[0].ProcessId) could not be verified as this HAISE project ($($observation.Reason)); process left untouched."
    }
    $recordedPidValue = if ($record -and $record.process_id) { $record.process_id } elseif ($record) { $record.launcher_pid } else { $null }
    $recordedPid = 0
    $recordedProcess = $null
    $recordedPidIsLauncher = $false
    if ($recordedPidValue -and [int]::TryParse([string]$recordedPidValue, [ref]$recordedPid) -and
        [int]$observation.Listeners[0].ProcessId -gt 0 -and $recordedPid -ne [int]$observation.Listeners[0].ProcessId) {
        $recordedProcess = Get-HaiseProcessDetails -ProcessId $recordedPid
        if ($recordedProcess) {
            $recordedPidIsLauncher = Test-HaiseProcessAncestor -AncestorProcessId $recordedPid `
                -DescendantProcessId ([int]$observation.Listeners[0].ProcessId)
            if ($recordedPidIsLauncher) {
                Write-Output "PID record PID $recordedPid is a verified ancestor/launcher; listener PID $($observation.Listeners[0].ProcessId) is the server process."
            }
            else {
                Write-Output "PID record PID $recordedPid is active but is not an ancestor of the verified listener. That process will be left untouched; the PID record will be archived after graceful shutdown."
            }
        }
    }
    $listeners = @($observation.Listeners)

    $tokenCandidates = @(Get-HaiseControlTokenCandidates -RepoRoot $RepoRoot)
    $shutdownRequested = $false
    $lastStatus = $null
    foreach ($token in $tokenCandidates) {
        try {
            $headers = @{ Authorization = "Bearer $token" }
            $response = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/control/shutdown" -Method Post -Headers $headers -TimeoutSec 5
            if ($response.shutdown_requested -ne $true -or $response.paused -ne $true) {
                throw 'Shutdown endpoint did not confirm paused graceful shutdown.'
            }
            $shutdownRequested = $true
            break
        }
        catch {
            $lastStatus = Get-HaiseHttpStatusCode -ErrorRecord $_
            if ($lastStatus -eq 401) { continue }
            if ($lastStatus) { throw "Graceful shutdown failed with HTTP $lastStatus; service was not force-stopped." }
            throw 'Graceful shutdown failed; service was not force-stopped. Inspect local logs.'
        }
    }
    if (-not $shutdownRequested) {
        if (-not $NoPrompt -and -not [Console]::IsInputRedirected) {
            $token = Read-HaiseControlTokenSecurely
            if ($token) {
                try {
                    $headers = @{ Authorization = "Bearer $token" }
                    $response = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/control/shutdown" -Method Post -Headers $headers -TimeoutSec 5
                    if ($response.shutdown_requested -ne $true -or $response.paused -ne $true) { throw 'Shutdown endpoint did not confirm paused graceful shutdown.' }
                    $shutdownRequested = $true
                }
                catch {
                    $lastStatus = Get-HaiseHttpStatusCode -ErrorRecord $_
                    if ($lastStatus -eq 401) { throw 'Hidden token was rejected with HTTP 401; service was not force-stopped.' }
                    throw 'Graceful shutdown failed; service was not force-stopped.'
                }
            }
        }
        if (-not $shutdownRequested) {
            if ($lastStatus -eq 401) { throw 'Configured and supplied tokens were rejected with HTTP 401; service was not force-stopped.' }
            throw 'No usable control token; service was not force-stopped.'
        }
    }

    $ownerPid = [int]$observation.Process.ProcessId
    $ownerCreationTime = $observation.Process.CreationTime
    $verifiedLauncherPid = 0
    $verifiedLauncherCreationTime = $null
    if ($record -and $record.launcher_pid) {
        $candidateLauncherPid = 0
        if ([int]::TryParse([string]$record.launcher_pid, [ref]$candidateLauncherPid) -and
            $candidateLauncherPid -gt 0 -and $candidateLauncherPid -ne $ownerPid) {
            $candidateLauncher = Get-HaiseProcessDetails -ProcessId $candidateLauncherPid
            $launcherPathMatches = $false
            if ($candidateLauncher -and $candidateLauncher.ExecutablePath) {
                $launcherPath = [System.IO.Path]::GetFullPath($candidateLauncher.ExecutablePath)
                $launcherPathMatches = @(
                    Get-HaisePythonExecutablePaths -RepoRoot $RepoRoot |
                        Where-Object { $_ -ieq $launcherPath }
                ).Count -gt 0
            }
            $launcherCommandMatches = $candidateLauncher -and $candidateLauncher.CommandLine -and
                $candidateLauncher.CommandLine -match '(?i)(?:-m\s+uvicorn\s+|uvicorn(?:\.exe)?\s+)haise_hunter\.api:app' -and
                $candidateLauncher.CommandLine -match "(?i)--port\s+$Port(?:\s|$)"
            $launcherIsAncestor = $candidateLauncher -and (Test-HaiseProcessAncestor `
                -AncestorProcessId $candidateLauncherPid -DescendantProcessId $ownerPid)
            if ($launcherPathMatches -and $launcherCommandMatches -and $launcherIsAncestor) {
                $verifiedLauncherPid = $candidateLauncherPid
                $verifiedLauncherCreationTime = $candidateLauncher.CreationTime
                Write-Output "Verified launcher PID $verifiedLauncherPid is an ancestor of listener PID $ownerPid; graceful stop will wait for both processes without force-killing either."
            }
        }
    }
    $stopped = $false
    # The application now drains its bounded ML research work before Uvicorn
    # exits. Allow that graceful drain to finish; never force-kill on timeout.
    for ($attempt = 0; $attempt -lt 240; $attempt++) {
        $current = @(Get-HaisePortListeners -Port $Port)
        $currentServer = Get-HaiseProcessDetails -ProcessId $ownerPid
        # StartTime can disappear between Get-Process and the property read
        # while a process exits. Wait for another poll when identity is ambiguous.
        $serverStillOwned = if (-not $currentServer) { $false }
            elseif (-not $currentServer.CreationTime -or -not $ownerCreationTime) { $true }
            else { $currentServer.CreationTime -eq $ownerCreationTime }
        $launcherStillOwned = $false
        if ($verifiedLauncherPid -gt 0 -and $verifiedLauncherCreationTime) {
            $currentLauncher = Get-HaiseProcessDetails -ProcessId $verifiedLauncherPid
            $launcherStillOwned = if (-not $currentLauncher) { $false }
                elseif (-not $currentLauncher.CreationTime) { $true }
                else { $currentLauncher.CreationTime -eq $verifiedLauncherCreationTime }
        }
        if ($current.Count -eq 0 -and -not $serverStillOwned -and -not $launcherStillOwned) { $stopped = $true; break }
        Start-Sleep -Milliseconds 500
    }
    if (-not $stopped) {
        if ($verifiedLauncherPid -gt 0 -and (Get-HaiseProcessDetails -ProcessId $verifiedLauncherPid)) {
            throw "Graceful shutdown was confirmed but verified launcher PID $verifiedLauncherPid or listener PID $ownerPid remains after 120 seconds; no force-stop was attempted."
        }
        throw "Graceful shutdown was confirmed but listener PID $ownerPid remains after 120 seconds; no force-stop was attempted."
    }
    if ($record) {
        $archived = Archive-HaisePidRecordIfOwned -Path $pidPath -Fingerprint $fingerprint
        Write-Output "Preserved the previous PID record at $archived."
    }
    Write-Output "Gracefully stopped verified HAISE listener PID $ownerPid on port $Port; paper entries are paused."
}

function Invoke-HaiseStatus {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][string]$RepoRoot, [Parameter(Mandatory = $true)][int]$Port)
    $RepoRoot = [System.IO.Path]::GetFullPath($RepoRoot)
    $pidPath = Join-Path $RepoRoot ".runtime\haise-$Port.pid"
    $record = Read-HaisePidRecord -Path $pidPath
    $listeners = @(Get-HaisePortListeners -Port $Port)
    if ($listeners.Count -eq 0) {
        if (-not $record) { Write-Output "Service: stopped; no listener or PID record for port $Port."; return }
        $recordPidValue = if ($record.process_id) { $record.process_id } else { $record.launcher_pid }
        $id = 0
        [void][int]::TryParse([string]$recordPidValue, [ref]$id)
        $process = if ($id -gt 0) { Get-HaiseProcessDetails -ProcessId $id } else { $null }
        if ($process) { Write-Output "Service: no listener on port $Port; PID record points to active $($process.Name) PID $id. It was not assumed to be HAISE or stopped." }
        else { Write-Output "Service: stopped; PID record for PID $id is stale and preserved." }
        return
    }
    if ($listeners.Count -ne 1) {
        $ids = ($listeners | ForEach-Object { [string]$_.ProcessId }) -join ', '
        Write-Output "Service: ambiguous; multiple listeners on port $Port (PIDs $ids). No process was changed."
        return
    }
    # Dashboard health can briefly respond more slowly during disk or provider
    # load. Retry only the read-only identity probe, and re-read the listener
    # each time so PID reuse or a listener change is never trusted implicitly.
    $observation = $null
    for ($attempt = 1; $attempt -le 3; $attempt++) {
        $candidateObservation = Get-HaiseAppObservation -RepoRoot $RepoRoot -Port $Port
        $observation = $candidateObservation
        if ($candidateObservation.Verified -or
            $candidateObservation.Reason -ne 'health endpoint unavailable' -or
            $candidateObservation.Listeners.Count -ne 1) {
            break
        }
        if ($attempt -lt 3) { Start-Sleep -Milliseconds (250 * $attempt) }
    }
    $listenerPid = [int]$observation.Listeners[0].ProcessId
    if (-not $observation.Verified) {
        if ($listenerPid -le 0) {
            Write-Output "Service: port $Port is unavailable for bind; Windows did not expose its owner PID ($($observation.Reason)). No process was changed."
        }
        else {
            Write-Output "Service: port $Port is owned by PID $listenerPid, but ownership is unverified ($($observation.Reason)). No process was changed."
        }
        return
    }
    $recordMatches = $record -and [int]$record.process_id -eq $listenerPid -and
        (!$record.project_fingerprint -or $record.project_fingerprint -eq (Get-HaiseProjectFingerprint -RepoRoot $RepoRoot))
    $recordedPidValue = if ($record -and $record.launcher_pid) { $record.launcher_pid } elseif ($record -and $record.process_id) { $record.process_id } else { $null }
    $recordedPid = 0
    $recordedPidIsAncestor = $false
    if ($recordedPidValue -and [int]::TryParse([string]$recordedPidValue, [ref]$recordedPid) -and $recordedPid -ne $listenerPid) {
        $recordedPidIsAncestor = Test-HaiseProcessAncestor -AncestorProcessId $recordedPid -DescendantProcessId $listenerPid
    }
    Write-Output "Service: verified HAISE; server/listener PID $listenerPid; instance $($observation.Health.instance_id); PID record matches=$([bool]$recordMatches); recorded PID is verified launcher ancestor=$([bool]$recordedPidIsAncestor)."
    Write-Output "Health: $($observation.Health.status); crawler=$($observation.Health.crawler); fresh persisted events=$($observation.Health.crawler_persisted_token_event_count)."
    $databaseVerified = $false
    try {
        $authenticated = Get-HaiseAuthenticatedData -RepoRoot $RepoRoot -Port $Port
        if ([int]$authenticated.Storage.process.pid -eq $listenerPid -and
            [string]$authenticated.Storage.process.instance_id -eq [string]$observation.Health.instance_id -and
            $authenticated.Storage.database.path) {
            Write-Output "Active database path (authenticated for this instance): $($authenticated.Storage.database.path)"
            $databaseVerified = $true
        }
    }
    catch { }
    if (-not $databaseVerified) {
        Write-Output 'Active database path: not verified (health identity or authenticated storage diagnostics were unavailable).'
    }
    if ($record -and $record.database_path -and -not $databaseVerified) {
        Write-Output 'The PID record contains a historical database path; it is not treated as the active path without authenticated confirmation.'
    }
    Write-Output 'Trading mode: paper only; launcher forces live trading off.'
}
