function Get-HaiseControlTokenCandidates {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)][string]$RepoRoot,
        [switch]$FileFirst
    )

    $processToken = [Environment]::GetEnvironmentVariable('API_CONTROL_TOKEN', 'Process')
    if ($processToken) { $processToken = $processToken.Trim() }

    $fileToken = $null
    $envPath = Join-Path $RepoRoot '.env'
    if (Test-Path -LiteralPath $envPath -PathType Leaf) {
        try {
            $lines = [System.IO.File]::ReadAllLines($envPath, [System.Text.Encoding]::UTF8)
            foreach ($line in $lines) {
                $match = [regex]::Match($line, '^\s*API_CONTROL_TOKEN\s*=\s*(.*?)\s*$')
                if ($match.Success) {
                    $fileToken = $match.Groups[1].Value.Trim()
                    if (($fileToken.StartsWith('"') -and $fileToken.EndsWith('"')) -or
                        ($fileToken.StartsWith("'") -and $fileToken.EndsWith("'"))) {
                        $fileToken = $fileToken.Substring(1, $fileToken.Length - 2)
                    }
                }
            }
        }
        catch {
            throw 'Could not read API_CONTROL_TOKEN from .env; no token value was logged.'
        }
    }

    $ordered = @()
    if ($FileFirst) { $ordered = @($fileToken, $processToken) }
    else { $ordered = @($processToken, $fileToken) }

    $unique = New-Object 'System.Collections.Generic.List[string]'
    foreach ($candidate in $ordered) {
        if ($candidate -and -not $unique.Contains($candidate)) {
            [void]$unique.Add($candidate)
        }
    }
    return $unique.ToArray()
}

function Read-HaiseControlTokenSecurely {
    [CmdletBinding()]
    param()

    $secureValue = Read-Host -Prompt 'Enter the token currently accepted by the running HAISE service (input is hidden)' -AsSecureString
    if (-not $secureValue -or $secureValue.Length -eq 0) { return $null }

    $pointer = [IntPtr]::Zero
    try {
        $pointer = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secureValue)
        return [Runtime.InteropServices.Marshal]::PtrToStringBSTR($pointer)
    }
    finally {
        if ($pointer -ne [IntPtr]::Zero) {
            [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($pointer)
        }
        if ($secureValue) { $secureValue.Dispose() }
    }
}

function Get-HaiseHttpStatusCode {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][System.Management.Automation.ErrorRecord]$ErrorRecord)

    try {
        if ($ErrorRecord.Exception.Response -and $null -ne $ErrorRecord.Exception.Response.StatusCode) {
            return [int]$ErrorRecord.Exception.Response.StatusCode
        }
    }
    catch { return $null }
    return $null
}

function Get-HaiseProjectFingerprint {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][string]$RepoRoot)

    $root = [System.IO.Path]::GetFullPath($RepoRoot).TrimEnd('\').ToLowerInvariant()
    $sha = [System.Security.Cryptography.SHA256]::Create()
    try {
        $bytes = [System.Text.Encoding]::UTF8.GetBytes($root)
        $hash = $sha.ComputeHash($bytes)
        return [System.BitConverter]::ToString($hash).Replace('-', '').ToLowerInvariant().Substring(0, 16)
    }
    finally { $sha.Dispose() }
}

function Get-HaisePythonExecutablePaths {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][string]$RepoRoot)

    $venvPython = [System.IO.Path]::GetFullPath((Join-Path $RepoRoot '.venv\Scripts\python.exe'))
    if (-not (Test-Path -LiteralPath $venvPython -PathType Leaf)) { return @() }
    $paths = New-Object 'System.Collections.Generic.List[string]'
    [void]$paths.Add($venvPython)
    try {
        $baseExecutable = (& $venvPython -I -c "import sys; print(getattr(sys, '_base_executable', ''))" 2>$null | Select-Object -Last 1)
        if ($LASTEXITCODE -eq 0 -and $baseExecutable) {
            $baseExecutable = [System.IO.Path]::GetFullPath(([string]$baseExecutable).Trim())
            if ((Test-Path -LiteralPath $baseExecutable -PathType Leaf) -and -not $paths.Contains($baseExecutable)) {
                [void]$paths.Add($baseExecutable)
            }
        }
    }
    catch { }
    return @($paths.ToArray())
}

function Get-HaisePortListeners {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][ValidateRange(1, 65535)][int]$Port)

    $found = New-Object 'System.Collections.Generic.List[object]'
    try {
        $connections = @(Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction Stop)
        foreach ($connection in $connections) {
            [void]$found.Add([pscustomobject]@{
                LocalAddress = $connection.LocalAddress
                LocalPort = [int]$connection.LocalPort
                ProcessId = [int]$connection.OwningProcess
                Source = 'Get-NetTCPConnection'
            })
        }
    }
    catch { }

    $netstat = Join-Path $env:WINDIR 'System32\netstat.exe'
    if (Test-Path -LiteralPath $netstat -PathType Leaf) {
        try {
        foreach ($line in (& $netstat -ano -p tcp 2>$null)) {
            if ($line -match '^\s*TCP\s+(\S+):(\d+)\s+\S+\s+LISTENING\s+(\d+)\s*$' -and
                [int]$Matches[2] -eq $Port) {
                [void]$found.Add([pscustomobject]@{
                    LocalAddress = $Matches[1]
                    LocalPort = $Port
                    ProcessId = [int]$Matches[3]
                    Source = 'netstat'
                })
            }
        }
        }
        catch { }
    }

    if ($found.Count -eq 0) {
        # Some restricted Windows sessions return an empty PID table. Probe the
        # actual bind address before launching; if it is unavailable, fail closed
        # with an unknown owner instead of starting a process that will collide.
        $probe = New-Object System.Net.Sockets.TcpListener([System.Net.IPAddress]::Parse('127.0.0.1'), $Port)
        try {
            $probe.Server.ExclusiveAddressUse = $true
            $probe.Start()
            $probe.Stop()
            return @()
        }
        catch {
            try { $probe.Stop() } catch { }
            [void]$found.Add([pscustomobject]@{
                LocalAddress = '127.0.0.1'
                LocalPort = $Port
                ProcessId = 0
                Source = 'bind-probe-unavailable-owner-unknown'
            })
        }
        finally { try { $probe.Stop() } catch { } }
    }
    return @($found.ToArray() | Group-Object ProcessId | ForEach-Object { $_.Group[0] } | Sort-Object ProcessId)
}

function Get-HaiseProcessDetails {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][ValidateRange(1, 2147483647)][int]$ProcessId)

    $process = Get-Process -Id $ProcessId -ErrorAction SilentlyContinue
    if (-not $process) { return $null }
    $commandLine = $null
    $parentProcessId = 0
    try {
        $cim = Get-CimInstance -ClassName Win32_Process -Filter "ProcessId = $ProcessId" -ErrorAction Stop
        if ($cim) {
            $commandLine = $cim.CommandLine
            [void][int]::TryParse([string]$cim.ParentProcessId, [ref]$parentProcessId)
        }
    }
    catch {
        try {
            $wmi = Get-WmiObject -Class Win32_Process -Filter "ProcessId = $ProcessId" -ErrorAction Stop
            if ($wmi) {
                $commandLine = $wmi.CommandLine
                [void][int]::TryParse([string]$wmi.ParentProcessId, [ref]$parentProcessId)
            }
        }
        catch { $commandLine = $null }
    }
    $path = $null
    try { $path = $process.Path } catch { $path = $null }
    $creationTime = $null
    try { $creationTime = $process.StartTime } catch { $creationTime = $null }
    return [pscustomobject]@{
        ProcessId = [int]$process.Id
        Name = [string]$process.ProcessName
        ExecutablePath = $path
        CommandLine = $commandLine
        ParentProcessId = $parentProcessId
        CreationTime = $creationTime
    }
}

function Test-HaiseProcessAncestor {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)][ValidateRange(1, 2147483647)][int]$AncestorProcessId,
        [Parameter(Mandatory = $true)][ValidateRange(1, 2147483647)][int]$DescendantProcessId,
        [Parameter()][ValidateRange(1, 64)][int]$MaximumDepth = 16,
        [Parameter()][scriptblock]$ProcessLookup = { param($id) Get-HaiseProcessDetails -ProcessId $id }
    )

    if ($AncestorProcessId -eq $DescendantProcessId) { return $false }
    $current = & $ProcessLookup $DescendantProcessId
    $seen = @{}
    for ($depth = 0; $depth -lt $MaximumDepth -and $current; $depth++) {
        $parentId = 0
        if (-not [int]::TryParse([string]$current.ParentProcessId, [ref]$parentId) -or $parentId -le 0) {
            return $false
        }
        if ($seen.ContainsKey($parentId)) { return $false }
        $seen[$parentId] = $true
        $parent = & $ProcessLookup $parentId
        if (-not $parent) { return $false }
        if (-not $current.CreationTime -or -not $parent.CreationTime) { return $false }
        if ([DateTime]$parent.CreationTime -gt [DateTime]$current.CreationTime) {
            # The parent PID was reused after the child started; this is not lineage.
            return $false
        }
        if ($parentId -eq $AncestorProcessId) { return $true }
        $current = $parent
    }
    return $false
}

function Test-HaiseProcessIdentity {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)][AllowNull()]$Process,
        [Parameter(Mandatory = $true)][AllowNull()]$Health,
        [Parameter(Mandatory = $true)][string]$RepoRoot,
        [Parameter(Mandatory = $true)][int]$Port
    )

    if (-not $Process -or -not $Health -or $Health.status -ne 'ok') { return $false }
    $expectedPythonPaths = @(Get-HaisePythonExecutablePaths -RepoRoot $RepoRoot)
    $fingerprint = Get-HaiseProjectFingerprint -RepoRoot $RepoRoot
    if ($Health.service -eq 'haise-ai-hunter-pro') {
        if ([int]$Health.pid -ne [int]$Process.ProcessId -or
            [string]$Health.project_fingerprint -ne $fingerprint) { return $false }
    }
    elseif (-not $Process.CommandLine) {
        # Legacy health responses lack an instance identity; require command-line evidence.
        return $false
    }

    if (-not $Process.ExecutablePath) {
        # Some Windows installations deny Get-Process.Path and Win32_Process.CommandLine
        # even for a same-user process. In that case, accept identity only when the
        # existing launcher record, health identity, exact process/listener PID, Python
        # executable recorded at launch, and three independent start times agree. This
        # prevents a stale PID record from blessing a reused PID or unrelated listener.
        if ($Health.service -ne 'haise-ai-hunter-pro' -or -not $Process.CreationTime) {
            return $false
        }
        $recordPath = Join-Path $RepoRoot ".runtime\haise-$Port.pid"
        try { $record = Read-HaisePidRecord -Path $recordPath } catch { return $false }
        if (-not $record -or
            [int]$record.process_id -ne [int]$Process.ProcessId -or
            [int]$record.listener_pid -ne [int]$Process.ProcessId -or
            [int]$record.port -ne $Port -or
            [string]$record.project_fingerprint -ne $fingerprint -or
            [string]$record.instance_id -ne [string]$Health.instance_id -or
            [string]$record.state -ne 'running' -or
            $record.command_line_verified -ne $true -or
            [string]$Process.Name -notmatch '^(?i:python|pythonw)$') {
            return $false
        }
        $recordPythonPath = $null
        try { $recordPythonPath = [System.IO.Path]::GetFullPath([string]$record.executable_path) }
        catch { return $false }
        if (-not ($expectedPythonPaths | Where-Object { $_ -ieq $recordPythonPath })) {
            return $false
        }
        try {
            if ($record.started_at -is [DateTime]) {
                [DateTimeOffset]$recordStarted = $record.started_at
            }
            else {
                [DateTimeOffset]$recordStarted = [DateTimeOffset]::Parse(
                    [string]$record.started_at,
                    [Globalization.CultureInfo]::InvariantCulture,
                    [Globalization.DateTimeStyles]::AssumeUniversal
                )
            }
            if ($Health.started_at -is [DateTime]) {
                [DateTimeOffset]$healthStarted = $Health.started_at
            }
            else {
                [DateTimeOffset]$healthStarted = [DateTimeOffset]::Parse(
                    [string]$Health.started_at,
                    [Globalization.CultureInfo]::InvariantCulture,
                    [Globalization.DateTimeStyles]::AssumeUniversal
                )
            }
            [DateTimeOffset]$processStarted = $Process.CreationTime
        }
        catch { return $false }
        if ([Math]::Abs(($recordStarted - $healthStarted).TotalSeconds) -gt 10 -or
            [Math]::Abs(($processStarted - $healthStarted).TotalSeconds) -gt 10) {
            return $false
        }
        return $true
    }

    $actualPythonPath = [System.IO.Path]::GetFullPath($Process.ExecutablePath)
    $pathMatches = $false
    foreach ($expectedPythonPath in $expectedPythonPaths) {
        if ($actualPythonPath -ieq $expectedPythonPath) { $pathMatches = $true; break }
    }
    if (-not $pathMatches) { return $false }

    if (-not $Process.CommandLine) { return ($Health.service -eq 'haise-ai-hunter-pro') }
    return (
        $Process.CommandLine -match '(?i)(?:-m\s+uvicorn\s+|uvicorn(?:\.exe)?\s+)haise_hunter\.api:app' -and
        $Process.CommandLine -match "(?i)--port\s+$Port(?:\s|$)"
    )
}

function Read-HaisePidRecord {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][string]$Path)

    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) { return $null }
    $raw = (Get-Content -LiteralPath $Path -Raw -ErrorAction Stop).Trim()
    if (-not $raw) { throw "PID record is empty: $Path" }
    if ($raw.StartsWith('{')) {
        try { return ($raw | ConvertFrom-Json -ErrorAction Stop) }
        catch { throw "PID record JSON is invalid: $Path" }
    }
    $legacyPid = 0
    if ([int]::TryParse($raw, [ref]$legacyPid) -and $legacyPid -gt 0) {
        return [pscustomobject]@{ schema_version = 0; process_id = $legacyPid; port = $null }
    }
    throw "PID record is invalid: $Path"
}

function Write-HaisePidRecord {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][string]$Path, [Parameter(Mandatory = $true)]$Record)

    $directory = Split-Path -Parent $Path
    if (-not (Test-Path -LiteralPath $directory -PathType Container)) {
        New-Item -ItemType Directory -Path $directory -Force | Out-Null
    }
    $temporary = "$Path.tmp.$([Guid]::NewGuid().ToString('N'))"
    $backup = "$Path.previous.$([DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ'))"
    if (Test-Path -LiteralPath $backup) { $backup = "$backup.$([Guid]::NewGuid().ToString('N'))" }
    $json = ConvertTo-Json -InputObject $Record -Depth 8 -Compress
    try {
        [System.IO.File]::WriteAllText($temporary, $json, (New-Object System.Text.UTF8Encoding($false)))
        if (Test-Path -LiteralPath $Path -PathType Leaf) {
            [System.IO.File]::Replace($temporary, $Path, $backup)
            if (Test-Path -LiteralPath $backup -PathType Leaf) { Remove-Item -LiteralPath $backup -Force }
        }
        else { [System.IO.File]::Move($temporary, $Path) }
    }
    finally {
        if (Test-Path -LiteralPath $temporary) { Remove-Item -LiteralPath $temporary -Force -ErrorAction SilentlyContinue }
    }
}

function Enter-HaiseLifecycleLock {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)][string]$RepoRoot,
        [Parameter(Mandatory = $true)][ValidateRange(1024, 65535)][int]$Port
    )

    $fingerprint = Get-HaiseProjectFingerprint -RepoRoot $RepoRoot
    $mutexName = "Local\HAISE_$($fingerprint)_$Port"
    $mutex = [System.Threading.Mutex]::new($false, $mutexName)
    $acquired = $false
    try {
        try { $acquired = $mutex.WaitOne(30000) }
        catch [System.Threading.AbandonedMutexException] { $acquired = $true }
        if (-not $acquired) { throw "Another lifecycle operation is still in progress for port $Port." }
        return [pscustomobject]@{ Mutex = $mutex; Acquired = $true }
    }
    catch {
        if (-not $acquired) { $mutex.Dispose() }
        throw
    }
}

function Exit-HaiseLifecycleLock {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][AllowNull()]$Lock)

    if (-not $Lock) { return }
    try {
        if ($Lock.Acquired) { $Lock.Mutex.ReleaseMutex() }
    }
    finally { $Lock.Mutex.Dispose() }
}

function Get-HaiseDatabaseUrl {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][string]$RepoRoot)

    $pythonExe = Join-Path $RepoRoot '.venv\Scripts\python.exe'
    if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) {
        throw 'Project Python environment is missing; database configuration could not be resolved.'
    }
    Push-Location ([System.IO.Path]::GetFullPath($RepoRoot))
    try {
        $previousErrorActionPreference = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        try { $resolved = @(& $pythonExe -m haise_hunter.database_config --root ([System.IO.Path]::GetFullPath($RepoRoot)) --include-url 2>&1) }
        finally { $ErrorActionPreference = $previousErrorActionPreference }
        if ($LASTEXITCODE -ne 0 -or $resolved.Count -eq 0) {
            throw 'Effective database configuration could not be resolved; no application was started.'
        }
        try { $databaseConfiguration = [string]$resolved[-1] | ConvertFrom-Json -ErrorAction Stop }
        catch { throw 'Effective database configuration could not be parsed; no application was started.' }
        if (-not $databaseConfiguration.url -or -not $databaseConfiguration.source) {
            throw 'Effective database configuration was incomplete; no application was started.'
        }
        return [pscustomobject]@{
            Source = [string]$databaseConfiguration.source
            Url = [string]$databaseConfiguration.url
        }
    }
    finally { Pop-Location }
}

function Set-HaiseChildEnvironment {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)][int]$Port,
        [Parameter(Mandatory = $true)][string]$ControlToken,
        [Parameter(Mandatory = $true)][string]$DatabaseUrl
    )

    $names = @(
        'API_CONTROL_TOKEN', 'LIVE_TRADING_ENABLED', 'PAPER_TRADING', 'DATABASE_URL',
        'PUMPPORTAL_SUBSCRIBE_TRADES', 'SOLANA_KEYPAIR_JSON', 'API_HOST', 'API_PORT'
    )
    $previous = @{}
    foreach ($name in $names) {
        $previous[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
    }
    [Environment]::SetEnvironmentVariable('API_CONTROL_TOKEN', $ControlToken, 'Process')
    [Environment]::SetEnvironmentVariable('DATABASE_URL', $DatabaseUrl, 'Process')
    [Environment]::SetEnvironmentVariable('LIVE_TRADING_ENABLED', 'false', 'Process')
    [Environment]::SetEnvironmentVariable('PAPER_TRADING', 'true', 'Process')
    [Environment]::SetEnvironmentVariable('PUMPPORTAL_SUBSCRIBE_TRADES', 'false', 'Process')
    [Environment]::SetEnvironmentVariable('SOLANA_KEYPAIR_JSON', '', 'Process')
    [Environment]::SetEnvironmentVariable('API_HOST', '127.0.0.1', 'Process')
    [Environment]::SetEnvironmentVariable('API_PORT', [string]$Port, 'Process')
    return $previous
}

function Restore-HaiseParentEnvironment {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][System.Collections.IDictionary]$Previous)

    foreach ($name in $Previous.Keys) {
        [Environment]::SetEnvironmentVariable([string]$name, $Previous[$name], 'Process')
    }
}
