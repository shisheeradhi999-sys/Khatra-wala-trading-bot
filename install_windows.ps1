[CmdletBinding()]
param([switch]$CheckOnly)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$venvPath = Join-Path $repoRoot ".venv"
$pythonExe = Join-Path $venvPath "Scripts\python.exe"

function New-ApiControlToken {
    $tokenBytes = New-Object byte[] 32
    $generator = [Security.Cryptography.RandomNumberGenerator]::Create()
    try { $generator.GetBytes($tokenBytes) } finally { $generator.Dispose() }
    return [System.BitConverter]::ToString($tokenBytes).Replace("-", "").ToLowerInvariant()
}

if ($CheckOnly) {
    $probeToken = New-ApiControlToken
    if ($probeToken -notmatch '^[0-9a-f]{64}$') { throw "Cryptographic token generation check failed." }
    $utf8Encoding = [System.Text.UTF8Encoding]::new($false)
    if ($utf8Encoding.GetPreamble().Length -ne 0) { throw "UTF-8 output encoding check failed." }
    $scriptFiles = Get-ChildItem -LiteralPath $repoRoot -Filter "*.ps1" -File
    foreach ($scriptFile in $scriptFiles) {
        $parseTokens = $null
        $parseErrors = $null
        [System.Management.Automation.Language.Parser]::ParseFile(
            $scriptFile.FullName, [ref]$parseTokens, [ref]$parseErrors
        ) | Out-Null
        if ($parseErrors.Count -gt 0) {
            throw "PowerShell parse failed for $($scriptFile.Name): $($parseErrors[0].Message)"
        }
    }
    Write-Output "PowerShell $($PSVersionTable.PSVersion) compatibility check passed: $($scriptFiles.Count) scripts parsed, 256-bit token conversion passed, and UTF-8 writer compatibility passed. No project files were changed."
    exit 0
}

if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) {
    $pythonLauncher = Get-Command py -ErrorAction SilentlyContinue
    if ($pythonLauncher) {
        & $pythonLauncher.Source -3 -c "import sys; raise SystemExit(0 if sys.version_info >= (3, 12) else 1)"
        if ($LASTEXITCODE -ne 0) { throw "Python 3.12 or newer is required. Install it from python.org and retry." }
        & $pythonLauncher.Source -3 -m venv $venvPath
    }
    else {
        $pythonCommand = Get-Command python -ErrorAction SilentlyContinue
        if (-not $pythonCommand) { throw "Python 3.12 or newer was not found. Install Python and enable the py launcher." }
        & $pythonCommand.Source -c "import sys; raise SystemExit(0 if sys.version_info >= (3, 12) else 1)"
        if ($LASTEXITCODE -ne 0) { throw "Python 3.12 or newer is required." }
        & $pythonCommand.Source -m venv $venvPath
    }
    if ($LASTEXITCODE -ne 0) { throw "Could not create the project virtual environment." }
}

$pythonExe = Join-Path $venvPath "Scripts\python.exe"
if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) { throw "Virtual environment creation did not produce Python." }
Push-Location $repoRoot
try {
    & $pythonExe -m pip install -e ".[dev]"
    if ($LASTEXITCODE -ne 0) { throw "Dependency installation failed. Check network access and retry." }
}
finally { Pop-Location }

$envPath = Join-Path $repoRoot ".env"
if (-not (Test-Path -LiteralPath $envPath -PathType Leaf)) {
    $templatePath = Join-Path $repoRoot ".env.example"
    if (-not (Test-Path -LiteralPath $templatePath -PathType Leaf)) { throw ".env.example is missing." }
    $apiToken = New-ApiControlToken
    $contents = [System.IO.File]::ReadAllText($templatePath)
    $contents = [regex]::Replace($contents, '(?m)^API_CONTROL_TOKEN=.*$', "API_CONTROL_TOKEN=$apiToken")
    [System.IO.File]::WriteAllText($envPath, $contents, [System.Text.UTF8Encoding]::new($false))
    Write-Output "Created a private .env file with a random local API control token. Retrieve it locally when connecting the dashboard."
}
else {
    Write-Output "Existing .env file preserved without modification."
}

$runtimePath = Join-Path $repoRoot ".runtime"
New-Item -ItemType Directory -Path $runtimePath -Force | Out-Null
Write-Output "Installation finished. Live trading remains disabled; no wallet key was created or loaded."
