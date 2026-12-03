# run.ps1 - convenience launcher for the proxy
# Key lookup order:  $env:WAVE_KEY_1  ->  .secrets\wave_key.txt  ->  prompt at startup
#
# NOTE: this file is deliberately pure ASCII (no em dashes, no box drawing,
# no smart quotes). Windows PowerShell 5.1 reads BOM-less files as ANSI, so
# non-ASCII punctuation here can break string parsing. Keep it ASCII.

param(
    [string]$Config = "config/default.toml",
    [switch]$DebugBuild
)

$ErrorActionPreference = "Stop"
Set-Location -Path $PSScriptRoot

# --- Warn if an instance is already listening on the configured port ------
try {
    $bindLine = Select-String -Path $Config -Pattern '^\s*bind\s*=\s*"([^"]+)"' -ErrorAction SilentlyContinue |
        Select-Object -First 1
    if ($bindLine) {
        $bind = $bindLine.Matches[0].Groups[1].Value
        $port = [int]($bind.Split(':')[-1])
        $listening = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue
        if ($listening) {
            Write-Host "[i] An instance is already listening on $bind (PID $($listening[0].OwningProcess))." -ForegroundColor Yellow
            Write-Host "    Nothing to do. To restart: stop that process, then run this script again." -ForegroundColor DarkGray
            Write-Host "    To stop it:  Stop-Process -Id $($listening[0].OwningProcess)" -ForegroundColor DarkGray
            exit 0
        }
    }
} catch {
    # Port check is best-effort; never block startup because of it.
}

# --- Find the key ---------------------------------------------------------
if (-not $env:WAVE_KEY_1) {
    $keyFile = Join-Path $PSScriptRoot ".secrets\wave_key.txt"
    if (Test-Path $keyFile) {
        $env:WAVE_KEY_1 = (Get-Content $keyFile -Raw).Trim()
        Write-Host "[i] using the key from .secrets\wave_key.txt" -ForegroundColor DarkGray
    } else {
        Write-Host "[!] No key found (WAVE_KEY_1)" -ForegroundColor Yellow
        Write-Host "    Set it permanently:  setx WAVE_KEY_1 `"Your Wave Key`"  then open a new terminal" -ForegroundColor DarkGray
        $secure = Read-Host "    Paste the key here (it will not be echoed)" -AsSecureString
        $bstr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure)
        try {
            $env:WAVE_KEY_1 = [Runtime.InteropServices.Marshal]::PtrToStringAuto($bstr)
        } finally {
            [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
        }
    }
}

if (-not $env:WAVE_PROXY_CONFIG) { $env:WAVE_PROXY_CONFIG = $Config }

# --- Pick the binary ------------------------------------------------------
$exe = if ($DebugBuild) { "target\debug\waveai-proxy.exe" } else { "target\release\waveai-proxy.exe" }
if (-not (Test-Path $exe)) {
    Write-Host "[!] $exe not found - building now (the first build is slow)" -ForegroundColor Yellow
    $mode = if ($DebugBuild) { @() } else { @("--release") }
    cargo build @mode
    if ($LASTEXITCODE -ne 0) { throw "build failed" }
}

Write-Host "[i] config: $env:WAVE_PROXY_CONFIG" -ForegroundColor DarkGray
Write-Host "[i] binary: $exe" -ForegroundColor DarkGray
Write-Host "    (press Ctrl+C to shut down gracefully)" -ForegroundColor DarkGray
& $exe
