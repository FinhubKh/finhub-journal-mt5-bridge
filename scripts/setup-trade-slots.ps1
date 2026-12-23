# Provision 4 isolated portable MT5 terminals dedicated exclusively to Live Trading Terminal sessions.
# Never touches mt5-slot-1..4 (sync) or mt5-quotes (chart relay).
# Run once on GCP Windows VM (as Administrator / finhubkh user).
param(
    [string]$SourceTerminalDir = "C:\finhubkh\mt5-portable",
    [string]$BaseDir = "C:\finhubkh",
    [int]$Count = 4
)

$ErrorActionPreference = "Stop"

if (-not (Test-Path (Join-Path $SourceTerminalDir "terminal64.exe"))) {
    throw "Source terminal64.exe not found in $SourceTerminalDir"
}

for ($i = 1; $i -le $Count; $i++) {
    $dest = Join-Path $BaseDir "mt5-trade-$i"
    if (-not (Test-Path (Join-Path $dest "terminal64.exe"))) {
        Write-Host "Cloning $SourceTerminalDir -> $dest ..."
        New-Item -ItemType Directory -Force -Path $dest | Out-Null
        robocopy $SourceTerminalDir $dest /E /NFL /NDL /NJH /NJS /XD Logs logs MQL5\Logs Bases\History Temp | Out-Null
        if ($LASTEXITCODE -ge 8) { throw "robocopy failed for $dest (code $LASTEXITCODE)" }
    } else {
        Write-Host "Slot already exists: $dest"
    }

    # Ensure common.ini has Enabled=1, AllowLiveTrading=1, and Api=0 (in MT5, Api=1 DISABLES external Python API!)
    $cfgDir = Join-Path $dest "Config"
    New-Item -ItemType Directory -Force -Path $cfgDir | Out-Null
    $commonIni = Join-Path $cfgDir "common.ini"
    $content = ""
    if (Test-Path $commonIni) {
        $content = Get-Content -Path $commonIni -Raw -ErrorAction SilentlyContinue
    }
    $content = $content -replace "(?m)^(?:Login|Server)=.*\r?\n?", ""
    if ($content -notmatch "(?m)^\[Experts\]") {
        $content = $content.TrimEnd() + "`r`n`r`n[Experts]`r`nAllowLiveTrading=1`r`nEnabled=1`r`nAccount=0`r`nProfile=0`r`nApi=0`r`n"
    } else {
        $content = $content -replace "(?m)^Enabled=\d+", "Enabled=1"
        $content = $content -replace "(?m)^Api=\d+", "Api=0"
        if ($content -notmatch "(?m)^Api=") {
            $content = $content -replace "(?m)^(\[Experts\]\r?\n)", "`$1Api=0`r`n"
        }
        if ($content -notmatch "(?m)^AllowLiveTrading=") {
            $content = $content -replace "(?m)^(\[Experts\]\r?\n)", "`$1AllowLiveTrading=1`r`n"
        }
    }
    [System.IO.File]::WriteAllText($commonIni, $content, [System.Text.Encoding]::Unicode)
    # Clear any copied saved account credentials from config so trade slots boot clean
    foreach ($f in @("accounts.dat")) {
        $p = Join-Path $cfgDir $f
        if (Test-Path $p) { Remove-Item -Force $p -ErrorAction SilentlyContinue }
    }
    Write-Host "Configured $dest (AutoTrading enabled)"
}

Write-Host "All $Count live trade slots ready."
