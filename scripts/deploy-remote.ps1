# Deploy refresh on the Windows bridge VM.
# Called by GitHub Actions after syncing app code (preserves .env / .venv / MT5).
$ErrorActionPreference = "Stop"
$Log = "C:\finhubkh\deploy-remote.log"
$Root = "C:\finhubkh\finhubkh-mt5-bridge"
$VenvPy = "$Root\.venv\Scripts\python.exe"
$Pip = "$Root\.venv\Scripts\pip.exe"
$Staging = "C:\finhubkh\deploy-staging"

function Log($m) {
  $line = "$(Get-Date -Format o) $m"
  Add-Content -Path $Log -Value $line -ErrorAction SilentlyContinue
  Write-Host $line
}

Log "=== deploy-remote begin ==="

if (-not (Test-Path $Root)) {
  throw "Missing bridge root $Root"
}
if (-not (Test-Path "$Root\.env")) {
  throw "Missing $Root\.env - refuse deploy without env"
}
if (-not (Test-Path $VenvPy)) {
  throw "Missing venv python at $VenvPy"
}

# 1) Apply staged files if present (uploaded by CI)
if (Test-Path $Staging) {
  Log "Syncing staged files into $Root"
  $exclude = @(".env", ".venv", "logs", ".git", "__pycache__", ".pytest_cache")
  Get-ChildItem $Staging -Force | ForEach-Object {
    # Skip macOS AppleDouble / resource-fork junk (._*) from local Tailscale deploys.
    if ($exclude -contains $_.Name -or $_.Name -like "._*") {
      Log ("Skip {0}" -f $_.Name)
      return
    }
    $dest = Join-Path $Root $_.Name
    if ($_.PSIsContainer) {
      robocopy $_.FullName $dest /MIR /NFL /NDL /NJH /NJS /XD __pycache__ .pytest_cache logs .venv .git | Out-Null
      if ($LASTEXITCODE -ge 8) { throw "robocopy failed for $($_.Name) code=$LASTEXITCODE" }
      Log ("Mirrored dir {0}" -f $_.Name)
    } else {
      Copy-Item $_.FullName $dest -Force
      Log ("Copied file {0}" -f $_.Name)
    }
  }
} else {
  Log "No staging dir - refreshing deps/services only"
}

# 1b) Refresh MT4 companion indicator so Account History → All History works for old trades.
$EaSrc = Join-Path $Root "ea\FinhubJournal_BridgeExport.mq4"
$Mt4Root = "C:\finhubkh\mt4-portable"
if ((Test-Path $EaSrc) -and (Test-Path $Mt4Root)) {
  foreach ($sub in @("MQL4\Indicators", "MQL4\Experts")) {
    $dir = Join-Path $Mt4Root $sub
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
    $dst = Join-Path $dir "FinhubJournal_BridgeExport.mq4"
    Copy-Item $EaSrc $dst -Force
    Log ("Copied companion EA to {0}" -f $dst)
  }
  $metaEditor = Join-Path $Mt4Root "metaeditor.exe"
  $compileTarget = Join-Path $Mt4Root "MQL4\Indicators\FinhubJournal_BridgeExport.mq4"
  if ((Test-Path $metaEditor) -and (Test-Path $compileTarget)) {
    Log "Compiling FinhubJournal_BridgeExport.mq4"
    Start-Process -FilePath $metaEditor -ArgumentList "/compile:$compileTarget" -Wait -NoNewWindow -ErrorAction SilentlyContinue
    $ex4 = Join-Path $Mt4Root "MQL4\Indicators\FinhubJournal_BridgeExport.ex4"
    if (Test-Path $ex4) {
      Copy-Item $ex4 (Join-Path $Mt4Root "MQL4\Experts\FinhubJournal_BridgeExport.ex4") -Force -ErrorAction SilentlyContinue
      Log "Compiled FinhubJournal_BridgeExport.ex4"
    } else {
      Log "WARNING: metaeditor did not produce .ex4 - recompile in MetaEditor on the VM if MT4 history stays empty"
    }
  }
} else {
  Log "Skip EA refresh (missing $EaSrc or $Mt4Root)"
}

# 2) Dependencies (venv only)
Log "pip install -r requirements.txt"
& $Pip install -r "$Root\requirements.txt"
if ($LASTEXITCODE -ne 0) { throw "pip install requirements failed" }
& $Pip install "MetaTrader5>=5.0.45" "numpy<2" pywin32 psutil
if ($LASTEXITCODE -ne 0) { throw "pip install MT5 extras failed" }

function Stop-ListenersOnPort([int]$Port) {
  Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue |
    ForEach-Object {
      $procId = $_.OwningProcess
      if ($procId) {
        Log ("Stopping pid={0} on port {1}" -f $procId, $Port)
        Stop-Process -Id $procId -Force -ErrorAction SilentlyContinue
      }
    }
}

function Restart-NamedTask([string]$Name) {
  $task = Get-ScheduledTask -TaskName $Name -ErrorAction SilentlyContinue
  if (-not $task) {
    Log ("WARNING: scheduled task $Name missing")
    return $false
  }
  if ($task.State -eq "Disabled") {
    Log ("WARNING: scheduled task $Name is disabled")
    return $false
  }
  Log "Restarting scheduled task $Name"
  try {
    Stop-ScheduledTask -TaskName $Name -ErrorAction SilentlyContinue
    Start-Sleep -Seconds 1
    Start-ScheduledTask -TaskName $Name -ErrorAction Stop
    return $true
  } catch {
    Log ("WARNING: could not start scheduled task ${Name}: {0}" -f $_.Exception.Message)
    return $false
  }
}

function Start-DetachedProcess([string]$Exe, [string]$ArgLine, [string]$Cwd) {
  # Break out of the OpenSSH job object so the process survives when deploy SSH ends.
  $cmd = "`"$Exe`" $ArgLine"
  $res = Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments @{
    CommandLine      = $cmd
    CurrentDirectory = $Cwd
  }
  if ($res.ReturnValue -ne 0) {
    throw ("Win32_Process.Create failed code={0} cmd={1}" -f $res.ReturnValue, $cmd)
  }
  return $res.ProcessId
}

# 3) Restart API via scheduled tasks (SYSTEM) so it survives SSH logoff.
# Start-Process uvicorn from this session dies when deploy SSH ends.
Log "Restarting API scheduled tasks"
Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
  Where-Object { $_.CommandLine -and $_.CommandLine -like "*uvicorn*app.main*" } |
  ForEach-Object {
    Log ("Stop uvicorn pid={0}" -f $_.ProcessId)
    Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue
  }
Stop-ListenersOnPort 80
Stop-ListenersOnPort 8788
Start-Sleep -Seconds 2

$api80 = Restart-NamedTask "FinhubkhApi80"
$api8788 = Restart-NamedTask "FinhubkhApi8788"
if (-not ($api80 -or $api8788)) {
  Log "No API scheduled tasks - starting uvicorn detached (SSH-safe)"
  $pid80 = Start-DetachedProcess $VenvPy "-m uvicorn app.main:app --host 0.0.0.0 --port 80" $Root
  $pid8788 = Start-DetachedProcess $VenvPy "-m uvicorn app.main:app --host 0.0.0.0 --port 8788" $Root
  Log ("Detached uvicorn80={0} uvicorn8788={1}" -f $pid80, $pid8788)
}

# 4) Restart supervisor/workers only (do NOT kill terminal64)
Log "Restarting workers.supervisor (MT5 stays up)"
Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
  Where-Object {
    $_.CommandLine -and (
      $_.CommandLine -like "*workers.supervisor*" -or
      $_.CommandLine -like "*workers.run_worker*"
    )
  } |
  ForEach-Object {
    Log ("Stop worker pid={0}" -f $_.ProcessId)
    Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue
  }
Start-Sleep -Seconds 2
if (-not (Restart-NamedTask "FinhubkhMt5Worker")) {
  $register = Join-Path $Root "scripts\register-worker-task.ps1"
  if (Test-Path $register) {
    Log "Registering missing FinhubkhMt5Worker scheduled task"
    try {
      & $register
      Start-ScheduledTask -TaskName "FinhubkhMt5Worker" -ErrorAction Stop
      Log "Started FinhubkhMt5Worker scheduled task"
    } catch {
      Log ("WARNING: could not register/start FinhubkhMt5Worker: {0}" -f $_.Exception.Message)
      Log "Starting workers.supervisor detached (SSH-safe fallback)"
      $supPid = Start-DetachedProcess $VenvPy "-m workers.supervisor" $Root
      Log ("Detached supervisor pid={0}" -f $supPid)
    }
  } else {
    Log "Starting workers.supervisor detached (no FinhubkhMt5Worker task)"
    $supPid = Start-DetachedProcess $VenvPy "-m workers.supervisor" $Root
    Log ("Detached supervisor pid={0}" -f $supPid)
  }
}

# 4b) Restart Trade Pool (127.0.0.1:8790) when idle so terminal session & copy upgrades go live
Log "Checking FinhubkhMt5TradePool (port 8790)"
$poolTask = Get-ScheduledTask -TaskName "FinhubkhMt5TradePool" -ErrorAction SilentlyContinue
if ($poolTask -and $poolTask.State -ne "Disabled") {
  $activeSessions = 0
  try {
    $poolHealth = (Invoke-WebRequest -UseBasicParsing http://127.0.0.1:8790/health -TimeoutSec 4).Content | ConvertFrom-Json
    if ($poolHealth.active_sessions) { $activeSessions = [int]$poolHealth.active_sessions }
  } catch {
    $activeSessions = 0
  }
  if ($activeSessions -eq 0) {
    Log "Restarting FinhubkhMt5TradePool (0 active sessions)"
    Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
      Where-Object { $_.CommandLine -and $_.CommandLine -like "*trading.trade_pool_server*" } |
      ForEach-Object {
        Log ("Stop trade_pool_server pid={0}" -f $_.ProcessId)
        Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue
      }
    Stop-ListenersOnPort 8790
    Start-Sleep -Seconds 2
    Restart-NamedTask "FinhubkhMt5TradePool" | Out-Null
  } else {
    Log ("Skip FinhubkhMt5TradePool restart ({0} active trading sessions live)" -f $activeSessions)
  }
}

# 5) Health
Start-Sleep -Seconds 6
try {
  $h = (Invoke-WebRequest -UseBasicParsing http://127.0.0.1/health -TimeoutSec 10).Content
  Log "health $h"
} catch {
  try {
    $h = (Invoke-WebRequest -UseBasicParsing http://127.0.0.1:8788/health -TimeoutSec 10).Content
    Log "health8788 $h"
  } catch {
    throw ("Health check failed: {0}" -f $_.Exception.Message)
  }
}

if (Test-Path $Staging) {
  Remove-Item $Staging -Recurse -Force -ErrorAction SilentlyContinue
  Log "Removed staging"
}

Log "=== deploy-remote done ==="
