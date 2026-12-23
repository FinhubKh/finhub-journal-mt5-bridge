# Self-healing watchdog for FinHubKh MT5 Bridge on Windows GCE.
# Checks Memurai (Redis), Cloudflared, uvicorn :8788, and workers.supervisor / workers_alive.
# Restarts anything missing and sends a Telegram alert (if TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID are in .env).
#
# Register to run every 5 minutes in interactive desktop session:
#   powershell -ExecutionPolicy Bypass -File scripts\watchdog-bridge.ps1 -RegisterTask

param(
  [string]$Root = "C:\finhubkh\finhubkh-mt5-bridge",
  [switch]$RegisterTask
)

$ErrorActionPreference = "Continue"
$Log = "C:\finhubkh\watchdog-bridge.log"

function Log($m) {
  $line = "$(Get-Date -Format o) $m"
  Add-Content -Path $Log -Value $line -ErrorAction SilentlyContinue
}

if ($RegisterTask) {
  $TaskName = "FinhubkhBridgeWatchdog"
  $ScriptPath = Join-Path $Root "scripts\watchdog-bridge.ps1"
  $action = New-ScheduledTaskAction `
    -Execute "powershell.exe" `
    -Argument "-NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File `"$ScriptPath`" -Root `"$Root`""
  $trigger = New-ScheduledTaskTrigger `
    -Once `
    -At (Get-Date).AddMinutes(1) `
    -RepetitionInterval (New-TimeSpan -Minutes 5) `
    -RepetitionDuration (New-TimeSpan -Days 3650)
  $settings = New-ScheduledTaskSettingsSet `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 4) `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -StartWhenAvailable `
    -MultipleInstances IgnoreNew
  $principal = New-ScheduledTaskPrincipal `
    -UserId $env:USERNAME `
    -LogonType Interactive `
    -RunLevel Highest
  Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
  Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings -Principal $principal | Out-Null
  Write-Output "Registered scheduled task '$TaskName' (every 5 minutes)."
  exit 0
}

function Read-DotEnv([string]$path) {
  $map = @{}
  if (-not (Test-Path $path)) { return $map }
  foreach ($line in (Get-Content $path -ErrorAction SilentlyContinue)) {
    $trimmed = $line.Trim()
    if (-not $trimmed -or $trimmed.StartsWith("#")) { continue }
    $idx = $trimmed.IndexOf("=")
    if ($idx -lt 1) { continue }
    $k = $trimmed.Substring(0, $idx).Trim()
    $v = $trimmed.Substring($idx + 1).Trim().Trim('"').Trim("'")
    $map[$k] = $v
  }
  return $map
}

function Send-Telegram([hashtable]$envMap, [string]$title, [string]$details) {
  $token = $envMap["TELEGRAM_BOT_TOKEN"]
  $chatId = $envMap["TELEGRAM_CHAT_ID"]
  if (-not $token -or -not $chatId) { return }
  $hostLabel = if ($envMap["BRIDGE_HOST_LABEL"]) { $envMap["BRIDGE_HOST_LABEL"] } else { $env:COMPUTERNAME }
  $ts = (Get-Date).ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss UTC")
  $encTitle = [System.Net.WebUtility]::HtmlEncode($title)
  $encHost = [System.Net.WebUtility]::HtmlEncode($hostLabel)
  $encDetails = [System.Net.WebUtility]::HtmlEncode($details)
  $text = "⚠️ <b>[Watchdog] $encTitle</b>`n<b>Host:</b> <code>$encHost</code>`n<b>Time:</b> <code>$ts</code>`n<pre>$encDetails</pre>"
  $body = @{
    chat_id = $chatId
    text = $text
    parse_mode = "HTML"
    disable_web_page_preview = $true
  } | ConvertTo-Json -Compress
  try {
    Invoke-RestMethod -Uri "https://api.telegram.org/bot$token/sendMessage" `
      -Method Post -ContentType "application/json; charset=utf-8" -Body $body -TimeoutSec 8 | Out-Null
  } catch {
    Log "Telegram notify failed: $($_.Exception.Message)"
  }
}

$envMap = Read-DotEnv (Join-Path $Root ".env")
$VenvPy = Join-Path $Root ".venv\Scripts\python.exe"
$actions = New-Object System.Collections.Generic.List[string]

# 1) Memurai (Redis)
$mem = Get-Service Memurai -ErrorAction SilentlyContinue
if ($mem -and $mem.Status -ne "Running") {
  Log "Memurai not running ($($mem.Status)) — starting"
  Start-Service Memurai -ErrorAction SilentlyContinue
  $actions.Add("Restarted Memurai Redis service (was $($mem.Status))")
}

# 2) Cloudflared
$cf = Get-Service Cloudflared -ErrorAction SilentlyContinue
if ($cf -and $cf.Status -ne "Running") {
  Log "Cloudflared not running ($($cf.Status)) — starting"
  Start-Service Cloudflared -ErrorAction SilentlyContinue
  $actions.Add("Restarted Cloudflared tunnel service (was $($cf.Status))")
}

# 3) Bridge API on :8788
$apiListening = Get-NetTCPConnection -LocalPort 8788 -State Listen -ErrorAction SilentlyContinue
if (-not $apiListening -and (Test-Path $VenvPy)) {
  Log "API :8788 not listening — starting uvicorn"
  Start-Process -FilePath $VenvPy `
    -ArgumentList "-m","uvicorn","app.main:app","--host","0.0.0.0","--port","8788" `
    -WorkingDirectory $Root -WindowStyle Hidden
  $actions.Add("Restarted Bridge API (uvicorn :8788)")
  Start-Sleep -Seconds 3
}

# 4) Worker supervisor + heartbeat check
$supProcs = @(Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
  Where-Object { $_.CommandLine -and $_.CommandLine -like "*workers.supervisor*" })
$workersAlive = $null
$token = $envMap["BRIDGE_SERVICE_TOKEN"]
if ($token) {
  try {
    $detail = Invoke-RestMethod -Uri "http://127.0.0.1:8788/health/detail" `
      -Headers @{ "x-bridge-token" = $token } -TimeoutSec 6
    $workersAlive = [bool]$detail.workers_alive
  } catch {
    Log "Local /health/detail failed: $($_.Exception.Message)"
  }
}

if ($supProcs.Count -eq 0 -or $workersAlive -eq $false) {
  $reason = if ($supProcs.Count -eq 0) { "workers.supervisor process missing" } else { "workers_alive=false in /health/detail" }
  Log "Worker unhealthy ($reason) — restarting FinhubkhMt5Worker"
  # Kill any wedged supervisor/worker before restarting the interactive task.
  Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
    Where-Object { $_.CommandLine -and ($_.CommandLine -like "*workers.supervisor*" -or $_.CommandLine -like "*workers.run_worker*") } |
    ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
  Start-Sleep -Seconds 2
  $task = Get-ScheduledTask -TaskName "FinhubkhMt5Worker" -ErrorAction SilentlyContinue
  if ($task) {
    Start-ScheduledTask -TaskName "FinhubkhMt5Worker" -ErrorAction SilentlyContinue
    $actions.Add("Restarted FinhubkhMt5Worker task ($reason)")
  } elseif (Test-Path $VenvPy) {
    Start-Process -FilePath $VenvPy -ArgumentList "-m","workers.supervisor" -WorkingDirectory $Root -WindowStyle Hidden
    $actions.Add("Restarted workers.supervisor directly ($reason)")
  }
}

# 5) MT5 Chart Quote Daemon on :8787 (isolated mt5-quotes terminal)
$quoteTask = Get-ScheduledTask -TaskName "FinhubkhMt5Quotes" -ErrorAction SilentlyContinue
if ($quoteTask) {
  $quotesHealthy = $false
  try {
    $qRes = Invoke-RestMethod -Uri "http://127.0.0.1:8787/health" -TimeoutSec 5
    $quotesHealthy = [bool]$qRes.ok
  } catch {
    $quotesHealthy = $false
  }
  if (-not $quotesHealthy) {
    Log "MT5 Quote server (:8787) unhealthy — restarting FinhubkhMt5Quotes"
    Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
      Where-Object { $_.CommandLine -and $_.CommandLine -like "*quotes.mt5_quote_server*" } |
      ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
    Start-Sleep -Seconds 2
    Start-ScheduledTask -TaskName "FinhubkhMt5Quotes" -ErrorAction SilentlyContinue
    $actions.Add("Restarted FinhubkhMt5Quotes chart quote server (:8787)")
  }
}

# 6) MT5 Live Trade Pool Manager on :8790 (isolated mt5-trade-1..4 terminals)
$tradePoolTask = Get-ScheduledTask -TaskName "FinhubkhMt5TradePool" -ErrorAction SilentlyContinue
if ($tradePoolTask) {
  $poolHealthy = $false
  try {
    $pRes = Invoke-RestMethod -Uri "http://127.0.0.1:8790/health" -TimeoutSec 5
    $poolHealthy = [bool]$pRes.ok
  } catch {
    $poolHealthy = $false
  }
  if (-not $poolHealthy) {
    Log "MT5 Trade Pool (:8790) unhealthy — restarting FinhubkhMt5TradePool"
    Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
      Where-Object { $_.CommandLine -and $_.CommandLine -like "*trading.trade_pool_server*" } |
      ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
    Start-Sleep -Seconds 2
    Start-ScheduledTask -TaskName "FinhubkhMt5TradePool" -ErrorAction SilentlyContinue
    $actions.Add("Restarted FinhubkhMt5TradePool server (:8790)")
  }
}

if ($actions.Count -gt 0) {
  $summary = ($actions -join "`n")
  Log ("Recovered: " + ($actions -join "; "))
  Send-Telegram $envMap "Bridge auto-recovered on VM" $summary
}
