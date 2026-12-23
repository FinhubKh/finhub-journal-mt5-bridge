# Register the FinhubkhMt5Quotes scheduled task (Session 1 Interactive, no 72h limit).
# Usage:
#   powershell -ExecutionPolicy Bypass -File scripts\register-quotes-task.ps1

param(
  [string]$Root = "C:\finhubkh\finhubkh-mt5-bridge",
  [string]$QuoteVenvPy = "C:\finhubkh\quote-venv\Scripts\python.exe",
  [string]$TaskName = "FinhubkhMt5Quotes",
  [string]$User = $env:USERNAME
)

$ErrorActionPreference = "Stop"

if (-not (Test-Path $QuoteVenvPy)) {
  throw "Quote venv python not found at $QuoteVenvPy"
}

$logDir = Join-Path $Root "logs"
New-Item -ItemType Directory -Path $logDir -Force | Out-Null

$action = New-ScheduledTaskAction `
  -Execute $QuoteVenvPy `
  -Argument "-m quotes.mt5_quote_server" `
  -WorkingDirectory $Root

$trigger = New-ScheduledTaskTrigger -AtLogOn -User $User

$settings = New-ScheduledTaskSettingsSet `
  -ExecutionTimeLimit ([TimeSpan]::Zero) `
  -AllowStartIfOnBatteries `
  -DontStopIfGoingOnBatteries `
  -StartWhenAvailable `
  -RestartCount 999 `
  -RestartInterval (New-TimeSpan -Minutes 1) `
  -MultipleInstances IgnoreNew

$principal = New-ScheduledTaskPrincipal `
  -UserId $User `
  -LogonType Interactive `
  -RunLevel Highest

Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings -Principal $principal | Out-Null
Write-Output "Registered '$TaskName' (Interactive, ExecutionTimeLimit=0, RestartCount=999)."
