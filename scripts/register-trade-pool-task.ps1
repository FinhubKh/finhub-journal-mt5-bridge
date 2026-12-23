# Register Interactive Session 1 Scheduled Task for FinhubkhMt5TradePool (127.0.0.1:8790)
# Runs under the interactive user session using C:\finhubkh\quote-venv\Scripts\python.exe
# (same Python 3.12 + numpy<2 + MetaTrader5 venv as FinhubkhMt5Quotes).
param(
    [string]$TaskName = "FinhubkhMt5TradePool",
    [string]$RepoDir = "C:\finhubkh\finhubkh-mt5-bridge",
    [string]$PythonExe = "C:\finhubkh\quote-venv\Scripts\python.exe",
    [string]$RunAsUser = $env:USERNAME
)

$ErrorActionPreference = "Stop"

if (-not (Test-Path $PythonExe)) {
    throw "Python executable not found: $PythonExe"
}

$logDir = Join-Path $RepoDir "logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$launcher = Join-Path $RepoDir "scripts\run-trade-pool.cmd"

@"
@echo off
cd /d "$RepoDir"
"$PythonExe" -m trading.trade_pool_server >> "$logDir\trade-pool.log" 2>&1
"@ | Set-Content -Path $launcher -Encoding ASCII

$action = New-ScheduledTaskAction -Execute "cmd.exe" -Argument "/c `"$launcher`"" -WorkingDirectory $RepoDir
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $RunAsUser
$principal = New-ScheduledTaskPrincipal -UserId $RunAsUser -LogonType Interactive -RunLevel Highest
$settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit (New-TimeSpan -Days 0) `
    -RestartCount 3 `
    -RestartInterval (New-TimeSpan -Minutes 1) `
    -MultipleInstances IgnoreNew

Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Force | Out-Null
Start-ScheduledTask -TaskName $TaskName
Start-Sleep -Seconds 3
Get-ScheduledTask -TaskName $TaskName | Select-Object TaskName, State
