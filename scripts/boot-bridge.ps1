# Durable interactive boot for Finhubkh MT5 bridge.
# Must run in the logged-on desktop session (AtLogOn), not as SYSTEM.
$ErrorActionPreference = "Continue"
$Log = "C:\finhubkh\boot-bridge.log"
$Root = "C:\finhubkh\finhubkh-mt5-bridge"
$VenvPy = "$Root\.venv\Scripts\python.exe"
$Mt5 = "C:\finhubkh\mt5-portable\terminal64.exe"
$Mt5Args = "/portable /config:C:\finhubkh\mt5-portable\Config\login.ini"
$RedisDir = "C:\finhubkh\redis"

function Log($m) {
  $line = "$(Get-Date -Format o) $m"
  Add-Content -Path $Log -Value $line -ErrorAction SilentlyContinue
}

function Start-Detached($exe, $argLine, $cwd) {
  # Survive OpenSSH session teardown (Start-Process from SSH gets killed on disconnect).
  $cmd = "`"$exe`" $argLine"
  $res = Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments @{
    CommandLine      = $cmd
    CurrentDirectory = $cwd
  }
  return $res.ProcessId
}

function Ensure-Port($port, $moduleArgs) {
  $listening = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue
  if ($listening) { return }
  Log "Starting API on port $port"
  $argLine = ($moduleArgs -join " ")
  $pid = Start-Detached $VenvPy $argLine $Root
  Log ("Detached API port={0} pid={1}" -f $port, $pid)
}

function Stop-CmdMatches($pattern) {
  Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
    Where-Object { $_.CommandLine -and $_.CommandLine -like $pattern } |
    ForEach-Object {
      Log ("Stop pid={0} {1}" -f $_.ProcessId, $_.CommandLine)
      Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue
    }
}

Log "=== boot-bridge begin ==="

# 1) Redis
$redisProc = Get-Process redis-server -ErrorAction SilentlyContinue
if (-not $redisProc) {
  $server = Get-ChildItem -Path $RedisDir -Recurse -Filter redis-server.exe -ErrorAction SilentlyContinue | Select-Object -First 1
  if ($server) {
    $conf = Join-Path $server.DirectoryName "redis.finhubkh.conf"
    if (-not (Test-Path $conf)) { $conf = Join-Path $server.DirectoryName "redis.conf" }
    Log "Starting Redis $($server.FullName)"
    if (Test-Path $conf) {
      Start-Process -FilePath $server.FullName -ArgumentList $conf -WorkingDirectory $server.DirectoryName -WindowStyle Hidden
    } else {
      Start-Process -FilePath $server.FullName -WorkingDirectory $server.DirectoryName -WindowStyle Hidden
    }
    Start-Sleep -Seconds 2
  } else {
    Log "WARNING: redis-server.exe not found"
  }
}

# 2) API (venv only). Do not kill Python311 children of the venv launcher.
if (Test-Path $VenvPy) {
  Ensure-Port 8788 @("-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8788")
  Ensure-Port 80 @("-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "80")
} else {
  Log "ERROR: missing $VenvPy"
}

# 3) Warm every MT5 / MT4 slot so workers can run in parallel.
# Path-aware start/kill means sibling terminals must already be up — one process
# no longer "covers" all slots.
function Collect-MapPaths([string]$mapFile, [string]$fallback) {
  $list = New-Object System.Collections.Generic.List[string]
  if (Test-Path $mapFile) {
    try {
      $map = Get-Content -Raw -Path $mapFile | ConvertFrom-Json
      if ($map.slots) {
        foreach ($p in @($map.slots)) {
          if ($p -and -not $list.Contains([string]$p)) { [void]$list.Add([string]$p) }
        }
      }
      if ($map.default -and -not $list.Contains([string]$map.default)) {
        [void]$list.Add([string]$map.default)
      }
    } catch {
      Log ("WARN reading terminal map {0}: {1}" -f $mapFile, $_.Exception.Message)
    }
  }
  if ($list.Count -eq 0 -and $fallback -and (Test-Path $fallback)) {
    [void]$list.Add($fallback)
  }
  return $list
}

function Test-TerminalRunning([string]$exe) {
  $dir = Split-Path $exe
  $name = Split-Path $exe -Leaf
  $procs = Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
    Where-Object {
      $_.Name -eq $name -and (
        ($_.ExecutablePath -and (
          $_.ExecutablePath -ieq $exe -or
          $_.ExecutablePath -ieq (Join-Path $dir $name)
        )) -or
        ($_.CommandLine -and (
          $_.CommandLine -like ("*" + $exe + "*") -or
          $_.CommandLine -like ("*" + $dir + "*")
        ))
      )
    }
  return @($procs)
}

function Start-TerminalIfNeeded([string]$exe, [string]$kind) {
  if (-not (Test-Path $exe)) {
    Log ("WARN missing {0} slot {1}" -f $kind, $exe)
    return
  }
  $running = Test-TerminalRunning $exe
  if ($running.Count -gt 0) {
    Log ("{0} already running path={1} pid={2}" -f $kind, $exe, $running[0].ProcessId)
    return
  }
  $dir = Split-Path $exe
  $args = "/portable"
  foreach ($cfg in @(
      (Join-Path $dir "Config\login.ini"),
      (Join-Path $dir "Config\finhub_bridge_login.ini")
    )) {
    if (Test-Path $cfg) {
      $args = "/portable /config:$cfg"
      break
    }
  }
  Log ("Starting {0} slot {1}" -f $kind, $exe)
  Start-Process -FilePath $exe -ArgumentList $args -WorkingDirectory $dir
}

$mt5Paths = Collect-MapPaths (Join-Path $Root "config\mt5_terminal_map.json") $Mt5
$mt4Paths = Collect-MapPaths (Join-Path $Root "config\mt4_terminal_map.json") "C:\finhubkh\mt4-portable\terminal.exe"

foreach ($exe in $mt5Paths) { Start-TerminalIfNeeded $exe "MT5" }
foreach ($exe in $mt4Paths) { Start-TerminalIfNeeded $exe "MT4" }

# Wait for at least one MT5 named pipe (IPC ready)
$ready = $false
for ($i = 0; $i -lt 40; $i++) {
  Start-Sleep -Seconds 2
  try {
    $pipes = [System.IO.Directory]::GetFiles("\\.\pipe\") | Where-Object { $_ -match "MT5\.Terminal" }
    if ($pipes -and (Get-Process terminal64 -ErrorAction SilentlyContinue)) {
      $ready = $true
      Log ("MT5 IPC pipe ready after {0}s (pipes={1})" -f ($i * 2), $pipes.Count)
      break
    }
  } catch { }
}
if (-not $ready) { Log "WARNING: MT5 IPC pipe not detected yet - starting worker anyway" }

# Extra settle time after pipe appears (broker login / quotes)
Start-Sleep -Seconds 8

# 4) Exactly one supervisor.
# On Windows, venv python.exe often re-execs into Python311, so WMI shows TWO
# processes per logical process. Count only .venv\Scripts\python.exe entries.
$allSup = @(Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
  Where-Object { $_.CommandLine -and $_.CommandLine -like "*workers.supervisor*" })
$allWorkers = @(Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
  Where-Object { $_.CommandLine -and $_.CommandLine -like "*workers.run_worker*" })
$venvSup = @($allSup | Where-Object { $_.CommandLine -like "*\.venv\Scripts\python.exe*" })
$venvWorkers = @($allWorkers | Where-Object { $_.CommandLine -like "*\.venv\Scripts\python.exe*" })

if ($venvSup.Count -gt 1 -or $venvWorkers.Count -gt 2) {
  Log ("Cleaning duplicate workers (venvSup={0} venvWorkers={1})" -f $venvSup.Count, $venvWorkers.Count)
  Stop-CmdMatches "*workers.supervisor*"
  Stop-CmdMatches "*workers.run_worker*"
  Start-Sleep -Seconds 2
  $venvSup = @()
}

if ($venvSup.Count -eq 0) {
  Log "Starting workers.supervisor"
  $supPid = Start-Detached $VenvPy "-m workers.supervisor" $Root
  Log ("Detached supervisor pid={0}" -f $supPid)
} else {
  Log ("supervisor already running pid={0}" -f $venvSup[0].ProcessId)
}

# Clear stale lock note
try {
  $cli = Get-ChildItem C:\finhubkh\redis -Recurse -Filter redis-cli.exe -ErrorAction SilentlyContinue | Select-Object -First 1
  if ($cli) {
    $held = & $cli.FullName GET finhubkh:mt5:terminal_lock
    if ($held) {
      Log "Note: mt5 lock currently set ($held)"
    }
  }
} catch { }

Log "=== boot-bridge done ==="
