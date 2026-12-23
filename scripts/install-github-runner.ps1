# Install GitHub Actions self-hosted runner on the Windows bridge host (GCE or yourmom).
# Usage (Admin PowerShell):
#   .\scripts\install-github-runner.ps1 -Token <registration-token>
# GCP production host:
#   .\scripts\install-github-runner.ps1 -Token <tok> -RunnerName gcp-bridge -Labels "self-hosted,Windows,X64,gcp-bridge,bridge"
param(
  [Parameter(Mandatory = $true)][string]$Token,
  [string]$RepoUrl = "https://github.com/FinhubKh/finhub-journal-mt5-bridge",
  [string]$RunnerDir = "C:\finhubkh\actions-runner",
  [string]$RunnerName = "gcp-bridge",
  [string]$Labels = "self-hosted,Windows,X64,gcp-bridge,bridge"
)

$ErrorActionPreference = "Stop"
function Log($m) { Write-Host "$(Get-Date -Format o) $m" }

New-Item -ItemType Directory -Force -Path $RunnerDir | Out-Null
Set-Location $RunnerDir

if (-not (Test-Path ".\config.cmd")) {
  Log "Downloading GitHub Actions runner..."
  $rel = Invoke-RestMethod -Uri "https://api.github.com/repos/actions/runner/releases/latest" -Headers @{ "User-Agent" = "finhubkh-bridge" }
  $asset = $rel.assets | Where-Object { $_.name -match "win-x64-.*\.zip$" } | Select-Object -First 1
  if (-not $asset) { throw "Could not find win-x64 runner zip in latest release" }
  $zip = Join-Path $env:TEMP $asset.name
  Invoke-WebRequest -Uri $asset.browser_download_url -OutFile $zip
  Expand-Archive -Path $zip -DestinationPath $RunnerDir -Force
  Remove-Item $zip -Force
}

if (Test-Path ".\.runner") {
  Log "Runner already configured (.runner present). Skipping config."
} else {
  Log "Configuring runner $RunnerName"
  & .\config.cmd --unattended `
    --url $RepoUrl `
    --token $Token `
    --name $RunnerName `
    --labels $Labels `
    --work "_work" `
    --replace
  if ($LASTEXITCODE -ne 0) { throw "config.cmd failed code=$LASTEXITCODE" }
}

# Prefer Windows service so it survives logoff/SSH.
$svc = Get-Service actions.runner.* -ErrorAction SilentlyContinue | Select-Object -First 1
if (-not $svc) {
  Log "Installing runner Windows service"
  try {
    cmd /c "svc.cmd install"
    if ($LASTEXITCODE -ne 0) { throw "svc.cmd install exit=$LASTEXITCODE" }
    cmd /c "svc.cmd start"
  } catch {
    Log ("svc install failed: {0} - starting detached run.cmd fallback" -f $_.Exception.Message)
    Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments @{
      CommandLine      = "cmd.exe /c `"$RunnerDir\run.cmd`""
      CurrentDirectory = $RunnerDir
    } | Out-Null
  }
} else {
  Log ("Service already present: {0} ({1})" -f $svc.Name, $svc.Status)
  if ($svc.Status -ne "Running") { Start-Service $svc.Name }
}

Log "DONE. Runner should appear online in GitHub Actions settings."
