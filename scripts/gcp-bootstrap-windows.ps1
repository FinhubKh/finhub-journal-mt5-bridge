# Bootstrap FinhubKH MT5 bridge on a fresh GCP Windows Server GCE VM.
# Run in elevated PowerShell after RDP login (interactive desktop required for MT5).
#
# Prerequisites: VM named finhubkh-mt5-bridge in asia-southeast1, RDP access.
# Usage:
#   Set-ExecutionPolicy Bypass -Scope Process -Force
#   .\scripts\gcp-bootstrap-windows.ps1

param(
  [string]$Root = "C:\finhubkh",
  [switch]$SkipChocolatey
)

$ErrorActionPreference = "Stop"
function Log($m) { Write-Host "$(Get-Date -Format o) $m" }

New-Item -ItemType Directory -Force -Path $Root | Out-Null
New-Item -ItemType Directory -Force -Path "$Root\logs" | Out-Null

if (-not $SkipChocolatey) {
  if (-not (Get-Command choco -ErrorAction SilentlyContinue)) {
    Log "Installing Chocolatey..."
    Set-ExecutionPolicy Bypass -Scope Process -Force
    [System.Net.ServicePointManager]::SecurityProtocol = [System.Net.ServicePointManager]::SecurityProtocol -bor 3072
    Invoke-Expression ((New-Object System.Net.WebClient).DownloadString("https://community.chocolatey.org/install.ps1"))
  }
  Log "Installing git, python311, docker-desktop via Chocolatey..."
  choco install -y git python311 docker-desktop --no-progress
  refreshenv
}

# cloudflared
$cf = Join-Path $Root "cloudflared.exe"
if (-not (Test-Path $cf)) {
  Log "Downloading cloudflared..."
  Invoke-WebRequest -Uri "https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-windows-amd64.exe" -OutFile $cf
}

# OpenSSH (optional admin)
try {
  Add-WindowsCapability -Online -Name OpenSSH.Server~~~~0.0.1.0 -ErrorAction SilentlyContinue | Out-Null
  Start-Service sshd -ErrorAction SilentlyContinue
  Set-Service -Name sshd -StartupType Automatic -ErrorAction SilentlyContinue
} catch {
  Log "OpenSSH install skipped: $($_.Exception.Message)"
}

Log "DONE base packages."
Log "Next:"
Log "  1. Reboot if Docker Desktop was just installed; start Docker Desktop and switch to Linux containers."
Log "  2. Copy bridge tree + .env from yourmom into $Root\finhubkh-mt5-bridge (never commit .env)."
Log "  3. Copy portable MT4/MT5 slots under $Root\."
Log "  4. cd $Root\finhubkh-mt5-bridge; docker compose up -d --build"
Log "  5. .\scripts\bootstrap-windows.ps1 ; .\scripts\boot-bridge.ps1 ; .\scripts\start-bridge.ps1 ; .\scripts\register-worker-task.ps1"
Log "  6. Broker cache: .\scripts\cache-brokers.ps1 (GUI login once per broker if needed)."
Log "  7. Install Cloudflare tunnel connector pointing bridge.finhubkh.com -> http://127.0.0.1:8788"
Log "  8. Install GitHub runner: .\scripts\install-github-runner.ps1 -Token <tok> -RunnerName gcp-bridge -Labels 'self-hosted,Windows,X64,gcp-bridge,bridge'"
Log "bootstrap-complete $(Get-Date -Format o)" | Out-File "$Root\gcp-bootstrap.log" -Append
