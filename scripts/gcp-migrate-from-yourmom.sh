#!/usr/bin/env bash
# After the Windows GCE VM exists and OpenSSH is up, copy bridge payload from yourmom.
# Prereqs:
#   - ssh yourmom works (Tailscale)
#   - VM reachable via: gcloud compute ssh OR Tailscale once installed on VM
#   - Package already at C:\finhubkh\gcp-migrate on yourmom (or re-run pack script)
set -euo pipefail

PROJECT="${PROJECT:-project-ea5b541d-4e8a-4905-be8}"
ZONE="${ZONE:-asia-southeast1-a}"
NAME="${NAME:-finhubkh-mt5-bridge}"
YOURMOM="${YOURMOM:-yourmom}"
STAGE="${STAGE:-/tmp/finhubkh-gcp-migrate}"

mkdir -p "$STAGE"
echo "Pulling migrate package from $YOURMOM..."
scp -o BatchMode=yes "$YOURMOM:C:/finhubkh/gcp-migrate/bridge.tgz" "$STAGE/bridge.tgz"
scp -o BatchMode=yes "$YOURMOM:C:/finhubkh/gcp-migrate/bridge.env" "$STAGE/bridge.env"

echo "Pushing to GCE $NAME (via gcloud compute scp)..."
gcloud compute scp --project="$PROJECT" --zone="$ZONE" \
  "$STAGE/bridge.tgz" "$STAGE/bridge.env" \
  "${NAME}:C:/finhubkh/gcp-migrate/" 

gcloud compute ssh --project="$PROJECT" --zone="$ZONE" "$NAME" --command='powershell -NoProfile -ExecutionPolicy Bypass -Command "
$ErrorActionPreference=\"Stop\"
New-Item -ItemType Directory -Force -Path C:\finhubkh\finhubkh-mt5-bridge | Out-Null
New-Item -ItemType Directory -Force -Path C:\finhubkh\gcp-migrate | Out-Null
tar.exe -xzf C:\finhubkh\gcp-migrate\bridge.tgz -C C:\finhubkh\finhubkh-mt5-bridge
Copy-Item C:\finhubkh\gcp-migrate\bridge.env C:\finhubkh\finhubkh-mt5-bridge\.env -Force
Write-Output \"extracted\"
"'

echo "DONE code/.env copy."
echo "Still required on the VM (RDP interactive session):"
echo "  1. Copy/install portable MT4/MT5 slots (large; prefer robocopy/RDP disk or yourmom share)"
echo "  2. Start Docker Desktop (Linux containers)"
echo "  3. cd C:\\finhubkh\\finhubkh-mt5-bridge; docker compose up -d --build"
echo "  4. .\\scripts\\bootstrap-windows.ps1; .\\scripts\\boot-bridge.ps1; .\\scripts\\start-bridge.ps1; .\\scripts\\register-worker-task.ps1"
echo "  5. Broker cache + Cloudflare tunnel move for bridge.finhubkh.com"
echo "  6. .\\scripts\\install-github-runner.ps1 -Token <tok> -RunnerName gcp-bridge -Labels \"self-hosted,Windows,X64,gcp-bridge,bridge\""
