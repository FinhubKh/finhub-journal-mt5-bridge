#!/usr/bin/env bash
# Create the production Windows GCE host for the MT5 bridge.
# Requires a PAID Cloud Billing account (Free Trial blocks Windows Server images).
# Upgrade: https://console.cloud.google.com/billing → Activate / Upgrade
set -euo pipefail

PROJECT="${PROJECT:-project-ea5b541d-4e8a-4905-be8}"
ZONE="${ZONE:-asia-southeast1-a}"
NAME="${NAME:-finhubkh-mt5-bridge}"
MACHINE="${MACHINE:-e2-standard-4}"
DISK_GB="${DISK_GB:-150}"
OPERATOR_IP="${OPERATOR_IP:-$(curl -4 -s https://ifconfig.me)}"

echo "Project=$PROJECT Zone=$ZONE Name=$NAME OperatorIP=$OPERATOR_IP"

gcloud config set project "$PROJECT"

# RDP only from operator IP
if ! gcloud compute firewall-rules describe allow-rdp-finhubkh --project="$PROJECT" >/dev/null 2>&1; then
  gcloud compute firewall-rules create allow-rdp-finhubkh \
    --project="$PROJECT" \
    --direction=INGRESS --priority=1000 --network=default \
    --action=ALLOW --rules=tcp:3389 \
    --source-ranges="${OPERATOR_IP}/32" \
    --target-tags=rdp-server \
    --description="RDP to MT5 bridge VM from operator IP only"
fi
gcloud compute firewall-rules update default-allow-rdp --disabled --project="$PROJECT" || true

gcloud compute instances create "$NAME" \
  --project="$PROJECT" \
  --zone="$ZONE" \
  --machine-type="$MACHINE" \
  --image-family=windows-2022 \
  --image-project=windows-cloud \
  --boot-disk-size="${DISK_GB}GB" \
  --boot-disk-type=pd-ssd \
  --tags=rdp-server,mt5-bridge \
  --scopes=cloud-platform \
  --labels=app=mt5-bridge,project=finhubkh

echo "Reset Windows password (interactive username prompt):"
echo "  gcloud compute reset-windows-password $NAME --zone=$ZONE --project=$PROJECT --user=bunkh"
echo "Then RDP and run: scripts\\gcp-bootstrap-windows.ps1"
