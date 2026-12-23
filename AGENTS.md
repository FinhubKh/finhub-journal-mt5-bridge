# Agent notes — FinHubKh MT5 Bridge

Full ops detail: [SETUP.txt](./SETUP.txt).

- Chart relay: **GCP Cloud Run** → `https://relay.finhubkh.com`
- Bridge: **Windows GCE** `finhubkh-mt5-bridge` (`asia-southeast1-a`, `34.124.227.136`) → `https://bridge.finhubkh.com`
- Stack on GCE: Memurai Redis + uvicorn API (:8788) + `workers.supervisor` + MT5 portable
- SSH: `ssh bunkh@34.124.227.136`
- Journal: `MT5_BRIDGE_URL=https://bridge.finhubkh.com`
- yourmom kept powered briefly for rollback (tunnel connector disabled)

Cursor loads `.cursor/rules/mt5-bridge-hosting.mdc` automatically.
