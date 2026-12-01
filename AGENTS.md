# Agent notes — FinHubKh MT5 Bridge

**Production is live on yourmom.** Full ops detail: [SETUP.txt](./SETUP.txt).

- Host: Windows PC `yourmom` (Tailscale `100.126.100.24`) — **not GCP**
- Private: `http://100.126.100.24:8788`
- Public: `https://bridge.finhubkh.com` (Cloudflare Tunnel → yourmom)
- Stack: Bridge API (:8788) + Windows `python -m workers.supervisor` + MetaTrader
- Journal uses `MT5_BRIDGE_URL=https://bridge.finhubkh.com`

Cursor also loads `.cursor/rules/hosting.mdc` automatically.
