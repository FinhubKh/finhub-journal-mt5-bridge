import time
from datetime import datetime, timezone
from urllib.parse import quote

import httpx


def eq_value(value: str | int) -> str:
    """Percent-encode a PostgREST `eq.` filter value (blocks filter injection)."""
    return quote(str(value), safe="")


def supabase_headers(service_key: str, extra: dict | None = None) -> dict:
    headers = {
        "apikey": service_key,
        "Authorization": f"Bearer {service_key}",
        "Content-Type": "application/json",
    }
    if extra:
        headers.update(extra)
    return headers


def resolve_pnl_usd(trade: dict, matched_account: dict | None = None) -> float:
    """Store broker/MT5 amounts 1:1. Cent vs USD is a display label only."""
    raw = trade.get("pnl_raw")
    fallback = float(trade.get("pnl_usd") or 0)
    if raw is not None:
        return float(raw)
    return fallback


def trades_to_rows(trades: list, user_id: str, matched_account: dict, source: str) -> list[dict]:
    account_label = matched_account["name"]
    rows = []
    for t in trades:
        pnl = resolve_pnl_usd(t, matched_account)
        close_time = t.get("close_time") or t.get("open_time") or datetime.now(timezone.utc).isoformat()
        open_time = t.get("open_time") or close_time
        row = {
            "user_id": user_id,
            "source": source,
            "ticket": t["ticket"],
            "symbol": t.get("symbol"),
            "direction": t.get("direction"),
            "entry_price": t.get("entry_price"),
            "exit_price": t.get("exit_price"),
            "lot_size": t.get("lot_size"),
            "pnl_usd": pnl,
            "result": "win" if pnl > 0 else "loss" if pnl < 0 else "be",
            "open_time": open_time,
            "close_time": close_time,
            "date": str(close_time)[:10],
            "account": account_label,
            "account_id": matched_account["id"],
        }
        r_value = float(t.get("r_value") or 0)
        if abs(r_value) > 0.01:
            row["r_value"] = r_value
        # Read only by ingest_synced_trades (partial closes, see trade_map.deals_to_trades).
        if t.get("replaces_ticket"):
            row["replaces_ticket"] = t["replaces_ticket"]
        rows.append(row)
    return rows


def cashflows_to_rows(cashflows: list, user_id: str, matched_account: dict, source: str) -> list[dict]:
    rows = []
    for c in cashflows:
        amount = resolve_pnl_usd(
            {"pnl_raw": c.get("pnl_raw", c.get("amount")), "pnl_usd": c.get("amount") or c.get("pnl_usd")},
            matched_account,
        )
        if amount == 0:
            continue
        occurred = c.get("occurred_at") or c.get("close_time") or c.get("open_time") or datetime.now(timezone.utc).isoformat()
        rows.append(
            {
                "user_id": user_id,
                "account_id": matched_account["id"],
                "ticket": c["ticket"],
                "op_type": c.get("op_type") or ("deposit" if amount >= 0 else "withdrawal"),
                "amount": amount,
                "comment": c.get("comment") or None,
                "occurred_at": occurred,
                "date": str(occurred)[:10],
                "source": source,
            }
        )
    return rows


def fetch_investor_credentials(
    client: httpx.Client, *, supabase_url: str, service_key: str, trading_account_id: str
) -> dict | None:
    url = (
        f"{supabase_url.rstrip('/')}/rest/v1/investor_credentials"
        f"?select=last_synced_at,cashflow_backfill_done_at,broker_server,login,encrypted_password"
        f"&trading_account_id=eq.{eq_value(trading_account_id)}&limit=1"
    )
    res = client.get(url, headers=supabase_headers(service_key), timeout=30.0)
    res.raise_for_status()
    rows = res.json()
    return rows[0] if rows else None


def account_has_cashflows(
    client: httpx.Client, *, supabase_url: str, service_key: str, trading_account_id: str
) -> bool:
    url = (
        f"{supabase_url.rstrip('/')}/rest/v1/account_cashflows"
        f"?select=id&account_id=eq.{eq_value(trading_account_id)}&limit=1"
    )
    try:
        res = client.get(url, headers=supabase_headers(service_key), timeout=30.0)
        if res.status_code >= 400:
            return False
        rows = res.json()
        return bool(rows)
    except Exception:
        return False


# Account rows barely change; a sync looks the same account up several times (credentials,
# trades, cash flows), so keep each lookup for a minute.
_ACCOUNT_CACHE_SECONDS = 60.0
_account_cache: dict[str, tuple[float, dict]] = {}


def fetch_trading_account(
    client: httpx.Client, *, supabase_url: str, service_key: str, trading_account_id: str
) -> dict | None:
    cached = _account_cache.get(str(trading_account_id))
    if cached and time.monotonic() - cached[0] < _ACCOUNT_CACHE_SECONDS:
        return dict(cached[1])
    url = (
        f"{supabase_url.rstrip('/')}/rest/v1/trading_accounts"
        f"?select=id,user_id,name,pnl_denomination,platform"
        f"&id=eq.{eq_value(trading_account_id)}&limit=1"
    )
    res = client.get(url, headers=supabase_headers(service_key), timeout=30.0)
    res.raise_for_status()
    rows = res.json()
    if not rows:
        return None
    _account_cache[str(trading_account_id)] = (time.monotonic(), rows[0])
    return dict(rows[0])


UPSERT_CHUNK = 200


def _chunked(items: list, size: int = UPSERT_CHUNK):
    for i in range(0, len(items), size):
        yield items[i : i + size]


def _post_upsert(
    client: httpx.Client,
    *,
    url: str,
    service_key: str,
    rows: list,
) -> None:
    if not rows:
        return
    for batch in _chunked(rows):
        res = client.post(
            url,
            headers=supabase_headers(
                service_key,
                {"Prefer": "resolution=merge-duplicates,return=minimal"},
            ),
            json=batch,
            timeout=60.0,
        )
        if res.status_code >= 400:
            raise RuntimeError(res.text or f"Failed to upsert ({res.status_code})")


# Rows per ingest_synced_trades call; each call rebuilds the account's stats once.
INGEST_CHUNK = 1000


def _ingest_trades(
    client: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    trading_account_id: str,
    rows: list,
) -> dict | None:
    """Save rows through the ingest_synced_trades RPC: one statement per chunk, unchanged
    rows skipped, one stats rebuild. Returns {"changed": rows written or merged, "new": rows
    added (None when the RPC does not report it)}, or None when the RPC is not deployed yet
    (PGRST202) so the caller can fall back to plain upserts."""
    if not rows:
        return {"changed": 0, "new": 0}
    url = f"{supabase_url.rstrip('/')}/rest/v1/rpc/ingest_synced_trades"
    written = 0
    new: int | None = 0
    for index, batch in enumerate(_chunked(rows, INGEST_CHUNK)):
        res = client.post(
            url,
            headers=supabase_headers(service_key),
            json={"p_account_id": trading_account_id, "p_rows": batch},
            timeout=120.0,
        )
        if res.status_code == 404 and index == 0 and "PGRST202" in (res.text or ""):
            return None
        if res.status_code >= 400:
            raise RuntimeError(res.text or f"Failed to save trades ({res.status_code})")
        try:
            body = res.json() or {}
            written += int(body.get("written") or 0) + int(body.get("merged") or 0)
            if new is not None and "inserted" in body:
                new += int(body.get("inserted") or 0)
            else:
                new = None
        except Exception:
            new = None
    return {"changed": written, "new": new}


def sync_summary(changed: int | None, new: int | None) -> dict | None:
    """What a sync did, for the app's result message: {"new": n, "updated": m}, or None
    when the counts are unknown (the app then shows a generic "Trades updated")."""
    if changed is None or new is None:
        return None
    new = max(0, int(new))
    return {"new": new, "updated": max(0, int(changed) - new)}


def upsert_trades(
    client: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    trading_account_id: str,
    trades: list,
) -> dict:
    account = fetch_trading_account(
        client,
        supabase_url=supabase_url,
        service_key=service_key,
        trading_account_id=trading_account_id,
    )
    if not account:
        raise LookupError("Trading account not found")

    rows = trades_to_rows(trades, account["user_id"], account, "investor_bridge")
    ingested = _ingest_trades(
        client,
        supabase_url=supabase_url,
        service_key=service_key,
        trading_account_id=trading_account_id,
        rows=rows,
    )
    if ingested is None:
        # ingest_synced_trades not deployed yet: plain upserts (stats rebuilt per statement).
        url = f"{supabase_url.rstrip('/')}/rest/v1/trades?on_conflict=account_id,ticket"
        # Not a trades column: PostgREST would reject the whole batch.
        rows = [{k: v for k, v in row.items() if k != "replaces_ticket"} for row in rows]
        # Split shapes so PostgREST does not null out omitted r_value when a batch mixes
        # keys (preserves user-edited R when bridge has none).
        plain = [row for row in rows if "r_value" not in row]
        with_r = [row for row in rows if "r_value" in row]
        _post_upsert(client, url=url, service_key=service_key, rows=plain)
        _post_upsert(client, url=url, service_key=service_key, rows=with_r)

    synced_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    _patch_investor_credentials(
        client,
        supabase_url=supabase_url,
        service_key=service_key,
        trading_account_id=trading_account_id,
        payload={
            "last_synced_at": synced_at,
            "last_sync_error": None,
            "sync_stage": None,
            "last_sync_summary": sync_summary(
                (ingested or {}).get("changed"), (ingested or {}).get("new")
            ),
        },
    )
    written = ingested["changed"] if ingested is not None else None
    return {"inserted": len(rows), "changed": written, "last_synced_at": synced_at}


def upsert_cashflows(
    client: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    trading_account_id: str,
    cashflows: list,
) -> dict:
    if not cashflows:
        return {"inserted": 0}
    account = fetch_trading_account(
        client,
        supabase_url=supabase_url,
        service_key=service_key,
        trading_account_id=trading_account_id,
    )
    if not account:
        raise LookupError("Trading account not found")

    rows = cashflows_to_rows(cashflows, account["user_id"], account, "investor_bridge")
    if not rows:
        return {"inserted": 0}
    url = f"{supabase_url.rstrip('/')}/rest/v1/account_cashflows?on_conflict=account_id,ticket"
    _post_upsert(client, url=url, service_key=service_key, rows=rows)
    return {"inserted": len(rows)}


def mark_cashflow_backfill_done(
    client: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    trading_account_id: str,
) -> None:
    done_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    _patch_investor_credentials(
        client,
        supabase_url=supabase_url,
        service_key=service_key,
        trading_account_id=trading_account_id,
        payload={"cashflow_backfill_done_at": done_at},
    )


def set_sync_stage(
    client: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    trading_account_id: str,
    stage: str,
) -> None:
    _patch_investor_credentials(
        client,
        supabase_url=supabase_url,
        service_key=service_key,
        trading_account_id=trading_account_id,
        payload={"sync_stage": stage, "last_sync_error": None},
    )


def record_sync_success(
    client: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    trading_account_id: str,
) -> str:
    """Mark a sync that found zero new trades as successful (advance watermark)."""
    synced_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    _patch_investor_credentials(
        client,
        supabase_url=supabase_url,
        service_key=service_key,
        trading_account_id=trading_account_id,
        payload={
            "last_synced_at": synced_at,
            "last_sync_error": None,
            "sync_stage": None,
            "last_sync_summary": sync_summary(0, 0),
        },
    )
    return synced_at


def record_sync_error(
    client: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    trading_account_id: str,
    error: str,
) -> None:
    _patch_investor_credentials(
        client,
        supabase_url=supabase_url,
        service_key=service_key,
        trading_account_id=trading_account_id,
        payload={
            "last_sync_error": str(error)[:500],
            "sync_stage": None,
            "updated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        },
    )


def _patch_investor_credentials(
    client: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    trading_account_id: str,
    payload: dict,
) -> None:
    body = dict(payload)
    if "updated_at" not in body:
        body["updated_at"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    url = (
        f"{supabase_url.rstrip('/')}/rest/v1/investor_credentials"
        f"?trading_account_id=eq.{eq_value(trading_account_id)}"
    )
    res = client.patch(
        url,
        headers=supabase_headers(service_key),
        json=body,
        timeout=30.0,
    )
    # Credentials row may not exist yet in some edge cases — don't crash workers.
    if res.status_code >= 400 and res.status_code != 404:
        raise RuntimeError(res.text or f"Failed to update sync status ({res.status_code})")
