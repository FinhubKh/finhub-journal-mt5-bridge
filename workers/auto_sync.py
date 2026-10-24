"""Background auto-sync: queue investor accounts whose last sync is stale.

Run by the supervisor every few minutes. Jobs go to the back of the normal queue
(behind user-initiated Sync Now / verify), coalesce with any job already pending
for the same account, and never carry passwords — workers load credentials from
Supabase. Each tick also clears sync_stage values left behind by crashed jobs.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import httpx

from jobqueue.redis_queue import enqueue_job, queue_depth
from workers.mt5_worker import TERMINAL_ERROR_MSG
from workers.supabase_client import supabase_headers

# One scheduler per Redis, even if two supervisors run by mistake.
TICK_LOCK_KEY = "finhubkh:auto_sync:tick"


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_ts(value) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def select_due_accounts(
    rows: list[dict],
    *,
    now: datetime,
    batch_size: int,
    error_backoff: timedelta,
    terminal_error_backoff: timedelta,
    stale_stage: timedelta,
) -> list[str]:
    """Pick stale accounts to queue, oldest first, skipping in-flight and backed-off ones.

    rows come ordered by last_synced_at (never-synced first).
    """
    due: list[str] = []
    for row in rows:
        if len(due) >= batch_size:
            break
        account_id = row.get("trading_account_id")
        if not account_id:
            continue
        updated_at = _parse_ts(row.get("updated_at"))
        if row.get("sync_stage") and updated_at and now - updated_at < stale_stage:
            continue  # already queued or running
        error = str(row.get("last_sync_error") or "")
        if error and updated_at:
            backoff = terminal_error_backoff if error.startswith(TERMINAL_ERROR_MSG) else error_backoff
            if now - updated_at < backoff:
                continue
        due.append(str(account_id))
    return due


def fetch_stale_rows(
    http: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    synced_before: datetime,
    limit: int,
) -> list[dict]:
    res = http.get(
        f"{supabase_url.rstrip('/')}/rest/v1/investor_credentials",
        params={
            "select": "trading_account_id,last_synced_at,last_sync_error,sync_stage,updated_at",
            "or": f"(last_synced_at.is.null,last_synced_at.lt.{_iso(synced_before)})",
            "order": "last_synced_at.asc.nullsfirst",
            "limit": str(limit),
        },
        headers=supabase_headers(service_key),
        timeout=15.0,
    )
    res.raise_for_status()
    return res.json() or []


def clear_stale_stages(
    http: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    updated_before: datetime,
) -> int:
    """Reset sync_stage on rows no job has touched since updated_before. Returns count."""
    res = http.patch(
        f"{supabase_url.rstrip('/')}/rest/v1/investor_credentials",
        params={
            "sync_stage": "not.is.null",
            "updated_at": f"lt.{_iso(updated_before)}",
            "select": "trading_account_id",
        },
        headers=supabase_headers(service_key, {"Prefer": "return=representation"}),
        json={"sync_stage": None},
        timeout=15.0,
    )
    res.raise_for_status()
    return len(res.json() or [])


def run_auto_sync_tick(redis_client, http: httpx.Client, settings, *, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    summary: dict = {"ran": False, "queued": 0, "cleared_stages": 0}
    if not settings.auto_sync_enabled:
        summary["skipped"] = "disabled"
        return summary
    if not settings.supabase_url or not settings.supabase_service_role_key:
        summary["skipped"] = "supabase_not_configured"
        return summary

    ttl = max(30, int(settings.auto_sync_tick_seconds) - 5)
    if not redis_client.set(TICK_LOCK_KEY, _iso(now), nx=True, ex=ttl):
        summary["skipped"] = "locked"
        return summary
    summary["ran"] = True

    summary["cleared_stages"] = clear_stale_stages(
        http,
        supabase_url=settings.supabase_url,
        service_key=settings.supabase_service_role_key,
        updated_before=now - timedelta(minutes=settings.stale_sync_stage_minutes),
    )

    pending = int(queue_depth(redis_client, settings.redis_queue_key)["pending_jobs"])
    room = min(int(settings.auto_sync_batch_size), int(settings.auto_sync_max_backlog) - pending)
    if room <= 0:
        summary["skipped"] = "backlog"
        return summary

    rows = fetch_stale_rows(
        http,
        supabase_url=settings.supabase_url,
        service_key=settings.supabase_service_role_key,
        synced_before=now - timedelta(minutes=settings.auto_sync_interval_minutes),
        limit=max(room * 5, 20),
    )
    due = select_due_accounts(
        rows,
        now=now,
        batch_size=room,
        error_backoff=timedelta(minutes=settings.auto_sync_error_backoff_minutes),
        terminal_error_backoff=timedelta(minutes=settings.auto_sync_terminal_error_backoff_minutes),
        stale_stage=timedelta(minutes=settings.stale_sync_stage_minutes),
    )
    for account_id in due:
        # Normal priority (rpush) so user-initiated jobs stay ahead.
        enqueue_job(
            redis_client,
            settings.redis_queue_key,
            {"trading_account_id": account_id, "job_type": "sync"},
        )
    summary["queued"] = len(due)
    summary["account_ids"] = due
    return summary
