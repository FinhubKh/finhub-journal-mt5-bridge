import logging
import time
from datetime import datetime, timedelta, timezone

import httpx

from jobqueue.redis_lock import RedisLock
from jobqueue.redis_queue import set_job_result
from workers.supabase_client import (
    fetch_investor_credentials,
    mark_cashflow_backfill_done,
    record_sync_error,
    record_sync_success,
    set_sync_stage,
    upsert_cashflows,
    upsert_trades,
)
from workers.trade_map import deals_to_cashflows, deals_to_trades

log = logging.getLogger(__name__)

LOGIN_FAILED_MSG = "Login failed — check broker server, MetaTrader login, and investor password"
# The bridge's own terminal failed (IPC, launch, companion EA) — not the user's credentials.
TERMINAL_ERROR_MSG = (
    "Our sync server couldn't start MetaTrader — this isn't a problem with your login. "
    "It will retry automatically"
)
TERMINAL_VERIFY_ERROR_MSG = (
    "Our sync server couldn't start MetaTrader — this isn't a problem with your login. "
    "Please try again in a minute"
)
TERMINAL_ERROR_CODE = "terminal_error"

# MetaTrader5 Python IPC failures (send/receive/init/connect/timeout).
_MT5_IPC_ERROR_CODES = range(-10005, -10000)
# MT4 adapter / generic terminal problems on the bridge host.
_TERMINAL_ERROR_HINTS = (
    "ipc",
    "terminal path",
    "cannot write",
    "cannot create",
    "did not respond",
    "failed to start",
    "failed to schedule",
    "failed to run",
    "interactive launch",
    "not initialized",
    "logged into",
)

# Re-pull a little before the last successful sync in case a deal settled
# late or a prior sync was cut short, without re-walking the full history.
INCREMENTAL_SYNC_OVERLAP_HOURS = 24
# Deep history / cashflow backfill (~20y). Runs as a follow-up job after the
# quick first sync so users see recent trades ASAP. Override via HISTORY_BACKFILL_DAYS.
DEFAULT_HISTORY_BACKFILL_DAYS = 7300


NO_TRADES_EVER_MSG = "No trade history found — this account hasn't placed any trades yet"
NO_TRADES_UNKNOWN_MSG = "No closed trades found in lookback window"
NO_TRADES_MT4_HISTORY_MSG = (
    "No closed trades found in MT4 Account History. On the bridge terminal open "
    "Account History → right-click → All History, enable Allow DLL imports on "
    "FinhubJournal_BridgeExport, then Sync Now again."
)


def _resolve_sync_window(
    http: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    trading_account_id: str,
    lookback_days: int,
    backfill_days: int = DEFAULT_HISTORY_BACKFILL_DAYS,
) -> tuple[datetime, datetime, str, bool, bool]:
    """Returns (date_from, date_to, sync_kind, cashflow_backfill, schedule_deep_backfill).

    sync_kind:
      - "first" — no prior sync; quick window only (lookback_days), then queue deep backfill
      - "backfill" — deep full-history pass (cashflow_backfill_done_at still null)
      - "incremental" — normal refresh from last_synced_at
      - "unknown" — credentials lookup failed; short lookback fallback

    cashflow_backfill is True when this sync used the deep window and should stamp
    cashflow_backfill_done_at after success.

    schedule_deep_backfill is True after a successful quick first sync so the worker
    can enqueue a normal-priority follow-up for the deep window.
    """
    # MT5 deal timestamps use broker server time (often UTC+2 / UTC+3), so add a
    # 1-day upper buffer to date_to so trades closed in the last few hours are never clipped.
    now_utc = datetime.now(timezone.utc)
    date_to = now_utc + timedelta(days=1)
    lookback = max(1, int(lookback_days or 90))
    full_history_from = now_utc - timedelta(days=lookback)
    days = max(1, int(backfill_days or DEFAULT_HISTORY_BACKFILL_DAYS))
    backfill_from = now_utc - timedelta(days=days)
    try:
        creds = fetch_investor_credentials(
            http,
            supabase_url=supabase_url,
            service_key=service_key,
            trading_account_id=trading_account_id,
        )
        last_synced_at = (creds or {}).get("last_synced_at")
        backfill_done = (creds or {}).get("cashflow_backfill_done_at")

        # First sync — recent window only so Connect / Sync Now feels fast.
        if not last_synced_at:
            return full_history_from, date_to, "first", False, True

        # Deep pass still outstanding (tiered follow-up or pre-tiered accounts).
        if not backfill_done:
            return backfill_from, date_to, "backfill", True, False

        since = datetime.fromisoformat(str(last_synced_at).replace("Z", "+00:00"))
        date_from = since - timedelta(hours=INCREMENTAL_SYNC_OVERLAP_HOURS)
        return max(date_from, full_history_from), date_to, "incremental", False, False
    except Exception:
        return full_history_from, date_to, "unknown", False, False


def _mt5_error_detail(mt5) -> str:
    """Best-effort MT5 error reason (e.g. 'Invalid account', 'No connection') for diagnostics."""
    last_error = getattr(mt5, "last_error", None)
    if not callable(last_error):
        return ""
    try:
        code, desc = last_error()
    except Exception:
        return ""
    if not desc or code == 1:
        return ""
    return f" ({desc})"


def is_terminal_failure(mt5) -> bool:
    """True when a failed login was the bridge terminal's fault, not the credentials."""
    last_error = getattr(mt5, "last_error", None)
    if not callable(last_error):
        return False
    try:
        code, desc = last_error()
    except Exception:
        return False
    try:
        if int(code) in _MT5_IPC_ERROR_CODES:
            return True
    except (TypeError, ValueError):
        pass
    text = str(desc or "").lower()
    return any(hint in text for hint in _TERMINAL_ERROR_HINTS)


def _login_failure(mt5, *, verify: bool = False) -> tuple[str, str | None]:
    """(user-facing message, error_code) for a failed terminal login."""
    detail = _mt5_error_detail(mt5)
    if is_terminal_failure(mt5):
        base = TERMINAL_VERIFY_ERROR_MSG if verify else TERMINAL_ERROR_MSG
        return base + detail, TERMINAL_ERROR_CODE
    return LOGIN_FAILED_MSG + detail, None


def _shutdown_terminal(mt5, *, keep_alive: bool) -> None:
    try:
        shutdown = getattr(mt5, "shutdown", None)
        if not callable(shutdown):
            return
        try:
            shutdown(force=not keep_alive)
        except TypeError:
            if not keep_alive:
                shutdown()
    except Exception:
        pass


def _verify_result(job, *, ok: bool, error: str | None = None) -> dict:
    payload = {
        "status": "done",
        "ok": ok,
        "trading_account_id": job["trading_account_id"],
    }
    if error:
        payload["error"] = error
    return payload


def run_verify_job(
    *,
    job,
    mt5,
    redis_client,
    terminal_path: str,
    queue_key: str,
    lock_key: str = "finhubkh:mt5:terminal_lock",
    lock_ttl_seconds: int = 300,
    lock_wait_seconds: int = 120,
    init_timeout_ms: int = 15000,
    keep_alive: bool = False,
) -> dict:
    job_id = job["job_id"]
    lock = None
    login_ok = False
    failure = ("", None)
    try:
        lock = RedisLock(
            redis_client,
            lock_key,
            ttl_seconds=lock_ttl_seconds,
            wait_seconds=lock_wait_seconds,
        )
        if not lock.acquire():
            set_job_result(
                redis_client,
                queue_key,
                job_id,
                _verify_result(
                    job,
                    ok=False,
                    error="Could not verify right now — bridge busy or unreachable. Try again.",
                ),
            )
            return {"ok": False, "error": "mt5_lock_timeout"}

        try:
            login_ok = bool(
                mt5.initialize(
                    terminal_path,
                    job["login"],
                    job["password"],
                    job["server"],
                    timeout_ms=init_timeout_ms,
                )
            )
            if not login_ok:
                failure = _login_failure(mt5, verify=True)
        finally:
            _shutdown_terminal(mt5, keep_alive=keep_alive and login_ok)
            lock.release()
            lock = None

        if login_ok:
            set_job_result(
                redis_client,
                queue_key,
                job_id,
                _verify_result(job, ok=True),
            )
            return {"ok": True}

        msg, error_code = failure
        set_job_result(
            redis_client,
            queue_key,
            job_id,
            _verify_result(job, ok=False, error=msg),
        )
        out = {"ok": False, "error": msg}
        if error_code:
            out["error_code"] = error_code
        return out
    except Exception as exc:
        msg = "Could not verify right now — bridge busy or unreachable. Try again."
        try:
            set_job_result(
                redis_client,
                queue_key,
                job_id,
                _verify_result(job, ok=False, error=msg),
            )
        except Exception:
            pass
        return {"ok": False, "error": f"{msg} ({type(exc).__name__})"}
    finally:
        if lock is not None:
            lock.release()


def _sync_result(
    job,
    *,
    ok: bool,
    error: str | None = None,
    count: int | None = None,
    error_code: str | None = None,
    schedule_deep_backfill: bool = False,
) -> dict:
    payload = {
        "status": "done",
        "ok": ok,
        "trading_account_id": job["trading_account_id"],
    }
    if error:
        payload["error"] = error
    if error_code:
        payload["error_code"] = error_code
    if count is not None:
        payload["count"] = count
    if schedule_deep_backfill:
        payload["schedule_deep_backfill"] = True
    return payload


def _positions_missing_entries(deals: list[dict]) -> set[int]:
    """Position IDs that have closed OUT trade deals without any matching IN deal."""
    ins: set[int] = set()
    outs: set[int] = set()
    for d in deals or []:
        if str(d.get("type") or "").lower() not in ("buy", "sell"):
            continue
        pid = int(d.get("position_id") or 0)
        if not pid:
            continue
        if d.get("entry") == "in":
            ins.add(pid)
        elif d.get("entry") == "out":
            outs.add(pid)
    return outs - ins


def _merge_missing_entry_deals(
    deals: list[dict],
    *,
    mt5,
    date_from: datetime,
    sync_kind: str,
    backfill_days: int,
    on_chunk=None,
) -> list[dict]:
    """Pull matching IN deals for swing positions opened before date_from.

    Prevents incremental/short-window syncs from saving entry_price=0,
    open_time=close_time, missing entry commissions, or ghost duplicate tickets.
    """
    if sync_kind == "backfill" or not deals:
        return deals
    missing = _positions_missing_entries(deals)
    if not missing:
        return deals

    existing_tickets = {int(d.get("ticket") or 0) for d in deals}
    merged = list(deals)
    now_utc = datetime.now(timezone.utc)
    max_backfill = max(365, int(backfill_days or DEFAULT_HISTORY_BACKFILL_DAYS))
    earliest_allowed = now_utc - timedelta(days=max_backfill)

    # First try a 365-day lookback before date_from; if any multi-year swing trades
    # still lack entries, extend back to backfill_days.
    windows: list[tuple[datetime, datetime]] = []
    near_start = max(earliest_allowed, date_from - timedelta(days=365))
    if near_start < date_from:
        windows.append((near_start, date_from + timedelta(hours=1)))
    if earliest_allowed < near_start:
        windows.append((earliest_allowed, near_start + timedelta(hours=1)))

    for win_start, win_end in windows:
        if not missing:
            break
        try:
            older = mt5.history_deals(win_start, win_end, on_chunk=on_chunk) or []
        except Exception:
            break
        for d in older:
            if str(d.get("type") or "").lower() not in ("buy", "sell"):
                continue
            if d.get("entry") != "in":
                continue
            pid = int(d.get("position_id") or 0)
            tk = int(d.get("ticket") or 0)
            if pid in missing and tk and tk not in existing_tickets:
                existing_tickets.add(tk)
                merged.append(d)
        missing = _positions_missing_entries(merged)
    return merged


def run_sync_job(
    *,
    job,
    mt5,
    http: httpx.Client,
    supabase_url: str,
    service_key: str,
    terminal_path: str,
    lookback_days: int,
    backfill_days: int = DEFAULT_HISTORY_BACKFILL_DAYS,
    redis_client=None,
    queue_key: str = "finhubkh:mt5:sync_jobs",
    lock_key: str = "finhubkh:mt5:terminal_lock",
    lock_ttl_seconds: int = 600,
    lock_wait_seconds: int = 120,
    init_timeout_ms: int = 15000,
    keep_alive: bool = False,
) -> dict:
    trading_account_id = job["trading_account_id"]
    job_id = job.get("job_id")
    lock = None
    deals = None
    login_ok = False
    sync_kind = "unknown"
    cashflow_backfill = False
    schedule_deep_backfill = False
    failure = ("", None)
    t_start = time.monotonic()
    stages: dict[str, float] = {}

    def _log_timings(ok: bool) -> None:
        total = round(time.monotonic() - t_start, 2)
        stage_str = " ".join(f"{k}={v:.2f}s" for k, v in stages.items())
        log.info(
            "sync timings account=%s kind=%s ok=%s total=%.2fs%s",
            trading_account_id,
            sync_kind,
            ok,
            total,
            f" {stage_str}" if stage_str else "",
        )

    def _store(result: dict) -> dict:
        if redis_client is not None and job_id:
            try:
                set_job_result(redis_client, queue_key, job_id, result)
            except Exception as exc:
                log.warning("Failed storing job result job_id=%s account=%s: %s", job_id, trading_account_id, exc)
        return result

    def _mark_backfill_done() -> None:
        if not cashflow_backfill:
            return
        try:
            mark_cashflow_backfill_done(
                http,
                supabase_url=supabase_url,
                service_key=service_key,
                trading_account_id=trading_account_id,
            )
        except Exception as exc:
            log.warning("Failed marking cashflow backfill done account=%s: %s", trading_account_id, exc)

    try:
        # Resolve sync window + stage updates outside the terminal lock so
        # HTTP/Supabase latency does not block other jobs.
        try:
            set_sync_stage(
                http,
                supabase_url=supabase_url,
                service_key=service_key,
                trading_account_id=trading_account_id,
                stage="connecting",
            )
        except Exception as exc:
            log.warning("Failed setting connecting stage account=%s: %s", trading_account_id, exc)
        t_window = time.monotonic()
        date_from, date_to, sync_kind, cashflow_backfill, schedule_deep_backfill = _resolve_sync_window(
            http,
            supabase_url=supabase_url,
            service_key=service_key,
            trading_account_id=trading_account_id,
            lookback_days=lookback_days,
            backfill_days=backfill_days,
        )
        stages["window"] = time.monotonic() - t_window

        if redis_client is not None:
            t_lock = time.monotonic()
            lock = RedisLock(
                redis_client,
                lock_key,
                ttl_seconds=lock_ttl_seconds,
                wait_seconds=lock_wait_seconds,
            )
            acquired = lock.acquire()
            stages["lock_wait"] = time.monotonic() - t_lock
            if not acquired:
                # The worker requeues this job — show it as waiting, not "connecting".
                try:
                    set_sync_stage(
                        http,
                        supabase_url=supabase_url,
                        service_key=service_key,
                        trading_account_id=trading_account_id,
                        stage="queued",
                    )
                except Exception as exc:
                    log.warning("Failed resetting queued stage account=%s: %s", trading_account_id, exc)
                _log_timings(ok=False)
                return _store(_sync_result(job, ok=False, error="mt5_lock_timeout"))

        # Hold the lock only for terminal I/O so another worker can write to DB
        # while this process completes HTTP upserts.
        try:
            t_init = time.monotonic()
            login_ok = bool(
                mt5.initialize(
                    terminal_path,
                    job["login"],
                    job["password"],
                    job["server"],
                    timeout_ms=init_timeout_ms,
                )
            )
            stages["init"] = time.monotonic() - t_init
            if not login_ok:
                failure = _login_failure(mt5)
            if login_ok:
                try:
                    set_sync_stage(
                        http,
                        supabase_url=supabase_url,
                        service_key=service_key,
                        trading_account_id=trading_account_id,
                        stage="fetching_history",
                    )
                except Exception as exc:
                    log.warning("Failed setting fetching_history stage account=%s: %s", trading_account_id, exc)
                if lock is not None:
                    lock.refresh()
                on_chunk = lock.refresh if lock is not None else None
                t_fetch = time.monotonic()
                deals = mt5.history_deals(date_from, date_to, on_chunk=on_chunk)
                deals = _merge_missing_entry_deals(
                    deals or [],
                    mt5=mt5,
                    date_from=date_from,
                    sync_kind=sync_kind,
                    backfill_days=backfill_days,
                    on_chunk=on_chunk,
                )
                stages["fetch"] = time.monotonic() - t_fetch
        finally:
            _shutdown_terminal(mt5, keep_alive=keep_alive and login_ok)
            if lock is not None:
                lock.release()
                lock = None

        if not login_ok:
            msg, error_code = failure
            record_sync_error(
                http,
                supabase_url=supabase_url,
                service_key=service_key,
                trading_account_id=trading_account_id,
                error=msg,
            )
            _log_timings(ok=False)
            return _store(_sync_result(job, ok=False, error=msg, error_code=error_code))

        trades = deals_to_trades(deals or [])
        cashflows = deals_to_cashflows(deals or [])
        if not trades and not cashflows:
            if sync_kind in ("incremental", "first", "backfill"):
                # Empty window is still success: advance watermark / finish deep pass.
                # Quick first sync with 0 rows still schedules deep backfill (older history).
                try:
                    record_sync_success(
                        http,
                        supabase_url=supabase_url,
                        service_key=service_key,
                        trading_account_id=trading_account_id,
                    )
                except Exception as exc:
                    log.warning("Failed recording empty sync success account=%s: %s", trading_account_id, exc)
                _mark_backfill_done()
                _log_timings(ok=True)
                return _store(
                    _sync_result(
                        job,
                        ok=True,
                        count=0,
                        schedule_deep_backfill=schedule_deep_backfill,
                    )
                )

            msg, error_code = NO_TRADES_UNKNOWN_MSG, "no_trades"
            # MT4 only exports what Account History has loaded — surface that clearly.
            platform = str(job.get("platform") or "").lower()
            last_error = getattr(mt5, "last_error", None)
            if callable(last_error):
                try:
                    code, desc = last_error()
                    text = str(desc or "")
                    if code not in (0, 1) and text and text.upper() != "OK":
                        if "Account History" in text or "history export" in text.lower():
                            msg = text
                except Exception:
                    pass
            if platform == "mt4" and msg == NO_TRADES_EVER_MSG:
                msg = NO_TRADES_MT4_HISTORY_MSG
            loaded = getattr(mt5, "_last_history_loaded", None)
            if platform == "mt4" and loaded == 0:
                msg = NO_TRADES_MT4_HISTORY_MSG
            record_sync_error(
                http,
                supabase_url=supabase_url,
                service_key=service_key,
                trading_account_id=trading_account_id,
                error=msg,
            )
            _log_timings(ok=False)
            return _store(_sync_result(job, ok=False, error=error_code))

        try:
            set_sync_stage(
                http,
                supabase_url=supabase_url,
                service_key=service_key,
                trading_account_id=trading_account_id,
                stage="saving_trades",
            )
        except Exception as exc:
            log.warning("Failed setting saving_trades stage account=%s: %s", trading_account_id, exc)
        t_upsert = time.monotonic()
        count = 0
        if trades:
            saved = upsert_trades(
                http,
                supabase_url=supabase_url,
                service_key=service_key,
                trading_account_id=trading_account_id,
                trades=trades,
            )
            count += saved.get("inserted", len(trades))
        else:
            record_sync_success(
                http,
                supabase_url=supabase_url,
                service_key=service_key,
                trading_account_id=trading_account_id,
            )
        if cashflows:
            saved_cash = upsert_cashflows(
                http,
                supabase_url=supabase_url,
                service_key=service_key,
                trading_account_id=trading_account_id,
                cashflows=cashflows,
            )
            count += saved_cash.get("inserted", len(cashflows))
        stages["upsert"] = time.monotonic() - t_upsert
        _mark_backfill_done()
        _log_timings(ok=True)
        return _store(
            _sync_result(
                job,
                ok=True,
                count=count,
                schedule_deep_backfill=schedule_deep_backfill,
            )
        )
    except Exception as exc:
        log.exception("Unexpected sync error account=%s job_id=%s", trading_account_id, job_id)
        msg = f"Broker server didn't respond, try again ({type(exc).__name__})"
        try:
            record_sync_error(
                http,
                supabase_url=supabase_url,
                service_key=service_key,
                trading_account_id=trading_account_id,
                error=msg,
            )
        except Exception as record_exc:
            log.error("Failed recording sync error account=%s: %s", trading_account_id, record_exc)
        _log_timings(ok=False)
        return _store(_sync_result(job, ok=False, error=msg))
    finally:
        if lock is not None:
            lock.release()
