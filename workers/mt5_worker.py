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
    date_to = datetime.now(timezone.utc)
    lookback = max(1, int(lookback_days or 90))
    full_history_from = date_to - timedelta(days=lookback)
    days = max(1, int(backfill_days or DEFAULT_HISTORY_BACKFILL_DAYS))
    backfill_from = date_to - timedelta(days=days)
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

    def _store(result: dict) -> dict:
        if redis_client is not None and job_id:
            try:
                set_job_result(redis_client, queue_key, job_id, result)
            except Exception:
                pass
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
        except Exception:
            pass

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
        except Exception:
            pass
        date_from, date_to, sync_kind, cashflow_backfill, schedule_deep_backfill = _resolve_sync_window(
            http,
            supabase_url=supabase_url,
            service_key=service_key,
            trading_account_id=trading_account_id,
            lookback_days=lookback_days,
            backfill_days=backfill_days,
        )

        if redis_client is not None:
            lock = RedisLock(
                redis_client,
                lock_key,
                ttl_seconds=lock_ttl_seconds,
                wait_seconds=lock_wait_seconds,
            )
            if not lock.acquire():
                # The worker requeues this job — show it as waiting, not "connecting".
                try:
                    set_sync_stage(
                        http,
                        supabase_url=supabase_url,
                        service_key=service_key,
                        trading_account_id=trading_account_id,
                        stage="queued",
                    )
                except Exception:
                    pass
                return _store(_sync_result(job, ok=False, error="mt5_lock_timeout"))

        # Hold the lock only for terminal I/O so another worker can write to DB
        # while this process completes HTTP upserts.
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
                except Exception:
                    pass
                if lock is not None:
                    lock.refresh()
                on_chunk = lock.refresh if lock is not None else None
                deals = mt5.history_deals(date_from, date_to, on_chunk=on_chunk)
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
                except Exception:
                    pass
                _mark_backfill_done()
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
            return _store(_sync_result(job, ok=False, error=error_code))

        try:
            set_sync_stage(
                http,
                supabase_url=supabase_url,
                service_key=service_key,
                trading_account_id=trading_account_id,
                stage="saving_trades",
            )
        except Exception:
            pass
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
        _mark_backfill_done()
        return _store(
            _sync_result(
                job,
                ok=True,
                count=count,
                schedule_deep_backfill=schedule_deep_backfill,
            )
        )
    except Exception as exc:
        msg = f"Broker server didn't respond, try again ({type(exc).__name__})"
        try:
            record_sync_error(
                http,
                supabase_url=supabase_url,
                service_key=service_key,
                trading_account_id=trading_account_id,
                error=msg,
            )
        except Exception:
            pass
        return _store(_sync_result(job, ok=False, error=msg))
    finally:
        if lock is not None:
            lock.release()
