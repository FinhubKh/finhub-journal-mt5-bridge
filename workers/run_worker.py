import logging
import os
import time

import httpx

from app.config import get_settings, validate_config
from jobqueue.redis_client import make_redis
from jobqueue.redis_queue import ack_job, claim_job, enqueue_job, recover_stale_processing
from workers.credentials import CredentialsError, resolve_job_credentials
from workers.logging_setup import get_logger
from workers.mt5_worker import TERMINAL_ERROR_CODE, run_sync_job, run_verify_job
from workers.supabase_client import record_sync_error
from workers.telegram_alert import send_telegram_alert
from workers.terminal_lock import lock_key_for_terminal
from workers.terminal_map import pick_terminal_path, remember_slot_login


def _http_client() -> httpx.Client:
    return httpx.Client(
        timeout=httpx.Timeout(60.0, connect=10.0),
        limits=httpx.Limits(max_keepalive_connections=10, max_connections=20),
    )


WORKER_HEARTBEAT_KEEP_SECONDS = 24 * 3600
JOB_PULSE_SECONDS = 20


def worker_heartbeat_key(base_key: str, worker_id: str) -> str:
    """Per-worker heartbeat (unix seconds) the supervisor watchdog reads."""
    return f"{base_key}:{worker_id}"


def _touch_heartbeat(redis_client, key: str, ttl: int, worker_id: str) -> None:
    try:
        now = int(time.time())
        redis_client.setex(key, ttl, f"{worker_id}:{now}")
        redis_client.setex(worker_heartbeat_key(key, worker_id), WORKER_HEARTBEAT_KEEP_SECONDS, str(now))
    except Exception:
        pass


class _JobPulse:
    """Keeps this worker's heartbeat fresh while a job runs, for at most max_seconds.

    A job stuck longer than that stops the pulse, so the supervisor watchdog restarts
    the worker instead of waiting on it forever.
    """

    def __init__(self, redis_client, key: str, ttl: int, worker_id: str, max_seconds: int):
        import threading

        self._args = (redis_client, key, ttl, worker_id)
        self._max = max(0, int(max_seconds))
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name=f"job-pulse-{worker_id}", daemon=True)

    def _run(self) -> None:
        deadline = time.monotonic() + self._max
        while not self._stop.wait(JOB_PULSE_SECONDS):
            if time.monotonic() >= deadline:
                return
            _touch_heartbeat(*self._args)

    def __enter__(self):
        _touch_heartbeat(*self._args)
        self._thread.start()
        return self

    def __exit__(self, *_exc):
        self._stop.set()
        self._thread.join(timeout=1)
        return False


MT4_NOT_CONFIGURED = "MT4 sync is not available on this bridge: no MT4 terminal is configured"
MT5_NOT_CONFIGURED = "MT5 sync is not available on this bridge: no MT5 terminal is configured"


class TerminalNotConfigured(RuntimeError):
    """The bridge has no terminal for this job's platform."""


def pick_job_terminal(job: dict, platform: str, settings, redis_client) -> str:
    """Terminal path for a job; raises TerminalNotConfigured when the platform has none."""
    if platform == "mt4":
        if not settings.mt4_terminal_path and not settings.mt4_terminal_map_path:
            raise TerminalNotConfigured(MT4_NOT_CONFIGURED)
        path = pick_terminal_path(
            str(job.get("server") or ""),
            platform="mt4",
            default_path=settings.mt4_terminal_path,
            map_path=settings.mt4_terminal_map_path or None,
            redis_client=redis_client,
            fallback_lock_key=settings.mt4_lock_key,
            login=job.get("login"),
        )
        if not path:
            raise TerminalNotConfigured(MT4_NOT_CONFIGURED)
        return path
    if not settings.mt5_terminal_path and not settings.mt5_terminal_map_path:
        raise TerminalNotConfigured(MT5_NOT_CONFIGURED)
    path = pick_terminal_path(
        str(job.get("server") or ""),
        platform="mt5",
        default_path=settings.mt5_terminal_path,
        map_path=settings.mt5_terminal_map_path or None,
        redis_client=redis_client,
        fallback_lock_key=settings.mt5_lock_key,
        login=job.get("login"),
    )
    if not path:
        raise TerminalNotConfigured(MT5_NOT_CONFIGURED)
    return path


def fail_job(redis_client, http, settings, job: dict, *, job_type: str, error: str, log) -> None:
    """Finish a job as failed without running it, so a bad job can't crash the worker.

    Stores the failed result, records the error on the account (not for verify), and acks.
    """
    from jobqueue.redis_queue import set_job_result

    account_id = job.get("trading_account_id")
    try:
        if job.get("job_id"):
            set_job_result(
                redis_client,
                settings.redis_queue_key,
                job["job_id"],
                {"status": "done", "ok": False, "trading_account_id": account_id, "error": error},
            )
        if account_id and job_type != "verify":
            try:
                record_sync_error(
                    http,
                    supabase_url=settings.supabase_url,
                    service_key=settings.supabase_service_role_key,
                    trading_account_id=str(account_id),
                    error=error,
                )
            except Exception:
                log.exception("Failed recording sync error account=%s", account_id)
    finally:
        ack_job(redis_client, settings.redis_queue_key, job)


def _enqueue_deep_backfill(redis_client, queue_key: str, *, trading_account_id: str, platform: str, log) -> None:
    """Queue the deep history pass behind user-facing syncs (normal rpush priority)."""
    try:
        job_id = enqueue_job(
            redis_client,
            queue_key,
            {
                "trading_account_id": trading_account_id,
                "job_type": "sync",
                "platform": platform,
            },
        )
        log.info(
            "Scheduled deep backfill account=%s platform=%s job_id=%s",
            trading_account_id,
            platform,
            job_id,
        )
    except Exception:
        log.exception("Failed to schedule deep backfill account=%s", trading_account_id)


def main() -> None:
    from workers.mt4_adapter import MetaTrader4Adapter
    from workers.mt5_pipe_client import MetaTrader5PipeAdapter
    from workers.supervisor import mark_requeue, should_requeue

    worker_id = os.environ.get("WORKER_ID", "0")
    log = get_logger(f"worker-{worker_id}")
    # Terminal launch / login / history-settle and sync stage timings go to this worker's log too.
    for logger_name in ("workers.mt5_pipe_client", "workers.mt5_worker"):
        sub_log = logging.getLogger(logger_name)
        sub_log.setLevel(logging.INFO)
        sub_log.propagate = False
        for handler in log.handlers:
            sub_log.addHandler(handler)

    settings = get_settings()
    try:
        for warn in validate_config(settings):
            log.warning("Config warning: %s", warn)
    except ValueError as exc:
        raise SystemExit(str(exc))

    client = make_redis(settings.redis_url)
    # Direct named-pipe client — MetaTrader5.pyd handshake times out on this host
    # even though the terminal pipe responds to the same protocol.
    mt5 = MetaTrader5PipeAdapter()
    mt4 = MetaTrader4Adapter()
    log.info("Worker %s started (pid=%s, mt5=pipe)", worker_id, os.getpid())

    # Only recover genuinely stale processing jobs here (not max_age_seconds=0):
    # multiple workers share this pool, so a single restarted worker must not steal
    # active in-flight jobs from healthy sibling workers. Full clean-boot recovery
    # runs once in supervisor.py before spawning the pool.
    try:
        n = recover_stale_processing(
            client,
            settings.redis_queue_key,
            max_age_seconds=settings.processing_stale_seconds,
        )
        if n:
            log.warning("Requeued %s stale processing job(s) on startup", n)
    except Exception:
        log.exception("Failed recovering stale processing jobs on startup")

    last_recover = 0.0
    pulse: _JobPulse | None = None
    with _http_client() as http:
        while True:
            # Every path through a job ends back here, so this is where its pulse stops.
            if pulse is not None:
                pulse.__exit__(None, None, None)
                pulse = None
            _touch_heartbeat(
                client,
                settings.worker_heartbeat_key,
                settings.worker_heartbeat_ttl_seconds,
                worker_id,
            )
            now = time.monotonic()
            if now - last_recover > 30:
                try:
                    n = recover_stale_processing(
                        client,
                        settings.redis_queue_key,
                        max_age_seconds=settings.processing_stale_seconds,
                    )
                    if n:
                        log.warning("Requeued %s stale processing job(s)", n)
                except Exception:
                    log.exception("Failed recovering stale processing jobs")
                last_recover = now

            try:
                job = claim_job(client, settings.redis_queue_key, timeout=5)
            except Exception as exc:
                log.exception("Failed claiming next job")
                send_telegram_alert(
                    settings,
                    key="worker:redis_claim_error",
                    title="Worker failed claiming job from Redis",
                    details=f"worker={worker_id}\n{type(exc).__name__}: {exc}",
                    severity="critical",
                    http=http,
                )
                time.sleep(1)
                continue
            if not job:
                continue
            pulse = _JobPulse(
                client,
                settings.worker_heartbeat_key,
                settings.worker_heartbeat_ttl_seconds,
                worker_id,
                settings.worker_job_max_seconds,
            ).__enter__()
            job_type = str(job.get("job_type") or "sync")
            account_id = job.get("trading_account_id")

            # Strategy Lab auto-backtest — no investor credentials / broker login.
            if job_type == "backtest":
                from jobqueue.redis_queue import set_job_result
                from workers.backtest_worker import run_backtest_job

                tester_path = (
                    settings.mt5_tester_terminal_path
                    or settings.mt5_terminal_path
                    or ""
                )
                if not tester_path:
                    result = {
                        "ok": False,
                        "error": "MT5_TESTER_TERMINAL_PATH (or MT5_TERMINAL_PATH) is not configured",
                        "backtest_id": job.get("backtest_id"),
                    }
                else:
                    lock_key = lock_key_for_terminal(
                        "mt5", tester_path, fallback_key=settings.mt5_lock_key
                    )
                    log.info(
                        "Claimed backtest job backtest_id=%s job_id=%s terminal=%s",
                        job.get("backtest_id"),
                        job.get("job_id"),
                        tester_path,
                    )
                    result = run_backtest_job(
                        job=job,
                        http=http,
                        supabase_url=settings.supabase_url,
                        service_key=settings.supabase_service_role_key,
                        terminal_path=tester_path,
                        tester_login=settings.mt5_tester_login,
                        tester_password=settings.mt5_tester_password,
                        tester_server=settings.mt5_tester_server,
                        redis_client=client,
                        lock_key=lock_key,
                        lock_ttl_seconds=max(900, settings.mt5_lock_ttl_seconds),
                        lock_wait_seconds=max(180, settings.mt5_lock_wait_seconds),
                    )
                if job.get("job_id"):
                    set_job_result(
                        client,
                        settings.redis_queue_key,
                        job["job_id"],
                        {
                            "status": "done",
                            "job_type": "backtest",
                            **result,
                        },
                    )
                if result.get("ok"):
                    log.info("Backtest job succeeded backtest_id=%s result=%s", job.get("backtest_id"), result)
                else:
                    log.warning(
                        "Backtest job failed backtest_id=%s error=%s",
                        job.get("backtest_id"),
                        result.get("error"),
                    )
                ack_job(client, settings.redis_queue_key, job)
                continue

            try:
                job = resolve_job_credentials(
                    http,
                    job=job,
                    supabase_url=settings.supabase_url,
                    service_key=settings.supabase_service_role_key,
                    encryption_key=settings.investor_cred_encryption_key,
                )
            except CredentialsError as exc:
                log.warning("Credentials resolve failed account=%s error=%s", account_id, exc)
                fail_job(client, http, settings, job, job_type=job_type, error=str(exc), log=log)
                continue

            platform = str(job.get("platform") or "mt5").lower()
            is_mt4 = platform == "mt4"
            try:
                terminal_path = pick_job_terminal(job, platform, settings, client)
            except TerminalNotConfigured as exc:
                log.warning("Skipping %s job account=%s: %s", job_type, account_id, exc)
                fail_job(client, http, settings, job, job_type=job_type, error=str(exc), log=log)
                continue
            except Exception as exc:
                log.exception("Failed picking a terminal for %s job account=%s", job_type, account_id)
                fail_job(client, http, settings, job, job_type=job_type, error=f"Bridge terminal error: {exc}", log=log)
                continue
            if is_mt4:
                lock_key = lock_key_for_terminal(
                    "mt4", terminal_path, fallback_key=settings.mt4_lock_key
                )
                lock_ttl = settings.mt4_lock_ttl_seconds
                lock_wait = settings.mt4_lock_wait_seconds
                init_timeout = settings.mt4_init_timeout_ms
                adapter = mt4
            else:
                lock_key = lock_key_for_terminal(
                    "mt5", terminal_path, fallback_key=settings.mt5_lock_key
                )
                lock_ttl = settings.mt5_lock_ttl_seconds
                lock_wait = settings.mt5_lock_wait_seconds
                init_timeout = settings.mt5_init_timeout_ms
                adapter = mt5
            log.info(
                "Claimed %s job platform=%s account=%s job_id=%s server=%s terminal=%s",
                job_type,
                platform,
                account_id,
                job.get("job_id"),
                job.get("server"),
                terminal_path,
            )
            try:
                # Keep heartbeat alive for the whole job — otherwise /health shows
                # workers_alive=false during multi-minute MT5 pulls and the UI stalls.
                _touch_heartbeat(
                    client,
                    settings.worker_heartbeat_key,
                    settings.worker_heartbeat_ttl_seconds,
                    worker_id,
                )
                if job_type == "verify":
                    # Keep the terminal warm so the follow-up sync reuses the session.
                    result = run_verify_job(
                        job=job,
                        mt5=adapter,
                        redis_client=client,
                        terminal_path=terminal_path,
                        queue_key=settings.redis_queue_key,
                        lock_key=lock_key,
                        lock_ttl_seconds=lock_ttl,
                        lock_wait_seconds=min(20, lock_wait),
                        init_timeout_ms=init_timeout,
                        keep_alive=True,
                    )
                    _touch_heartbeat(
                        client,
                        settings.worker_heartbeat_key,
                        settings.worker_heartbeat_ttl_seconds,
                        worker_id,
                    )
                    if result.get("ok"):
                        # Same worker + warm terminal — pull history without a second login.
                        # Omit job_id so we do not overwrite the verify result Connect is polling.
                        sync_job = {
                            "trading_account_id": job["trading_account_id"],
                            "login": job["login"],
                            "password": job["password"],
                            "server": job["server"],
                            "platform": platform,
                        }
                        sync_result = run_sync_job(
                            job=sync_job,
                            mt5=adapter,
                            http=http,
                            supabase_url=settings.supabase_url,
                            service_key=settings.supabase_service_role_key,
                            terminal_path=terminal_path,
                            lookback_days=settings.history_lookback_days,
                            backfill_days=settings.history_backfill_days,
                            redis_client=client,
                            queue_key=settings.redis_queue_key,
                            lock_key=lock_key,
                            lock_ttl_seconds=max(600, lock_ttl),
                            lock_wait_seconds=lock_wait,
                            init_timeout_ms=init_timeout,
                            keep_alive=True,
                        )
                        log.info(
                            "Follow-up sync after verify account=%s ok=%s",
                            account_id,
                            sync_result.get("ok"),
                        )
                        if sync_result.get("ok") and sync_result.get("schedule_deep_backfill"):
                            _enqueue_deep_backfill(
                                client,
                                settings.redis_queue_key,
                                trading_account_id=account_id,
                                platform=platform,
                                log=log,
                            )
                    else:
                        try:
                            adapter.shutdown(force=True)
                        except TypeError:
                            adapter.shutdown()
                        except Exception:
                            pass
                else:
                    result = run_sync_job(
                        job=job,
                        mt5=adapter,
                        http=http,
                        supabase_url=settings.supabase_url,
                        service_key=settings.supabase_service_role_key,
                        terminal_path=terminal_path,
                        lookback_days=settings.history_lookback_days,
                        backfill_days=settings.history_backfill_days,
                        redis_client=client,
                        queue_key=settings.redis_queue_key,
                        lock_key=lock_key,
                        lock_ttl_seconds=max(600, lock_ttl),
                        lock_wait_seconds=lock_wait,
                        init_timeout_ms=init_timeout,
                        keep_alive=True,
                    )
                    if not result.get("ok") and result.get("error") != "mt5_lock_timeout":
                        try:
                            adapter.shutdown(force=True)
                        except TypeError:
                            adapter.shutdown()
                        except Exception:
                            pass
                if result.get("ok"):
                    # The terminal stays up (keep_alive) on this account: later jobs reuse it.
                    remember_slot_login(client, platform, terminal_path, job.get("login"))
                elif result.get("error") != "mt5_lock_timeout":
                    # Failed jobs force-shut the terminal, so the slot holds no session now.
                    remember_slot_login(client, platform, terminal_path, None)
                if result.get("ok"):
                    log.info("%s job succeeded account=%s result=%s", job_type, account_id, result)
                    if job_type == "sync" and result.get("schedule_deep_backfill"):
                        _enqueue_deep_backfill(
                            client,
                            settings.redis_queue_key,
                            trading_account_id=account_id,
                            platform=platform,
                            log=log,
                        )
                else:
                    log.warning(
                        "%s job failed account=%s error=%s",
                        job_type,
                        account_id,
                        result.get("error"),
                    )
                lock_timeout_key = "mt5_lock_timeout"
                if result.get("error") == lock_timeout_key and job_type != "verify":
                    # Do not burn the retry budget — another worker was using the terminal
                    log.warning("Lock timeout, requeueing account=%s platform=%s", account_id, platform)
                    time.sleep(2)
                    safe = {
                        "trading_account_id": job["trading_account_id"],
                        "job_type": job_type,
                        "job_id": job.get("job_id"),
                        "attempt": job.get("attempt"),
                        "platform": platform,
                    }
                    enqueue_job(client, settings.redis_queue_key, safe)
                elif (
                    result.get("error_code") == TERMINAL_ERROR_CODE
                    and job_type != "verify"
                    and should_requeue(job)
                ):
                    # Bridge-side failure (IPC / launch), not credentials — the terminal was
                    # force-shut above, so one fresh attempt usually succeeds.
                    log.warning("Terminal error, retrying once account=%s platform=%s", account_id, platform)
                    time.sleep(2)
                    retry = mark_requeue(
                        {
                            "trading_account_id": job["trading_account_id"],
                            "job_type": job_type,
                            "attempt": job.get("attempt"),
                            "platform": platform,
                        }
                    )
                    enqueue_job(client, settings.redis_queue_key, retry)
            except Exception as exc:
                log.exception("Unhandled error processing %s job account=%s", job_type, account_id)
                send_telegram_alert(
                    settings,
                    key=f"worker:unhandled:{job_type}",
                    title=f"Unhandled error in {job_type} job",
                    details=(
                        f"worker={worker_id} account={account_id}\n"
                        f"server={job.get('server')} platform={platform}\n"
                        f"{type(exc).__name__}: {exc}"
                    ),
                    severity="error",
                    redis_client=client,
                    http=http,
                )
                if should_requeue(job):
                    safe = mark_requeue(
                        {
                            "trading_account_id": job["trading_account_id"],
                            "job_type": job_type,
                            "attempt": job.get("attempt"),
                            "platform": platform,
                        }
                    )
                    enqueue_job(client, settings.redis_queue_key, safe)
            finally:
                ack_job(client, settings.redis_queue_key, job)


if __name__ == "__main__":
    main()
