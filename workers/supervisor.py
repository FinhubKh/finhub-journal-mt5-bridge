import os
import subprocess
import sys
import time

from app.config import get_settings, validate_config
from workers.logging_setup import get_logger
from workers.telegram_alert import send_telegram_alert

log = get_logger("supervisor")


def should_requeue(job: dict) -> bool:
    return int(job.get("attempt") or 0) < 1


def mark_requeue(job: dict) -> dict:
    j = dict(job)
    j["attempt"] = int(j.get("attempt") or 0) + 1
    return j


def _spawn_worker(worker_id: int) -> subprocess.Popen:
    env = dict(os.environ, WORKER_ID=str(worker_id))
    proc = subprocess.Popen([sys.executable, "-m", "workers.run_worker"], env=env)
    proc.started_at = time.time()  # type: ignore[attr-defined]
    return proc


def stalled_workers(
    redis_client,
    workers: list,
    *,
    heartbeat_key: str,
    stall_seconds: int,
    now: float | None = None,
) -> list[int]:
    """Indexes of running workers whose own heartbeat is older than stall_seconds.

    A worker that has not written a heartbeat yet counts from its start time, so a
    freshly spawned worker gets the full grace period.
    """
    now = time.time() if now is None else now
    stalled: list[int] = []
    for index, proc in enumerate(workers):
        if proc.poll() is not None:
            continue
        try:
            raw = redis_client.get(f"{heartbeat_key}:{index}")
        except Exception:
            return []  # Redis unreachable: say nothing rather than restart everyone.
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        try:
            last = float(raw) if raw else 0.0
        except ValueError:
            last = 0.0
        last = max(last, float(getattr(proc, "started_at", 0.0) or 0.0))
        if last and now - last > stall_seconds:
            stalled.append(index)
    return stalled


class _Watchdog:
    """Restarts workers that are alive but stopped beating (e.g. stuck on a dead socket)."""

    CHECK_EVERY_SECONDS = 30

    def __init__(self, settings):
        self.settings = settings
        self.last_check = 0.0
        self._redis = None

    def check(self, workers: list) -> None:
        now = time.monotonic()
        if now - self.last_check < self.CHECK_EVERY_SECONDS:
            return
        self.last_check = now
        try:
            if self._redis is None:
                from jobqueue.redis_client import make_redis

                self._redis = make_redis(self.settings.redis_url)
            stalled = stalled_workers(
                self._redis,
                workers,
                heartbeat_key=self.settings.worker_heartbeat_key,
                stall_seconds=int(self.settings.worker_stall_seconds),
            )
        except Exception:
            log.exception("Watchdog check failed")
            return
        for index in stalled:
            proc = workers[index]
            log.error(
                "worker-%d (pid=%s) has not sent a heartbeat for over %ss — restarting",
                index,
                proc.pid,
                self.settings.worker_stall_seconds,
            )
            send_telegram_alert(
                self.settings,
                key=f"supervisor:worker_stalled:{index}",
                title=f"Worker {index} stalled — restarting",
                details=(
                    f"pid={proc.pid}\n"
                    f"No heartbeat for >{self.settings.worker_stall_seconds}s"
                ),
                severity="warning",
                redis_client=self._redis,
            )
            try:
                proc.kill()
                proc.wait(timeout=10)
            except Exception:
                log.exception("Could not stop stalled worker-%d (pid=%s)", index, proc.pid)
            # The main loop sees it exited and starts a fresh worker in its slot; its
            # claimed job is requeued by recover_stale_processing.


class _AutoSync:
    """Runs the background auto-sync tick from the supervisor loop."""

    def __init__(self, settings):
        self.settings = settings
        self.last_run = 0.0
        self._redis = None
        self._http = None

    def maybe_run(self) -> None:
        if not self.settings.auto_sync_enabled:
            return
        now = time.monotonic()
        if self.last_run and now - self.last_run < self.settings.auto_sync_tick_seconds:
            return
        self.last_run = now
        try:
            import httpx

            from jobqueue.redis_client import make_redis
            from workers.auto_sync import run_auto_sync_tick

            if self._redis is None:
                self._redis = make_redis(self.settings.redis_url)
            if self._http is None:
                self._http = httpx.Client(timeout=httpx.Timeout(15.0, connect=5.0))
            summary = run_auto_sync_tick(self._redis, self._http, self.settings)
            if summary.get("queued") or summary.get("cleared_stages"):
                log.info(
                    "Auto-sync queued=%s cleared_stages=%s accounts=%s",
                    summary.get("queued"),
                    summary.get("cleared_stages"),
                    summary.get("account_ids"),
                )
        except Exception as exc:
            log.exception("Auto-sync tick failed")
            send_telegram_alert(
                self.settings,
                key="supervisor:autosync_error",
                title="Auto-sync tick failed",
                details=f"{type(exc).__name__}: {exc}",
                severity="warning",
                redis_client=self._redis,
            )

    def close(self) -> None:
        if self._http is not None:
            self._http.close()


def _recover_leftover_processing(settings, redis_client=None) -> int:
    """Clean-boot recovery before spawning workers (0 workers running -> safe with max_age=0)."""
    from jobqueue.redis_client import make_redis
    from jobqueue.redis_queue import recover_stale_processing

    client = redis_client or make_redis(settings.redis_url)
    return recover_stale_processing(client, settings.redis_queue_key, max_age_seconds=0)


def main() -> None:
    settings = get_settings()
    try:
        for warn in validate_config(settings):
            log.warning("Config warning: %s", warn)
    except ValueError as exc:
        raise SystemExit(str(exc))

    pool_size = int(os.environ.get("WORKER_POOL_SIZE", settings.worker_pool_size))
    workers: list[subprocess.Popen] = []
    auto_sync = _AutoSync(settings)
    watchdog = _Watchdog(settings)
    log.info(
        "Supervisor starting, pool_size=%d auto_sync=%s every %sm",
        pool_size,
        settings.auto_sync_enabled,
        settings.auto_sync_interval_minutes,
    )
    try:
        requeued = _recover_leftover_processing(settings)
        if requeued:
            log.warning("Requeued %d leftover processing job(s) before starting worker pool", requeued)
    except Exception:
        log.exception("Failed recovering leftover processing jobs on supervisor startup")
    try:
        while True:
            while len(workers) < pool_size:
                worker_id = len(workers)
                proc = _spawn_worker(worker_id)
                workers.append(proc)
                log.info("Started worker-%d (pid=%s)", worker_id, proc.pid)
            for i, proc in enumerate(workers):
                if proc.poll() is not None:
                    log.warning(
                        "worker-%d (pid=%s) exited with code %s — restarting",
                        i,
                        proc.pid,
                        proc.returncode,
                    )
                    send_telegram_alert(
                        settings,
                        key=f"supervisor:worker_exit:{i}",
                        title=f"Worker {i} exited unexpectedly (code={proc.returncode})",
                        details=f"pid={proc.pid}\nSupervisor is restarting worker-{i} automatically.",
                        severity="warning",
                        redis_client=watchdog._redis,
                    )
                    workers[i] = _spawn_worker(i)
            watchdog.check(workers)
            auto_sync.maybe_run()
            time.sleep(0.5)
    except KeyboardInterrupt:
        log.info("Supervisor stopping")
        auto_sync.close()
        for proc in workers:
            if proc.poll() is None:
                proc.terminate()
        for proc in workers:
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()


if __name__ == "__main__":
    main()
