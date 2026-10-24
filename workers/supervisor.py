import os
import subprocess
import sys
import time

from app.config import get_settings
from workers.logging_setup import get_logger

log = get_logger("supervisor")


def should_requeue(job: dict) -> bool:
    return int(job.get("attempt") or 0) < 1


def mark_requeue(job: dict) -> dict:
    j = dict(job)
    j["attempt"] = int(j.get("attempt") or 0) + 1
    return j


def _spawn_worker(worker_id: int) -> subprocess.Popen:
    env = dict(os.environ, WORKER_ID=str(worker_id))
    return subprocess.Popen([sys.executable, "-m", "workers.run_worker"], env=env)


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
        except Exception:
            log.exception("Auto-sync tick failed")

    def close(self) -> None:
        if self._http is not None:
            self._http.close()


def main() -> None:
    settings = get_settings()
    pool_size = int(os.environ.get("WORKER_POOL_SIZE", settings.worker_pool_size))
    workers: list[subprocess.Popen] = []
    auto_sync = _AutoSync(settings)
    log.info(
        "Supervisor starting, pool_size=%d auto_sync=%s every %sm",
        pool_size,
        settings.auto_sync_enabled,
        settings.auto_sync_interval_minutes,
    )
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
                    workers[i] = _spawn_worker(i)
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
