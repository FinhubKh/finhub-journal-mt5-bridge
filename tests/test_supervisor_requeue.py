from workers.supervisor import mark_requeue, should_requeue


def test_should_requeue_and_mark_requeue():
    assert should_requeue({}) is True
    assert should_requeue({"attempt": 0}) is True
    assert should_requeue({"attempt": 1}) is False

    job = {"job_id": "j1", "login": "1"}
    requeued = mark_requeue(job)
    assert requeued["attempt"] == 1
    assert requeued["job_id"] == "j1"
    assert "attempt" not in job


def test_run_worker_import_does_not_load_metatrader5():
    import sys

    sys.modules.pop("MetaTrader5", None)
    import workers.run_worker  # noqa: F401

    assert "MetaTrader5" not in sys.modules


class _Proc:
    def __init__(self, started_at, alive=True, pid=1):
        self.started_at = started_at
        self.alive = alive
        self.pid = pid

    def poll(self):
        return None if self.alive else 0


class _HbRedis:
    def __init__(self, values):
        self.values = values

    def get(self, key):
        return self.values.get(key)


def test_stalled_workers_flags_only_old_heartbeats():
    from workers.supervisor import stalled_workers

    now = 10_000.0
    workers = [_Proc(started_at=1_000), _Proc(started_at=1_000), _Proc(started_at=9_900), _Proc(1_000, alive=False)]
    redis = _HbRedis({"hb:0": str(int(now - 10)), "hb:1": str(int(now - 400))})
    # 0: fresh beat; 1: beat 400s ago; 2: no beat yet but started 100s ago; 3: exited.
    assert stalled_workers(redis, workers, heartbeat_key="hb", stall_seconds=300, now=now) == [1]


def test_stalled_workers_counts_missing_heartbeat_from_start():
    from workers.supervisor import stalled_workers

    workers = [_Proc(started_at=1_000)]
    assert stalled_workers(_HbRedis({}), workers, heartbeat_key="hb", stall_seconds=300, now=2_000.0) == [0]


def test_stalled_workers_ignores_redis_errors():
    from workers.supervisor import stalled_workers

    class _Broken:
        def get(self, key):
            raise ConnectionError("down")

    assert stalled_workers(_Broken(), [_Proc(started_at=0)], heartbeat_key="hb", stall_seconds=1, now=99.0) == []


def test_job_pulse_beats_while_running_and_stops(monkeypatch):
    import time as _time

    from workers import run_worker

    beats = []

    class _R:
        def setex(self, key, _ttl, value):
            beats.append(key)

    monkeypatch.setattr(run_worker, "JOB_PULSE_SECONDS", 0.01)
    with run_worker._JobPulse(_R(), "hb", 60, "2", max_seconds=60):
        _time.sleep(0.08)
    count = len(beats)
    assert "hb:2" in beats and count >= 4
    _time.sleep(0.05)
    assert len(beats) == count  # stopped after the job


def test_job_pulse_gives_up_after_max_seconds(monkeypatch):
    import time as _time

    from workers import run_worker

    beats = []

    class _R:
        def setex(self, key, _ttl, value):
            beats.append(key)

    monkeypatch.setattr(run_worker, "JOB_PULSE_SECONDS", 0.01)
    with run_worker._JobPulse(_R(), "hb", 60, "2", max_seconds=0):
        _time.sleep(0.06)
    assert len(beats) == 2  # only the initial touch (shared + per-worker key)


class _QueueRedis:
    """Just enough Redis for set_job_result + ack_job."""

    def __init__(self, processing):
        self.kv = {}
        self.lists = {"q:processing": list(processing)}
        self.hashes = {"q:processing_meta": {"j1": "{}"}}

    def setex(self, key, _ttl, value):
        self.kv[key] = value

    def get(self, key):
        return self.kv.get(key)

    def lrem(self, key, _count, value):
        items = self.lists.get(key, [])
        if value in items:
            items.remove(value)
            return 1
        return 0

    def lrange(self, key, _start, _end):
        return list(self.lists.get(key, []))

    def hdel(self, key, field):
        self.hashes.get(key, {}).pop(field, None)


class _Settings:
    redis_queue_key = "q"
    supabase_url = "https://sb.example"
    supabase_service_role_key = "svc"
    mt4_terminal_path = ""
    mt4_terminal_map_path = ""
    mt4_lock_key = "mt4lock"
    mt5_terminal_path = "C:/mt5/terminal64.exe"
    mt5_terminal_map_path = ""
    mt5_lock_key = "mt5lock"


class _Log:
    def __init__(self):
        self.errors = []

    def exception(self, msg, *args):
        self.errors.append(msg % args)


def test_pick_job_terminal_mt4_without_terminal_raises_not_configured():
    import pytest

    from workers.run_worker import TerminalNotConfigured, pick_job_terminal

    with pytest.raises(TerminalNotConfigured):
        pick_job_terminal({"server": "Blackwell-Live"}, "mt4", _Settings(), redis_client=None)


def test_fail_job_records_error_and_acks_so_worker_does_not_crash_loop():
    import json

    import httpx

    from jobqueue.redis_queue import get_job_result
    from workers.run_worker import MT4_NOT_CONFIGURED, fail_job

    patches = []

    def handler(request: httpx.Request) -> httpx.Response:
        patches.append((request.method, json.loads(request.content or b"{}")))
        return httpx.Response(204)

    marker = json.dumps({"job_id": "j1", "trading_account_id": "acct-1", "job_type": "sync"})
    redis = _QueueRedis([marker])
    job = {"job_id": "j1", "trading_account_id": "acct-1", "job_type": "sync", "platform": "mt4"}
    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        fail_job(redis, http, _Settings(), job, job_type="sync", error=MT4_NOT_CONFIGURED, log=_Log())

    assert redis.lists["q:processing"] == []  # acked: not requeued on the next start
    assert "j1" not in redis.hashes["q:processing_meta"]
    assert get_job_result(redis, "q", "j1") == {
        "status": "done",
        "ok": False,
        "trading_account_id": "acct-1",
        "error": MT4_NOT_CONFIGURED,
    }
    assert patches and patches[0][1]["last_sync_error"] == MT4_NOT_CONFIGURED


def test_fail_job_verify_skips_account_error_but_still_acks():
    import json

    import httpx

    from workers.run_worker import fail_job

    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("verify failures must not touch the account")

    marker = json.dumps({"job_id": "j1", "trading_account_id": "acct-1", "job_type": "verify"})
    redis = _QueueRedis([marker])
    job = {"job_id": "j1", "trading_account_id": "acct-1", "job_type": "verify"}
    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        fail_job(redis, http, _Settings(), job, job_type="verify", error="x", log=_Log())
    assert redis.lists["q:processing"] == []


def test_pick_job_terminal_mt5_without_terminal_raises_not_configured():
    import pytest

    from workers.run_worker import TerminalNotConfigured, pick_job_terminal

    class _NoMt5Settings(_Settings):
        mt5_terminal_path = ""
        mt5_terminal_map_path = ""

    with pytest.raises(TerminalNotConfigured):
        pick_job_terminal({"server": "Exness-MT5Real"}, "mt5", _NoMt5Settings(), redis_client=None)


def test_recover_leftover_processing_requeues_orphans_on_supervisor_boot():
    import json
    import time as _time

    from workers.supervisor import _recover_leftover_processing

    class _BootRedis:
        def __init__(self):
            self.kv = {}
            self.lists = {"q": [], "q:processing": []}
            self.sets = {"q:pending": set()}
            self.hashes = {"q:latest": {}, "q:processing_meta": {}}

        def hgetall(self, key):
            return dict(self.hashes.get(key, {}))

        def hget(self, key, field):
            return self.hashes.get(key, {}).get(field)

        def hset(self, key, field, value):
            self.hashes.setdefault(key, {})[field] = value

        def hdel(self, key, field):
            self.hashes.get(key, {}).pop(field, None)

        def sadd(self, key, member):
            s = self.sets.setdefault(key, set())
            if member in s:
                return 0
            s.add(member)
            return 1

        def rpush(self, key, value):
            self.lists.setdefault(key, []).append(value)

        def lrem(self, key, _count, value):
            items = self.lists.get(key, [])
            if value in items:
                items.remove(value)
                return 1
            return 0

        def delete(self, key):
            self.kv.pop(key, None)

    r = _BootRedis()
    marker = {"job_id": "j1", "trading_account_id": "a1", "job_type": "sync"}
    r.lists["q:processing"].append(json.dumps(marker))
    r.hashes["q:processing_meta"]["j1"] = json.dumps(
        {"claimed_at": _time.time(), "marker": marker, "job": marker}
    )

    requeued = _recover_leftover_processing(_Settings(), redis_client=r)
    assert requeued == 1
    assert len(r.lists["q"]) == 1
    assert r.lists["q:processing"] == []


def test_validate_config_errors_and_warnings():
    import pytest

    from app.config import Settings, validate_config

    base = Settings(_env_file=None)

    with pytest.raises(ValueError, match="SUPABASE_URL is required"):
        validate_config(base.model_copy(update={"supabase_url": "", "supabase_service_role_key": "svc"}))

    with pytest.raises(ValueError, match="Invalid SUPABASE_URL"):
        validate_config(base.model_copy(update={"supabase_url": "ftp://bad", "supabase_service_role_key": "svc"}))

    with pytest.raises(ValueError, match="64-character hex"):
        validate_config(
            base.model_copy(
                update={
                    "supabase_url": "https://example.supabase.co",
                    "supabase_service_role_key": "svc",
                    "investor_cred_encryption_key": "not-hex",
                }
            )
        )

    warnings = validate_config(
        base.model_copy(
            update={
                "supabase_url": "https://example.supabase.co",
                "supabase_service_role_key": "svc",
                "investor_cred_encryption_key": "",
                "mt5_terminal_path": "",
                "mt5_terminal_map_path": "",
            }
        )
    )
    assert len(warnings) == 2

    clean = validate_config(
        base.model_copy(
            update={
                "supabase_url": "https://example.supabase.co",
                "supabase_service_role_key": "svc",
                "investor_cred_encryption_key": "a" * 64,
                "mt5_terminal_path": "C:/mt5/terminal64.exe",
            }
        )
    )
    assert clean == []
