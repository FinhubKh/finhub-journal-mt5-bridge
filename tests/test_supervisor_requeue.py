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
