import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import httpx

from jobqueue.redis_queue import claim_job
from tests.test_redis_queue import FakeRedis
from workers.auto_sync import TICK_LOCK_KEY, run_auto_sync_tick, select_due_accounts
from workers.mt5_worker import LOGIN_FAILED_MSG, TERMINAL_ERROR_MSG

NOW = datetime(2026, 10, 24, 12, 0, tzinfo=timezone.utc)
QUEUE = "q"


def _ts(**delta) -> str:
    return (NOW - timedelta(**delta)).isoformat().replace("+00:00", "Z")


def _select(rows, batch_size=10):
    return select_due_accounts(
        rows,
        now=NOW,
        batch_size=batch_size,
        error_backoff=timedelta(hours=24),
        terminal_error_backoff=timedelta(hours=1),
        stale_stage=timedelta(hours=1),
    )


def _settings(**overrides):
    base = dict(
        auto_sync_enabled=True,
        supabase_url="https://example.supabase.co",
        supabase_service_role_key="svc",
        redis_queue_key=QUEUE,
        auto_sync_tick_seconds=300,
        auto_sync_interval_minutes=180,
        auto_sync_batch_size=6,
        auto_sync_max_backlog=8,
        auto_sync_error_backoff_minutes=1440,
        auto_sync_terminal_error_backoff_minutes=60,
        stale_sync_stage_minutes=60,
    )
    base.update(overrides)
    return SimpleNamespace(**base)


def _supabase(rows, seen):
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.method == "PATCH":
            return httpx.Response(200, json=[{"trading_account_id": "stuck"}])
        return httpx.Response(200, json=rows)

    return httpx.Client(transport=httpx.MockTransport(handler))


def test_select_includes_stale_and_never_synced_accounts():
    rows = [
        {"trading_account_id": "never", "last_synced_at": None, "updated_at": _ts(days=2)},
        {"trading_account_id": "old", "last_synced_at": _ts(days=30), "updated_at": _ts(days=30)},
    ]
    assert _select(rows) == ["never", "old"]


def test_select_skips_accounts_with_a_job_in_flight():
    rows = [
        {"trading_account_id": "running", "sync_stage": "fetching_history", "updated_at": _ts(minutes=5)},
        {"trading_account_id": "stuck", "sync_stage": "connecting", "updated_at": _ts(days=60)},
    ]
    assert _select(rows) == ["stuck"]


def test_select_backs_off_credential_errors_for_a_day():
    rows = [
        {"trading_account_id": "recent", "last_sync_error": LOGIN_FAILED_MSG, "updated_at": _ts(hours=3)},
        {"trading_account_id": "aged", "last_sync_error": LOGIN_FAILED_MSG, "updated_at": _ts(hours=30)},
    ]
    assert _select(rows) == ["aged"]


def test_select_retries_terminal_errors_sooner():
    rows = [
        {"trading_account_id": "fresh", "last_sync_error": TERMINAL_ERROR_MSG + " (IPC timeout)", "updated_at": _ts(minutes=20)},
        {"trading_account_id": "hour", "last_sync_error": TERMINAL_ERROR_MSG + " (IPC timeout)", "updated_at": _ts(hours=2)},
    ]
    assert _select(rows) == ["hour"]


def test_select_respects_batch_size():
    rows = [{"trading_account_id": f"a{i}", "updated_at": _ts(days=1)} for i in range(10)]
    assert _select(rows, batch_size=3) == ["a0", "a1", "a2"]


def test_tick_clears_stale_stages_and_queues_due_accounts():
    seen = []
    rows = [
        {"trading_account_id": "a1", "last_synced_at": _ts(days=10), "updated_at": _ts(days=10)},
        {"trading_account_id": "a2", "last_synced_at": None, "updated_at": _ts(days=1)},
    ]
    redis_client = FakeRedis()
    summary = run_auto_sync_tick(redis_client, _supabase(rows, seen), _settings(), now=NOW)

    assert summary["ran"] is True
    assert summary["queued"] == 2
    assert summary["cleared_stages"] == 1

    patch = next(r for r in seen if r.method == "PATCH")
    assert patch.url.params["sync_stage"] == "not.is.null"
    assert patch.url.params["updated_at"] == "lt." + _ts(minutes=60)
    assert json.loads(patch.content) == {"sync_stage": None}

    get = next(r for r in seen if r.method == "GET")
    assert get.url.params["or"] == f"(last_synced_at.is.null,last_synced_at.lt.{_ts(minutes=180)})"
    assert "encrypted_password" not in get.url.params["select"]

    claimed = claim_job(redis_client, QUEUE, timeout=0)
    assert claimed["trading_account_id"] == "a1"
    assert claimed["job_type"] == "sync"
    assert "password" not in claimed


def test_tick_runs_once_per_interval():
    redis_client = FakeRedis()
    first = run_auto_sync_tick(redis_client, _supabase([], []), _settings(), now=NOW)
    second = run_auto_sync_tick(redis_client, _supabase([], []), _settings(), now=NOW)
    assert first["ran"] is True
    assert second == {"ran": False, "queued": 0, "cleared_stages": 0, "skipped": "locked"}
    assert redis_client.ttls[TICK_LOCK_KEY] == 295


def test_tick_skips_when_queue_backlogged():
    redis_client = FakeRedis()
    for i in range(8):
        redis_client.rpush(QUEUE, json.dumps({"job_id": f"j{i}"}))
    seen = []
    summary = run_auto_sync_tick(redis_client, _supabase([{"trading_account_id": "a1"}], seen), _settings(), now=NOW)
    assert summary["skipped"] == "backlog"
    assert summary["queued"] == 0
    assert not any(r.method == "GET" for r in seen)


def test_tick_only_fills_remaining_backlog_room():
    redis_client = FakeRedis()
    for i in range(6):
        redis_client.rpush(QUEUE, json.dumps({"job_id": f"j{i}"}))
    rows = [{"trading_account_id": f"a{i}", "updated_at": _ts(days=1)} for i in range(5)]
    summary = run_auto_sync_tick(redis_client, _supabase(rows, []), _settings(), now=NOW)
    assert summary["queued"] == 2


def test_tick_disabled_does_nothing():
    redis_client = FakeRedis()
    summary = run_auto_sync_tick(redis_client, _supabase([], []), _settings(auto_sync_enabled=False), now=NOW)
    assert summary["skipped"] == "disabled"
    assert TICK_LOCK_KEY not in redis_client.kv
