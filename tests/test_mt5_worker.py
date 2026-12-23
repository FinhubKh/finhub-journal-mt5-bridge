import httpx

from jobqueue.redis_lock import RedisLock
from jobqueue.redis_queue import get_job_result
from workers.mt5_worker import run_sync_job, run_verify_job


class FakeMt5:
    def __init__(self, deals=None, fail_login=False, error=None):
        self.deals = deals or []
        self.fail_login = fail_login
        self.initialized = False
        self.error = error
        self.seen_timeout_ms = None

    def initialize(self, path, login, password, server, timeout_ms=15000):
        self.seen_timeout_ms = timeout_ms
        if self.fail_login:
            return False
        self.initialized = True
        return True

    def last_error(self):
        return self.error or (1, "Success")

    def shutdown(self, force=True):
        if force:
            self.initialized = False

    def history_deals(self, date_from, date_to, on_chunk=None):
        self.seen_date_from = date_from
        self.seen_date_to = date_to
        if callable(on_chunk):
            on_chunk()
        return list(self.deals)


class FakeLockRedis:
    def __init__(self, hold=False):
        self.kv = {}
        self.hold = hold

    def set(self, key, value, nx=False, ex=None):
        if self.hold:
            return False
        if nx and key in self.kv:
            return False
        self.kv[key] = value
        return True

    def get(self, key):
        return self.kv.get(key)

    def delete(self, key):
        self.kv.pop(key, None)
        return 1

    def eval(self, script, numkeys, *args):
        key = args[0]
        token = args[1]
        if self.kv.get(key) != token:
            return 0
        # Refresh TTL vs release — detect by script body.
        if "expire" in str(script).lower():
            return 1
        self.kv.pop(key, None)
        return 1


def _supabase_transport(
    on_trades=None,
    *,
    last_synced_at=None,
    cashflow_backfill_done_at=None,
    cashflow_count=0,
    on_cashflows=None,
    on_credentials_patch=None,
):
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/trading_accounts"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "a1",
                        "user_id": "u1",
                        "name": "Live",
                        "pnl_denomination": "usd",
                    }
                ],
            )
        if path.endswith("/account_cashflows"):
            if request.method == "GET":
                rows = [{"id": "c1"}] if cashflow_count else []
                return httpx.Response(200, json=rows)
            if on_cashflows:
                on_cashflows(request)
            import json

            return httpx.Response(201, json=[])
        if path.endswith("/rpc/ingest_synced_trades"):
            import json

            body = json.loads(request.content.decode())
            if on_trades:
                # Hand the rows over in the shape the plain upsert used to POST.
                on_trades(httpx.Request("POST", request.url, json=body["p_rows"]))
            return httpx.Response(200, json={"received": len(body["p_rows"]), "written": len(body["p_rows"])})
        if path.endswith("/trades"):
            if on_trades:
                on_trades(request)
            return httpx.Response(201, json=[])
        if path.endswith("/investor_credentials"):
            if request.method == "GET":
                if not last_synced_at and not cashflow_backfill_done_at:
                    return httpx.Response(200, json=[])
                row = {
                    "last_synced_at": last_synced_at,
                    "cashflow_backfill_done_at": cashflow_backfill_done_at,
                }
                return httpx.Response(200, json=[row])
            if on_credentials_patch:
                on_credentials_patch(request)
            return httpx.Response(204)
        return httpx.Response(404)

    return httpx.MockTransport(handler)


def test_worker_upserts_trades_on_success():
    seen = {}

    def on_trades(request: httpx.Request):
        import json

        seen["payload"] = json.loads(request.content.decode())

    client = httpx.Client(transport=_supabase_transport(on_trades))
    mt5 = FakeMt5(
        deals=[
            {
                "ticket": 1,
                "order": 10,
                "position_id": 1,
                "entry": "in",
                "type": "buy",
                "symbol": "EURUSD",
                "price": 1.1,
                "volume": 0.1,
                "profit": 0,
                "swap": 0,
                "commission": 0,
                "time": "2026-01-01T10:00:00Z",
            },
            {
                "ticket": 2,
                "order": 11,
                "position_id": 1,
                "entry": "out",
                "type": "sell",
                "symbol": "EURUSD",
                "price": 1.2,
                "volume": 0.1,
                "profit": 10,
                "swap": 0,
                "commission": 0,
                "time": "2026-01-01T11:00:00Z",
            },
        ]
    )
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=mt5,
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    assert result["ok"] is True
    assert len(seen["payload"]) == 1
    assert seen["payload"][0]["source"] == "investor_bridge"


def test_worker_upserts_cashflows_from_balance_deals():
    seen = {}

    def on_cashflows(request: httpx.Request):
        import json

        seen["payload"] = json.loads(request.content.decode())

    client = httpx.Client(transport=_supabase_transport(on_cashflows=on_cashflows))
    mt5 = FakeMt5(
        deals=[
            {
                "ticket": 50,
                "order": 0,
                "position_id": 0,
                "entry": "in",
                "type": "2",
                "symbol": "",
                "price": 0,
                "volume": 0,
                "profit": 1000,
                "swap": 0,
                "commission": 0,
                "comment": "Deposit",
                "time": "2026-01-01T09:00:00Z",
            },
            {
                "ticket": 51,
                "order": 0,
                "position_id": 0,
                "entry": "in",
                "type": "2",
                "symbol": "",
                "price": 0,
                "volume": 0,
                "profit": -250,
                "swap": 0,
                "commission": 0,
                "comment": "Withdrawal",
                "time": "2026-01-02T09:00:00Z",
            },
        ]
    )
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=mt5,
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    assert result["ok"] is True
    assert result["count"] == 2
    assert [row["op_type"] for row in seen["payload"]] == ["deposit", "withdrawal"]
    assert seen["payload"][0]["amount"] == 1000
    assert seen["payload"][1]["amount"] == -250
    assert seen["payload"][0]["source"] == "investor_bridge"


def test_worker_backfills_cashflows_for_existing_investor_account():
    from datetime import datetime, timedelta, timezone

    seen = {}

    def on_cashflows(request: httpx.Request):
        import json

        seen["payload"] = json.loads(request.content.decode())

    last_synced_at = datetime.now(timezone.utc) - timedelta(days=2)
    client = httpx.Client(
        transport=_supabase_transport(
            last_synced_at=last_synced_at.isoformat().replace("+00:00", "Z"),
            cashflow_count=0,
            on_cashflows=on_cashflows,
        )
    )
    mt5 = FakeMt5(
        deals=[
            {
                "ticket": 50,
                "order": 0,
                "position_id": 0,
                "entry": "in",
                "type": "2",
                "symbol": "",
                "price": 0,
                "volume": 0,
                "profit": 5000,
                "swap": 0,
                "commission": 0,
                "comment": "Deposit",
                "time": "2024-01-01T09:00:00Z",
            }
        ]
    )
    before = datetime.now(timezone.utc)
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=mt5,
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    assert result["ok"] is True
    # One-shot full-history backfill (~20y default), not a short 365d window.
    days = (before - mt5.seen_date_from).days
    assert 7000 <= days <= 7400
    assert seen["payload"][0]["op_type"] == "deposit"
    assert seen["payload"][0]["amount"] == 5000


def test_worker_uses_quick_window_on_first_sync_and_schedules_deep_backfill():
    client = httpx.Client(transport=_supabase_transport())
    mt5 = FakeMt5()
    from datetime import datetime, timezone

    before = datetime.now(timezone.utc)
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=mt5,
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    # Tiered first sync: recent lookback only; deep history is a follow-up job.
    days = (before - mt5.seen_date_from).days
    assert 80 <= days <= 100
    assert result["ok"] is True
    assert result.get("schedule_deep_backfill") is True


def test_worker_backfills_cashflows_even_after_prior_trade_sync():
    from datetime import datetime, timedelta, timezone

    last_synced_at = datetime.now(timezone.utc) - timedelta(days=2)
    client = httpx.Client(
        transport=_supabase_transport(
            last_synced_at=last_synced_at.isoformat().replace("+00:00", "Z"),
            cashflow_backfill_done_at=None,
            cashflow_count=0,
        )
    )
    mt5 = FakeMt5()
    before = datetime.now(timezone.utc)
    run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=mt5,
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    # Prior trade sync without cashflow_backfill_done_at → one more full-history pass.
    days = (before - mt5.seen_date_from).days
    assert 7000 <= days <= 7400


def test_worker_uses_incremental_after_cashflow_backfill_done():
    from datetime import datetime, timedelta, timezone

    last_synced_at = datetime.now(timezone.utc) - timedelta(days=2)
    client = httpx.Client(
        transport=_supabase_transport(
            last_synced_at=last_synced_at.isoformat().replace("+00:00", "Z"),
            cashflow_backfill_done_at=last_synced_at.isoformat().replace("+00:00", "Z"),
            cashflow_count=0,
        )
    )
    mt5 = FakeMt5()
    before = datetime.now(timezone.utc)
    run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=mt5,
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    # Flag set + no cashflows → incremental (~1 day overlap), not another year.
    days = (before - mt5.seen_date_from).total_seconds() / 86400
    assert days < 5


def test_worker_uses_incremental_window_after_prior_sync():
    from datetime import datetime, timedelta, timezone

    last_synced_at = datetime.now(timezone.utc) - timedelta(days=2)
    client = httpx.Client(
        transport=_supabase_transport(
            last_synced_at=last_synced_at.isoformat().replace("+00:00", "Z"),
            cashflow_backfill_done_at=last_synced_at.isoformat().replace("+00:00", "Z"),
            cashflow_count=1,
        )
    )
    mt5 = FakeMt5()
    run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=mt5,
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    # Window starts ~24h before the last sync (2 days + 24h ago), not 90 days before now.
    expected_from = last_synced_at - timedelta(hours=24)
    assert abs((mt5.seen_date_from - expected_from).total_seconds()) < 2


def test_worker_quick_first_sync_empty_still_schedules_deep_backfill():
    client = httpx.Client(transport=_supabase_transport())  # no last_synced_at -> first sync
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=FakeMt5(),
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    # Empty recent window is OK — deep backfill may still find older history.
    assert result["ok"] is True
    assert result["count"] == 0
    assert result.get("schedule_deep_backfill") is True
    assert result["status"] == "done"


def test_worker_reports_no_new_trades_on_incremental_sync_with_no_deals():
    from datetime import datetime, timedelta, timezone

    last_synced_at = datetime.now(timezone.utc) - timedelta(days=1)
    client = httpx.Client(
        transport=_supabase_transport(
            last_synced_at=last_synced_at.isoformat().replace("+00:00", "Z"),
            cashflow_backfill_done_at=last_synced_at.isoformat().replace("+00:00", "Z"),
            cashflow_count=1,
        )
    )
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=FakeMt5(),
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    assert result["ok"] is True
    assert result["count"] == 0
    assert result["status"] == "done"


def test_worker_falls_back_to_generic_no_trades_message_when_lookup_fails():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/investor_credentials") and request.method == "GET":
            return httpx.Response(500)
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=FakeMt5(),
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    # Credentials lookup blew up (500) -> can't tell first vs incremental, but
    # the sync itself still completes and reports the generic no-trades result.
    assert result["ok"] is False
    assert result["error"] == "no_trades"
    assert result["status"] == "done"


def test_worker_records_error_on_login_fail():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        import json

        if request.url.path.endswith("/investor_credentials"):
            seen["payload"] = json.loads(request.content.decode())
            return httpx.Response(204)
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "bad", "server": "S"},
        mt5=FakeMt5(fail_login=True),
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    assert result["ok"] is False
    assert "broker server" in seen["payload"]["last_sync_error"].lower()


def test_worker_surfaces_mt5_error_reason_on_login_fail():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        import json

        if request.url.path.endswith("/investor_credentials"):
            seen["payload"] = json.loads(request.content.decode())
            return httpx.Response(204)
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    mt5 = FakeMt5(fail_login=True, error=(-6, "Authorization failed"))
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "bad", "server": "S"},
        mt5=mt5,
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
        init_timeout_ms=12345,
    )
    assert result["ok"] is False
    assert "Authorization failed" in seen["payload"]["last_sync_error"]
    assert mt5.seen_timeout_ms == 12345


def test_worker_lock_timeout_without_mt5():
    client = httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=FakeMt5(),
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(hold=True),
        lock_wait_seconds=0,
        lock_ttl_seconds=1,
    )
    assert result["ok"] is False
    assert result["error"] == "mt5_lock_timeout"
    assert result["status"] == "done"


def test_redis_lock_roundtrip():
    r = FakeLockRedis()
    lock = RedisLock(r, "k", ttl_seconds=10, wait_seconds=1, poll_seconds=0.01)
    assert lock.acquire() is True
    assert r.get("k") == lock.token
    lock.release()
    assert r.get("k") is None


class FakeResultRedis(FakeLockRedis):
    def __init__(self, hold=False):
        super().__init__(hold=hold)
        self.ttls = {}

    def setex(self, key, time, value):
        self.kv[key] = value
        self.ttls[key] = time
        return True


def test_verify_job_success_writes_result():
    redis_client = FakeResultRedis()
    result = run_verify_job(
        job={
            "job_id": "verify-1",
            "job_type": "verify",
            "trading_account_id": "a1",
            "login": "1",
            "password": "p",
            "server": "S",
        },
        mt5=FakeMt5(),
        redis_client=redis_client,
        terminal_path="C:/mt5/terminal64.exe",
        queue_key="q",
        lock_key="lock",
        lock_wait_seconds=1,
    )
    assert result == {"ok": True}
    assert get_job_result(redis_client, "q", "verify-1") == {
        "status": "done",
        "ok": True,
        "trading_account_id": "a1",
    }


def test_verify_keep_alive_leaves_terminal_initialized():
    redis_client = FakeResultRedis()
    mt5 = FakeMt5()
    result = run_verify_job(
        job={
            "job_id": "verify-keep",
            "job_type": "verify",
            "trading_account_id": "a1",
            "login": "1",
            "password": "p",
            "server": "S",
        },
        mt5=mt5,
        redis_client=redis_client,
        terminal_path="C:/mt5/terminal64.exe",
        queue_key="q",
        lock_key="lock",
        lock_wait_seconds=1,
        keep_alive=True,
    )
    assert result == {"ok": True}
    assert mt5.initialized is True


def test_sync_keep_alive_leaves_terminal_initialized():
    client = httpx.Client(
        transport=_supabase_transport(
            cashflow_count=1,
            last_synced_at="2026-01-01T00:00:00Z",
            cashflow_backfill_done_at="2026-01-01T00:00:00Z",
        )
    )
    mt5 = FakeMt5(
        deals=[
            {
                "ticket": 1,
                "order": 10,
                "position_id": 1,
                "entry": "in",
                "type": "buy",
                "symbol": "EURUSD",
                "price": 1.1,
                "volume": 0.1,
                "profit": 0,
                "swap": 0,
                "commission": 0,
                "time": "2026-01-01T10:00:00Z",
            },
            {
                "ticket": 2,
                "order": 11,
                "position_id": 1,
                "entry": "out",
                "type": "sell",
                "symbol": "EURUSD",
                "price": 1.2,
                "volume": 0.1,
                "profit": 10,
                "swap": 0,
                "commission": 0,
                "time": "2026-01-01T11:00:00Z",
            },
        ]
    )
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=mt5,
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
        keep_alive=True,
    )
    assert result["ok"] is True
    assert mt5.initialized is True


def test_verify_job_fail_writes_generic_error():
    redis_client = FakeResultRedis()
    result = run_verify_job(
        job={
            "job_id": "verify-2",
            "job_type": "verify",
            "trading_account_id": "a1",
            "login": "1",
            "password": "bad",
            "server": "S",
        },
        mt5=FakeMt5(fail_login=True),
        redis_client=redis_client,
        terminal_path="C:/mt5/terminal64.exe",
        queue_key="q",
        lock_key="lock",
        lock_wait_seconds=1,
    )
    assert result["ok"] is False
    stored = get_job_result(redis_client, "q", "verify-2")
    assert stored["status"] == "done"
    assert stored["ok"] is False
    assert "broker server" in stored["error"].lower()


def test_verify_job_surfaces_mt5_error_reason():
    redis_client = FakeResultRedis()
    mt5 = FakeMt5(fail_login=True, error=(-10005, "IPC timeout"))
    result = run_verify_job(
        job={
            "job_id": "verify-3",
            "job_type": "verify",
            "trading_account_id": "a1",
            "login": "1",
            "password": "bad",
            "server": "S",
        },
        mt5=mt5,
        redis_client=redis_client,
        terminal_path="C:/mt5/terminal64.exe",
        queue_key="q",
        lock_key="lock",
        lock_wait_seconds=1,
        init_timeout_ms=9000,
    )
    assert result["ok"] is False
    stored = get_job_result(redis_client, "q", "verify-3")
    assert "IPC timeout" in stored["error"]
    assert mt5.seen_timeout_ms == 9000


def _capture_credentials_patches():
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        import json

        if request.url.path.endswith("/investor_credentials"):
            if request.method == "PATCH":
                seen.append(json.loads(request.content.decode()))
                return httpx.Response(204)
            return httpx.Response(200, json=[])
        return httpx.Response(404)

    return seen, httpx.Client(transport=httpx.MockTransport(handler))


def test_sync_ipc_timeout_is_terminal_error_not_login_error():
    seen, client = _capture_credentials_patches()
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=FakeMt5(fail_login=True, error=(-10005, "IPC timeout")),
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    assert result["ok"] is False
    assert result["error_code"] == "terminal_error"
    error = seen[-1]["last_sync_error"]
    assert "isn't a problem with your login" in error
    assert "investor password" not in error
    assert "IPC timeout" in error


def test_sync_mt4_companion_ea_missing_is_terminal_error():
    seen, client = _capture_credentials_patches()
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S", "platform": "mt4"},
        mt5=FakeMt5(fail_login=True, error=(-1, "MT4 companion EA did not respond (is the EA attached?)")),
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt4/terminal.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    assert result["error_code"] == "terminal_error"


def test_sync_authorization_failed_stays_login_error():
    seen, client = _capture_credentials_patches()
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "bad", "server": "S"},
        mt5=FakeMt5(fail_login=True, error=(-6, "Terminal: Authorization failed")),
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    assert "error_code" not in result
    assert "investor password" in seen[-1]["last_sync_error"]


def test_lock_timeout_resets_stage_to_queued():
    seen, client = _capture_credentials_patches()
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=FakeMt5(),
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(hold=True),
        lock_wait_seconds=0,
        lock_ttl_seconds=1,
    )
    assert result["error"] == "mt5_lock_timeout"
    stages = [p.get("sync_stage") for p in seen if "sync_stage" in p]
    assert stages[0] == "connecting"
    assert stages[-1] == "queued"


def test_verify_ipc_timeout_reports_terminal_error():
    redis_client = FakeResultRedis()
    result = run_verify_job(
        job={
            "job_id": "verify-9",
            "job_type": "verify",
            "trading_account_id": "a1",
            "login": "1",
            "password": "p",
            "server": "S",
        },
        mt5=FakeMt5(fail_login=True, error=(-10005, "IPC timeout")),
        redis_client=redis_client,
        terminal_path="C:/mt5/terminal64.exe",
        queue_key="q",
        lock_key="lock",
        lock_wait_seconds=1,
    )
    assert result["error_code"] == "terminal_error"
    stored = get_job_result(redis_client, "q", "verify-9")
    assert "try again in a minute" in stored["error"]
    assert "investor password" not in stored["error"]


def test_incremental_sync_buffers_date_to_for_broker_timezones_and_pulls_missing_entry():
    import json
    from datetime import datetime, timedelta, timezone

    now = datetime.now(timezone.utc)
    recent_sync = (now - timedelta(hours=2)).isoformat().replace("+00:00", "Z")
    entry_deal = {
        "ticket": 100,
        "order": 500,
        "position_id": 500,
        "entry": "in",
        "type": "buy",
        "symbol": "XAUUSD",
        "price": 3600.0,
        "volume": 0.2,
        "profit": 0.0,
        "swap": 0.0,
        "commission": -4.0,
        "fee": -1.0,
        "time": (now - timedelta(days=5)).isoformat().replace("+00:00", "Z"),
    }
    exit_deal = {
        "ticket": 101,
        "order": 501,
        "position_id": 500,
        "entry": "out",
        "type": "sell",
        "symbol": "XAUUSD",
        "price": 3610.0,
        "volume": 0.2,
        "profit": 200.0,
        "swap": -3.0,
        "commission": -4.0,
        "fee": -1.0,
        "time": (now - timedelta(minutes=10)).isoformat().replace("+00:00", "Z"),
    }

    class WindowedFakeMt5(FakeMt5):
        def __init__(self):
            super().__init__()
            self.windows = []

        def history_deals(self, date_from, date_to, on_chunk=None):
            self.windows.append((date_from, date_to))
            self.seen_date_from = date_from
            self.seen_date_to = date_to
            if len(self.windows) == 1:
                return [exit_deal]
            return [entry_deal]

    saved = {}

    def on_trades(request: httpx.Request):
        saved["rows"] = json.loads(request.content.decode())

    client = httpx.Client(
        transport=_supabase_transport(
            on_trades=on_trades,
            last_synced_at=recent_sync,
            cashflow_backfill_done_at=recent_sync,
        )
    )
    mt5 = WindowedFakeMt5()
    result = run_sync_job(
        job={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
        mt5=mt5,
        http=client,
        supabase_url="https://example.supabase.co",
        service_key="svc",
        terminal_path="C:/mt5/terminal64.exe",
        lookback_days=90,
        redis_client=FakeLockRedis(),
        lock_wait_seconds=1,
    )
    assert result["ok"] is True
    # Upper bound is buffered ahead of UTC so UTC+2/+3 brokers are never clipped.
    assert mt5.windows[0][1] > now + timedelta(hours=12)
    # Second fetch pulled the missing IN deal for swing position 500.
    assert len(mt5.windows) == 2
    assert len(saved["rows"]) == 1
    row = saved["rows"][0]
    assert row["ticket"] == 500
    assert row["entry_price"] == 3600.0
    assert row["pnl_usd"] == 187.0  # 200 - 3 - 4 - 1 - 4 - 1


def test_run_sync_job_logs_unexpected_error_record_failure_and_timings(caplog):
    import logging

    class ExplodingMt5(FakeMt5):
        def history_deals(self, date_from, date_to, on_chunk=None):
            raise RuntimeError("pipe reset mid-fetch")

    def failing_supabase(request: httpx.Request) -> httpx.Response:
        if request.method == "PATCH":
            return httpx.Response(500, text="supabase down")
        return httpx.Response(200, json=[])

    client = httpx.Client(transport=httpx.MockTransport(failing_supabase))
    with caplog.at_level(logging.INFO, logger="workers.mt5_worker"):
        result = run_sync_job(
            job={"job_id": "j-err", "trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
            mt5=ExplodingMt5(),
            http=client,
            supabase_url="https://example.supabase.co",
            service_key="svc",
            terminal_path="C:/mt5/terminal64.exe",
            lookback_days=90,
        )

    assert result["ok"] is False
    assert "RuntimeError" in result["error"]
    messages = "\n".join(r.getMessage() for r in caplog.records)
    assert "Unexpected sync error account=a1 job_id=j-err" in messages
    assert "Failed recording sync error account=a1" in messages
    assert "sync timings account=a1" in messages
