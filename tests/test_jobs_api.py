from fastapi.testclient import TestClient

from app.main import create_app


class FakeRedis:
    def __init__(self, *, ping_error: Exception | None = None):
        self.lists = {}
        self.sets = {}
        self.hashes = {}
        self.kv = {}
        self.ping_error = ping_error

    def ping(self):
        if self.ping_error:
            raise self.ping_error
        return True

    def rpush(self, key, value):
        self.lists.setdefault(key, []).append(value)
        return len(self.lists[key])

    def lpush(self, key, value):
        self.lists.setdefault(key, []).insert(0, value)
        return len(self.lists[key])

    def llen(self, key):
        return len(self.lists.get(key) or [])

    def lrange(self, key, start, end):
        items = self.lists.get(key) or []
        if end == -1:
            end = len(items) - 1
        return items[start : end + 1]

    def sadd(self, key, value):
        s = self.sets.setdefault(key, set())
        if value in s:
            return 0
        s.add(value)
        return 1

    def scard(self, key):
        return len(self.sets.get(key) or set())

    def hset(self, key, field, value):
        self.hashes.setdefault(key, {})[field] = value
        return 1

    def get(self, key):
        return self.kv.get(key)

    def setex(self, key, time, value):
        self.kv[key] = value
        return True

    def hget(self, key, field):
        return (self.hashes.get(key) or {}).get(field)

    def hdel(self, key, field):
        h = self.hashes.get(key) or {}
        if field not in h:
            return 0
        del h[field]
        return 1

    def srem(self, key, value):
        s = self.sets.get(key) or set()
        if value not in s:
            return 0
        s.remove(value)
        return 1

    def blpop(self, key, timeout=0):
        items = self.lists.get(key) or []
        if not items:
            return None
        return key, items.pop(0)


def test_health():
    app = create_app(
        redis_client=FakeRedis(),
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    res = client.get("/health")
    assert res.status_code == 200
    body = res.json()
    assert body["ok"] is True
    assert body["service"] == "finhubkh-mt5-bridge"
    assert "time" in body
    # Public probe must not leak queue/lock paths.
    assert "redis" not in body
    assert "queue" not in body
    assert "terminal_locks" not in body


def test_health_detail_requires_token():
    app = create_app(
        redis_client=FakeRedis(),
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    assert client.get("/health/detail").status_code == 401
    res = client.get("/health/detail", headers={"x-bridge-token": "tok"})
    assert res.status_code == 200
    body = res.json()
    assert body["ok"] is True
    assert body["redis"] == {"ok": True, "error": None}
    assert body["queue"]["pending_jobs"] == 0
    assert "terminal_locks" in body


def test_health_reports_down_when_redis_unreachable():
    app = create_app(
        redis_client=FakeRedis(ping_error=ConnectionError("boom")),
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    res = client.get("/health")
    assert res.status_code == 503
    body = res.json()
    assert body["ok"] is False
    assert "redis" not in body


def test_root_requires_token():
    app = create_app(
        redis_client=FakeRedis(),
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    assert client.get("/").status_code == 401


def test_root_renders_html_dashboard_with_token():
    app = create_app(
        redis_client=FakeRedis(),
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    res = client.get("/", headers={"x-bridge-token": "tok"})
    assert res.status_code == 200
    assert "text/html" in res.headers["content-type"]
    assert "FinHub MT5 Bridge" in res.text


def test_jobs_sync_requires_token():
    app = create_app(
        redis_client=FakeRedis(),
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    res = client.post(
        "/jobs/sync",
        json={"trading_account_id": "a1"},
    )
    assert res.status_code == 401


def test_jobs_sync_enqueues_without_password():
    fake = FakeRedis()
    app = create_app(
        redis_client=fake,
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    res = client.post(
        "/jobs/sync",
        headers={"x-bridge-token": "tok"},
        json={"trading_account_id": "a1"},
    )
    assert res.status_code == 202
    body = res.json()
    assert body["job_id"]
    assert body["queue_ahead"] == 0
    assert body["queue_position"] == 1
    assert len(fake.lists["q"]) == 1
    latest = next(iter(fake.hashes["q:latest"].values()))
    assert "password" not in latest
    pending = fake.kv[f"q:result:{body['job_id']}"]
    assert '"pending"' in pending
    assert '"queue_ahead": 0' in pending or '"queue_ahead":0' in pending


def test_jobs_sync_rejects_legacy_password_fields():
    app = create_app(
        redis_client=FakeRedis(),
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    res = client.post(
        "/jobs/sync",
        headers={"x-bridge-token": "tok"},
        json={"trading_account_id": "a1", "login": "1", "password": "p", "server": "S"},
    )
    assert res.status_code == 422


def test_jobs_sync_reports_queue_ahead_for_second_job():
    fake = FakeRedis()
    app = create_app(
        redis_client=fake,
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    first = client.post(
        "/jobs/sync",
        headers={"x-bridge-token": "tok"},
        json={"trading_account_id": "a1"},
    ).json()
    second = client.post(
        "/jobs/sync",
        headers={"x-bridge-token": "tok"},
        json={"trading_account_id": "a2"},
    ).json()
    assert first["queue_ahead"] == 0
    assert second["queue_ahead"] == 1
    refreshed = client.get(
        f"/jobs/{second['job_id']}/result",
        headers={"x-bridge-token": "tok"},
    )
    assert refreshed.status_code == 200
    assert refreshed.json()["queue_ahead"] == 1


def test_jobs_verify_enqueues_and_marks_pending():
    fake = FakeRedis()
    fake.setex("finhubkh:mt5:worker_heartbeat", 60, "0:1700000000")
    app = create_app(
        redis_client=fake,
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    res = client.post(
        "/jobs/verify",
        headers={"x-bridge-token": "tok"},
        json={"trading_account_id": "a1"},
    )
    assert res.status_code == 202
    body = res.json()
    assert body["job_id"]
    assert len(fake.lists["q"]) == 1
    pending = fake.kv[f"q:result:{body['job_id']}"]
    assert '"pending"' in pending


def test_jobs_verify_returns_503_when_workers_offline():
    fake = FakeRedis()
    app = create_app(
        redis_client=fake,
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    res = client.post(
        "/jobs/verify",
        headers={"x-bridge-token": "tok"},
        json={"trading_account_id": "a1"},
    )
    assert res.status_code == 503
    assert "offline" in res.json()["detail"].lower()
    assert fake.lists.get("q") in (None, [])


def test_jobs_result_returns_stored_payload():
    fake = FakeRedis()
    fake.setex("q:result:job-9", 300, '{"status":"done","ok":true}')
    app = create_app(
        redis_client=fake,
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    res = client.get("/jobs/job-9/result", headers={"x-bridge-token": "tok"})
    assert res.status_code == 200
    assert res.json() == {"status": "done", "ok": True}


def test_jobs_result_404_when_unknown():
    fake = FakeRedis()
    app = create_app(
        redis_client=fake,
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    res = client.get("/jobs/missing/result", headers={"x-bridge-token": "tok"})
    assert res.status_code == 404


def test_root_ignores_query_token():
    app = create_app(
        redis_client=FakeRedis(),
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    assert client.get("/?token=tok").status_code == 401


def test_jobs_backtest_rejects_invalid_ea_path():
    app = create_app(
        redis_client=FakeRedis(),
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)
    res = client.post(
        "/jobs/backtest",
        headers={"x-bridge-token": "tok"},
        json={
            "backtest_id": "bt-1",
            "user_id": "user-1",
            "ea_storage_path": "other-user/bt-1/ea.ex5",
            "symbol": "EURUSD",
            "timeframe": "H1",
            "deposit": 10000,
            "from_date": "2024-01-01",
            "to_date": "2024-02-01",
        },
    )
    assert res.status_code == 400

    ok = client.post(
        "/jobs/backtest",
        headers={"x-bridge-token": "tok"},
        json={
            "backtest_id": "bt-1",
            "user_id": "user-1",
            "ea_storage_path": "user-1/bt-1/ea.ex5",
            "symbol": "EURUSD",
            "timeframe": "H1",
            "deposit": 10000,
            "from_date": "2024-01-01",
            "to_date": "2024-02-01",
        },
    )
    assert ok.status_code == 202
    assert ok.json()["job_id"]


def test_jobs_sync_and_verify_validate_account_id_and_forbid_passwords():
    app = create_app(
        redis_client=FakeRedis(),
        settings_overrides={
            "bridge_service_token": "tok",
            "redis_queue_key": "q",
        },
    )
    client = TestClient(app)

    for endpoint in ("/jobs/sync", "/jobs/verify"):
        bad_chars = client.post(
            endpoint,
            headers={"x-bridge-token": "tok"},
            json={"trading_account_id": "../etc/passwd"},
        )
        assert bad_chars.status_code == 422

        too_long = client.post(
            endpoint,
            headers={"x-bridge-token": "tok"},
            json={"trading_account_id": "a" * 65},
        )
        assert too_long.status_code == 422

        with_pwd = client.post(
            endpoint,
            headers={"x-bridge-token": "tok"},
            json={"trading_account_id": "acct-1", "investor_password": "secret"},
        )
        assert with_pwd.status_code == 422
