from __future__ import annotations

from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from trading.session_worker import TradeWorkerEngine, normalize_volume, pick_filling_mode
from trading.trade_pool_server import TradePoolManager, create_pool_app


class FakeMT5:
    TRADE_ACTION_DEAL = 1
    TRADE_ACTION_PENDING = 5
    TRADE_ACTION_SLTP = 6
    TRADE_ACTION_REMOVE = 8
    ORDER_TYPE_BUY = 0
    ORDER_TYPE_SELL = 1
    ORDER_TYPE_BUY_LIMIT = 2
    ORDER_TYPE_SELL_LIMIT = 3
    ORDER_TYPE_BUY_STOP = 4
    ORDER_TYPE_SELL_STOP = 5
    ORDER_TIME_GTC = 0
    ORDER_FILLING_FOK = 0
    ORDER_FILLING_IOC = 1
    ORDER_FILLING_RETURN = 2

    def __init__(self, *, trade_allowed: bool = True, filling_mode: int = 2):
        self.trade_allowed = trade_allowed
        self.filling_mode = filling_mode
        self.initialized = False
        self.shutdown_called = False
        self.sent_requests: list[dict] = []
        self._positions = [
            SimpleNamespace(
                ticket=9001,
                symbol="XAUUSDm",
                type=0,
                volume=0.10,
                price_open=2650.0,
                price_current=2655.0,
                sl=2640.0,
                tp=2670.0,
                profit=50.0,
                swap=0.0,
                time=1765800000,
                comment="FinhubDesk",
            )
        ]
        self._orders = [
            SimpleNamespace(
                ticket=9101,
                symbol="XAUUSDm",
                type=2,
                volume_current=0.05,
                price_open=2620.0,
                price_current=2655.0,
                sl=2610.0,
                tp=2660.0,
                time_setup=1765800100,
                comment="FinhubDesk",
            )
        ]

    def initialize(self, **kwargs):
        self.initialized = True
        if kwargs.get("login"):
            self._login = int(kwargs["login"])
        if kwargs.get("server"):
            self._server = str(kwargs["server"])
        return True

    def shutdown(self):
        self.shutdown_called = True

    def last_error(self):
        return (0, "ok")

    def account_info(self):
        return SimpleNamespace(
            login=getattr(self, "_login", 20196),
            server=getattr(self, "_server", "STMarket-Live"),
            name="Trader",
            company="ST Markets",
            currency="USD",
            leverage=500,
            balance=10000.0,
            equity=10050.0,
            profit=50.0,
            margin=53.0,
            margin_free=9997.0,
            margin_level=18962.26,
            trade_mode=2,
            trade_allowed=self.trade_allowed,
        )

    def terminal_info(self):
        return SimpleNamespace(trade_allowed=True)

    def symbol_info(self, sym):
        if sym == "XAUUSDm":
            return SimpleNamespace(
                name="XAUUSDm",
                digits=2,
                point=0.01,
                trade_tick_size=0.01,
                trade_tick_value=1.0,
                trade_tick_value_loss=1.0,
                trade_contract_size=100.0,
                volume_min=0.01,
                volume_max=50.0,
                volume_step=0.01,
                trade_stops_level=10,
                filling_mode=self.filling_mode,
            )
        return None

    def symbol_select(self, sym, enable):
        return sym == "XAUUSDm"

    def symbol_info_tick(self, sym):
        if sym == "XAUUSDm":
            return SimpleNamespace(bid=2655.00, ask=2655.30)
        return None

    def positions_get(self, ticket=None):
        if ticket is not None:
            return [p for p in self._positions if p.ticket == ticket]
        return list(self._positions)

    def orders_get(self, ticket=None):
        if ticket is not None:
            return [o for o in self._orders if o.ticket == ticket]
        return list(self._orders)

    def order_send(self, req):
        self.sent_requests.append(dict(req))
        return SimpleNamespace(
            retcode=10009,
            order=9500 + len(self.sent_requests),
            deal=9500 + len(self.sent_requests),
            price=req.get("price", 2655.30),
            comment="Request executed",
        )


def test_normalize_volume_and_filling_mode():
    assert normalize_volume(0.124, vol_min=0.01, vol_max=10.0, vol_step=0.01) == 0.12
    with pytest.raises(ValueError):
        normalize_volume(0.001, vol_min=0.01, vol_max=10.0, vol_step=0.01)
    mt5 = FakeMT5()
    assert pick_filling_mode(mt5, SimpleNamespace(filling_mode=2)) == mt5.ORDER_FILLING_IOC
    assert pick_filling_mode(mt5, SimpleNamespace(filling_mode=1)) == mt5.ORDER_FILLING_FOK
    assert pick_filling_mode(mt5, SimpleNamespace(filling_mode=0)) == mt5.ORDER_FILLING_RETURN


def test_worker_rejects_readonly_investor_password_and_wipes_ram():
    mt5 = FakeMT5(trade_allowed=False)
    engine = TradeWorkerEngine(
        terminal_path="C:\\fake\\terminal64.exe",
        login=20196,
        password="secret-investor-password",
        server="STMarket-Live",
        mt5_module=mt5,
    )
    with pytest.raises(RuntimeError, match="Master trading password"):
        engine.start()
    assert engine._password is None
    assert mt5.shutdown_called is True


def test_worker_order_execution_idempotency_partial_close_and_cancel():
    mt5 = FakeMT5(trade_allowed=True)
    engine = TradeWorkerEngine(
        terminal_path="C:\\fake\\terminal64.exe",
        login=20196,
        password="secret-master-password",
        server="STMarket-Live",
        mt5_module=mt5,
    )
    acc = engine.start()
    try:
        assert engine._password is None  # Password wiped immediately after login
        assert acc["balance"] == 10000.0

        # Broker symbol alias XAUUSD -> XAUUSDm
        spec = engine.call("symbol_spec", {"symbol": "XAUUSD"})
        assert spec["broker_symbol"] == "XAUUSDm"
        assert spec["ask"] == 2655.30

        # Place market BUY with idempotency key
        r1 = engine.call(
            "place_order",
            {
                "client_order_id": "cid-1",
                "symbol": "XAUUSD",
                "side": "buy",
                "order_type": "market",
                "volume": 0.05,
                "sl": 2645.0,
                "tp": 2675.0,
            },
        )
        assert r1["ok"] is True
        assert r1["status"] == "filled"
        assert r1["broker_symbol"] == "XAUUSDm"
        assert len(mt5.sent_requests) == 1

        # Replaying same client_order_id NEVER sends a second order to MT5
        r2 = engine.call(
            "place_order",
            {
                "client_order_id": "cid-1",
                "symbol": "XAUUSD",
                "side": "buy",
                "order_type": "market",
                "volume": 0.05,
            },
        )
        assert r2["deduplicated"] is True
        assert r2["mt5_ticket"] == r1["mt5_ticket"]
        assert len(mt5.sent_requests) == 1

        # Modify SL/TP (Breakeven)
        mod = engine.call("modify_position", {"ticket": 9001, "sl": 2650.0, "tp": 2670.0})
        assert mod["ok"] is True
        assert mod["status"] == "modified"

        # 50% Partial Close
        cls = engine.call("close_position", {"ticket": 9001, "volume": 0.05, "client_order_id": "cls-1"})
        assert cls["ok"] is True
        assert cls["volume"] == 0.05
        assert mt5.sent_requests[-1]["position"] == 9001
        assert mt5.sent_requests[-1]["type"] == mt5.ORDER_TYPE_SELL

        # Cancel pending order
        cxl = engine.call("cancel_order", {"ticket": 9101})
        assert cxl["ok"] is True
        assert cxl["status"] == "canceled"
    finally:
        engine.stop()
        assert mt5.shutdown_called is True


def test_pool_manager_slot_limits_and_idle_reaper():
    class DummyProc:
        def __init__(self):
            self.alive = True

        def poll(self):
            return None if self.alive else 0

        def terminate(self):
            self.alive = False

        def wait(self, timeout=None):
            return 0

    spawned = []

    def fake_spawn(**kwargs):
        p = DummyProc()
        spawned.append(p)
        return p, {"login": kwargs["login"], "balance": 5000.0}

    mgr = TradePoolManager(
        slot_paths=["slot1", "slot2"],
        idle_timeout_s=60,
        spawn_worker_fn=fake_spawn,
        forward_fn=lambda sess, m, path, **kw: (200, {"ok": True}),
    )

    s1 = mgr.unlock_session(user_id="u1", account_id="a1", login=1, password="p", server="S")
    s2 = mgr.unlock_session(user_id="u2", account_id="a2", login=2, password="p", server="S")
    assert mgr.health()["available_slots"] == 0

    with pytest.raises(OverflowError):
        mgr.unlock_session(user_id="u3", account_id="a3", login=3, password="p", server="S")

    # Idle reap expires sessions past idle_timeout_s
    reaped = mgr.reap_idle_sessions(now=s1.last_active + 120)
    assert reaped == 2
    assert mgr.health()["available_slots"] == 2
    assert all(not p.alive for p in spawned)
    assert s2.session_token not in mgr._sessions


def test_terminal_routes_auth_disclaimer_audit_and_ws():
    class FakeRedis:
        def ping(self):
            return True

    mt5 = FakeMT5(trade_allowed=True)
    engine = TradeWorkerEngine(
        terminal_path="C:\\fake\\terminal64.exe",
        login=20196,
        password="secret",
        server="STMarket-Live",
        mt5_module=mt5,
    )
    engine.start()

    pool_mgr = TradePoolManager(
        slot_paths=["slot1"],
        spawn_worker_fn=lambda **kw: (None, engine._account_summary),
        forward_fn=lambda sess, method, path, params=None, json_body=None: (
            (200, engine.call("snapshot", {"symbol": (params or {}).get("symbol")}))
            if path == "/snapshot"
            else (200, engine.call("symbol_spec", {"symbol": (params or {}).get("symbol", "")}))
            if path == "/symbol-spec"
            else (200, engine.call("place_order", json_body or {}))
            if path == "/orders" and method == "POST"
            else (200, {"ok": True})
        ),
    )
    pool_app = create_pool_app(pool_mgr, pool_secret="test-secret")
    pool_client = TestClient(pool_app)

    app = create_app(
        redis_client=FakeRedis(),
        settings_overrides={
            "bridge_service_token": "test-secret",
            "chart_relay_allowed_origins": "https://desk.finhubkh.com",
        },
    )
    audit_rows: list[dict] = []
    app.state.terminal_auth_verifier = lambda auth: {"id": "user-1"} if auth == "Bearer valid-jwt" else None
    app.state.terminal_account_loader = lambda uid, aid: (
        {"id": aid, "user_id": uid, "name": "Mentor Account", "platform": "mt5", "mt_login": "20196", "metaapi_server": "STMarket-Live"}
        if aid == "acc-1"
        else None
    )
    app.state.terminal_audit_recorder = lambda row: audit_rows.append(row)

    def pool_caller(method, path, params=None, json_body=None):
        res = pool_client.request(
            method,
            path,
            params=params,
            json=json_body,
            headers={"X-Pool-Token": "test-secret"},
        )
        return res.status_code, res.json()

    app.state.terminal_pool_caller = pool_caller
    client = TestClient(app)
    hdrs = {"Authorization": "Bearer valid-jwt", "Origin": "https://desk.finhubkh.com"}

    try:
        # Unauthenticated rejected
        assert client.post("/terminal/session/unlock", json={}).status_code == 401

        # Missing disclaimer rejected
        res = client.post(
            "/terminal/session/unlock",
            headers=hdrs,
            json={"account_id": "acc-1", "master_password": "pw", "accepted_disclaimer": False},
        )
        assert res.status_code == 400

        # Valid unlock succeeds and returns CORS header for desk.finhubkh.com
        res = client.post(
            "/terminal/session/unlock",
            headers=hdrs,
            json={"account_id": "acc-1", "master_password": "pw", "accepted_disclaimer": True},
        )
        assert res.status_code == 200
        assert res.headers.get("access-control-allow-origin") == "https://desk.finhubkh.com"
        sess_tok = res.json()["session_token"]

        # Place order writes execution audit row (and NEVER includes password)
        order_res = client.post(
            "/terminal/orders",
            headers={**hdrs, "X-Terminal-Session": sess_tok},
            json={
                "client_order_id": "order-uuid-1",
                "symbol": "XAUUSD",
                "side": "buy",
                "order_type": "market",
                "volume": 0.02,
                "setup_tag": "London Breakout",
            },
        )
        assert order_res.status_code == 200
        assert order_res.json()["ok"] is True
        assert len(audit_rows) == 1
        assert audit_rows[0]["client_order_id"] == "order-uuid-1"
        assert audit_rows[0]["setup_tag"] == "London Breakout"
        assert "password" not in str(audit_rows[0]).lower()

        # WebSocket streams live snapshot to allowed origin
        with client.websocket_connect(
            f"/terminal/ws?token={sess_tok}&symbol=XAUUSD",
            headers={"origin": "https://desk.finhubkh.com"},
        ) as ws:
            msg = ws.receive_json()
            assert msg["type"] == "snapshot"
            assert msg["account"]["balance"] == 10000.0
            assert msg["quote"]["broker_symbol"] == "XAUUSDm"

        # Lock session closes cleanly
        lock_res = client.post(
            "/terminal/session/lock",
            headers={**hdrs, "X-Terminal-Session": sess_tok},
        )
        assert lock_res.status_code == 200
        assert lock_res.json()["closed"] is True
    finally:
        engine.stop()


def test_terminal_standalone_account_unlock_and_audit():
    class FakeRedis:
        def ping(self):
            return True

    mt5 = FakeMT5(trade_allowed=True)
    engine = TradeWorkerEngine(
        terminal_path="C:\\fake\\terminal64.exe",
        login=261904112,
        password="secret",
        server="Exness-MT5Real7",
        mt5_module=mt5,
    )
    engine.start()

    pool_mgr = TradePoolManager(
        slot_paths=["slot1"],
        spawn_worker_fn=lambda **kw: (None, engine._account_summary),
        forward_fn=lambda sess, method, path, params=None, json_body=None: (
            (200, engine.call("place_order", json_body or {}))
            if path == "/orders" and method == "POST"
            else (200, {"ok": True})
        ),
    )
    pool_app = create_pool_app(pool_mgr, pool_secret="test-secret")
    pool_client = TestClient(pool_app)

    app = create_app(
        redis_client=FakeRedis(),
        settings_overrides={
            "bridge_service_token": "test-secret",
            "chart_relay_allowed_origins": "https://desk.finhubkh.com",
        },
    )
    audit_rows: list[dict] = []
    app.state.terminal_auth_verifier = lambda auth: {"id": "user-1"} if auth == "Bearer valid-jwt" else None
    app.state.terminal_standalone_account_loader = lambda uid, tid: (
        {
            "id": tid,
            "user_id": uid,
            "label": "Exness Scalping",
            "broker": "Exness",
            "server": "Exness-MT5Real7",
            "login": "261904112",
            "account_type": "live",
        }
        if tid == "term-acc-99"
        else None
    )
    app.state.terminal_audit_recorder = lambda row: audit_rows.append(row)
    app.state.terminal_pool_caller = lambda method, path, params=None, json_body=None: (
        lambda r: (r.status_code, r.json())
    )(
        pool_client.request(
            method,
            path,
            params=params,
            json=json_body,
            headers={"X-Pool-Token": "test-secret"},
        )
    )

    client = TestClient(app)
    hdrs = {"Authorization": "Bearer valid-jwt", "Origin": "https://desk.finhubkh.com"}
    try:
        res = client.post(
            "/terminal/session/unlock",
            headers=hdrs,
            json={"terminal_account_id": "term-acc-99", "master_password": "pw", "accepted_disclaimer": True},
        )
        assert res.status_code == 200
        body = res.json()
        assert body["account_name"] == "Exness Scalping"
        assert body["terminal_account_id"] == "term-acc-99"

        order_res = client.post(
            "/terminal/orders",
            headers={**hdrs, "X-Terminal-Session": body["session_token"]},
            json={
                "client_order_id": "standalone-order-1",
                "symbol": "XAUUSD",
                "side": "sell",
                "order_type": "market",
                "volume": 0.05,
            },
        )
        assert order_res.status_code == 200
        assert len(audit_rows) == 1
        assert audit_rows[0]["terminal_account_id"] == "term-acc-99"
        assert "account_id" not in audit_rows[0]
    finally:
        engine.stop()


def test_saved_credentials_keepalive_and_copy_fanout():
    engine1 = TradeWorkerEngine(
        terminal_path="slot1",
        login=101,
        password="pw1",
        server="Srv-1",
        mt5_module=FakeMT5(trade_allowed=True),
    )
    engine1.start()
    engine2 = TradeWorkerEngine(
        terminal_path="slot2",
        login=102,
        password="pw2",
        server="Srv-2",
        mt5_module=FakeMT5(trade_allowed=True),
    )
    engine2.start()
    engines = {101: engine1, 102: engine2}

    def fake_spawn(*, port, terminal_path, login, password, server, worker_secret):
        eng = engines[int(login)]
        return SimpleNamespace(poll=lambda: None, terminate=lambda: None, wait=lambda timeout=None: 0), eng._account_summary

    def fake_forward(sess, method, path, *, params=None, json_body=None):
        eng = engines[int(sess.login)]
        if path == "/orders" and method == "POST":
            res = eng.call("place_order", json_body or {})
            return (200 if res.get("ok") else 422), res
        return 404, {"error": "unknown"}

    mgr = TradePoolManager(
        slot_paths=["slot1", "slot2"],
        spawn_worker_fn=fake_spawn,
        forward_fn=fake_forward,
    )
    pool_client = TestClient(create_pool_app(mgr, pool_secret="test-secret"))

    class FakeRedis:
        def ping(self):
            return True

    app = create_app(
        redis_client=FakeRedis(),
        settings_overrides={
            "bridge_service_token": "test-secret",
            "chart_relay_allowed_origins": "https://desk.finhubkh.com",
        },
    )
    saved_creds: dict[tuple[str, str], str] = {}
    audit_rows: list[dict] = []
    app.state.terminal_auth_verifier = lambda auth: {"id": "user-1"} if auth == "Bearer valid-jwt" else None
    app.state.terminal_standalone_account_loader = lambda uid, tid: (
        {
            "id": tid,
            "user_id": uid,
            "label": f"Acc {tid}",
            "broker": "Exness",
            "server": "Srv-1" if tid == "m1" else "Srv-2",
            "login": "101" if tid == "m1" else "102",
            "account_type": "live",
        }
        if tid in ("m1", "c1")
        else None
    )
    app.state.terminal_credential_saver = lambda uid, tid, pwd: saved_creds.__setitem__((uid, tid), pwd) or True
    app.state.terminal_credential_loader = lambda uid, tid: saved_creds.get((uid, tid))
    app.state.terminal_credential_deleter = lambda uid, tid: saved_creds.pop((uid, tid), None) is not None
    app.state.terminal_audit_recorder = lambda row: audit_rows.append(row)
    app.state.terminal_pool_caller = lambda method, path, params=None, json_body=None: (
        lambda r: (r.status_code, r.json())
    )(
        pool_client.request(method, path, params=params, json=json_body, headers={"X-Pool-Token": "test-secret"})
    )

    client = TestClient(app)
    hdrs = {"Authorization": "Bearer valid-jwt", "Origin": "https://desk.finhubkh.com"}
    try:
        # 1. Unlock master with remember_credentials=True -> saves password
        r1 = client.post(
            "/terminal/session/unlock",
            headers=hdrs,
            json={"terminal_account_id": "m1", "master_password": "pw1", "accepted_disclaimer": True, "remember_credentials": True},
        )
        assert r1.status_code == 200
        assert r1.json().get("saved_credentials") is True
        assert saved_creds[("user-1", "m1")] == "pw1"

        # 2. Re-unlock master WITHOUT password (1-click reconnect)
        r1_saved = client.post(
            "/terminal/session/unlock",
            headers=hdrs,
            json={"terminal_account_id": "m1", "use_saved_credentials": True, "accepted_disclaimer": True},
        )
        assert r1_saved.status_code == 200
        m_tok = r1_saved.json()["session_token"]

        # 3. Unlock copier simultaneously
        r2 = client.post(
            "/terminal/session/unlock",
            headers=hdrs,
            json={"terminal_account_id": "c1", "master_password": "pw2", "accepted_disclaimer": True},
        )
        assert r2.status_code == 200
        c_tok = r2.json()["session_token"]

        # 4. Keepalive refreshes both tokens and reports unknown token as expired
        ka = client.post(
            "/terminal/session/keepalive",
            headers=hdrs,
            json={"session_tokens": [m_tok, c_tok, "stale-tok"]},
        )
        assert ka.status_code == 200
        assert set(ka.json()["alive"]) == {m_tok, c_tok}
        assert ka.json()["expired"] == ["stale-tok"]

        # 5. Single-hop server-side parallel copy fan-out
        fan = client.post(
            "/terminal/copy/orders",
            headers=hdrs,
            json={
                "master_session_token": m_tok,
                "master_order": {"client_order_id": "m-ord-1", "symbol": "XAUUSD", "side": "buy", "order_type": "market", "volume": 0.1},
                "copiers": [
                    {
                        "route_id": "rt-1",
                        "session_token": c_tok,
                        "order": {"client_order_id": "c-ord-1", "symbol": "XAUUSD", "side": "buy", "order_type": "market", "volume": 0.05},
                    }
                ],
            },
        )
        assert fan.status_code == 200
        body = fan.json()
        assert body["ok"] is True
        assert body["master"]["ok"] is True
        assert len(body["copiers"]) == 1
        assert body["copiers"][0]["ok"] is True
        assert body["copiers"][0]["route_id"] == "rt-1"
        assert len(audit_rows) == 2

        # 6. Forget saved credentials removes stored password
        del_res = client.delete("/terminal/credentials/m1", headers=hdrs)
        assert del_res.status_code == 200
        assert ("user-1", "m1") not in saved_creds
    finally:
        engine1.stop()
        engine2.stop()
