from __future__ import annotations

import uuid
from typing import Any

from fastapi.testclient import TestClient

from trading.copy_mirror import (
    CopyMirrorDaemon,
    build_copier_order_payload,
    check_slippage_guard,
    compute_copy_volume,
    pip_size_for_spec,
)
from trading.trade_pool_server import TradePoolManager, create_pool_app


class DummyProc:
    def __init__(self) -> None:
        self.alive = True

    def poll(self):
        return None if self.alive else 0

    def terminate(self) -> None:
        self.alive = False

    def wait(self, timeout=None) -> int:
        return 0


class InMemoryCopyStore:
    def __init__(self, *, routes=None, accounts=None, credentials=None, open_links=None) -> None:
        self.routes = list(routes or [])
        self.accounts = dict(accounts or {})
        self.credentials = dict(credentials or {})
        self.open_links = list(open_links or [])
        self.audits: list[dict[str, Any]] = []

    def fetch_active_state(self) -> dict[str, Any]:
        return {
            "routes": [dict(r) for r in self.routes if r.get("enabled")],
            "accounts": {k: dict(v) for k, v in self.accounts.items()},
            "credentials": dict(self.credentials),
            "open_links": [dict(l) for l in self.open_links if l.get("status") == "open"],
        }

    def insert_copy_link(self, row: dict[str, Any]) -> dict[str, Any]:
        saved = {"id": str(uuid.uuid4()), **row}
        self.open_links.append(saved)
        return dict(saved)

    def update_copy_link_volumes(self, link_id: str, master_volume: float, copier_volume: float) -> None:
        for l in self.open_links:
            if l.get("id") == link_id:
                l["master_volume"] = master_volume
                l["copier_volume"] = copier_volume

    def mark_copy_link_status(self, link_id: str, status: str) -> None:
        for l in self.open_links:
            if l.get("id") == link_id:
                l["status"] = status

    def record_execution_audit(self, row: dict[str, Any]) -> None:
        self.audits.append(dict(row))


class FakeBrokerCluster:
    """In-memory multi-account broker simulator for TradePoolManager + CopyMirrorDaemon tests."""

    def __init__(self) -> None:
        self.accounts: dict[int, dict[str, Any]] = {}  # login -> {balance, equity, currency, positions, orders, actions}
        self._ticket_seq = 50000

    def register(self, login: int, *, balance: float = 10000.0, currency: str = "USD") -> None:
        self.accounts[login] = {
            "login": login,
            "balance": balance,
            "equity": balance,
            "currency": currency,
            "positions": [],
            "orders": [],
            "actions": [],
            "specs": {},
        }

    def spawn_worker(self, *, login: int, server: str, **_kw):
        acc = self.accounts[int(login)]
        return DummyProc(), {
            "login": int(login),
            "server": server,
            "balance": acc["balance"],
            "equity": acc["equity"],
            "currency": acc["currency"],
        }

    def forward(self, sess, method: str, path: str, *, params=None, json_body=None):
        acc = self.accounts[sess.login]
        if method == "GET" and path == "/snapshot":
            return 200, {
                "account": {
                    "login": sess.login,
                    "balance": acc["balance"],
                    "equity": acc["equity"],
                    "currency": acc["currency"],
                },
                "positions": [dict(p) for p in acc["positions"]],
                "orders": [dict(o) for o in acc["orders"]],
            }
        if method == "GET" and path == "/symbol-spec":
            sym = str((params or {}).get("symbol") or "XAUUSD")
            override = acc.get("specs", {}).get(sym)
            if override is not None:
                return 200, dict(override)
            return 200, {
                "requested_symbol": sym.upper(),
                "broker_symbol": sym,
                "digits": 2,
                "point": 0.01,
                "volume_min": 0.01,
                "volume_max": 50.0,
                "volume_step": 0.01,
                "bid": 2650.00,
                "ask": 2650.20,
            }
        if method == "POST" and path == "/orders":
            self._ticket_seq += 1
            tkt = self._ticket_seq
            body = dict(json_body or {})
            acc["actions"].append(("open", tkt, body))
            if body.get("order_type") == "market":
                acc["positions"].append(
                    {
                        "ticket": tkt,
                        "symbol": body["symbol"],
                        "side": body["side"],
                        "volume": body["volume"],
                        "price_open": 2650.20 if body["side"] == "buy" else 2650.00,
                        "price_current": 2650.10,
                        "sl": body.get("sl") or 0.0,
                        "tp": body.get("tp") or 0.0,
                    }
                )
            else:
                acc["orders"].append(
                    {
                        "ticket": tkt,
                        "symbol": body["symbol"],
                        "side": body["side"],
                        "order_type": body["order_type"],
                        "volume": body["volume"],
                        "price_open": body.get("price") or 2620.0,
                        "sl": body.get("sl") or 0.0,
                        "tp": body.get("tp") or 0.0,
                    }
                )
            return 200, {
                "ok": True,
                "status": "filled" if body.get("order_type") == "market" else "placed",
                "broker_symbol": body["symbol"],
                "volume": body["volume"],
                "filled_price": 2650.20 if body["side"] == "buy" else 2650.00,
                "sl": body.get("sl"),
                "tp": body.get("tp"),
                "mt5_ticket": tkt,
                "mt5_retcode": 10009,
            }
        if method == "PATCH" and path.startswith("/positions/"):
            tkt = int(path.rsplit("/", 1)[1])
            body = dict(json_body or {})
            acc["actions"].append(("modify", tkt, body))
            for p in acc["positions"]:
                if p["ticket"] == tkt:
                    p["sl"] = body.get("sl") or 0.0
                    p["tp"] = body.get("tp") or 0.0
            return 200, {"ok": True, "status": "modified", "mt5_ticket": tkt, **body}
        if method == "POST" and path.endswith("/close"):
            tkt = int(path.split("/")[2])
            body = dict(json_body or {})
            acc["actions"].append(("close", tkt, body))
            for idx, p in enumerate(acc["positions"]):
                if p["ticket"] == tkt:
                    req_vol = body.get("volume")
                    if req_vol is None or float(req_vol) >= p["volume"] - 1e-6:
                        closed = p["volume"]
                        acc["positions"].pop(idx)
                    else:
                        closed = float(req_vol)
                        p["volume"] = round(p["volume"] - closed, 4)
                    return 200, {"ok": True, "status": "closed", "volume": closed, "mt5_ticket": tkt}
            return 400, {"ok": False, "error": f"Open position #{tkt} not found"}
        if method == "DELETE" and path.startswith("/orders/"):
            tkt = int(path.rsplit("/", 1)[1])
            acc["actions"].append(("cancel", tkt, {}))
            acc["orders"] = [o for o in acc["orders"] if o["ticket"] != tkt]
            return 200, {"ok": True, "status": "canceled", "mt5_ticket": tkt}
        return 404, {"error": f"unhandled {method} {path}"}


def test_dynamic_slot_auto_provisioning_scales_past_initial_slots():
    provisioned = []

    def fake_provision(next_index: int) -> str:
        path = f"C:\\finhubkh\\mt5-trade-{next_index}\\terminal64.exe"
        provisioned.append(path)
        return path

    cluster = FakeBrokerCluster()
    for login in range(1001, 1008):
        cluster.register(login)

    mgr = TradePoolManager(
        slot_paths=["slot1", "slot2"],
        auto_provision=True,
        max_dynamic_slots=16,
        spawn_worker_fn=cluster.spawn_worker,
        forward_fn=cluster.forward,
        provision_slot_fn=fake_provision,
    )

    sessions = [
        mgr.unlock_session(user_id="u1", account_id=f"ta:a{i}", login=1001 + i, password="pw", server="Exness")
        for i in range(6)
    ]
    assert len(sessions) == 6
    assert len(provisioned) == 4  # slots 3, 4, 5, 6 cloned dynamically on demand
    h = mgr.health()
    assert h["active_sessions"] == 6
    assert h["provisioned_slots"] == 6
    assert h["auto_provision"] is True
    assert h["max_slots"] == 16


def test_copy_math_cent_equity_ratio_invert_and_slippage():
    # Cent copier ($10,000 = 1,000,000 USC) vs $5,000 USD master -> 2.0x ratio
    res = compute_copy_volume(
        master_volume=0.10,
        rule={"lot_mode": "equity_ratio", "max_lot": 5.0},
        master_account={"equity": 5000.0, "currency": "USD"},
        copier_account={"equity": 1000000.0, "currency": "USC"},
        copier_spec={"volume_min": 0.01, "volume_max": 50.0, "volume_step": 0.01},
    )
    assert res["skipped"] is False
    assert res["volume"] == 0.2

    # Slippage guard (Gold: 2 digits, 0.01 point -> 0.10 pip; 0.80 diff = 8 pips > 5)
    slip = check_slippage_guard(
        master_price=2650.00,
        copier_price=2650.80,
        spec={"digits": 2, "point": 0.01},
        max_slippage_pips=5.0,
    )
    assert slip["ok"] is False
    assert slip["pips"] == 8.0

    # Reverse copy mirrors SL/TP distance around copier fill
    ord_payload = build_copier_order_payload(
        symbol="XAUUSD",
        side="buy",
        order_type="market",
        volume=0.20,
        rule={"invert_side": True, "copy_sl_tp": True},
        sl=2640.0,  # 10 below master
        tp=2670.0,  # 20 above master
        master_ref_price=2650.0,
        copier_spec={"digits": 2, "bid": 2650.0, "ask": 2650.2},
        client_order_id="cid-rev",
    )
    assert ord_payload["side"] == "sell"
    assert ord_payload["sl"] == 2660.0  # 10 above sell entry
    assert ord_payload["tp"] == 2630.0  # 20 below sell entry


def test_daemon_mirrors_mt5_phone_full_lifecycle_across_5_copiers():
    cluster = FakeBrokerCluster()
    cluster.register(100, balance=10000.0)  # Master
    for i in range(1, 6):
        cluster.register(200 + i, balance=10000.0 * i)  # 5 Copier accounts (scales dynamically!)

    accounts = {
        "m1": {"id": "m1", "user_id": "u1", "label": "Master", "login": "100", "server": "Exness", "has_saved_credentials": True},
        **{
            f"c{i}": {"id": f"c{i}", "user_id": "u1", "label": f"Copier {i}", "login": str(200 + i), "server": "Exness", "has_saved_credentials": True}
            for i in range(1, 6)
        },
    }
    credentials = {"m1": "pw-m", **{f"c{i}": f"pw-c{i}" for i in range(1, 6)}}
    routes = [
        {
            "id": f"r{i}",
            "user_id": "u1",
            "master_account_id": "m1",
            "copier_account_id": f"c{i}",
            "enabled": True,
            "lot_mode": "fixed" if i == 5 else "multiplier",
            "multiplier": 0.5 * i,
            "fixed_lot": 0.03,
            "max_lot": 5.0,
            "copy_sl_tp": i != 4,  # Copier 4 ignores SL/TP
            "invert_side": i == 3,  # Copier 3 reverses side
            "max_slippage_pips": 5.0,
            "skip_below_min": False,
        }
        for i in range(1, 6)
    ]

    # Pre-existing position on Master BEFORE watcher starts must NEVER be copied!
    cluster.accounts[100]["positions"].append(
        {"ticket": 777, "symbol": "XAUUSD", "side": "buy", "volume": 0.10, "price_open": 2640.0, "sl": 0.0, "tp": 0.0}
    )

    store = InMemoryCopyStore(routes=routes, accounts=accounts, credentials=credentials)
    pool = TradePoolManager(
        slot_paths=["slot1", "slot2"],
        auto_provision=True,
        max_dynamic_slots=16,
        spawn_worker_fn=cluster.spawn_worker,
        forward_fn=cluster.forward,
        provision_slot_fn=lambda n: f"slot{n}",
    )
    daemon = CopyMirrorDaemon(pool, store, poll_interval_s=0.1, route_refresh_s=5.0)

    # 1) Sync auto-unlocks Master + all 5 Copiers (6 slots total via dynamic provisioning)
    daemon.sync_routes_and_sessions()
    assert pool.health()["active_sessions"] == 6

    # 2) First poll arms baseline -> pre-existing #777 is NOT copied
    daemon.poll_once()
    for i in range(1, 6):
        assert len(cluster.accounts[200 + i]["positions"]) == 0

    # 3) Trader opens BUY 0.20 XAUUSD on MT5 mobile phone (#888)
    cluster.accounts[100]["positions"].append(
        {"ticket": 888, "symbol": "XAUUSD", "side": "buy", "volume": 0.20, "price_open": 2650.20, "sl": 2640.20, "tp": 2670.20}
    )
    daemon.poll_once()

    # All 5 Copiers filled immediately with exact per-route sizing/direction
    assert cluster.accounts[201]["positions"][0]["volume"] == 0.10  # 0.5x
    assert cluster.accounts[202]["positions"][0]["volume"] == 0.20  # 1.0x
    assert cluster.accounts[203]["positions"][0]["side"] == "sell"  # inverted
    assert cluster.accounts[203]["positions"][0]["volume"] == 0.30  # 1.5x
    assert cluster.accounts[204]["positions"][0]["sl"] == 0.0  # copy_sl_tp=False
    assert cluster.accounts[205]["positions"][0]["volume"] == 0.03  # fixed lot
    assert len(store.open_links) == 5

    # 4) Trader moves SL to breakeven on MT5 mobile phone
    cluster.accounts[100]["positions"][-1]["sl"] = 2650.20
    daemon.poll_once()
    assert cluster.accounts[201]["positions"][0]["sl"] == 2650.20
    assert cluster.accounts[204]["positions"][0]["sl"] == 0.0  # still ignored

    # 5) Trader takes 50% partial close on MT5 mobile phone (0.20 -> 0.10)
    cluster.accounts[100]["positions"][-1]["volume"] = 0.10
    daemon.poll_once()
    assert cluster.accounts[201]["positions"][0]["volume"] == 0.05
    assert cluster.accounts[202]["positions"][0]["volume"] == 0.10

    # 6) Trader closes remaining position on MT5 mobile phone
    cluster.accounts[100]["positions"] = [p for p in cluster.accounts[100]["positions"] if p["ticket"] != 888]
    daemon.poll_once()
    for i in range(1, 6):
        assert len(cluster.accounts[200 + i]["positions"]) == 0
    assert all(l["status"] == "closed" for l in store.open_links)


def test_daemon_deduplicates_desk_trades_and_still_mirrors_later_phone_close():
    cluster = FakeBrokerCluster()
    cluster.register(100)
    cluster.register(201)

    store = InMemoryCopyStore(
        routes=[
            {
                "id": "r1",
                "user_id": "u1",
                "master_account_id": "m1",
                "copier_account_id": "c1",
                "enabled": True,
                "lot_mode": "multiplier",
                "multiplier": 1.0,
                "fixed_lot": 0.01,
                "max_lot": 5.0,
                "copy_sl_tp": True,
                "invert_side": False,
                "max_slippage_pips": 5.0,
                "skip_below_min": False,
            }
        ],
        accounts={
            "m1": {"id": "m1", "user_id": "u1", "label": "M", "login": "100", "server": "Exness", "has_saved_credentials": True},
            "c1": {"id": "c1", "user_id": "u1", "label": "C", "login": "201", "server": "Exness", "has_saved_credentials": True},
        },
        credentials={"m1": "pw", "c1": "pw"},
    )
    pool = TradePoolManager(
        slot_paths=["slot1", "slot2"],
        spawn_worker_fn=cluster.spawn_worker,
        forward_fn=cluster.forward,
    )
    daemon = CopyMirrorDaemon(pool, store)
    daemon.sync_routes_and_sessions()
    daemon.poll_once()  # Arm baseline

    # Simulate Finhub Desk opening #999 on Master and #6001 on Copier directly
    cluster.accounts[100]["positions"].append(
        {"ticket": 999, "symbol": "XAUUSD", "side": "buy", "volume": 0.10, "price_open": 2650.20, "sl": 0.0, "tp": 0.0}
    )
    cluster.accounts[201]["positions"].append(
        {"ticket": 6001, "symbol": "XAUUSD", "side": "buy", "volume": 0.10, "price_open": 2650.20, "sl": 0.0, "tp": 0.0}
    )
    daemon.mark_desk_action(
        user_id="u1",
        master_account_id="ta:m1",
        action="open",
        master_ticket=999,
        links=[
            {
                "id": "lnk-desk-1",
                "user_id": "u1",
                "route_id": "r1",
                "master_account_id": "m1",
                "copier_account_id": "c1",
                "master_ticket": 999,
                "copier_ticket": 6001,
                "symbol": "XAUUSD",
                "side": "buy",
                "order_type": "market",
                "master_volume": 0.10,
                "copier_volume": 0.10,
                "status": "open",
            }
        ],
    )

    # Next poll MUST NOT open a 2nd position on Copier
    daemon.poll_once()
    assert len(cluster.accounts[201]["positions"]) == 1

    # Later trader closes #999 from MT5 phone -> Copier #6001 closes automatically!
    cluster.accounts[100]["positions"].clear()
    daemon.poll_once()
    assert len(cluster.accounts[201]["positions"]) == 0


def test_daemon_pending_order_fill_does_not_cancel_or_double_open():
    cluster = FakeBrokerCluster()
    cluster.register(100)
    cluster.register(201)
    store = InMemoryCopyStore(
        routes=[
            {
                "id": "r1",
                "user_id": "u1",
                "master_account_id": "m1",
                "copier_account_id": "c1",
                "enabled": True,
                "lot_mode": "multiplier",
                "multiplier": 1.0,
                "fixed_lot": 0.01,
                "max_lot": 5.0,
                "copy_sl_tp": True,
                "invert_side": False,
                "max_slippage_pips": 0.0,
                "skip_below_min": False,
            }
        ],
        accounts={
            "m1": {"id": "m1", "user_id": "u1", "label": "M", "login": "100", "server": "Exness", "has_saved_credentials": True},
            "c1": {"id": "c1", "user_id": "u1", "label": "C", "login": "201", "server": "Exness", "has_saved_credentials": True},
        },
        credentials={"m1": "pw", "c1": "pw"},
    )
    pool = TradePoolManager(
        slot_paths=["slot1", "slot2"],
        spawn_worker_fn=cluster.spawn_worker,
        forward_fn=cluster.forward,
    )
    daemon = CopyMirrorDaemon(pool, store)
    daemon.sync_routes_and_sessions()
    daemon.poll_once()

    # Pending buy_limit placed on phone (#1234)
    cluster.accounts[100]["orders"].append(
        {"ticket": 1234, "symbol": "XAUUSD", "side": "buy", "order_type": "buy_limit", "volume": 0.10, "price_open": 2620.0, "sl": 2610.0, "tp": 2650.0}
    )
    daemon.poll_once()
    assert len(cluster.accounts[201]["orders"]) == 1
    assert len(cluster.accounts[201]["positions"]) == 0

    # Pending order #1234 triggers on MT5 -> disappears from orders, appears in positions with SAME ticket #1234
    cluster.accounts[100]["orders"].clear()
    cluster.accounts[100]["positions"].append(
        {"ticket": 1234, "symbol": "XAUUSD", "side": "buy", "volume": 0.10, "price_open": 2620.0, "sl": 2610.0, "tp": 2650.0}
    )
    daemon.poll_once()
    # Must NOT cancel copier order and must NOT open a duplicate market position
    assert len(cluster.accounts[201]["orders"]) == 1
    assert len(cluster.accounts[201]["positions"]) == 0


def test_pool_copy_status_and_sync_endpoints_are_user_scoped():
    cluster = FakeBrokerCluster()
    cluster.register(100)
    cluster.register(201)
    store = InMemoryCopyStore(
        routes=[
            {
                "id": "r1",
                "user_id": "user-a",
                "master_account_id": "m1",
                "copier_account_id": "c1",
                "enabled": True,
                "lot_mode": "multiplier",
                "multiplier": 1.0,
                "fixed_lot": 0.01,
                "max_lot": 5.0,
                "copy_sl_tp": True,
                "invert_side": False,
                "max_slippage_pips": 5.0,
                "skip_below_min": False,
            }
        ],
        accounts={
            "m1": {"id": "m1", "user_id": "user-a", "label": "Master A", "login": "100", "server": "Exness", "has_saved_credentials": True},
            "c1": {"id": "c1", "user_id": "user-a", "label": "Copier A", "login": "201", "server": "Exness", "has_saved_credentials": True},
        },
        credentials={"m1": "pw", "c1": "pw"},
    )
    pool = TradePoolManager(
        slot_paths=["slot1", "slot2"],
        auto_provision=True,
        max_dynamic_slots=32,
        spawn_worker_fn=cluster.spawn_worker,
        forward_fn=cluster.forward,
    )
    daemon = CopyMirrorDaemon(pool, store)
    daemon.sync_routes_and_sessions()
    daemon.poll_once()

    app = create_pool_app(pool, pool_secret="sec", copy_daemon=daemon)
    client = TestClient(app)

    res_a = client.get("/copy/status", params={"user_id": "user-a"}, headers={"X-Pool-Token": "sec"})
    assert res_a.status_code == 200
    body_a = res_a.json()
    assert body_a["active_routes"] == 1
    assert len(body_a["watched_masters"]) == 1
    assert body_a["watched_masters"][0]["armed"] is True
    assert body_a["slots"]["auto_provision"] is True

    # User B must see zero of User A's accounts or routes
    res_b = client.get("/copy/status", params={"user_id": "user-b"}, headers={"X-Pool-Token": "sec"})
    assert res_b.status_code == 200
    assert res_b.json()["active_routes"] == 0
    assert res_b.json()["watched_masters"] == []

    sync_res = client.post("/copy/sync", json={"user_id": "user-a"}, headers={"X-Pool-Token": "sec"})
    assert sync_res.status_code == 200
    assert sync_res.json()["synced"] is True


def test_daemon_mixed_desk_and_vps_copiers_deduplicates_per_copier():
    """If Desk only unlocked Copier 1 while Copiers 2 & 3 run on the 24/7 VPS daemon,
    Desk handles Copier 1 and the daemon fills/closes Copiers 2 & 3 without ever double-copying Copier 1."""
    cluster = FakeBrokerCluster()
    cluster.register(100)
    for i in (1, 2, 3):
        cluster.register(200 + i)

    routes = [
        {
            "id": f"r{i}",
            "user_id": "u1",
            "master_account_id": "m1",
            "copier_account_id": f"c{i}",
            "enabled": True,
            "lot_mode": "multiplier",
            "multiplier": 1.0,
            "fixed_lot": 0.01,
            "max_lot": 5.0,
            "copy_sl_tp": True,
            "invert_side": False,
            "max_slippage_pips": 0.0,
            "skip_below_min": False,
        }
        for i in (1, 2, 3)
    ]
    accounts = {
        "m1": {"id": "m1", "user_id": "u1", "label": "M", "login": "100", "server": "Exness", "has_saved_credentials": True},
        **{
            f"c{i}": {"id": f"c{i}", "user_id": "u1", "label": f"C{i}", "login": str(200 + i), "server": "Exness", "has_saved_credentials": True}
            for i in (1, 2, 3)
        },
    }
    store = InMemoryCopyStore(
        routes=routes,
        accounts=accounts,
        credentials={"m1": "pw", "c1": "pw", "c2": "pw", "c3": "pw"},
    )
    pool = TradePoolManager(
        slot_paths=["slot1", "slot2"],
        auto_provision=True,
        max_dynamic_slots=8,
        provision_slot_fn=lambda n: f"slot{n}",
        spawn_worker_fn=cluster.spawn_worker,
        forward_fn=cluster.forward,
    )
    daemon = CopyMirrorDaemon(pool, store)
    daemon.sync_routes_and_sessions()
    daemon.poll_once()  # Arm baseline

    # Desk places Master #555 + Copier 1 (#7001) only
    cluster.accounts[100]["positions"].append(
        {"ticket": 555, "symbol": "XAUUSD", "side": "buy", "volume": 0.10, "price_open": 2650.20, "sl": 0.0, "tp": 0.0}
    )
    cluster.accounts[201]["positions"].append(
        {"ticket": 7001, "symbol": "XAUUSD", "side": "buy", "volume": 0.10, "price_open": 2650.20, "sl": 0.0, "tp": 0.0}
    )
    daemon.mark_desk_action(
        user_id="u1",
        master_account_id="ta:m1",
        action="open",
        master_ticket=555,
        copier_account_ids=["c1"],
        links=[
            {
                "id": "lnk-c1",
                "user_id": "u1",
                "route_id": "r1",
                "master_account_id": "m1",
                "copier_account_id": "c1",
                "master_ticket": 555,
                "copier_ticket": 7001,
                "symbol": "XAUUSD",
                "side": "buy",
                "order_type": "market",
                "master_volume": 0.10,
                "copier_volume": 0.10,
                "status": "open",
            }
        ],
    )

    # Daemon poll MUST NOT double-open Copier 1, and MUST automatically open Copiers 2 & 3!
    daemon.poll_once()
    assert len(cluster.accounts[201]["positions"]) == 1
    assert len(cluster.accounts[202]["positions"]) == 1
    assert len(cluster.accounts[203]["positions"]) == 1

    # Desk closes Master #555 and Copier 1 directly (passing copier_account_ids=["c1"])
    cluster.accounts[100]["positions"].clear()
    cluster.accounts[201]["positions"].clear()
    daemon.mark_desk_action(
        user_id="u1",
        master_account_id="ta:m1",
        action="close",
        master_ticket=555,
        copier_account_ids=["c1"],
    )

    # Daemon poll closes Copiers 2 & 3 automatically without touching Copier 1
    daemon.poll_once()
    assert len(cluster.accounts[201]["positions"]) == 0
    assert len(cluster.accounts[202]["positions"]) == 0
    assert len(cluster.accounts[203]["positions"]) == 0


def test_gold_3digit_pip_size_and_directional_slippage_guard():
    # Exness XAUUSDm has 3 decimal digits (point=0.001) — 1 Gold pip is STILL $0.10, NOT $0.01!
    xau_3d = {"broker_symbol": "XAUUSDm", "digits": 3, "point": 0.001}
    assert pip_size_for_spec(xau_3d) == 0.1
    assert pip_size_for_spec({"digits": 3, "point": 0.001}, symbol="XAUUSDm") == 0.1
    assert pip_size_for_spec({"broker_symbol": "XAUUSD", "digits": 2, "point": 0.01}) == 0.1
    # Standard 3-digit JPY FX still uses 0.01 pip size
    assert pip_size_for_spec({"broker_symbol": "USDJPYm", "digits": 3, "point": 0.001}) == 0.01
    # 5-digit FX still uses 0.0001
    assert pip_size_for_spec({"broker_symbol": "EURUSDm", "digits": 5, "point": 0.00001}) == 0.0001
    # Indices / BTC use 1.0
    assert pip_size_for_spec({"broker_symbol": "BTCUSDm", "digits": 2, "point": 0.01}) == 1.0

    # Real-world reproduction: SELL XAUUSDm at 4485.000 while copier bid is 4484.853 ($0.147 = 1.47 pips, NOT 14.7!)
    ok_res = check_slippage_guard(
        master_price=4485.000,
        copier_price=4484.853,
        spec=xau_3d,
        max_slippage_pips=5.0,
        side="sell",
        symbol="XAUUSDm",
    )
    assert ok_res["ok"] is True
    assert ok_res["pips"] == 1.47

    # Favorable fill (SELL higher at 4486.000) is NEVER blocked!
    fav_res = check_slippage_guard(
        master_price=4485.000,
        copier_price=4486.000,
        spec=xau_3d,
        max_slippage_pips=5.0,
        side="sell",
        symbol="XAUUSDm",
    )
    assert fav_res["ok"] is True
    assert fav_res["pips"] == -10.0

    # Genuine adverse spike of $0.80 (8.0 Gold pips > 5.0 cap) IS blocked
    bad_res = check_slippage_guard(
        master_price=4485.000,
        copier_price=4484.200,
        spec=xau_3d,
        max_slippage_pips=5.0,
        side="sell",
        symbol="XAUUSDm",
    )
    assert bad_res["ok"] is False
    assert bad_res["pips"] == 8.0


def test_cross_suffix_broker_symbol_resolution():
    from trading.session_worker import TradeWorkerEngine

    assert TradeWorkerEngine._canonical_base_symbol("XAUUSDm") == "XAUUSD"
    assert TradeWorkerEngine._canonical_base_symbol("XAUUSD.raw") == "XAUUSD"
    assert TradeWorkerEngine._canonical_base_symbol("XAUUSD.cent") == "XAUUSD"
    assert TradeWorkerEngine._canonical_base_symbol("EURUSDc") == "EURUSD"

    class _FakeMt5:
        def __init__(self, available: set[str]):
            self.available = available
            self.selected: list[str] = []

        def symbol_info(self, name: str):
            return {"name": name} if name in self.available else None

        def symbol_select(self, name: str, enable: bool):
            self.selected.append(name)
            return True

        def symbols_get(self):
            return []

    eng = TradeWorkerEngine(login=1, password="pw", server="BrokerB", terminal_path="")
    # Master trades Exness XAUUSDm, Copier broker only has XAUUSD
    sym, _ = eng._resolve_broker_symbol(_FakeMt5({"XAUUSD"}), "XAUUSDm")
    assert sym == "XAUUSD"

    eng2 = TradeWorkerEngine(login=1, password="pw", server="BrokerC", terminal_path="")
    # Master trades XAUUSDm, Copier broker only has XAUUSDc
    sym2, _ = eng2._resolve_broker_symbol(_FakeMt5({"XAUUSDc"}), "XAUUSDm")
    assert sym2 == "XAUUSDc"


def test_daemon_refreshes_stale_spec_quote_before_slippage_guard():
    """Verify CopyMirrorDaemon fetches a live copier quote before evaluating max_slippage_pips
    instead of using a 90s-stale cached spec bid/ask."""
    cluster = FakeBrokerCluster()
    cluster.register(100)
    cluster.register(201)
    # Use 3-digit XAUUSDm like Exness
    cluster.accounts[201]["specs"]["XAUUSDm"] = {
        "requested_symbol": "XAUUSDm",
        "broker_symbol": "XAUUSDm",
        "digits": 3,
        "point": 0.001,
        "volume_min": 0.01,
        "volume_max": 100.0,
        "volume_step": 0.01,
        "bid": 4480.000,
        "ask": 4480.200,
    }
    store = InMemoryCopyStore(
        routes=[
            {
                "id": "r1",
                "user_id": "u1",
                "master_account_id": "m1",
                "copier_account_id": "c1",
                "enabled": True,
                "lot_mode": "multiplier",
                "multiplier": 1.0,
                "fixed_lot": 0.01,
                "max_lot": 5.0,
                "copy_sl_tp": True,
                "invert_side": False,
                "max_slippage_pips": 5.0,
                "skip_below_min": False,
            }
        ],
        accounts={
            "m1": {"id": "m1", "user_id": "u1", "label": "M", "login": "100", "server": "Exness", "has_saved_credentials": True},
            "c1": {"id": "c1", "user_id": "u1", "label": "C", "login": "201", "server": "Exness", "has_saved_credentials": True},
        },
        credentials={"m1": "pw", "c1": "pw"},
    )
    pool = TradePoolManager(
        slot_paths=["slot1", "slot2"],
        spawn_worker_fn=cluster.spawn_worker,
        forward_fn=cluster.forward,
    )
    daemon = CopyMirrorDaemon(pool, store)
    daemon.sync_routes_and_sessions()
    daemon.poll_once()  # arm

    # Prime stale cached spec at 4480.000
    c_sess = pool.get_session_by_owner("u1", "ta:c1", touch=False)
    assert c_sess is not None
    daemon._get_symbol_spec(c_sess, "XAUUSDm")

    # 40 seconds later, market moved to 4488.000 and trader sells XAUUSDm on MT5 phone
    cluster.accounts[201]["specs"]["XAUUSDm"]["bid"] = 4487.900
    cluster.accounts[201]["specs"]["XAUUSDm"]["ask"] = 4488.100
    cluster.accounts[100]["positions"].append(
        {"ticket": 9001, "symbol": "XAUUSDm", "side": "sell", "volume": 0.05, "price_open": 4488.000, "sl": 0.0, "tp": 0.0}
    )

    daemon.poll_once()
    # Must have refreshed live quote (1.0 Gold pip drift <= 5.0 cap) and copied!
    assert len(cluster.accounts[201]["positions"]) == 1
    assert cluster.accounts[201]["positions"][0]["side"] == "sell"
    assert cluster.accounts[201]["positions"][0]["volume"] == 0.05


def test_inflight_mt5_market_order_in_orders_get_still_copies_on_fill():
    """Reproduce real-world MT5 mobile race: a market BUY/SELL briefly appears in mt5.orders_get()
    with order_type='buy'/'sell' before filling into mt5.positions_get() with the same ticket.
    The daemon must ignore the transient order and copy the filled market position cleanly."""
    cluster = FakeBrokerCluster()
    cluster.register(100)
    cluster.register(201)
    cluster.accounts[201]["specs"]["XAUUSDm"] = {
        "requested_symbol": "XAUUSDm",
        "broker_symbol": "XAUUSDm",
        "digits": 3,
        "point": 0.001,
        "volume_min": 0.01,
        "volume_max": 100.0,
        "volume_step": 0.01,
        "bid": 4488.000,
        "ask": 4488.150,
    }
    store = InMemoryCopyStore(
        routes=[
            {
                "id": "r1",
                "user_id": "u1",
                "master_account_id": "m1",
                "copier_account_id": "c1",
                "enabled": True,
                "lot_mode": "multiplier",
                "multiplier": 1.0,
                "fixed_lot": 0.01,
                "max_lot": 5.0,
                "copy_sl_tp": True,
                "invert_side": False,
                "max_slippage_pips": 5.0,
                "skip_below_min": False,
            }
        ],
        accounts={
            "m1": {"id": "m1", "user_id": "u1", "label": "M", "login": "100", "server": "Exness", "has_saved_credentials": True},
            "c1": {"id": "c1", "user_id": "u1", "label": "C", "login": "201", "server": "Exness", "has_saved_credentials": True},
        },
        credentials={"m1": "pw", "c1": "pw"},
    )
    pool = TradePoolManager(
        slot_paths=["slot1", "slot2"],
        spawn_worker_fn=cluster.spawn_worker,
        forward_fn=cluster.forward,
    )
    daemon = CopyMirrorDaemon(pool, store)
    daemon.sync_routes_and_sessions()
    daemon.poll_once()  # arm baseline

    # Tick 1: in-flight market order briefly visible in orders_get() with order_type='buy'
    cluster.accounts[100]["orders"].append(
        {"ticket": 9901, "symbol": "XAUUSDm", "side": "buy", "order_type": "buy", "volume": 0.05, "price_open": 4488.150, "sl": 0.0, "tp": 0.0}
    )
    daemon.poll_once()
    assert len(cluster.accounts[201]["orders"]) == 0
    assert len(cluster.accounts[201]["positions"]) == 0

    # Tick 2 (250ms later): broker fills #9901 -> moves from orders to positions with SAME ticket #9901
    cluster.accounts[100]["orders"].clear()
    cluster.accounts[100]["positions"].append(
        {"ticket": 9901, "symbol": "XAUUSDm", "side": "buy", "volume": 0.05, "price_open": 4488.150, "sl": 0.0, "tp": 0.0}
    )
    daemon.poll_once()
    assert len(cluster.accounts[201]["positions"]) == 1
    assert cluster.accounts[201]["positions"][0]["side"] == "buy"
    assert cluster.accounts[201]["positions"][0]["volume"] == 0.05


def test_inline_slippage_guard_in_session_worker_skips_extra_spec_roundtrip():
    """Verify inline slippage_guard inside session_worker._op_place_order blocks adverse spikes
    and allows normal fills in 1 single HTTP hop without a prior /symbol-spec call."""
    from types import SimpleNamespace
    from trading.session_worker import TradeWorkerEngine

    class _FakeMt5:
        TRADE_ACTION_DEAL = 1
        ORDER_TYPE_BUY = 0
        ORDER_TYPE_SELL = 1
        ORDER_TIME_GTC = 0
        ORDER_FILLING_IOC = 1

        def __init__(self, bid: float, ask: float):
            self.bid = bid
            self.ask = ask
            self.sent = []

        def symbol_info(self, name: str):
            return SimpleNamespace(
                name=name,
                digits=3,
                point=0.001,
                volume_min=0.01,
                volume_max=100.0,
                volume_step=0.01,
                filling_mode=2,
            )

        def symbol_select(self, name: str, enable: bool):
            return True

        def symbol_info_tick(self, name: str):
            return SimpleNamespace(bid=self.bid, ask=self.ask)

        def order_send(self, req: dict[str, Any]):
            self.sent.append(req)
            return SimpleNamespace(retcode=10009, order=77701, deal=77701, price=req["price"], comment="ok")

    eng = TradeWorkerEngine(login=1, password="pw", server="Exness", terminal_path="")

    # Adverse spike of $0.80 (8.0 Gold pips > 5.0 cap) -> skipped BEFORE order_send!
    mt5_bad = _FakeMt5(bid=4484.200, ask=4484.400)
    res_bad = eng._op_place_order(
        mt5_bad,
        {
            "client_order_id": "sg-1",
            "symbol": "XAUUSDm",
            "side": "sell",
            "order_type": "market",
            "volume": 0.1,
            "slippage_guard": {"master_price": 4485.000, "max_pips": 5.0},
        },
    )
    assert res_bad["ok"] is False
    assert res_bad["skipped"] is True
    assert len(mt5_bad.sent) == 0

    # Normal $0.15 drift (1.5 Gold pips <= 5.0 cap) -> fills in 1 hop!
    mt5_ok = _FakeMt5(bid=4484.850, ask=4485.050)
    res_ok = eng._op_place_order(
        mt5_ok,
        {
            "client_order_id": "sg-2",
            "symbol": "XAUUSDm",
            "side": "sell",
            "order_type": "market",
            "volume": 0.1,
            "slippage_guard": {"master_price": 4485.000, "max_pips": 5.0},
        },
    )
    assert res_ok["ok"] is True
    assert res_ok["mt5_ticket"] == 77701
    assert len(mt5_ok.sent) == 1


def test_parallel_multi_position_close_and_zero_spec_hops_in_inline_mode():
    """Verify inline_slippage_guard=True sends POST /orders directly with 0 /symbol-spec calls,
    and closing 3 positions at once closes all 3 cleanly."""
    cluster = FakeBrokerCluster()
    cluster.register(100)
    cluster.register(201)
    spec_calls = 0
    orig_forward = cluster.forward

    def _counting_forward(sess, method, path, *, params=None, json_body=None):
        nonlocal spec_calls
        if path == "/symbol-spec":
            spec_calls += 1
        return orig_forward(sess, method, path, params=params, json_body=json_body)

    store = InMemoryCopyStore(
        routes=[
            {
                "id": "r1",
                "user_id": "u1",
                "master_account_id": "m1",
                "copier_account_id": "c1",
                "enabled": True,
                "lot_mode": "multiplier",
                "multiplier": 1.0,
                "fixed_lot": 0.01,
                "max_lot": 5.0,
                "copy_sl_tp": True,
                "invert_side": False,
                "max_slippage_pips": 5.0,
                "skip_below_min": False,
            }
        ],
        accounts={
            "m1": {"id": "m1", "user_id": "u1", "label": "M", "login": "100", "server": "Exness", "has_saved_credentials": True},
            "c1": {"id": "c1", "user_id": "u1", "label": "C", "login": "201", "server": "Exness", "has_saved_credentials": True},
        },
        credentials={"m1": "pw", "c1": "pw"},
    )
    pool = TradePoolManager(
        slot_paths=["slot1", "slot2"],
        spawn_worker_fn=cluster.spawn_worker,
        forward_fn=_counting_forward,
    )
    daemon = CopyMirrorDaemon(pool, store, inline_slippage_guard=True)
    daemon.sync_routes_and_sessions()
    daemon.poll_once()

    # Open 3 positions on Master in 1 tick -> ZERO /symbol-spec hops!
    for tkt in (3001, 3002, 3003):
        cluster.accounts[100]["positions"].append(
            {"ticket": tkt, "symbol": "BTCUSDm", "side": "sell", "volume": 0.1, "price_open": 48128.0, "sl": 0.0, "tp": 0.0}
        )
    daemon.poll_once()
    assert spec_calls == 0
    assert len(cluster.accounts[201]["positions"]) == 3

    # Close all 3 at once -> all 3 closed cleanly
    cluster.accounts[100]["positions"].clear()
    daemon.poll_once()
    assert len(cluster.accounts[201]["positions"]) == 0
    assert all(l["status"] == "closed" for l in store.open_links)
