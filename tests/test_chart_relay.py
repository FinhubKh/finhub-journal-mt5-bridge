"""Unit tests for the MT5 chart quote server and /chart-relay FastAPI routes."""

from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.routes_chart_relay import ChartRelayHub
from quotes.mt5_quote_server import MT5QuoteEngine, create_quote_app
from quotes.symbols import (
    REDIS_LAST_TICKS_KEY,
    REDIS_QUOTES_HEARTBEAT_KEY,
    REDIS_TICK_CHANNEL,
    normalize_mt5_rates,
    resolve_broker_symbols,
    tick_to_payload,
)


def test_resolve_broker_symbols_prefers_standard_exness_names():
    available = [
        "XAUUSD247",
        "XAUUSD",
        "EURUSD",
        "GBPUSD",
        "USDJPY",
        "USTEC_x100",
        "USTEC",
        "US30_x10",
        "US30",
    ]
    resolved = resolve_broker_symbols(available)
    assert resolved == {
        "XAUUSD": "XAUUSD",
        "EURUSD": "EURUSD",
        "GBPUSD": "GBPUSD",
        "USDJPY": "USDJPY",
        "NAS100": "USTEC",
        "US30": "US30",
    }


def test_normalize_mt5_rates_converts_seconds_to_ms_and_sorts():
    rows = [
        {"time": 1700000900, "open": 2001.0, "high": 2005.0, "low": 2000.0, "close": 2004.5, "tick_volume": 42},
        {"time": 1700000000, "open": 1998.0, "high": 2002.0, "low": 1997.5, "close": 2001.0, "tick_volume": 35},
        {"time": 0, "open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0, "tick_volume": 1},
        {"time": 1700001800, "open": float("nan"), "high": 1.0, "low": 1.0, "close": 1.0, "tick_volume": 1},
    ]
    bars = normalize_mt5_rates(rows)
    assert len(bars) == 2
    assert bars[0]["timestamp"] == 1700000000000
    assert bars[1]["timestamp"] == 1700000900000
    assert bars[0]["volume"] == 35.0
    assert bars[1]["close"] == 2004.5


def test_tick_to_payload_uses_bid_and_ms_timestamp():
    tick = SimpleNamespace(bid=3701.62, ask=3701.76, last=0.0, time=1797325553, time_msc=1797325553420)
    payload = tick_to_payload("XAUUSD", tick, fallback_now_ms=1000)
    assert payload == {
        "symbol": "XAUUSD",
        "price": 3701.62,
        "bid": 3701.62,
        "ask": 3701.76,
        "ts": 1797325553420,
    }

    tick_sec_only = SimpleNamespace(bid=1.07367, ask=1.07372, last=0.0, time=1797325553, time_msc=0)
    payload2 = tick_to_payload("eurusd", tick_sec_only, fallback_now_ms=1000)
    assert payload2 == {
        "symbol": "EURUSD",
        "price": 1.07367,
        "bid": 1.07367,
        "ask": 1.07372,
        "ts": 1797325553000,
    }

    assert tick_to_payload("XAUUSD", SimpleNamespace(bid=0.0, ask=0.0, last=0.0, time=0, time_msc=0), fallback_now_ms=1000) is None


class _FakePipe:
    def __init__(self, r):
        self._r = r
        self._ops = []

    def hset(self, key, field, value):
        self._ops.append(("hset", key, field, value))

    def publish(self, channel, msg):
        self._ops.append(("publish", channel, msg))

    def execute(self):
        for op in self._ops:
            if op[0] == "hset":
                self._r.hashes.setdefault(op[1], {})[op[2]] = op[3]
            elif op[0] == "publish":
                self._r.published.append((op[1], op[2]))


class _FakeRedis:
    def __init__(self):
        self.hashes = {}
        self.published = []
        self.kv = {}

    def pipeline(self, transaction=False):
        return _FakePipe(self)

    def hget(self, key, field):
        return self.hashes.get(key, {}).get(field)

    def setex(self, key, ttl, val):
        self.kv[key] = (val, ttl)


class _FakeMT5:
    TIMEFRAME_M1 = 1
    TIMEFRAME_M5 = 5
    TIMEFRAME_M15 = 15
    TIMEFRAME_M30 = 30
    TIMEFRAME_H1 = 16385
    TIMEFRAME_H4 = 16388
    TIMEFRAME_D1 = 16408
    TIMEFRAME_W1 = 32769

    def __init__(self):
        self.price = 3700.50
        self.ts = 1797325500

    def initialize(self, **_kwargs):
        return True

    def shutdown(self):
        return True

    def last_error(self):
        return (1, "Success")

    def account_info(self):
        return SimpleNamespace(login=416649340, server="Exness-MT5Trial14", company="Exness Technologies Ltd")

    def terminal_info(self):
        return SimpleNamespace(connected=True)

    def symbols_get(self):
        return [SimpleNamespace(name=n) for n in ("XAUUSD", "EURUSD", "GBPUSD", "USDJPY", "USTEC", "US30")]

    def symbol_select(self, _name, _enable):
        return True

    def symbol_info_tick(self, sym):
        if sym == "XAUUSD":
            return SimpleNamespace(bid=self.price, ask=self.price + 0.14, last=0.0, time=self.ts, time_msc=self.ts * 1000)
        return SimpleNamespace(bid=1.1, ask=1.1001, last=0.0, time=self.ts, time_msc=self.ts * 1000)

    def copy_rates_from_pos(self, _sym, _tf, _pos, count):
        base = 1797320000
        return [
            {"time": base + i * 900, "open": 3700.0 + i, "high": 3701.0 + i, "low": 3699.0 + i, "close": 3700.5 + i, "tick_volume": 100 + i}
            for i in range(min(count, 5))
        ]

    def copy_rates_from(self, _sym, _tf, dt, count):
        end_sec = int(dt.timestamp())
        return [
            {"time": end_sec - (i + 1) * 900, "open": 3690.0, "high": 3691.0, "low": 3689.0, "close": 3690.5, "tick_volume": 50}
            for i in range(min(count, 3))
        ]


def test_mt5_quote_engine_polls_publishes_and_serves_candles():
    fake_redis = _FakeRedis()
    fake_mt5 = _FakeMT5()
    engine = MT5QuoteEngine(
        terminal_path=r"C:\finhubkh\mt5-quotes\terminal64.exe",
        login=416649340,
        password="pw",
        server="Exness-MT5Trial14",
        redis_client=fake_redis,
        mt5_module=fake_mt5,
        poll_interval_s=0.05,
    )
    engine.start()
    try:
        deadline = time.time() + 3.0
        while not engine.connected and time.time() < deadline:
            time.sleep(0.05)
        assert engine.connected is True
        time.sleep(0.15)

        assert any(ch == REDIS_TICK_CHANNEL for ch, _ in fake_redis.published)
        cached_xau = json.loads(fake_redis.hget(REDIS_LAST_TICKS_KEY, "XAUUSD"))
        assert cached_xau["price"] == 3700.50
        assert REDIS_QUOTES_HEARTBEAT_KEY in fake_redis.kv

        qapp = create_quote_app(engine=engine)
        with TestClient(qapp) as client:
            h = client.get("/health")
            assert h.status_code == 200
            assert h.json()["upstream"] == "mt5"
            assert h.json()["symbols"]["NAS100"] == "USTEC"

            c = client.get("/v1/candles?symbol=XAUUSD&tf=15m&count=5")
            assert c.status_code == 200
            bars = c.json()["candles"]
            assert len(bars) == 5
            assert bars[0]["timestamp"] < bars[-1]["timestamp"]

            before_ts = 1797320000000
            hist = client.get(f"/v1/candles?symbol=XAUUSD&tf=15m&count=3&beforeTs={before_ts}")
            assert hist.status_code == 200
            assert all(b["timestamp"] < before_ts for b in hist.json()["candles"])
    finally:
        engine.stop()


def test_chart_relay_routes_cors_validation_and_ws():
    fake_redis = _FakeRedis()
    fake_redis.hashes[REDIS_LAST_TICKS_KEY] = {
        "XAUUSD": json.dumps({"symbol": "XAUUSD", "price": 3701.25, "ts": 1797325553000})
    }
    app = create_app(
        redis_client=fake_redis,
        settings_overrides={
            "chart_relay_allowed_origins": "https://desk.finhubkh.com,http://localhost:5173",
            "chart_relay_upstream_url": "http://127.0.0.1:1",
        },
    )
    app.state.chart_relay_hub = ChartRelayHub("redis://127.0.0.1:6379/0", enable_redis_listener=False)
    with TestClient(app) as client:
        # Unsupported symbol -> 400 with CORS header
        bad = client.get(
            "/chart-relay/v1/candles?symbol=DOGEUSD&tf=15m",
            headers={"Origin": "https://desk.finhubkh.com"},
        )
        assert bad.status_code == 400
        assert bad.headers.get("access-control-allow-origin") == "https://desk.finhubkh.com"

        # Health returns 503 when upstream quote daemon is unreachable
        down = client.get("/chart-relay/health")
        assert down.status_code == 503
        assert down.json()["ok"] is False

        # Disallowed WebSocket origin is rejected
        with pytest.raises(Exception):
            with client.websocket_connect("/chart-relay/ws", headers={"origin": "https://evil.example"}):
                pass

        # Allowed origin connects, gets hello, subscribes, receives immediate cached tick + broadcast tick
        with client.websocket_connect(
            "/chart-relay/ws",
            headers={"origin": "https://desk.finhubkh.com"},
        ) as ws:
            hello = json.loads(ws.receive_text())
            assert hello["type"] == "hello"
            assert hello["mock"] is False

            ws.send_text(json.dumps({"type": "subscribe", "symbol": "XAUUSD"}))
            sub = json.loads(ws.receive_text())
            assert sub == {"type": "subscribed", "symbol": "XAUUSD"}

            first_tick = json.loads(ws.receive_text())
            assert first_tick == {"type": "tick", "symbol": "XAUUSD", "price": 3701.25, "ts": 1797325553000}

            ws.send_text(json.dumps({"type": "unsubscribe", "symbol": "XAUUSD"}))
            unsub = json.loads(ws.receive_text())
            assert unsub == {"type": "unsubscribed", "symbol": "XAUUSD"}
