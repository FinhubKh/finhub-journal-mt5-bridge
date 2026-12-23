"""Isolated MT5 Quote Server for FinHubKh live charts.

Runs in Interactive Session 1 using its own dedicated portable MT5 terminal
(C:\\finhubkh\\mt5-quotes\\terminal64.exe) and its own quote-venv (numpy<2 + MetaTrader5).
Never touches the bridge sync terminals or sync Redis locks.

- Publishes live ticks (~250ms) to Redis Pub/Sub (finhubkh:chart:ticks) and stores the
  latest tick per symbol in Redis Hash (finhubkh:chart:last_ticks).
- Exposes local HTTP on 127.0.0.1:8787:
    GET /health
    GET /v1/candles?symbol=XAUUSD&tf=15m&count=500[&beforeTs=<ms>]
"""

from __future__ import annotations

import concurrent.futures
import json
import logging
import os
import queue
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import redis
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

from quotes.symbols import (
    REDIS_LAST_TICKS_KEY,
    REDIS_QUOTES_HEARTBEAT_KEY,
    REDIS_QUOTES_HEARTBEAT_TTL_SECONDS,
    REDIS_TICK_CHANNEL,
    is_supported_symbol,
    is_supported_timeframe,
    normalize_mt5_rates,
    resolve_broker_symbols,
    tick_to_payload,
    timeframe_mt5_attr,
)

log = logging.getLogger("mt5_quote_server")

CANDLE_CACHE_TTL_S = 5.0
CANDLE_HIST_CACHE_TTL_S = 60.0
CANDLE_STALE_FALLBACK_S = 600.0
TICK_POLL_INTERVAL_S = 0.25
HEARTBEAT_INTERVAL_S = 3.0
RECONNECT_BACKOFF_S = 5.0


def load_dotenv_map(env_path: str | Path) -> dict[str, str]:
    out: dict[str, str] = {}
    p = Path(env_path)
    if not p.is_file():
        return out
    for raw in p.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip().strip('"').strip("'")
    return out


class MT5QuoteEngine:
    """Single-threaded MT5 owner loop for thread-safe tick polling + candle fetches."""

    def __init__(
        self,
        *,
        terminal_path: str,
        login: int,
        password: str,
        server: str,
        redis_client: Any = None,
        mt5_module: Any = None,
        poll_interval_s: float = TICK_POLL_INTERVAL_S,
    ) -> None:
        self.terminal_path = terminal_path
        self.login = int(login)
        self.password = password
        self.server = server
        self.redis = redis_client
        self._mt5 = mt5_module
        self.poll_interval_s = poll_interval_s

        self._cmd_q: queue.Queue[tuple[str, dict[str, Any], concurrent.futures.Future]] = queue.Queue()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

        self._lock = threading.Lock()
        self.connected = False
        self.last_error = ""
        self.account_company = ""
        self.resolved_symbols: dict[str, str] = {}
        self.last_ticks: dict[str, dict[str, Any]] = {}
        self.last_tick_wall_ms = 0
        self._candle_cache: dict[tuple[str, str, int | None], tuple[float, int, list[dict[str, Any]]]] = {}

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run_loop, name="mt5-quote-owner", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=8.0)

    def _import_mt5(self):
        if self._mt5 is None:
            import MetaTrader5 as mt5  # type: ignore

            self._mt5 = mt5
        return self._mt5

    def _connect(self) -> bool:
        mt5 = self._import_mt5()
        try:
            mt5.shutdown()
        except Exception:
            pass
        ok = mt5.initialize(
            path=self.terminal_path,
            login=self.login,
            password=self.password,
            server=self.server,
            portable=True,
            timeout=60000,
        )
        if not ok:
            err = mt5.last_error()
            with self._lock:
                self.connected = False
                self.last_error = f"mt5.initialize failed: {err}"
            log.warning("MT5 quote initialize failed: %s", err)
            return False

        ai = mt5.account_info()
        company = getattr(ai, "company", "") if ai else ""
        all_syms = mt5.symbols_get() or []
        names = [getattr(s, "name", "") for s in all_syms]
        resolved = resolve_broker_symbols(names)
        for broker_sym in resolved.values():
            try:
                mt5.symbol_select(broker_sym, True)
            except Exception:
                pass

        with self._lock:
            self.connected = True
            self.last_error = ""
            self.account_company = str(company or "")
            self.resolved_symbols = resolved
        log.info(
            "MT5 quote terminal connected server=%s company=%s resolved=%s",
            self.server,
            company,
            resolved,
        )
        return True

    def _check_alive(self) -> bool:
        mt5 = self._import_mt5()
        try:
            ti = mt5.terminal_info()
            ai = mt5.account_info()
            if ti is None or ai is None:
                return False
            if getattr(ti, "connected", True) is False:
                return False
            return True
        except Exception:
            return False

    def _poll_ticks_once(self) -> None:
        mt5 = self._import_mt5()
        now_ms = int(time.time() * 1000)
        with self._lock:
            pairs = list(self.resolved_symbols.items())

        for journal_sym, broker_sym in pairs:
            try:
                raw_tick = mt5.symbol_info_tick(broker_sym)
            except Exception:
                continue
            payload = tick_to_payload(journal_sym, raw_tick, fallback_now_ms=now_ms)
            if not payload:
                continue
            prev = self.last_ticks.get(journal_sym)
            changed = (
                prev is None
                or prev["price"] != payload["price"]
                or prev.get("bid") != payload.get("bid")
                or prev.get("ask") != payload.get("ask")
                or prev["ts"] != payload["ts"]
            )
            if changed:
                with self._lock:
                    self.last_ticks[journal_sym] = payload
                    self.last_tick_wall_ms = now_ms
                self._publish_tick(payload)

    def _publish_tick(self, payload: dict[str, Any]) -> None:
        if self.redis is None:
            return
        raw = json.dumps(payload, separators=(",", ":"))
        try:
            pipe = self.redis.pipeline(transaction=False)
            pipe.hset(REDIS_LAST_TICKS_KEY, payload["symbol"], raw)
            pipe.publish(REDIS_TICK_CHANNEL, raw)
            pipe.execute()
        except Exception as exc:
            log.debug("Redis tick publish failed: %s", exc)

    def _beat_heartbeat(self) -> None:
        if self.redis is None:
            return
        try:
            self.redis.setex(
                REDIS_QUOTES_HEARTBEAT_KEY,
                REDIS_QUOTES_HEARTBEAT_TTL_SECONDS,
                str(int(time.time())),
            )
        except Exception as exc:
            log.debug("Redis quotes heartbeat failed: %s", exc)

    def _fetch_rates_sync(
        self,
        *,
        symbol: str,
        tf: str,
        count: int,
        before_ts_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        if not self.connected:
            raise RuntimeError(self.last_error or "MT5 quote terminal disconnected")
        broker_sym = self.resolved_symbols.get(symbol)
        if not broker_sym:
            raise RuntimeError(f"Symbol {symbol} unavailable on broker {self.server}")
        tf_attr = timeframe_mt5_attr(tf)
        if not tf_attr:
            raise ValueError(f"Unsupported timeframe: {tf}")
        mt5 = self._import_mt5()
        mt5_tf = getattr(mt5, tf_attr, None)
        if mt5_tf is None:
            raise RuntimeError(f"MT5 missing constant {tf_attr}")

        if before_ts_ms is not None and before_ts_ms > 0:
            dt = datetime.fromtimestamp(before_ts_ms / 1000.0, tz=timezone.utc)
            rates = mt5.copy_rates_from(broker_sym, mt5_tf, dt, count)
        else:
            rates = mt5.copy_rates_from_pos(broker_sym, mt5_tf, 0, count)

        if rates is None or len(rates) == 0:
            # Ensure symbol is selected and retry once
            try:
                mt5.symbol_select(broker_sym, True)
            except Exception:
                pass
            if before_ts_ms is not None and before_ts_ms > 0:
                dt = datetime.fromtimestamp(before_ts_ms / 1000.0, tz=timezone.utc)
                rates = mt5.copy_rates_from(broker_sym, mt5_tf, dt, count)
            else:
                rates = mt5.copy_rates_from_pos(broker_sym, mt5_tf, 0, count)
        if rates is None:
            raise RuntimeError(f"MT5 copy_rates returned None: {mt5.last_error()}")
        bars = normalize_mt5_rates(rates)
        if before_ts_ms is not None and before_ts_ms > 0:
            bars = [b for b in bars if b["timestamp"] < before_ts_ms]
        return bars[-count:]

    def _drain_commands(self, max_items: int = 16) -> None:
        for _ in range(max_items):
            try:
                op, kwargs, fut = self._cmd_q.get_nowait()
            except queue.Empty:
                break
            if fut.cancelled():
                continue
            try:
                if op == "candles":
                    result = self._fetch_rates_sync(**kwargs)
                    fut.set_result(result)
                else:
                    fut.set_exception(ValueError(f"Unknown op: {op}"))
            except Exception as exc:
                fut.set_exception(exc)

    def _run_loop(self) -> None:
        last_hb = 0.0
        last_alive_check = 0.0
        last_reconnect_attempt = 0.0
        while not self._stop.is_set():
            now = time.monotonic()
            if not self.connected:
                if now - last_reconnect_attempt >= RECONNECT_BACKOFF_S:
                    last_reconnect_attempt = now
                    if self._connect():
                        continue
                self._drain_commands()
                self._stop.wait(0.25)
                continue

            if now - last_alive_check >= 10.0:
                last_alive_check = now
                if not self._check_alive():
                    log.warning("MT5 quote terminal connection lost; reconnecting")
                    with self._lock:
                        self.connected = False
                        self.last_error = "MT5 terminal disconnected"
                    continue

            self._poll_ticks_once()
            self._drain_commands()

            if now - last_hb >= HEARTBEAT_INTERVAL_S:
                last_hb = now
                self._beat_heartbeat()

            # Wait up to poll_interval_s, waking early if a candle command arrives.
            deadline = time.monotonic() + self.poll_interval_s
            while not self._stop.is_set():
                rem = deadline - time.monotonic()
                if rem <= 0:
                    break
                try:
                    op, kwargs, fut = self._cmd_q.get(timeout=min(rem, 0.05))
                except queue.Empty:
                    continue
                if fut.cancelled():
                    continue
                try:
                    if op == "candles":
                        fut.set_result(self._fetch_rates_sync(**kwargs))
                    else:
                        fut.set_exception(ValueError(f"Unknown op: {op}"))
                except Exception as exc:
                    fut.set_exception(exc)

        try:
            self._import_mt5().shutdown()
        except Exception:
            pass

    def get_candles(
        self,
        symbol: str,
        tf: str,
        *,
        count: int = 500,
        before_ts_ms: int | None = None,
        timeout_s: float = 10.0,
    ) -> list[dict[str, Any]]:
        sym = str(symbol or "").strip().upper()
        tf_clean = str(tf or "").strip()
        want = min(1000, max(1, int(count)))
        if not is_supported_symbol(sym) or not is_supported_timeframe(tf_clean):
            raise ValueError("Unsupported symbol or timeframe")

        cache_key = (sym, tf_clean, before_ts_ms)
        ttl = CANDLE_HIST_CACHE_TTL_S if before_ts_ms else CANDLE_CACHE_TTL_S
        now = time.monotonic()
        with self._lock:
            hit = self._candle_cache.get(cache_key)
        if hit and hit[1] >= want and (now - hit[0]) < ttl:
            return hit[2][-want:]

        fut: concurrent.futures.Future = concurrent.futures.Future()
        self._cmd_q.put(
            ("candles", {"symbol": sym, "tf": tf_clean, "count": want, "before_ts_ms": before_ts_ms}, fut)
        )
        try:
            bars = fut.result(timeout=timeout_s)
            with self._lock:
                self._candle_cache[cache_key] = (time.monotonic(), want, bars)
            return bars
        except Exception:
            if hit and hit[1] >= want and (time.monotonic() - hit[0]) < CANDLE_STALE_FALLBACK_S:
                return hit[2][-want:]
            raise

    def health_snapshot(self) -> dict[str, Any]:
        now_ms = int(time.time() * 1000)
        with self._lock:
            connected = self.connected
            last_error = self.last_error
            resolved = dict(self.resolved_symbols)
            tick_count = len(self.last_ticks)
            last_tick_age_ms = (now_ms - self.last_tick_wall_ms) if self.last_tick_wall_ms else None
            company = self.account_company
        return {
            "ok": bool(connected and len(resolved) > 0),
            "service": "finhubkh-chart-relay",
            "upstream": "mt5",
            "mock": False,
            "connected": connected,
            "server": self.server,
            "company": company,
            "symbols": resolved,
            "symbols_live": tick_count,
            "last_tick_age_ms": last_tick_age_ms,
            "error": last_error or None,
            "time": datetime.now(timezone.utc).isoformat(),
        }


def create_quote_app(engine: MT5QuoteEngine | None = None) -> FastAPI:
    owned_engine = engine is None

    if engine is None:
        root = Path(__file__).resolve().parents[1]
        env = load_dotenv_map(root / ".env")
        term = os.environ.get("MT5_QUOTES_TERMINAL_PATH") or env.get(
            "MT5_QUOTES_TERMINAL_PATH", r"C:\finhubkh\mt5-quotes\terminal64.exe"
        )
        login_raw = os.environ.get("MT5_QUOTES_LOGIN") or env.get("MT5_QUOTES_LOGIN") or env.get("MT5_LOGIN", "0")
        pwd = os.environ.get("MT5_QUOTES_PASSWORD") or env.get("MT5_QUOTES_PASSWORD") or env.get("MT5_PASSWORD", "")
        srv = os.environ.get("MT5_QUOTES_SERVER") or env.get("MT5_QUOTES_SERVER") or env.get("MT5_SERVER", "")
        redis_url = os.environ.get("REDIS_URL") or env.get("REDIS_URL", "redis://127.0.0.1:6379/0")
        r_client = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=3, socket_timeout=3)
        engine = MT5QuoteEngine(
            terminal_path=term,
            login=int(login_raw),
            password=pwd,
            server=srv,
            redis_client=r_client,
        )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if owned_engine:
            engine.start()
        try:
            yield
        finally:
            if owned_engine:
                engine.stop()

    app = FastAPI(title="finhubkh-mt5-quotes", lifespan=lifespan)
    app.state.engine = engine

    @app.get("/health")
    @app.get("/")
    def health():
        snap = engine.health_snapshot()
        return JSONResponse(snap, status_code=200 if snap["ok"] else 503)

    @app.get("/v1/candles")
    def candles(
        symbol: str = Query(...),
        tf: str = Query("15m"),
        count: int = Query(500, ge=1, le=1000),
        beforeTs: int | None = Query(None),
    ):
        sym = symbol.strip().upper()
        if not is_supported_symbol(sym) or not is_supported_timeframe(tf):
            raise HTTPException(status_code=400, detail="Unsupported symbol or timeframe")
        try:
            bars = engine.get_candles(sym, tf, count=count, before_ts_ms=beforeTs)
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"MT5 candle fetch failed: {exc}") from exc
        return {"symbol": sym, "tf": tf, "candles": bars}

    return app


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    import uvicorn

    host = os.environ.get("MT5_QUOTES_HOST", "127.0.0.1")
    port = int(os.environ.get("MT5_QUOTES_PORT", "8787"))
    app = create_quote_app()
    uvicorn.run(app, host=host, port=port, log_level="info")


if __name__ == "__main__":
    main()
