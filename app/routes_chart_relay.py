"""Chart relay HTTP + WebSocket routes mounted at /chart-relay on the bridge API.

Proxies /v1/candles and /health to the isolated local MT5 quote daemon (127.0.0.1:8787),
and fans out live ticks from local Redis Pub/Sub (finhubkh:chart:ticks) to browser
WebSockets using the exact FinHubKh chart relay protocol.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Any

import httpx
import redis.asyncio as aioredis
from fastapi import APIRouter, Query, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse

from quotes.symbols import (
    REDIS_LAST_TICKS_KEY,
    REDIS_TICK_CHANNEL,
    is_supported_symbol,
    is_supported_timeframe,
)

log = logging.getLogger("chart_relay")

router = APIRouter(prefix="/chart-relay", tags=["chart-relay"])


def _allowed_origins(settings) -> list[str]:
    raw = str(getattr(settings, "chart_relay_allowed_origins", "") or "")
    return [o.strip() for o in raw.split(",") if o.strip()]


def _origin_allowed(origin: str, allowed: list[str]) -> bool:
    if not origin:
        return False
    if "*" in allowed:
        return True
    return origin in allowed


def _cors_headers(request: Request) -> dict[str, str]:
    origin = request.headers.get("origin", "")
    if _origin_allowed(origin, _allowed_origins(request.app.state.settings)):
        return {
            "Access-Control-Allow-Origin": origin,
            "Access-Control-Allow-Methods": "GET, OPTIONS",
            "Access-Control-Allow-Headers": "Content-Type",
            "Vary": "Origin",
        }
    return {}


class ChartRelayHub:
    """Tracks browser WebSocket subscriptions and fans out Redis Pub/Sub ticks."""

    def __init__(self, redis_url: str, *, enable_redis_listener: bool = True) -> None:
        self.redis_url = redis_url
        self.enable_redis_listener = enable_redis_listener
        self._clients: dict[WebSocket, set[str]] = {}
        self._listener_task: asyncio.Task | None = None

    @property
    def client_count(self) -> int:
        return len(self._clients)

    def ensure_listener(self) -> None:
        if not self.enable_redis_listener:
            return
        if self._listener_task is None or self._listener_task.done():
            self._listener_task = asyncio.create_task(self._pubsub_loop())

    def register(self, ws: WebSocket) -> None:
        self._clients[ws] = set()
        self.ensure_listener()

    def unregister(self, ws: WebSocket) -> None:
        self._clients.pop(ws, None)

    def subscribe(self, ws: WebSocket, symbol: str) -> None:
        subs = self._clients.get(ws)
        if subs is not None:
            subs.add(symbol)

    def unsubscribe(self, ws: WebSocket, symbol: str) -> None:
        subs = self._clients.get(ws)
        if subs is not None:
            subs.discard(symbol)

    async def broadcast_tick(self, tick: dict[str, Any]) -> None:
        symbol = str(tick.get("symbol") or "").upper()
        if not symbol:
            return
        tick_msg: dict[str, Any] = {
            "type": "tick",
            "symbol": symbol,
            "price": tick.get("price"),
            "ts": tick.get("ts"),
        }
        if tick.get("bid") is not None:
            tick_msg["bid"] = tick.get("bid")
        if tick.get("ask") is not None:
            tick_msg["ask"] = tick.get("ask")
        payload = json.dumps(tick_msg, separators=(",", ":"))
        dead: list[WebSocket] = []
        for ws, symbols in list(self._clients.items()):
            if symbol not in symbols:
                continue
            try:
                await ws.send_text(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self._clients.pop(ws, None)

    async def _pubsub_loop(self) -> None:
        while True:
            client = None
            pubsub = None
            try:
                client = aioredis.from_url(self.redis_url, decode_responses=True)
                pubsub = client.pubsub()
                await pubsub.subscribe(REDIS_TICK_CHANNEL)
                async for message in pubsub.listen():
                    if message.get("type") != "message":
                        continue
                    raw = message.get("data")
                    if not raw:
                        continue
                    try:
                        tick = json.loads(raw)
                    except Exception:
                        continue
                    if isinstance(tick, dict):
                        await self.broadcast_tick(tick)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                log.warning("Chart relay Redis pubsub reconnecting after error: %s", exc)
                await asyncio.sleep(2.0)
            finally:
                try:
                    if pubsub is not None:
                        await pubsub.close()
                except Exception:
                    pass
                try:
                    if client is not None:
                        await client.aclose()
                except Exception:
                    pass


def _get_hub(app) -> ChartRelayHub:
    hub = getattr(app.state, "chart_relay_hub", None)
    if hub is None:
        hub = ChartRelayHub(app.state.settings.redis_url)
        app.state.chart_relay_hub = hub
    return hub


def _upstream_base(request: Request) -> str:
    return str(getattr(request.app.state.settings, "chart_relay_upstream_url", "http://127.0.0.1:8787")).rstrip("/")


@router.options("/v1/candles")
async def candles_options(request: Request):
    headers = _cors_headers(request)
    if headers:
        headers["Access-Control-Max-Age"] = "86400"
    return Response(status_code=204, headers=headers)


@router.get("/health")
@router.get("")
@router.get("/")
async def chart_relay_health(request: Request):
    hub = _get_hub(request.app)
    upstream = _upstream_base(request)
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            res = await client.get(f"{upstream}/health")
        body = res.json() if res.content else {}
        body["clients"] = hub.client_count
        ok = res.status_code == 200 and bool(body.get("ok"))
        return JSONResponse(body, status_code=200 if ok else 503, headers=_cors_headers(request))
    except Exception as exc:
        return JSONResponse(
            {
                "ok": False,
                "service": "finhubkh-chart-relay",
                "upstream": "mt5",
                "mock": False,
                "clients": hub.client_count,
                "error": f"MT5 quote daemon unreachable: {exc}",
                "time": datetime.now(timezone.utc).isoformat(),
            },
            status_code=503,
            headers=_cors_headers(request),
        )


@router.get("/v1/candles")
async def chart_relay_candles(
    request: Request,
    symbol: str = Query(""),
    tf: str = Query("15m"),
    count: int = Query(500),
    beforeTs: int | None = Query(None),
):
    headers = _cors_headers(request)
    sym = symbol.strip().upper()
    tf_clean = tf.strip()
    want = min(1000, max(1, int(count or 500)))
    if not is_supported_symbol(sym) or not is_supported_timeframe(tf_clean):
        return JSONResponse({"error": "Unsupported symbol or timeframe"}, status_code=400, headers=headers)

    params: dict[str, Any] = {"symbol": sym, "tf": tf_clean, "count": want}
    if beforeTs is not None:
        params["beforeTs"] = beforeTs

    upstream = _upstream_base(request)
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            res = await client.get(f"{upstream}/v1/candles", params=params)
        if res.status_code != 200:
            detail = ""
            try:
                body = res.json()
                detail = body.get("detail") or body.get("error") or ""
            except Exception:
                detail = res.text[:160]
            return JSONResponse(
                {"error": detail or f"Candle fetch failed ({res.status_code})"},
                status_code=502,
                headers=headers,
            )
        return JSONResponse(res.json(), status_code=200, headers=headers)
    except Exception as exc:
        return JSONResponse({"error": f"Candle fetch failed: {exc}"}, status_code=502, headers=headers)


@router.websocket("/ws")
async def chart_relay_ws(websocket: WebSocket):
    origin = websocket.headers.get("origin", "")
    allowed = _allowed_origins(websocket.app.state.settings)
    if not _origin_allowed(origin, allowed):
        await websocket.close(code=1008)
        return

    hub = _get_hub(websocket.app)
    await websocket.accept()
    hub.register(websocket)
    await websocket.send_text(json.dumps({"type": "hello", "mock": False, "upstream": "mt5"}))

    try:
        while True:
            raw = await websocket.receive_text()
            try:
                msg = json.loads(raw)
            except Exception:
                await websocket.send_text(json.dumps({"type": "error", "message": "Invalid JSON"}))
                continue

            msg_type = msg.get("type") if isinstance(msg, dict) else None
            symbol = str((msg.get("symbol") if isinstance(msg, dict) else "") or "").strip().upper()

            if msg_type == "subscribe":
                if not is_supported_symbol(symbol):
                    await websocket.send_text(
                        json.dumps({"type": "error", "message": f"Unsupported symbol {symbol}"})
                    )
                    continue
                hub.subscribe(websocket, symbol)
                await websocket.send_text(json.dumps({"type": "subscribed", "symbol": symbol}))
                # Send latest cached tick immediately if available in Redis.
                try:
                    cached = websocket.app.state.redis.hget(REDIS_LAST_TICKS_KEY, symbol)
                    if cached:
                        if isinstance(cached, bytes):
                            cached = cached.decode("utf-8")
                        tick = json.loads(cached)
                        cached_msg: dict[str, Any] = {
                            "type": "tick",
                            "symbol": symbol,
                            "price": tick.get("price"),
                            "ts": tick.get("ts"),
                        }
                        if tick.get("bid") is not None:
                            cached_msg["bid"] = tick.get("bid")
                        if tick.get("ask") is not None:
                            cached_msg["ask"] = tick.get("ask")
                        await websocket.send_text(json.dumps(cached_msg, separators=(",", ":")))
                except Exception:
                    pass
                continue

            if msg_type == "unsubscribe":
                hub.unsubscribe(websocket, symbol)
                await websocket.send_text(json.dumps({"type": "unsubscribed", "symbol": symbol}))
                continue

            await websocket.send_text(json.dumps({"type": "error", "message": f"Unknown type {msg_type}"}))
    except WebSocketDisconnect:
        pass
    finally:
        hub.unregister(websocket)
