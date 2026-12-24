"""Live MT5 Trading Terminal HTTP + WebSocket routes mounted at /terminal on the bridge API.

- Authenticates every HTTP request via Supabase JWT (GET /auth/v1/user) and checks trading_accounts ownership.
- Proxies live session operations to the isolated Session-1 Trade Pool Manager (127.0.0.1:8790).
- Master trading passwords are NEVER persisted to Supabase, Redis, disk, or logs.
- Logs every order execution, SL/TP edit, close, and cancel to public.trade_executions.
"""

from __future__ import annotations

import asyncio
import collections
import hashlib
import json
import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import httpx
from fastapi import APIRouter, Header, Query, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse

log = logging.getLogger("terminal_routes")

router = APIRouter(prefix="/terminal", tags=["terminal"])

_JWT_CACHE_TTL_S = 30.0
_JWT_CACHE_MAX = 256
_jwt_cache: collections.OrderedDict[str, tuple[float, dict[str, Any]]] = collections.OrderedDict()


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
            "Access-Control-Allow-Methods": "GET, POST, PATCH, DELETE, OPTIONS",
            "Access-Control-Allow-Headers": "Authorization, Content-Type, X-Terminal-Session",
            "Access-Control-Max-Age": "86400",
            "Vary": "Origin",
        }
    return {}


def _pool_base(app) -> str:
    return str(getattr(app.state.settings, "trade_pool_upstream_url", "http://127.0.0.1:8790")).rstrip("/")


def _pool_headers(app) -> dict[str, str]:
    tok = str(getattr(app.state.settings, "bridge_service_token", "") or "")
    return {"X-Pool-Token": tok} if tok else {}


async def _verify_supabase_user(request: Request, authorization: str | None) -> dict[str, Any] | None:
    # Allow tests to inject an auth verifier cleanly
    custom = getattr(request.app.state, "terminal_auth_verifier", None)
    if callable(custom):
        res = custom(authorization)
        return await res if asyncio.iscoroutine(res) else res

    if not authorization or not authorization.lower().startswith("bearer "):
        return None
    jwt = authorization.split(" ", 1)[1].strip()
    if not jwt:
        return None

    key_hash = hashlib.sha256(jwt.encode("utf-8")).hexdigest()
    now = time.monotonic()
    cached = _jwt_cache.get(key_hash)
    if cached and now - cached[0] < _JWT_CACHE_TTL_S:
        _jwt_cache.move_to_end(key_hash)  # LRU: mark as recently used
        return dict(cached[1])
    # Expired entry — remove it
    _jwt_cache.pop(key_hash, None)

    settings = request.app.state.settings
    sb_url = str(getattr(settings, "supabase_url", "") or "").rstrip("/")
    sb_key = str(getattr(settings, "supabase_service_role_key", "") or "")
    if not sb_url or not sb_key:
        log.error("Terminal auth failed: SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY not configured")
        return None

    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            res = await client.get(
                f"{sb_url}/auth/v1/user",
                headers={"Authorization": f"Bearer {jwt}", "apikey": sb_key},
            )
        if res.status_code != 200:
            return None
        user = res.json()
        if not isinstance(user, dict) or not user.get("id"):
            return None
        # Evict oldest entries if cache is full
        while len(_jwt_cache) >= _JWT_CACHE_MAX:
            _jwt_cache.popitem(last=False)
        _jwt_cache[key_hash] = (now, user)
        return user
    except Exception as exc:
        log.warning("Supabase JWT verification error: %s", exc)
        return None


async def _load_owned_terminal_account(request: Request, user_id: str, terminal_account_id: str) -> dict[str, Any] | None:
    custom = getattr(request.app.state, "terminal_standalone_account_loader", None)
    if callable(custom):
        res = custom(user_id, terminal_account_id)
        return await res if asyncio.iscoroutine(res) else res

    settings = request.app.state.settings
    sb_url = str(getattr(settings, "supabase_url", "") or "").rstrip("/")
    sb_key = str(getattr(settings, "supabase_service_role_key", "") or "")
    if not sb_url or not sb_key:
        return None

    headers = {"apikey": sb_key, "Authorization": f"Bearer {sb_key}"}
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            res = await client.get(
                f"{sb_url}/rest/v1/terminal_accounts",
                params={
                    "select": "id,user_id,label,broker,server,login,account_type",
                    "id": f"eq.{terminal_account_id}",
                    "user_id": f"eq.{user_id}",
                    "limit": "1",
                },
                headers=headers,
            )
            if res.status_code != 200:
                return None
            rows = res.json()
            return dict(rows[0]) if rows else None
    except Exception as exc:
        log.warning("Failed loading terminal account %s: %s", terminal_account_id, exc)
        return None


async def _touch_terminal_account_connected(
    request: Request,
    terminal_account_id: str,
    *,
    has_saved_credentials: bool | None = None,
) -> None:
    if getattr(request.app.state, "terminal_standalone_account_loader", None):
        return
    settings = request.app.state.settings
    sb_url = str(getattr(settings, "supabase_url", "") or "").rstrip("/")
    sb_key = str(getattr(settings, "supabase_service_role_key", "") or "")
    if not sb_url or not sb_key:
        return
    now_iso = datetime.now(timezone.utc).isoformat()
    patch: dict[str, Any] = {"last_connected_at": now_iso, "updated_at": now_iso}
    if has_saved_credentials is not None:
        patch["has_saved_credentials"] = bool(has_saved_credentials)
    try:
        async with httpx.AsyncClient(timeout=6.0) as client:
            await client.patch(
                f"{sb_url}/rest/v1/terminal_accounts",
                params={"id": f"eq.{terminal_account_id}"},
                headers={
                    "apikey": sb_key,
                    "Authorization": f"Bearer {sb_key}",
                    "Content-Type": "application/json",
                    "Prefer": "return=minimal",
                },
                json=patch,
            )
    except Exception:
        pass


def _cred_encryption_key(request: Request) -> str:
    settings = request.app.state.settings
    return str(getattr(settings, "investor_cred_encryption_key", "") or "").strip()


async def _save_terminal_credential(
    request: Request,
    user_id: str,
    terminal_account_id: str,
    master_password: str,
) -> bool:
    custom = getattr(request.app.state, "terminal_credential_saver", None)
    if callable(custom):
        res = custom(user_id, terminal_account_id, master_password)
        return bool(await res if asyncio.iscoroutine(res) else res)

    enc_key = _cred_encryption_key(request)
    settings = request.app.state.settings
    sb_url = str(getattr(settings, "supabase_url", "") or "").rstrip("/")
    sb_key = str(getattr(settings, "supabase_service_role_key", "") or "")
    if not enc_key or not sb_url or not sb_key:
        return False

    from workers.crypto_helper import encrypt_secret

    password_enc = encrypt_secret(master_password, enc_key)
    now_iso = datetime.now(timezone.utc).isoformat()
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            res = await client.post(
                f"{sb_url}/rest/v1/terminal_account_credentials",
                params={"on_conflict": "terminal_account_id"},
                headers={
                    "apikey": sb_key,
                    "Authorization": f"Bearer {sb_key}",
                    "Content-Type": "application/json",
                    "Prefer": "resolution=merge-duplicates,return=minimal",
                },
                json={
                    "terminal_account_id": terminal_account_id,
                    "user_id": user_id,
                    "password_enc": password_enc,
                    "updated_at": now_iso,
                },
            )
            return res.status_code in (200, 201, 204)
    except Exception as exc:
        log.warning("Failed saving encrypted terminal credential for %s: %s", terminal_account_id, exc)
        return False


async def _load_terminal_credential(
    request: Request,
    user_id: str,
    terminal_account_id: str,
) -> str | None:
    custom = getattr(request.app.state, "terminal_credential_loader", None)
    if callable(custom):
        res = custom(user_id, terminal_account_id)
        return await res if asyncio.iscoroutine(res) else res

    enc_key = _cred_encryption_key(request)
    settings = request.app.state.settings
    sb_url = str(getattr(settings, "supabase_url", "") or "").rstrip("/")
    sb_key = str(getattr(settings, "supabase_service_role_key", "") or "")
    if not enc_key or not sb_url or not sb_key:
        return None

    from workers.crypto_helper import decrypt_secret

    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            res = await client.get(
                f"{sb_url}/rest/v1/terminal_account_credentials",
                params={
                    "select": "password_enc",
                    "terminal_account_id": f"eq.{terminal_account_id}",
                    "user_id": f"eq.{user_id}",
                    "limit": "1",
                },
                headers={"apikey": sb_key, "Authorization": f"Bearer {sb_key}"},
            )
            if res.status_code != 200:
                return None
            rows = res.json()
            if not rows or not rows[0].get("password_enc"):
                return None
            return decrypt_secret(str(rows[0]["password_enc"]), enc_key)
    except Exception as exc:
        log.warning("Failed loading encrypted terminal credential for %s: %s", terminal_account_id, exc)
        return None


async def _delete_terminal_credential(
    request: Request,
    user_id: str,
    terminal_account_id: str,
) -> bool:
    custom = getattr(request.app.state, "terminal_credential_deleter", None)
    if callable(custom):
        res = custom(user_id, terminal_account_id)
        return bool(await res if asyncio.iscoroutine(res) else res)

    settings = request.app.state.settings
    sb_url = str(getattr(settings, "supabase_url", "") or "").rstrip("/")
    sb_key = str(getattr(settings, "supabase_service_role_key", "") or "")
    if not sb_url or not sb_key:
        return False

    headers = {"apikey": sb_key, "Authorization": f"Bearer {sb_key}", "Prefer": "return=minimal"}
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            await client.delete(
                f"{sb_url}/rest/v1/terminal_account_credentials",
                params={"terminal_account_id": f"eq.{terminal_account_id}", "user_id": f"eq.{user_id}"},
                headers=headers,
            )
            await client.patch(
                f"{sb_url}/rest/v1/terminal_accounts",
                params={"id": f"eq.{terminal_account_id}", "user_id": f"eq.{user_id}"},
                headers={**headers, "Content-Type": "application/json"},
                json={"has_saved_credentials": False, "updated_at": datetime.now(timezone.utc).isoformat()},
            )
            return True
    except Exception as exc:
        log.warning("Failed deleting terminal credential for %s: %s", terminal_account_id, exc)
        return False


def _audit_account_fields(meta_account_id: Any) -> dict[str, Any]:
    raw = str(meta_account_id or "").strip()
    if raw.startswith("ta:"):
        return {"terminal_account_id": raw[3:]}
    if raw:
        return {"account_id": raw}
    return {}


async def _load_owned_account(request: Request, user_id: str, account_id: str) -> dict[str, Any] | None:
    custom = getattr(request.app.state, "terminal_account_loader", None)
    if callable(custom):
        res = custom(user_id, account_id)
        return await res if asyncio.iscoroutine(res) else res

    settings = request.app.state.settings
    sb_url = str(getattr(settings, "supabase_url", "") or "").rstrip("/")
    sb_key = str(getattr(settings, "supabase_service_role_key", "") or "")
    if not sb_url or not sb_key:
        return None

    headers = {"apikey": sb_key, "Authorization": f"Bearer {sb_key}"}
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            acc_res = await client.get(
                f"{sb_url}/rest/v1/trading_accounts",
                params={
                    "select": "id,user_id,name,platform,broker,mt_login,metaapi_server",
                    "id": f"eq.{account_id}",
                    "user_id": f"eq.{user_id}",
                    "limit": "1",
                },
                headers=headers,
            )
            if acc_res.status_code != 200:
                return None
            rows = acc_res.json()
            if not rows:
                return None
            acc = dict(rows[0])

            # Enrich login/server from investor_credentials if present (never reads password!)
            cred_res = await client.get(
                f"{sb_url}/rest/v1/investor_credentials",
                params={
                    "select": "login,broker_server",
                    "trading_account_id": f"eq.{account_id}",
                    "limit": "1",
                },
                headers=headers,
            )
            if cred_res.status_code == 200:
                crows = cred_res.json()
                if crows:
                    acc.setdefault("cred_login", crows[0].get("login"))
                    acc.setdefault("cred_server", crows[0].get("broker_server"))
            return acc
    except Exception as exc:
        log.warning("Failed loading trading account %s: %s", account_id, exc)
        return None


async def _record_execution_audit(request: Request, row: dict[str, Any]) -> None:
    custom = getattr(request.app.state, "terminal_audit_recorder", None)
    if callable(custom):
        res = custom(row)
        if asyncio.iscoroutine(res):
            await res
        return

    settings = request.app.state.settings
    sb_url = str(getattr(settings, "supabase_url", "") or "").rstrip("/")
    sb_key = str(getattr(settings, "supabase_service_role_key", "") or "")
    if not sb_url or not sb_key:
        return

    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            res = await client.post(
                f"{sb_url}/rest/v1/trade_executions",
                headers={
                    "apikey": sb_key,
                    "Authorization": f"Bearer {sb_key}",
                    "Content-Type": "application/json",
                    "Prefer": "resolution=ignore-duplicates,return=minimal",
                },
                json=[row],
            )
            if res.status_code >= 400:
                log.warning("trade_executions audit insert failed (%s): %s", res.status_code, res.text[:200])
    except Exception as exc:
        log.warning("trade_executions audit insert error: %s", exc)


async def _call_pool(
    app,
    method: str,
    path: str,
    *,
    params: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
    timeout: float = 40.0,
) -> tuple[int, dict[str, Any]]:
    custom = getattr(app.state, "terminal_pool_caller", None)
    if callable(custom):
        res = custom(method, path, params=params, json_body=json_body)
        return await res if asyncio.iscoroutine(res) else res

    url = f"{_pool_base(app)}{path}"
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            res = await client.request(
                method,
                url,
                params=params,
                json=json_body,
                headers=_pool_headers(app),
            )
        try:
            body = res.json()
        except Exception:
            body = {"error": res.text[:200] or f"Trade pool HTTP {res.status_code}"}
        return res.status_code, body
    except Exception as exc:
        detail = str(exc) or type(exc).__name__
        return 503, {"error": f"Trading pool unreachable ({detail})"}


def _strip_internal(data: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    if not isinstance(data, dict):
        return {}, {}
    meta = data.get("_session") if isinstance(data.get("_session"), dict) else {}
    clean = {k: v for k, v in data.items() if k != "_session"}
    return clean, meta


async def _notify_copy_daemon_handled(
    app,
    *,
    user_id: str,
    master_account_id: Any,
    action: str,
    master_ticket: Any,
    links: list[dict[str, Any]] | None = None,
    copier_account_ids: list[str] | None = None,
    sl: Any = None,
    tp: Any = None,
) -> None:
    """Inform the local 24/7 CopyMirrorDaemon of Desk-originated actions to prevent double-copying."""
    if not master_account_id or not master_ticket:
        return
    try:
        await _call_pool(
            app,
            "POST",
            "/copy/mark-handled",
            json_body={
                "user_id": str(user_id),
                "master_account_id": str(master_account_id),
                "action": action,
                "master_ticket": int(master_ticket),
                **({"links": links} if links else {}),
                **({"copier_account_ids": copier_account_ids} if copier_account_ids is not None else {}),
                **({"sl": sl} if sl is not None else {}),
                **({"tp": tp} if tp is not None else {}),
            },
            timeout=2.5,
        )
    except Exception:
        pass


async def _nudge_copy_daemon_sync(app, user_id: str) -> None:
    try:
        await _call_pool(
            app,
            "POST",
            "/copy/sync",
            json_body={"user_id": str(user_id)},
            timeout=2.5,
        )
    except Exception:
        pass


@router.options("/{full_path:path}")
async def terminal_options(request: Request, full_path: str):
    return Response(status_code=204, headers=_cors_headers(request))


@router.get("/health")
async def terminal_health(request: Request):
    headers = _cors_headers(request)
    status, body = await _call_pool(request.app, "GET", "/health", timeout=4.0)
    ok = status == 200 and bool(body.get("ok"))
    return JSONResponse(body, status_code=200 if ok else 503, headers=headers)


@router.post("/session/unlock")
async def unlock_session(
    request: Request,
    authorization: str | None = Header(default=None),
):
    headers = _cors_headers(request)
    user = await _verify_supabase_user(request, authorization)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401, headers=headers)

    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "Invalid JSON body"}, status_code=400, headers=headers)

    if not body.get("accepted_disclaimer"):
        return JSONResponse(
            {"error": "Please accept the live execution risk disclaimer before unlocking."},
            status_code=400,
            headers=headers,
        )

    terminal_account_id = str(body.get("terminal_account_id") or "").strip()
    account_id = str(body.get("account_id") or "").strip()
    master_password = str(body.get("master_password") or "")
    remember_credentials = bool(body.get("remember_credentials"))
    use_saved = bool(body.get("use_saved_credentials")) or (bool(terminal_account_id) and not master_password)
    provided_raw_password = bool(master_password)

    if not terminal_account_id and not account_id:
        return JSONResponse(
            {"error": "terminal_account_id is required"},
            status_code=400,
            headers=headers,
        )

    if not master_password:
        if terminal_account_id and use_saved:
            saved_pwd = await _load_terminal_credential(request, str(user["id"]), terminal_account_id)
            if not saved_pwd:
                return JSONResponse(
                    {"error": "No saved login found for this account. Enter your Master password to unlock."},
                    status_code=400,
                    headers=headers,
                )
            master_password = saved_pwd
        else:
            return JSONResponse(
                {"error": "terminal_account_id and master_password are required"},
                status_code=400,
                headers=headers,
            )

    if terminal_account_id:
        tacc = await _load_owned_terminal_account(request, str(user["id"]), terminal_account_id)
        if not tacc:
            return JSONResponse({"error": "Terminal trading account not found"}, status_code=404, headers=headers)
        raw_login = body.get("login") or tacc.get("login")
        raw_server = str(body.get("server") or tacc.get("server") or "").strip()
        account_label = tacc.get("label") or ""
        pool_account_ref = f"ta:{terminal_account_id}"
    else:
        acc = await _load_owned_account(request, str(user["id"]), account_id)
        if not acc:
            return JSONResponse({"error": "Trading account not found"}, status_code=404, headers=headers)

        platform = str(acc.get("platform") or "mt5").lower()
        if platform == "mt4":
            return JSONResponse(
                {"error": "Live Trading Terminal currently supports MetaTrader 5 accounts only."},
                status_code=400,
                headers=headers,
            )

        raw_login = body.get("login") or acc.get("cred_login") or acc.get("mt_login")
        raw_server = str(body.get("server") or acc.get("cred_server") or acc.get("metaapi_server") or "").strip()
        account_label = acc.get("name") or ""
        pool_account_ref = account_id

    try:
        login_int = int(str(raw_login).strip())
    except Exception:
        return JSONResponse(
            {"error": "A valid numeric MT5 login ID is required."},
            status_code=400,
            headers=headers,
        )
    if not raw_server:
        return JSONResponse(
            {"error": "MT5 broker server name is required."},
            status_code=400,
            headers=headers,
        )

    status, res_body = await _call_pool(
        request.app,
        "POST",
        "/sessions/unlock",
        json_body={
            "user_id": str(user["id"]),
            "account_id": pool_account_ref,
            "login": login_int,
            "password": master_password,
            "server": raw_server,
        },
        timeout=65.0,
    )
    if status == 200:
        res_body["account_name"] = account_label
        if "account" not in res_body and "account_info" in res_body:
            res_body["account"] = res_body["account_info"]
        if terminal_account_id:
            saved_ok: bool | None = None
            if remember_credentials and provided_raw_password:
                saved_ok = await _save_terminal_credential(
                    request, str(user["id"]), terminal_account_id, master_password
                )
                res_body["saved_credentials"] = saved_ok
            res_body["terminal_account_id"] = terminal_account_id
            await _touch_terminal_account_connected(
                request,
                terminal_account_id,
                has_saved_credentials=True if saved_ok else None,
            )
            if saved_ok:
                await _nudge_copy_daemon_sync(request.app, str(user["id"]))
    return JSONResponse(res_body, status_code=status, headers=headers)


@router.post("/session/keepalive")
async def keepalive_sessions(
    request: Request,
    authorization: str | None = Header(default=None),
):
    headers = _cors_headers(request)
    user = await _verify_supabase_user(request, authorization)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401, headers=headers)
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "Invalid JSON body"}, status_code=400, headers=headers)
    tokens = body.get("session_tokens") or []
    if not isinstance(tokens, list) or not tokens:
        return JSONResponse({"ok": True, "alive": [], "expired": []}, status_code=200, headers=headers)
    status, res_body = await _call_pool(
        request.app,
        "POST",
        "/sessions/keepalive",
        json_body={"user_id": str(user["id"]), "session_tokens": [str(t) for t in tokens[:128]]},
        timeout=8.0,
    )
    return JSONResponse(res_body, status_code=status, headers=headers)


@router.delete("/credentials/{terminal_account_id}")
async def forget_saved_credentials(
    terminal_account_id: str,
    request: Request,
    authorization: str | None = Header(default=None),
):
    headers = _cors_headers(request)
    user = await _verify_supabase_user(request, authorization)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401, headers=headers)
    tacc = await _load_owned_terminal_account(request, str(user["id"]), terminal_account_id)
    if not tacc:
        return JSONResponse({"error": "Terminal trading account not found"}, status_code=404, headers=headers)
    await _delete_terminal_credential(request, str(user["id"]), terminal_account_id)
    return JSONResponse({"ok": True, "terminal_account_id": terminal_account_id}, status_code=200, headers=headers)


@router.post("/session/lock")
async def lock_session(
    request: Request,
    authorization: str | None = Header(default=None),
    x_terminal_session: str | None = Header(default=None),
):
    headers = _cors_headers(request)
    user = await _verify_supabase_user(request, authorization)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401, headers=headers)
    if not x_terminal_session:
        return JSONResponse({"ok": True, "closed": False}, status_code=200, headers=headers)
    status, res_body = await _call_pool(
        request.app,
        "POST",
        f"/sessions/{x_terminal_session}/lock",
        params={"user_id": str(user["id"])},
        timeout=10.0,
    )
    return JSONResponse(res_body, status_code=status, headers=headers)


@router.get("/symbol-spec")
async def symbol_spec(
    request: Request,
    symbol: str = Query(""),
    authorization: str | None = Header(default=None),
    x_terminal_session: str | None = Header(default=None),
):
    headers = _cors_headers(request)
    user = await _verify_supabase_user(request, authorization)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401, headers=headers)
    if not x_terminal_session:
        return JSONResponse({"error": "Trading session is locked"}, status_code=401, headers=headers)
    status, raw = await _call_pool(
        request.app,
        "GET",
        f"/sessions/{x_terminal_session}/symbol-spec",
        params={"symbol": symbol, "user_id": str(user["id"])},
        timeout=12.0,
    )
    clean, _ = _strip_internal(raw)
    return JSONResponse(clean, status_code=status, headers=headers)


@router.post("/orders")
async def place_order(
    request: Request,
    authorization: str | None = Header(default=None),
    x_terminal_session: str | None = Header(default=None),
):
    headers = _cors_headers(request)
    user = await _verify_supabase_user(request, authorization)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401, headers=headers)
    if not x_terminal_session:
        return JSONResponse({"error": "Trading session is locked"}, status_code=401, headers=headers)

    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "Invalid JSON body"}, status_code=400, headers=headers)

    cid = str(body.get("client_order_id") or "").strip() or str(uuid.uuid4())
    symbol = str(body.get("symbol") or "").strip().upper()
    side = str(body.get("side") or "").strip().lower()
    order_type = str(body.get("order_type") or "market").strip().lower()
    setup_tag = str(body.get("setup_tag") or "").strip()[:80] or None
    pre_trade_note = str(body.get("pre_trade_note") or "").strip()[:500] or None

    worker_payload = {
        "client_order_id": cid,
        "symbol": symbol,
        "side": side,
        "order_type": order_type,
        "volume": body.get("volume"),
        "price": body.get("price"),
        "sl": body.get("sl"),
        "tp": body.get("tp"),
        "deviation": body.get("deviation", 20),
        "comment": f"FD:{setup_tag}"[:31] if setup_tag else "FinhubDesk",
    }

    status, raw = await _call_pool(
        request.app,
        "POST",
        f"/sessions/{x_terminal_session}/orders",
        params={"user_id": str(user["id"])},
        json_body=worker_payload,
        timeout=25.0,
    )
    clean, meta = _strip_internal(raw)

    if meta.get("account_id") and clean.get("ok") and clean.get("mt5_ticket"):
        managed_list = body.get("desk_managed_copiers")
        if isinstance(managed_list, list):
            if managed_list:
                await _notify_copy_daemon_handled(
                    request.app,
                    user_id=str(user["id"]),
                    master_account_id=meta["account_id"],
                    action="open",
                    master_ticket=clean["mt5_ticket"],
                    copier_account_ids=[str(c) for c in managed_list if c],
                )
        elif body.get("desk_managed_copy"):
            await _notify_copy_daemon_handled(
                request.app,
                user_id=str(user["id"]),
                master_account_id=meta["account_id"],
                action="open",
                master_ticket=clean["mt5_ticket"],
            )

    if meta.get("account_id") and not clean.get("deduplicated"):
        await _record_execution_audit(
            request,
            {
                "user_id": str(user["id"]),
                **_audit_account_fields(meta["account_id"]),
                "client_order_id": cid,
                "action": "place_order",
                "symbol": symbol or str(clean.get("broker_symbol") or "UNKNOWN"),
                "broker_symbol": clean.get("broker_symbol"),
                "side": side if side in ("buy", "sell") else None,
                "order_type": order_type
                if order_type in ("market", "buy_limit", "sell_limit", "buy_stop", "sell_stop")
                else None,
                "volume": clean.get("volume"),
                "requested_price": clean.get("requested_price"),
                "filled_price": clean.get("filled_price"),
                "sl": clean.get("sl"),
                "tp": clean.get("tp"),
                "mt5_ticket": clean.get("mt5_ticket"),
                "mt5_retcode": clean.get("mt5_retcode"),
                "status": clean.get("status")
                if clean.get("status") in ("filled", "placed", "rejected", "error")
                else ("filled" if clean.get("ok") else "error"),
                "error": clean.get("error"),
                "setup_tag": setup_tag,
                "pre_trade_note": pre_trade_note,
            },
        )

    return JSONResponse(clean, status_code=status, headers=headers)


@router.patch("/positions/{ticket}")
async def modify_position(
    ticket: int,
    request: Request,
    authorization: str | None = Header(default=None),
    x_terminal_session: str | None = Header(default=None),
):
    headers = _cors_headers(request)
    user = await _verify_supabase_user(request, authorization)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401, headers=headers)
    if not x_terminal_session:
        return JSONResponse({"error": "Trading session is locked"}, status_code=401, headers=headers)

    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "Invalid JSON body"}, status_code=400, headers=headers)

    cid = str(body.get("client_order_id") or "").strip() or f"mod-{ticket}-{uuid.uuid4().hex[:12]}"
    status, raw = await _call_pool(
        request.app,
        "PATCH",
        f"/sessions/{x_terminal_session}/positions/{ticket}",
        params={"user_id": str(user["id"])},
        json_body={"sl": body.get("sl"), "tp": body.get("tp")},
        timeout=20.0,
    )
    clean, meta = _strip_internal(raw)
    if meta.get("account_id") and clean.get("ok"):
        managed_list = body.get("desk_managed_copiers")
        if isinstance(managed_list, list):
            if managed_list:
                await _notify_copy_daemon_handled(
                    request.app,
                    user_id=str(user["id"]),
                    master_account_id=meta["account_id"],
                    action="modify",
                    master_ticket=ticket,
                    copier_account_ids=[str(c) for c in managed_list if c],
                    sl=body.get("sl"),
                    tp=body.get("tp"),
                )
        else:
            await _notify_copy_daemon_handled(
                request.app,
                user_id=str(user["id"]),
                master_account_id=meta["account_id"],
                action="modify",
                master_ticket=ticket,
                sl=body.get("sl"),
                tp=body.get("tp"),
            )
    if meta.get("account_id"):
        await _record_execution_audit(
            request,
            {
                "user_id": str(user["id"]),
                **_audit_account_fields(meta["account_id"]),
                "client_order_id": cid,
                "action": "modify_position",
                "symbol": str(clean.get("broker_symbol") or "UNKNOWN"),
                "broker_symbol": clean.get("broker_symbol"),
                "sl": clean.get("sl"),
                "tp": clean.get("tp"),
                "mt5_ticket": ticket,
                "mt5_retcode": clean.get("mt5_retcode"),
                "status": "modified" if clean.get("ok") else "rejected",
                "error": clean.get("error"),
            },
        )
    return JSONResponse(clean, status_code=status, headers=headers)


@router.post("/positions/{ticket}/close")
async def close_position(
    ticket: int,
    request: Request,
    authorization: str | None = Header(default=None),
    x_terminal_session: str | None = Header(default=None),
):
    headers = _cors_headers(request)
    user = await _verify_supabase_user(request, authorization)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401, headers=headers)
    if not x_terminal_session:
        return JSONResponse({"error": "Trading session is locked"}, status_code=401, headers=headers)

    try:
        body = await request.json()
    except Exception:
        body = {}

    cid = str(body.get("client_order_id") or "").strip() or f"cls-{ticket}-{uuid.uuid4().hex[:12]}"
    payload: dict[str, Any] = {"client_order_id": cid}
    if body.get("volume") is not None:
        payload["volume"] = body.get("volume")

    status, raw = await _call_pool(
        request.app,
        "POST",
        f"/sessions/{x_terminal_session}/positions/{ticket}/close",
        params={"user_id": str(user["id"])},
        json_body=payload,
        timeout=25.0,
    )
    clean, meta = _strip_internal(raw)
    if meta.get("account_id") and clean.get("ok"):
        managed_list = body.get("desk_managed_copiers")
        if isinstance(managed_list, list):
            if managed_list:
                await _notify_copy_daemon_handled(
                    request.app,
                    user_id=str(user["id"]),
                    master_account_id=meta["account_id"],
                    action="close",
                    master_ticket=ticket,
                    copier_account_ids=[str(c) for c in managed_list if c],
                )
        else:
            await _notify_copy_daemon_handled(
                request.app,
                user_id=str(user["id"]),
                master_account_id=meta["account_id"],
                action="close",
                master_ticket=ticket,
            )
    if meta.get("account_id") and not clean.get("deduplicated"):
        await _record_execution_audit(
            request,
            {
                "user_id": str(user["id"]),
                **_audit_account_fields(meta["account_id"]),
                "client_order_id": cid,
                "action": "close_position",
                "symbol": str(clean.get("broker_symbol") or "UNKNOWN"),
                "broker_symbol": clean.get("broker_symbol"),
                "side": clean.get("side") if clean.get("side") in ("buy", "sell") else None,
                "volume": clean.get("volume"),
                "requested_price": clean.get("requested_price"),
                "filled_price": clean.get("filled_price"),
                "mt5_ticket": ticket,
                "mt5_retcode": clean.get("mt5_retcode"),
                "status": "closed" if clean.get("ok") else "rejected",
                "error": clean.get("error"),
            },
        )
    return JSONResponse(clean, status_code=status, headers=headers)


@router.delete("/orders/{ticket}")
async def cancel_order(
    ticket: int,
    request: Request,
    desk_managed_copiers: str | None = Query(default=None),
    authorization: str | None = Header(default=None),
    x_terminal_session: str | None = Header(default=None),
):
    headers = _cors_headers(request)
    user = await _verify_supabase_user(request, authorization)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401, headers=headers)
    if not x_terminal_session:
        return JSONResponse({"error": "Trading session is locked"}, status_code=401, headers=headers)

    cid = f"cxl-{ticket}-{uuid.uuid4().hex[:12]}"
    status, raw = await _call_pool(
        request.app,
        "DELETE",
        f"/sessions/{x_terminal_session}/orders/{ticket}",
        params={"user_id": str(user["id"])},
        timeout=20.0,
    )
    clean, meta = _strip_internal(raw)
    if meta.get("account_id") and clean.get("ok"):
        if desk_managed_copiers is None:
            await _notify_copy_daemon_handled(
                request.app,
                user_id=str(user["id"]),
                master_account_id=meta["account_id"],
                action="cancel",
                master_ticket=ticket,
            )
        elif desk_managed_copiers != "none":
            managed_ids = [c.strip() for c in desk_managed_copiers.split(",") if c.strip()]
            if managed_ids:
                await _notify_copy_daemon_handled(
                    request.app,
                    user_id=str(user["id"]),
                    master_account_id=meta["account_id"],
                    action="cancel",
                    master_ticket=ticket,
                    copier_account_ids=managed_ids,
                )
    if meta.get("account_id"):
        await _record_execution_audit(
            request,
            {
                "user_id": str(user["id"]),
                **_audit_account_fields(meta["account_id"]),
                "client_order_id": cid,
                "action": "cancel_order",
                "symbol": str(clean.get("broker_symbol") or "UNKNOWN"),
                "broker_symbol": clean.get("broker_symbol"),
                "mt5_ticket": ticket,
                "mt5_retcode": clean.get("mt5_retcode"),
                "status": "canceled" if clean.get("ok") else "rejected",
                "error": clean.get("error"),
            },
        )
    return JSONResponse(clean, status_code=status, headers=headers)


@router.post("/copy/orders")
async def place_copy_orders(
    request: Request,
    authorization: str | None = Header(default=None),
):
    """Single-hop parallel fan-out: execute Master + all Copier orders concurrently over 127.0.0.1."""
    headers = _cors_headers(request)
    user = await _verify_supabase_user(request, authorization)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401, headers=headers)

    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "Invalid JSON body"}, status_code=400, headers=headers)

    master_token = str(body.get("master_session_token") or "").strip()
    master_order = body.get("master_order")
    copier_legs = body.get("copiers") or []
    if not master_token or not isinstance(master_order, dict):
        return JSONResponse(
            {"error": "master_session_token and master_order are required"},
            status_code=400,
            headers=headers,
        )

    user_id = str(user["id"])

    async def _send_leg(session_token: str, order_body: dict[str, Any], *, route_id: str | None = None) -> dict[str, Any]:
        cid = str(order_body.get("client_order_id") or "").strip() or str(uuid.uuid4())
        symbol = str(order_body.get("symbol") or "").strip().upper()
        side = str(order_body.get("side") or "").strip().lower()
        order_type = str(order_body.get("order_type") or "market").strip().lower()
        setup_tag = str(order_body.get("setup_tag") or "").strip()[:80] or None
        worker_payload = {
            "client_order_id": cid,
            "symbol": symbol,
            "side": side,
            "order_type": order_type,
            "volume": order_body.get("volume"),
            "price": order_body.get("price"),
            "sl": order_body.get("sl"),
            "tp": order_body.get("tp"),
            "deviation": order_body.get("deviation", 20),
            "comment": f"FD:{setup_tag}"[:31] if setup_tag else "FinhubDesk",
        }
        status, raw = await _call_pool(
            request.app,
            "POST",
            f"/sessions/{session_token}/orders",
            params={"user_id": user_id},
            json_body=worker_payload,
            timeout=25.0,
        )
        clean, meta = _strip_internal(raw)
        if meta.get("account_id") and not clean.get("deduplicated"):
            await _record_execution_audit(
                request,
                {
                    "user_id": user_id,
                    **_audit_account_fields(meta["account_id"]),
                    "client_order_id": cid,
                    "action": "place_order",
                    "symbol": symbol or str(clean.get("broker_symbol") or "UNKNOWN"),
                    "broker_symbol": clean.get("broker_symbol"),
                    "side": side if side in ("buy", "sell") else None,
                    "order_type": order_type
                    if order_type in ("market", "buy_limit", "sell_limit", "buy_stop", "sell_stop")
                    else None,
                    "volume": clean.get("volume"),
                    "requested_price": clean.get("requested_price"),
                    "filled_price": clean.get("filled_price"),
                    "sl": clean.get("sl"),
                    "tp": clean.get("tp"),
                    "mt5_ticket": clean.get("mt5_ticket"),
                    "mt5_retcode": clean.get("mt5_retcode"),
                    "status": clean.get("status")
                    if clean.get("status") in ("filled", "placed", "rejected", "error")
                    else ("filled" if clean.get("ok") else "error"),
                    "error": clean.get("error"),
                    "setup_tag": setup_tag,
                },
            )
        return {
            **clean,
            "http_status": status,
            "_account_id": meta.get("account_id"),
            **({"route_id": route_id} if route_id else {}),
        }

    tasks = [_send_leg(master_token, master_order)]
    for leg in copier_legs[:100]:
        if not isinstance(leg, dict):
            continue
        c_tok = str(leg.get("session_token") or "").strip()
        c_ord = leg.get("order")
        if c_tok and isinstance(c_ord, dict):
            tasks.append(_send_leg(c_tok, c_ord, route_id=str(leg.get("route_id") or "")))

    results = await asyncio.gather(*tasks, return_exceptions=True)
    raw_master = results[0] if not isinstance(results[0], Exception) else {"ok": False, "error": str(results[0]), "http_status": 502}
    raw_copiers = [
        (r if not isinstance(r, Exception) else {"ok": False, "error": str(r), "http_status": 502})
        for r in results[1:]
    ]

    # Register Master ticket + copier legs with the 24/7 CopyMirrorDaemon so it never double-copies
    # and can mirror subsequent SL/TP edits or closes made later from MT5 mobile!
    master_acc_ref = raw_master.get("_account_id")
    master_ticket = raw_master.get("mt5_ticket")
    if raw_master.get("ok") and master_acc_ref and master_ticket:
        clean_master_id = str(master_acc_ref)[3:] if str(master_acc_ref).startswith("ta:") else str(master_acc_ref)
        daemon_links = []
        attempted_copier_ids: list[str] = []
        for leg in raw_copiers:
            c_acc = leg.get("_account_id")
            if c_acc:
                clean_c_id = str(c_acc)[3:] if str(c_acc).startswith("ta:") else str(c_acc)
                if clean_c_id not in attempted_copier_ids:
                    attempted_copier_ids.append(clean_c_id)
            c_tkt = leg.get("mt5_ticket")
            if leg.get("ok") and c_acc and c_tkt:
                clean_c_id = str(c_acc)[3:] if str(c_acc).startswith("ta:") else str(c_acc)
                daemon_links.append(
                    {
                        "user_id": user_id,
                        "route_id": leg.get("route_id") or None,
                        "master_account_id": clean_master_id,
                        "copier_account_id": clean_c_id,
                        "master_ticket": int(master_ticket),
                        "copier_ticket": int(c_tkt),
                        "symbol": str(leg.get("broker_symbol") or master_order.get("symbol") or ""),
                        "side": str(master_order.get("side") or "buy"),
                        "order_type": str(master_order.get("order_type") or "market"),
                        "master_volume": float(raw_master.get("volume") or master_order.get("volume") or 0),
                        "copier_volume": float(leg.get("volume") or 0),
                        "status": "open",
                    }
                )
        await _notify_copy_daemon_handled(
            request.app,
            user_id=user_id,
            master_account_id=master_acc_ref,
            action="open",
            master_ticket=master_ticket,
            links=daemon_links,
            copier_account_ids=attempted_copier_ids,
        )

    master_res = {k: v for k, v in raw_master.items() if k != "_account_id"}
    copier_res = [{k: v for k, v in r.items() if k != "_account_id"} for r in raw_copiers]
    master_status = int(master_res.get("http_status") or (200 if master_res.get("ok") else 422))
    return JSONResponse(
        {
            "ok": bool(master_res.get("ok")),
            "master": master_res,
            "copiers": copier_res,
        },
        status_code=200 if master_res.get("ok") else master_status,
        headers=headers,
    )


@router.get("/copy/status")
async def get_copy_mirror_status(
    request: Request,
    authorization: str | None = Header(default=None),
):
    headers = _cors_headers(request)
    user = await _verify_supabase_user(request, authorization)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401, headers=headers)
    status, body = await _call_pool(
        request.app,
        "GET",
        "/copy/status",
        params={"user_id": str(user["id"])},
        timeout=6.0,
    )
    return JSONResponse(body, status_code=status, headers=headers)


@router.post("/copy/sync")
async def trigger_copy_mirror_sync(
    request: Request,
    authorization: str | None = Header(default=None),
):
    headers = _cors_headers(request)
    user = await _verify_supabase_user(request, authorization)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401, headers=headers)
    status, body = await _call_pool(
        request.app,
        "POST",
        "/copy/sync",
        json_body={"user_id": str(user["id"])},
        timeout=6.0,
    )
    return JSONResponse(body, status_code=status, headers=headers)


@router.websocket("/ws")
async def terminal_ws(websocket: WebSocket):
    origin = websocket.headers.get("origin", "")
    allowed = _allowed_origins(websocket.app.state.settings)
    if not _origin_allowed(origin, allowed):
        await websocket.close(code=1008)
        return

    token = str(websocket.query_params.get("token") or "").strip()
    active_symbol = str(websocket.query_params.get("symbol") or "").strip().upper() or None
    if not token:
        await websocket.close(code=4401)
        return

    await websocket.accept()
    refresh_event = asyncio.Event()
    refresh_event.set()
    stop_event = asyncio.Event()

    async def _recv_loop() -> None:
        nonlocal active_symbol
        try:
            while not stop_event.is_set():
                raw = await websocket.receive_text()
                try:
                    msg = json.loads(raw)
                except Exception:
                    continue
                if not isinstance(msg, dict):
                    continue
                mtype = msg.get("type")
                if mtype == "symbol":
                    sym = str(msg.get("symbol") or "").strip().upper()
                    active_symbol = sym or None
                    refresh_event.set()
                elif mtype == "refresh":
                    refresh_event.set()
        except WebSocketDisconnect:
            stop_event.set()
        except Exception:
            stop_event.set()

    recv_task = asyncio.create_task(_recv_loop())
    try:
        while not stop_event.is_set():
            status, raw = await _call_pool(
                websocket.app,
                "GET",
                f"/sessions/{token}/snapshot",
                params={"symbol": active_symbol} if active_symbol else None,
                timeout=8.0,
            )
            clean, _ = _strip_internal(raw)
            if status == 401:
                await websocket.send_text(
                    json.dumps(
                        {
                            "type": "session_expired",
                            "message": clean.get("error") or "Trading session expired",
                        }
                    )
                )
                await websocket.close(code=4401)
                break
            if status == 200:
                await websocket.send_text(
                    json.dumps({"type": "snapshot", **clean}, separators=(",", ":"))
                )
            else:
                await websocket.send_text(
                    json.dumps(
                        {
                            "type": "error",
                            "message": clean.get("error") or f"Snapshot failed ({status})",
                            "time": datetime.now(timezone.utc).isoformat(),
                        }
                    )
                )

            refresh_event.clear()
            try:
                await asyncio.wait_for(refresh_event.wait(), timeout=0.45)
            except asyncio.TimeoutError:
                pass
    except WebSocketDisconnect:
        pass
    finally:
        stop_event.set()
        recv_task.cancel()
        try:
            await recv_task
        except Exception:
            pass
