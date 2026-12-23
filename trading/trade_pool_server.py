"""Isolated Interactive Session-1 Trade Pool Manager (127.0.0.1:8790).

Manages a pool of dedicated portable MT5 trade terminals (C:\\finhubkh\\mt5-trade-1..4),
spawning one isolated session_worker subprocess per unlocked trader session.
Master passwords live ONLY in child process RAM and are never stored on disk, Redis, or logs.
"""

from __future__ import annotations

import atexit
import json
import logging
import os
import queue
import secrets
import subprocess
import sys
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import httpx
from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse

log = logging.getLogger("mt5_trade_pool")

DEFAULT_TRADE_SLOTS = [
    r"C:\finhubkh\mt5-trade-1\terminal64.exe",
    r"C:\finhubkh\mt5-trade-2\terminal64.exe",
    r"C:\finhubkh\mt5-trade-3\terminal64.exe",
    r"C:\finhubkh\mt5-trade-4\terminal64.exe",
]
DEFAULT_BASE_PORT = 8811
DEFAULT_IDLE_TIMEOUT_S = 43200  # 12 hours (covers full trading day; keepalive extends further)
MAX_MUTATIONS_PER_SECOND = 5


@dataclass
class TradeSession:
    session_token: str
    user_id: str
    account_id: str
    login: int
    server: str
    slot_index: int
    terminal_path: str
    port: int
    worker_secret: str
    account_info: dict[str, Any]
    process: Any = None
    created_at: float = field(default_factory=time.monotonic)
    last_active: float = field(default_factory=time.monotonic)
    mutation_timestamps: list[float] = field(default_factory=list)


class TradePoolManager:
    """Thread-safe pool leasing isolated MT5 worker subprocesses for active trading sessions."""

    def __init__(
        self,
        *,
        slot_paths: list[str] | None = None,
        base_port: int = DEFAULT_BASE_PORT,
        idle_timeout_s: int = DEFAULT_IDLE_TIMEOUT_S,
        python_executable: str | None = None,
        spawn_worker_fn: Callable[..., tuple[Any, dict[str, Any]]] | None = None,
        forward_fn: Callable[..., tuple[int, dict[str, Any]]] | None = None,
    ) -> None:
        self.slot_paths = list(slot_paths or DEFAULT_TRADE_SLOTS)
        self.base_port = int(base_port)
        self.idle_timeout_s = int(idle_timeout_s)
        self.python_executable = python_executable or sys.executable
        self._spawn_worker_fn = spawn_worker_fn or self._default_spawn_worker
        self._forward_fn = forward_fn or self._default_forward

        self._lock = threading.RLock()
        self._sessions: dict[str, TradeSession] = {}  # session_token -> TradeSession
        self._by_owner: dict[tuple[str, str], str] = {}  # (user_id, account_id) -> session_token
        self._used_slots: set[int] = set()

        self._stop_reaper = threading.Event()
        self._reaper_thread: threading.Thread | None = None

    def start_reaper(self) -> None:
        if self._reaper_thread and self._reaper_thread.is_alive():
            return
        self._stop_reaper.clear()
        self._reaper_thread = threading.Thread(target=self._reaper_loop, name="trade-pool-reaper", daemon=True)
        self._reaper_thread.start()

    def stop_all(self) -> None:
        self._stop_reaper.set()
        with self._lock:
            tokens = list(self._sessions.keys())
        for tok in tokens:
            self.lock_session(tok)

    def _reaper_loop(self) -> None:
        while not self._stop_reaper.wait(30.0):
            try:
                self.reap_idle_sessions()
            except Exception as exc:
                log.warning("Trade pool reaper error: %s", exc)

    def reap_idle_sessions(self, now: float | None = None) -> int:
        ts = time.monotonic() if now is None else now
        expired: list[str] = []
        with self._lock:
            for tok, sess in self._sessions.items():
                dead = sess.process is not None and sess.process.poll() is not None
                idle = (ts - sess.last_active) > self.idle_timeout_s
                if dead or idle:
                    expired.append(tok)
        for tok in expired:
            log.info("Closing idle/dead trade session %s...", tok[:8])
            self.lock_session(tok)
        return len(expired)

    def health(self) -> dict[str, Any]:
        self.reap_idle_sessions()
        with self._lock:
            active = len(self._sessions)
            total = len(self.slot_paths)
        return {
            "ok": total > 0,
            "service": "finhubkh-mt5-trade-pool",
            "active_sessions": active,
            "available_slots": max(0, total - active),
            "max_slots": total,
            "idle_timeout_s": self.idle_timeout_s,
            "time": datetime.now(timezone.utc).isoformat(),
        }

    def _pick_free_slot(self) -> int | None:
        for idx in range(len(self.slot_paths)):
            if idx not in self._used_slots:
                return idx
        return None

    def _default_spawn_worker(
        self,
        *,
        port: int,
        terminal_path: str,
        login: int,
        password: str,
        server: str,
        worker_secret: str,
    ) -> tuple[subprocess.Popen, dict[str, Any]]:
        repo_root = str(Path(__file__).resolve().parent.parent)
        cmd = [self.python_executable, "-m", "trading.session_worker", "--port", str(port)]
        proc = subprocess.Popen(
            cmd,
            cwd=repo_root,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        startup_payload = json.dumps(
            {
                "terminal_path": terminal_path,
                "login": login,
                "password": password,
                "server": server,
                "worker_secret": worker_secret,
                "init_timeout_ms": 25000,
            }
        )
        assert proc.stdin is not None
        proc.stdin.write(startup_payload + "\n")
        proc.stdin.flush()
        proc.stdin.close()

        # Read the single JSON ready line on stdout with a strict non-blocking timeout (45s)
        out_q: queue.Queue[str] = queue.Queue(maxsize=1)

        def _read_ready() -> None:
            try:
                assert proc.stdout is not None
                out_q.put(proc.stdout.readline() or "")
            except Exception:
                out_q.put("")

        reader = threading.Thread(target=_read_ready, daemon=True)
        reader.start()
        try:
            ready_line = out_q.get(timeout=45.0).strip()
            timed_out = False
        except queue.Empty:
            ready_line = ""
            timed_out = True

        if not ready_line:
            err_msg = ""
            if not timed_out:
                try:
                    proc.wait(timeout=3.0)
                except Exception:
                    pass
                if proc.stderr is not None:
                    try:
                        raw_err = proc.stderr.read().strip()
                        for ln in reversed(raw_err.splitlines()):
                            ln = ln.strip()
                            if ln.startswith("{") and "startup_error" in ln:
                                err_msg = json.loads(ln).get("startup_error") or ""
                                break
                        if not err_msg and raw_err:
                            err_msg = raw_err.splitlines()[-1][:240]
                    except Exception:
                        pass
            try:
                proc.terminate()
                proc.wait(timeout=3.0)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
            from trading.session_worker import _kill_slot_terminal, _prepare_slot_config

            _kill_slot_terminal(terminal_path)
            _prepare_slot_config(terminal_path)
            raise RuntimeError(
                err_msg
                or (
                    f"Timed out connecting to {server}. Check your exact MT5 server name, login ID, and Master password."
                    if timed_out
                    else "MT5 trade worker failed to start"
                )
            )

        info = json.loads(ready_line)
        if not info.get("ready"):
            raise RuntimeError(str(info.get("error") or "MT5 trade worker did not become ready"))
        return proc, dict(info.get("account") or {})

    def _default_forward(
        self,
        sess: TradeSession,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        timeout: float = 20.0,
    ) -> tuple[int, dict[str, Any]]:
        url = f"http://127.0.0.1:{sess.port}{path}"
        headers = {"X-Worker-Token": sess.worker_secret}
        with httpx.Client(timeout=timeout) as client:
            res = client.request(method, url, params=params, json=json_body, headers=headers)
        try:
            body = res.json()
        except Exception:
            body = {"error": res.text[:240] or f"Worker HTTP {res.status_code}"}
        return res.status_code, body

    def unlock_session(
        self,
        *,
        user_id: str,
        account_id: str,
        login: int,
        password: str,
        server: str,
    ) -> TradeSession:
        owner_key = (str(user_id), str(account_id))
        # Replace any existing session for the same user+account first
        with self._lock:
            existing_tok = self._by_owner.get(owner_key)
        if existing_tok:
            self.lock_session(existing_tok)

        self.reap_idle_sessions()

        with self._lock:
            slot_idx = self._pick_free_slot()
            if slot_idx is None:
                raise OverflowError(
                    "All live trading terminal slots are currently busy. Please wait a moment and try again."
                )
            self._used_slots.add(slot_idx)
            terminal_path = self.slot_paths[slot_idx]
            port = self.base_port + slot_idx

        worker_secret = secrets.token_urlsafe(24)
        session_token = secrets.token_urlsafe(32)
        try:
            proc, account_info = self._spawn_worker_fn(
                port=port,
                terminal_path=terminal_path,
                login=int(login),
                password=str(password),
                server=str(server),
                worker_secret=worker_secret,
            )
        except Exception:
            with self._lock:
                self._used_slots.discard(slot_idx)
            raise

        sess = TradeSession(
            session_token=session_token,
            user_id=str(user_id),
            account_id=str(account_id),
            login=int(login),
            server=str(server),
            slot_index=slot_idx,
            terminal_path=terminal_path,
            port=port,
            worker_secret=worker_secret,
            account_info=account_info,
            process=proc,
        )
        with self._lock:
            self._sessions[session_token] = sess
            self._by_owner[owner_key] = session_token
        return sess

    def get_session(self, session_token: str, *, user_id: str | None = None, touch: bool = True) -> TradeSession:
        with self._lock:
            sess = self._sessions.get(session_token)
            if sess is None:
                raise KeyError("Trading session expired or locked. Please unlock again.")
            if user_id is not None and sess.user_id != str(user_id):
                raise PermissionError("Session does not belong to this user")
            if sess.process is not None and sess.process.poll() is not None:
                # Worker crashed — clean up immediately
                self._cleanup_locked(session_token)
                raise KeyError("Trading session worker disconnected. Please unlock again.")
            if touch:
                sess.last_active = time.monotonic()
            return sess

    def _cleanup_locked(self, session_token: str) -> TradeSession | None:
        sess = self._sessions.pop(session_token, None)
        if sess is None:
            return None
        owner_key = (sess.user_id, sess.account_id)
        if self._by_owner.get(owner_key) == session_token:
            self._by_owner.pop(owner_key, None)
        self._used_slots.discard(sess.slot_index)
        return sess

    def lock_session(self, session_token: str, *, user_id: str | None = None) -> bool:
        with self._lock:
            sess = self._sessions.get(session_token)
            if sess is None:
                return False
            if user_id is not None and sess.user_id != str(user_id):
                raise PermissionError("Session does not belong to this user")
            self._cleanup_locked(session_token)

        proc = sess.process
        if proc is not None and proc.poll() is None:
            try:
                proc.terminate()
                proc.wait(timeout=5.0)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
        if self._spawn_worker_fn == self._default_spawn_worker and sess.terminal_path:
            from trading.session_worker import _kill_slot_terminal, _prepare_slot_config

            _kill_slot_terminal(sess.terminal_path)
            _prepare_slot_config(sess.terminal_path)
        return True

    def touch_sessions(self, session_tokens: list[str], *, user_id: str) -> dict[str, list[str]]:
        """Refresh last_active on all still-alive tokens owned by user_id."""
        alive: list[str] = []
        expired: list[str] = []
        for tok in session_tokens:
            clean = str(tok or "").strip()
            if not clean:
                continue
            try:
                self.get_session(clean, user_id=user_id, touch=True)
                alive.append(clean)
            except (KeyError, PermissionError):
                expired.append(clean)
        return {"alive": alive, "expired": expired}

    def forward(
        self,
        session_token: str,
        method: str,
        path: str,
        *,
        user_id: str | None = None,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        is_mutation: bool = False,
    ) -> tuple[int, dict[str, Any], TradeSession]:
        sess = self.get_session(session_token, user_id=user_id, touch=True)
        if is_mutation:
            now = time.monotonic()
            with self._lock:
                sess.mutation_timestamps = [t for t in sess.mutation_timestamps if now - t < 1.0]
                if len(sess.mutation_timestamps) >= MAX_MUTATIONS_PER_SECOND:
                    return 429, {"ok": False, "error": "Too many order actions per second. Slow down slightly."}, sess
                sess.mutation_timestamps.append(now)
        status, body = self._forward_fn(sess, method, path, params=params, json_body=json_body)
        return status, body, sess


def create_pool_app(manager: TradePoolManager, pool_secret: str = "") -> FastAPI:
    def _auth(token: str | None) -> None:
        if pool_secret and token != pool_secret:
            raise HTTPException(status_code=401, detail="Unauthorized pool call")

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        manager.start_reaper()
        yield
        manager.stop_all()

    app = FastAPI(title="finhubkh-mt5-trade-pool", lifespan=lifespan)

    @app.get("/health")
    def health():
        return manager.health()

    @app.post("/sessions/unlock")
    def unlock(body: dict[str, Any], x_pool_token: str | None = Header(default=None)):
        _auth(x_pool_token)
        try:
            sess = manager.unlock_session(
                user_id=str(body["user_id"]),
                account_id=str(body["account_id"]),
                login=int(body["login"]),
                password=str(body["password"]),
                server=str(body["server"]),
            )
            return {
                "session_token": sess.session_token,
                "expires_in_s": manager.idle_timeout_s,
                "account_id": sess.account_id,
                "account": sess.account_info,
                "account_info": sess.account_info,
            }
        except OverflowError as exc:
            return JSONResponse({"error": str(exc)}, status_code=503)
        except (KeyError, ValueError) as exc:
            return JSONResponse({"error": f"Invalid unlock request: {exc}"}, status_code=400)
        except Exception as exc:
            return JSONResponse({"error": str(exc)}, status_code=401)

    @app.post("/sessions/keepalive")
    def keepalive(
        body: dict[str, Any],
        x_pool_token: str | None = Header(default=None),
    ):
        _auth(x_pool_token)
        user_id = str(body.get("user_id") or "").strip()
        tokens = body.get("session_tokens") or []
        if not user_id or not isinstance(tokens, list):
            return JSONResponse({"error": "user_id and session_tokens list required"}, status_code=400)
        res = manager.touch_sessions([str(t) for t in tokens], user_id=user_id)
        return {"ok": True, **res, "idle_timeout_s": manager.idle_timeout_s}

    @app.post("/sessions/{session_token}/lock")
    def lock(
        session_token: str,
        user_id: str | None = Query(default=None),
        x_pool_token: str | None = Header(default=None),
    ):
        _auth(x_pool_token)
        try:
            closed = manager.lock_session(session_token, user_id=user_id)
            return {"ok": True, "closed": closed}
        except PermissionError as exc:
            return JSONResponse({"error": str(exc)}, status_code=403)

    def _proxy(
        session_token: str,
        method: str,
        path: str,
        *,
        user_id: str | None = None,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        is_mutation: bool = False,
    ) -> JSONResponse:
        try:
            status, data, sess = manager.forward(
                session_token,
                method,
                path,
                user_id=user_id,
                params=params,
                json_body=json_body,
                is_mutation=is_mutation,
            )
            if isinstance(data, dict):
                data = {**data, "_session": {"user_id": sess.user_id, "account_id": sess.account_id}}
            return JSONResponse(data, status_code=status)
        except KeyError as exc:
            return JSONResponse({"error": str(exc), "code": "session_expired"}, status_code=401)
        except PermissionError as exc:
            return JSONResponse({"error": str(exc)}, status_code=403)
        except Exception as exc:
            return JSONResponse({"error": f"Trade worker error: {exc}"}, status_code=502)

    @app.get("/sessions/{session_token}/snapshot")
    def snapshot(
        session_token: str,
        symbol: str | None = Query(default=None),
        user_id: str | None = Query(default=None),
        x_pool_token: str | None = Header(default=None),
    ):
        _auth(x_pool_token)
        return _proxy(session_token, "GET", "/snapshot", user_id=user_id, params={"symbol": symbol} if symbol else None)

    @app.get("/sessions/{session_token}/symbol-spec")
    def symbol_spec(
        session_token: str,
        symbol: str = Query(""),
        user_id: str | None = Query(default=None),
        x_pool_token: str | None = Header(default=None),
    ):
        _auth(x_pool_token)
        return _proxy(session_token, "GET", "/symbol-spec", user_id=user_id, params={"symbol": symbol})

    @app.post("/sessions/{session_token}/orders")
    def place_order(
        session_token: str,
        body: dict[str, Any],
        user_id: str | None = Query(default=None),
        x_pool_token: str | None = Header(default=None),
    ):
        _auth(x_pool_token)
        return _proxy(session_token, "POST", "/orders", user_id=user_id, json_body=body, is_mutation=True)

    @app.patch("/sessions/{session_token}/positions/{ticket}")
    def modify_position(
        session_token: str,
        ticket: int,
        body: dict[str, Any],
        user_id: str | None = Query(default=None),
        x_pool_token: str | None = Header(default=None),
    ):
        _auth(x_pool_token)
        return _proxy(session_token, "PATCH", f"/positions/{ticket}", user_id=user_id, json_body=body, is_mutation=True)

    @app.post("/sessions/{session_token}/positions/{ticket}/close")
    def close_position(
        session_token: str,
        ticket: int,
        body: dict[str, Any],
        user_id: str | None = Query(default=None),
        x_pool_token: str | None = Header(default=None),
    ):
        _auth(x_pool_token)
        return _proxy(
            session_token,
            "POST",
            f"/positions/{ticket}/close",
            user_id=user_id,
            json_body=body,
            is_mutation=True,
        )

    @app.delete("/sessions/{session_token}/orders/{ticket}")
    def cancel_order(
        session_token: str,
        ticket: int,
        user_id: str | None = Query(default=None),
        x_pool_token: str | None = Header(default=None),
    ):
        _auth(x_pool_token)
        return _proxy(session_token, "DELETE", f"/orders/{ticket}", user_id=user_id, is_mutation=True)

    return app


def _load_dotenv(env_path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not env_path.is_file():
        return out
    for raw in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    repo_root = Path(__file__).resolve().parent.parent
    env = _load_dotenv(repo_root / ".env")

    def _get(name: str, default: str = "") -> str:
        return (os.environ.get(name) or env.get(name) or default).strip()

    raw_slots = _get("MT5_TRADE_SLOTS")
    if raw_slots:
        slots = [s.strip() for s in raw_slots.split(",") if s.strip()]
    else:
        slots = [p for p in DEFAULT_TRADE_SLOTS if Path(p).is_file()] or DEFAULT_TRADE_SLOTS

    pool_secret = _get("BRIDGE_SERVICE_TOKEN")
    port = int(_get("MT5_TRADE_POOL_PORT", "8790") or "8790")
    idle_s = int(_get("MT5_TRADE_IDLE_SECONDS", str(DEFAULT_IDLE_TIMEOUT_S)) or str(DEFAULT_IDLE_TIMEOUT_S))

    manager = TradePoolManager(slot_paths=slots, idle_timeout_s=idle_s)
    atexit.register(manager.stop_all)

    log.info("Starting MT5 Trade Pool Manager on 127.0.0.1:%d with %d slot(s)", port, len(slots))
    import uvicorn

    app = create_pool_app(manager, pool_secret=pool_secret)
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="info")


if __name__ == "__main__":
    main()
