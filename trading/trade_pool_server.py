"""Isolated Interactive Session-1 Trade Pool Manager (127.0.0.1:8790).

Manages a dynamically scalable pool of dedicated portable MT5 trade terminals
(C:\\finhubkh\\mt5-trade-1..N), spawning one isolated session_worker subprocess per unlocked
trader session and running the 24/7 CopyMirrorDaemon for phone/external MT5 copy trading.
Master passwords live ONLY in child process RAM and are never stored on disk, Redis, or logs.
"""

from __future__ import annotations

import atexit
import json
import logging
import os
import queue
import re
import secrets
import shutil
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

DEFAULT_SOURCE_TERMINAL_DIR = r"C:\finhubkh\mt5-portable"
DEFAULT_SLOTS_BASE_DIR = r"C:\finhubkh"
DEFAULT_TRADE_SLOTS = [
    r"C:\finhubkh\mt5-trade-1\terminal64.exe",
    r"C:\finhubkh\mt5-trade-2\terminal64.exe",
    r"C:\finhubkh\mt5-trade-3\terminal64.exe",
    r"C:\finhubkh\mt5-trade-4\terminal64.exe",
]
DEFAULT_BASE_PORT = 8811
DEFAULT_IDLE_TIMEOUT_S = 43200  # 12 hours (covers full trading day; keepalive & copy daemon extend further)
DEFAULT_MAX_DYNAMIC_SLOTS = 64
MIN_FREE_RAM_MB = 384
MAX_MUTATIONS_PER_SECOND = 25


def discover_existing_trade_slots(base_dir: str = DEFAULT_SLOTS_BASE_DIR) -> list[str]:
    """Find all existing mt5-trade-N/terminal64.exe directories sorted numerically."""
    root = Path(base_dir)
    if not root.is_dir():
        return []
    found: list[tuple[int, str]] = []
    for child in root.iterdir():
        m = re.fullmatch(r"mt5-trade-(\d+)", child.name, re.IGNORECASE)
        if not m or not child.is_dir():
            continue
        exe = child / "terminal64.exe"
        if exe.is_file():
            found.append((int(m.group(1)), str(exe)))
    found.sort(key=lambda pair: pair[0])
    return [p for _, p in found]


def _check_sufficient_ram(min_free_mb: int = MIN_FREE_RAM_MB) -> None:
    if min_free_mb <= 0:
        return
    try:
        import psutil  # type: ignore

        avail_mb = psutil.virtual_memory().available / (1024 * 1024)
        if avail_mb < min_free_mb:
            raise OverflowError(
                f"VPS memory is too low ({int(avail_mb)} MB free) to launch another MT5 terminal slot."
            )
    except ImportError:
        return


def provision_portable_trade_slot(
    next_index: int,
    *,
    source_terminal_dir: str = DEFAULT_SOURCE_TERMINAL_DIR,
    base_dir: str = DEFAULT_SLOTS_BASE_DIR,
    min_free_ram_mb: int = MIN_FREE_RAM_MB,
) -> str:
    """Clone mt5-portable into mt5-trade-{next_index} on demand so users can connect unlimited accounts."""
    _check_sufficient_ram(min_free_ram_mb)

    src = Path(source_terminal_dir)
    if not (src / "terminal64.exe").is_file():
        raise OverflowError(
            f"Cannot auto-provision MT5 trade slot #{next_index}: template not found at {source_terminal_dir}"
        )

    dest = Path(base_dir) / f"mt5-trade-{next_index}"
    exe = dest / "terminal64.exe"
    if not exe.is_file():
        dest.mkdir(parents=True, exist_ok=True)
        log.info("Auto-provisioning new MT5 trade slot %s from %s ...", dest, src)
        if sys.platform == "win32":
            res = subprocess.run(
                [
                    "robocopy",
                    str(src),
                    str(dest),
                    "/E",
                    "/NFL",
                    "/NDL",
                    "/NJH",
                    "/NJS",
                    "/XD",
                    "Logs",
                    "logs",
                    r"MQL5\Logs",
                    r"Bases\History",
                    "Temp",
                ],
                capture_output=True,
                text=True,
                timeout=90,
            )
            if res.returncode >= 8:
                raise RuntimeError(f"Failed cloning MT5 slot #{next_index} (robocopy exit {res.returncode})")
        else:
            def _ignore(_dir: str, names: list[str]) -> set[str]:
                return {n for n in names if n.lower() in ("logs", "temp", "history")}

            shutil.copytree(src, dest, dirs_exist_ok=True, ignore=_ignore)

    # Mark portable and sanitize common.ini so external Python API + AutoTrading are enabled
    try:
        (dest / "portable.txt").write_text("", encoding="ascii")
    except OSError:
        pass
    from trading.session_worker import _prepare_slot_config

    _prepare_slot_config(str(exe))
    return str(exe)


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
        auto_provision: bool = False,
        max_dynamic_slots: int = DEFAULT_MAX_DYNAMIC_SLOTS,
        source_terminal_dir: str = DEFAULT_SOURCE_TERMINAL_DIR,
        slots_base_dir: str = DEFAULT_SLOTS_BASE_DIR,
        python_executable: str | None = None,
        spawn_worker_fn: Callable[..., tuple[Any, dict[str, Any]]] | None = None,
        forward_fn: Callable[..., tuple[int, dict[str, Any]]] | None = None,
        provision_slot_fn: Callable[[int], str] | None = None,
    ) -> None:
        self.slot_paths = list(slot_paths or DEFAULT_TRADE_SLOTS)
        self.base_port = int(base_port)
        self.idle_timeout_s = int(idle_timeout_s)
        self.auto_provision = bool(auto_provision)
        self.max_dynamic_slots = max(len(self.slot_paths), int(max_dynamic_slots or 0))
        self.source_terminal_dir = str(source_terminal_dir or DEFAULT_SOURCE_TERMINAL_DIR)
        self.slots_base_dir = str(slots_base_dir or DEFAULT_SLOTS_BASE_DIR)
        self.python_executable = python_executable or sys.executable
        self._spawn_worker_fn = spawn_worker_fn or self._default_spawn_worker
        self._forward_fn = forward_fn or self._default_forward
        self._provision_slot_fn = provision_slot_fn or self._default_provision_slot

        self._lock = threading.RLock()
        self._provision_lock = threading.Lock()
        self._sessions: dict[str, TradeSession] = {}  # session_token -> TradeSession
        self._by_owner: dict[tuple[str, str], str] = {}  # (user_id, account_id) -> session_token
        self._used_slots: set[int] = set()
        self._copy_daemon: Any = None

        self._stop_reaper = threading.Event()
        self._reaper_thread: threading.Thread | None = None
        # Persistent keep-alive localhost HTTP pool (avoids ~200ms Windows TCP setup/teardown per call)
        self._http_client = httpx.Client(
            limits=httpx.Limits(max_connections=128, max_keepalive_connections=64),
            timeout=20.0,
        )

    def attach_copy_daemon(self, daemon: Any) -> None:
        self._copy_daemon = daemon

    def _default_provision_slot(self, next_index: int) -> str:
        return provision_portable_trade_slot(
            next_index,
            source_terminal_dir=self.source_terminal_dir,
            base_dir=self.slots_base_dir,
        )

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
        try:
            self._http_client.close()
        except Exception:
            pass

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
            provisioned = len(self.slot_paths)
            ceiling = self.max_dynamic_slots if self.auto_provision else provisioned
        out: dict[str, Any] = {
            "ok": provisioned > 0,
            "service": "finhubkh-mt5-trade-pool",
            "active_sessions": active,
            "provisioned_slots": provisioned,
            "available_slots": max(0, ceiling - active),
            "max_slots": ceiling,
            "auto_provision": self.auto_provision,
            "idle_timeout_s": self.idle_timeout_s,
            "time": datetime.now(timezone.utc).isoformat(),
        }
        if self._copy_daemon is not None:
            out["copy_daemon"] = self._copy_daemon.summary()
        return out

    def _pick_free_slot_locked(self) -> int | None:
        for idx in range(len(self.slot_paths)):
            if idx not in self._used_slots:
                return idx
        return None

    def _acquire_slot(self) -> tuple[int, str, int]:
        """Lease a free slot, auto-provisioning a new portable MT5 slot on demand if needed."""
        with self._lock:
            slot_idx = self._pick_free_slot_locked()
            if slot_idx is not None:
                self._used_slots.add(slot_idx)
                return slot_idx, self.slot_paths[slot_idx], self.base_port + slot_idx
            if not self.auto_provision or len(self.slot_paths) >= self.max_dynamic_slots:
                raise OverflowError(
                    "All live trading terminal slots are currently busy. Please wait a moment and try again."
                )

        # Serialize slot cloning while keeping self._lock free for active trade traffic
        with self._provision_lock:
            with self._lock:
                slot_idx = self._pick_free_slot_locked()
                if slot_idx is not None:
                    self._used_slots.add(slot_idx)
                    return slot_idx, self.slot_paths[slot_idx], self.base_port + slot_idx
                if len(self.slot_paths) >= self.max_dynamic_slots:
                    raise OverflowError(
                        "Maximum concurrent live trading terminal slots reached on this server."
                    )
                next_num = len(self.slot_paths) + 1

            new_path = self._provision_slot_fn(next_num)
            with self._lock:
                slot_idx = len(self.slot_paths)
                self.slot_paths.append(new_path)
                self._used_slots.add(slot_idx)
                return slot_idx, new_path, self.base_port + slot_idx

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
        res = self._http_client.request(method, url, params=params, json=json_body, headers=headers, timeout=timeout)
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

        slot_idx, terminal_path, port = self._acquire_slot()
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

    def get_session_by_owner(self, user_id: str, account_id: str, *, touch: bool = True) -> TradeSession | None:
        """Look up an active session by (user_id, account_id) without raising."""
        with self._lock:
            tok = self._by_owner.get((str(user_id), str(account_id)))
            if not tok:
                return None
            sess = self._sessions.get(tok)
            if sess is None:
                self._by_owner.pop((str(user_id), str(account_id)), None)
                return None
            if sess.process is not None and sess.process.poll() is not None:
                self._cleanup_locked(tok)
                return None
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


def create_pool_app(manager: TradePoolManager, pool_secret: str = "", copy_daemon: Any = None) -> FastAPI:
    if copy_daemon is not None:
        manager.attach_copy_daemon(copy_daemon)

    def _auth(token: str | None) -> None:
        if pool_secret and token != pool_secret:
            raise HTTPException(status_code=401, detail="Unauthorized pool call")

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        manager.start_reaper()
        if copy_daemon is not None:
            copy_daemon.start()
        yield
        if copy_daemon is not None:
            copy_daemon.stop()
        manager.stop_all()

    app = FastAPI(title="finhubkh-mt5-trade-pool", lifespan=lifespan)

    @app.get("/health")
    def health():
        return manager.health()

    @app.get("/copy/status")
    def copy_status(
        user_id: str = Query(""),
        x_pool_token: str | None = Header(default=None),
    ):
        _auth(x_pool_token)
        if not user_id:
            return JSONResponse({"error": "user_id is required"}, status_code=400)
        if copy_daemon is None:
            pool_h = manager.health()
            return {
                "ok": True,
                "daemon_running": False,
                "poll_ms": 250,
                "active_routes": 0,
                "watched_masters": [],
                "copiers": [],
                "recent_events": [],
                "slots": {
                    "active_sessions": pool_h["active_sessions"],
                    "provisioned_slots": pool_h["provisioned_slots"],
                    "max_slots": pool_h["max_slots"],
                    "auto_provision": pool_h["auto_provision"],
                },
            }
        return copy_daemon.status_for_user(user_id)

    @app.post("/copy/sync")
    def copy_sync(
        body: dict[str, Any],
        x_pool_token: str | None = Header(default=None),
    ):
        _auth(x_pool_token)
        uid = str(body.get("user_id") or "").strip() or None
        if copy_daemon is not None:
            copy_daemon.request_sync(user_id=uid)
            return {"ok": True, "synced": True}
        return {"ok": True, "synced": False}

    @app.post("/copy/mark-handled")
    def copy_mark_handled(
        body: dict[str, Any],
        x_pool_token: str | None = Header(default=None),
    ):
        _auth(x_pool_token)
        if copy_daemon is not None:
            try:
                copy_daemon.mark_desk_action(
                    user_id=str(body.get("user_id") or ""),
                    master_account_id=str(body.get("master_account_id") or ""),
                    action=str(body.get("action") or "open"),
                    master_ticket=int(body.get("master_ticket") or 0),
                    links=body.get("links") if isinstance(body.get("links"), list) else None,
                    copier_account_ids=(
                        body.get("copier_account_ids")
                        if isinstance(body.get("copier_account_ids"), list)
                        else None
                    ),
                    sl=body.get("sl"),
                    tp=body.get("tp"),
                )
            except Exception as exc:
                log.debug("copy_mark_handled ignored: %s", exc)
        return {"ok": True}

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
    # Quiet per-request httpx/httpcore INFO logs so 50ms localhost polling never floods disk I/O
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    repo_root = Path(__file__).resolve().parent.parent
    env = _load_dotenv(repo_root / ".env")

    def _get(name: str, default: str = "") -> str:
        return (os.environ.get(name) or env.get(name) or default).strip()

    slots_base_dir = _get("MT5_TRADE_SLOTS_BASE_DIR", DEFAULT_SLOTS_BASE_DIR)
    source_terminal_dir = _get("MT5_SOURCE_TERMINAL_DIR", DEFAULT_SOURCE_TERMINAL_DIR)
    raw_slots = _get("MT5_TRADE_SLOTS")
    if raw_slots:
        slots = [s.strip() for s in raw_slots.split(",") if s.strip()]
    else:
        slots = discover_existing_trade_slots(slots_base_dir) or [
            p for p in DEFAULT_TRADE_SLOTS if Path(p).is_file()
        ] or DEFAULT_TRADE_SLOTS

    pool_secret = _get("BRIDGE_SERVICE_TOKEN")
    port = int(_get("MT5_TRADE_POOL_PORT", "8790") or "8790")
    idle_s = int(_get("MT5_TRADE_IDLE_SECONDS", str(DEFAULT_IDLE_TIMEOUT_S)) or str(DEFAULT_IDLE_TIMEOUT_S))
    auto_provision = _get("MT5_TRADE_AUTO_PROVISION", "true").lower() not in ("0", "false", "no")
    max_dynamic = int(_get("MT5_TRADE_MAX_SLOTS", str(DEFAULT_MAX_DYNAMIC_SLOTS)) or str(DEFAULT_MAX_DYNAMIC_SLOTS))

    manager = TradePoolManager(
        slot_paths=slots,
        idle_timeout_s=idle_s,
        auto_provision=auto_provision,
        max_dynamic_slots=max_dynamic,
        source_terminal_dir=source_terminal_dir,
        slots_base_dir=slots_base_dir,
    )
    atexit.register(manager.stop_all)

    # Wire 24/7 MT5 Phone / External CopyMirrorDaemon when Supabase credentials are available
    copy_daemon = None
    copy_enabled = _get("COPY_MIRROR_ENABLED", "true").lower() not in ("0", "false", "no")
    sb_url = _get("SUPABASE_URL")
    sb_key = _get("SUPABASE_SERVICE_ROLE_KEY")
    enc_key = _get("INVESTOR_CRED_ENCRYPTION_KEY")
    if copy_enabled and sb_url and sb_key:
        from trading.copy_mirror import CopyMirrorDaemon, SupabaseCopyStore

        poll_ms = int(_get("COPY_MIRROR_POLL_MS", "50") or "50")
        refresh_s = float(_get("COPY_MIRROR_REFRESH_SECONDS", "10") or "10")
        store = SupabaseCopyStore(supabase_url=sb_url, service_role_key=sb_key, encryption_key=enc_key)
        copy_daemon = CopyMirrorDaemon(
            manager,
            store,
            poll_interval_s=max(0.03, poll_ms / 1000.0),
            route_refresh_s=refresh_s,
            inline_slippage_guard=True,
        )
        atexit.register(copy_daemon.stop)
        log.info("CopyMirrorDaemon configured (poll=%dms, refresh=%.1fs, inline_slippage=True)", poll_ms, refresh_s)
    else:
        log.warning("CopyMirrorDaemon disabled (missing SUPABASE_URL / SUPABASE_SERVICE_ROLE_KEY or COPY_MIRROR_ENABLED=false)")

    log.info(
        "Starting MT5 Trade Pool Manager on 127.0.0.1:%d with %d slot(s) (auto_provision=%s, max=%d)",
        port,
        len(slots),
        auto_provision,
        max_dynamic,
    )
    import uvicorn

    app = create_pool_app(manager, pool_secret=pool_secret, copy_daemon=copy_daemon)
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="info")


if __name__ == "__main__":
    main()
