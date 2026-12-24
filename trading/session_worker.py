"""Isolated per-session MT5 trading worker process.

Runs inside Windows Interactive Session 1 with one dedicated portable MT5 terminal
(e.g. C:\\finhubkh\\mt5-trade-1\\terminal64.exe). Master credentials are passed ONLY
via stdin JSON on startup (never CLI args, env vars, logs, or disk) and live strictly
in process RAM until clean shutdown.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import ctypes
import hashlib
import json
import logging
import math
import os
import queue
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse

log = logging.getLogger("mt5_trade_worker")

FINHUB_MAGIC = 20261216
ORDER_COMMENT_PREFIX = "FinhubDesk"
IDEMPOTENCY_TTL_S = 900.0
MT5_RETCODE_DONE = 10009
MT5_RETCODE_PLACED = 10008
MT5_RETCODE_DONE_PARTIAL = 10010
SUCCESS_RETCODES = {MT5_RETCODE_DONE, MT5_RETCODE_PLACED, MT5_RETCODE_DONE_PARTIAL}

SYMBOL_ALIASES = {
    "XAUUSD": ("XAUUSD", "GOLD", "XAUUSDm", "XAUUSDc", "XAUUSD.r", "XAUUSD.raw", "XAUUSDpro", "XAUUSD#"),
    "XAGUSD": ("XAGUSD", "SILVER", "XAGUSDm", "XAGUSDc", "XAGUSD.r"),
    "BTCUSD": ("BTCUSD", "BTCUSDT", "BTCUSDm", "BTCUSDc", "BTCUSD.r"),
    "ETHUSD": ("ETHUSD", "ETHUSDT", "ETHUSDm", "ETHUSDc", "ETHUSD.r"),
    "NAS100": ("NAS100", "USTEC", "US100", "NDX100", "NAS100m", "USTECm", "US100Cash"),
    "US30": ("US30", "DJ30", "WS30", "US30m", "US30Cash"),
    "US500": ("US500", "SPX500", "SP500", "US500m", "US500Cash"),
}

ORDER_TYPE_NAMES = {
    0: "buy",
    1: "sell",
    2: "buy_limit",
    3: "sell_limit",
    4: "buy_stop",
    5: "sell_stop",
}


def _round_price(value: float | None, digits: int) -> float:
    if value is None:
        return 0.0
    v = float(value)
    if not math.isfinite(v) or v <= 0:
        return 0.0
    return round(v, max(0, int(digits)))


def normalize_volume(volume: float, *, vol_min: float, vol_max: float, vol_step: float) -> float:
    v = float(volume)
    if not math.isfinite(v) or v <= 0:
        raise ValueError("Volume must be positive")
    step = vol_step if vol_step > 0 else 0.01
    vmin = vol_min if vol_min > 0 else step
    vmax = vol_max if vol_max > 0 else 100.0
    # Snap to nearest valid step without floating-point drift
    steps = round(v / step)
    snapped = round(steps * step, 6)
    if snapped < vmin - 1e-9:
        raise ValueError(f"Volume {v} is below broker minimum {vmin}")
    if snapped > vmax + 1e-9:
        raise ValueError(f"Volume {v} exceeds broker maximum {vmax}")
    return round(min(max(snapped, vmin), vmax), 4)


def pick_filling_mode(mt5: Any, sym_info: Any) -> int:
    """Select the broker's supported order filling mode from symbol_info.filling_mode bitmask."""
    mask = int(getattr(sym_info, "filling_mode", 0) or 0)
    fok = int(getattr(mt5, "ORDER_FILLING_FOK", 0))
    ioc = int(getattr(mt5, "ORDER_FILLING_IOC", 1))
    ret = int(getattr(mt5, "ORDER_FILLING_RETURN", 2))
    # MT5 filling_mode bitmask: bit 0 (1) = SYMBOL_FILLING_FOK, bit 1 (2) = SYMBOL_FILLING_IOC
    if mask & 2:
        return ioc
    if mask & 1:
        return fok
    return ret


def _attr(obj: Any, name: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(name, default)
    return getattr(obj, name, default)


def _sync_broker_servers_dat(terminal_path: str, server: str) -> None:
    """Copy the broker-specific servers.dat (from mt5_terminal_map.json) into this trade slot.

    MetaQuotes' generic servers.dat omits certain broker nodes (e.g. Exness-MT5Trial6, Lirunex).
    Using the matching broker's servers.dat lets all 4 generic trade slots connect to any broker.
    """
    if not terminal_path or not server:
        return
    try:
        from workers.terminal_map import resolve_terminal_path

        repo_root = Path(__file__).resolve().parent.parent
        map_path = repo_root / "config" / "mt5_terminal_map.json"
        default_term = r"C:\finhubkh\mt5-portable\terminal64.exe"
        matched_term = resolve_terminal_path(server, default_path=default_term, map_path=str(map_path))
        if not matched_term:
            return
        src_dir = Path(matched_term).parent
        src_servers = src_dir / "Config" / "servers.dat"
        if not src_servers.is_file():
            src_servers = src_dir / "config" / "servers.dat"
        if not src_servers.is_file():
            return

        slot_dir = Path(terminal_path).parent
        dst_dir = slot_dir / "Config"
        if not dst_dir.is_dir():
            dst_dir = slot_dir / "config"
        dst_dir.mkdir(parents=True, exist_ok=True)
        dst_servers = dst_dir / "servers.dat"
        if src_servers.resolve() != dst_servers.resolve():
            shutil.copy2(src_servers, dst_servers)
    except Exception as exc:
        log.debug("Could not sync broker servers.dat for %s: %s", server, exc)


def _kill_slot_terminal(terminal_path: str) -> None:
    """Terminate ONLY lingering terminal64.exe instances belonging to this exact trade slot."""
    if sys.platform != "win32" or not terminal_path:
        return
    try:
        from workers.terminal_process import parse_pid_cmdline_table, terminal_pid_query

        res = subprocess.run(
            ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", terminal_pid_query("terminal64.exe")],
            capture_output=True,
            text=True,
            timeout=8,
        )
        pids = parse_pid_cmdline_table(res.stdout or "", terminal_path)
        for pid in pids:
            subprocess.run(
                ["taskkill", "/F", "/PID", str(pid)],
                capture_output=True,
                text=True,
                timeout=5,
            )
        if pids:
            time.sleep(0.8)
    except Exception as exc:
        log.debug("Could not kill stale slot terminal %s: %s", terminal_path, exc)


def _prepare_slot_config(terminal_path: str) -> None:
    """Ensure slot common.ini allows Python API trading (Api=0, Enabled=1) and has no stale account."""
    if not terminal_path:
        return
    try:
        slot_dir = Path(terminal_path).parent
        cfg_dir = slot_dir / "Config"
        if not cfg_dir.is_dir():
            cfg_dir = slot_dir / "config"
        if not cfg_dir.is_dir():
            return

        # Clear cached broker credentials between sessions
        acct_dat = cfg_dir / "accounts.dat"
        if acct_dat.is_file():
            try:
                acct_dat.unlink()
            except OSError:
                pass

        ini = cfg_dir / "common.ini"
        if not ini.is_file():
            return
        raw = ini.read_bytes()
        is_utf16 = raw.startswith((b"\xff\xfe", b"\xfe\xff")) or b"\x00" in raw[:64]
        text = raw.decode("utf-16" if is_utf16 else "utf-8", errors="ignore")
        # Strip prior account login/server so cold boot doesn't sync a previous user's account first
        text = re.sub(r"(?m)^(?:Login|Server)=.*\r?\n?", "", text)
        if re.search(r"(?m)^\[Experts\]", text):
            # In MT5 common.ini, Api=1 DISABLES external Python API trading (tradeapi_disabled=True)
            if re.search(r"(?m)^Api=", text):
                text = re.sub(r"(?m)^Api=\d+", "Api=0", text)
            else:
                text = re.sub(r"(?m)^(\[Experts\]\r?\n)", r"\1Api=0\r\n", text, count=1)
            if re.search(r"(?m)^Enabled=", text):
                text = re.sub(r"(?m)^Enabled=\d+", "Enabled=1", text)
            else:
                text = re.sub(r"(?m)^(\[Experts\]\r?\n)", r"\1Enabled=1\r\n", text, count=1)
            if re.search(r"(?m)^AllowLiveTrading=", text):
                text = re.sub(r"(?m)^AllowLiveTrading=\d+", "AllowLiveTrading=1", text)
            else:
                text = re.sub(r"(?m)^(\[Experts\]\r?\n)", r"\1AllowLiveTrading=1\r\n", text, count=1)
        else:
            text = text.rstrip() + "\r\n\r\n[Experts]\r\nAllowLiveTrading=1\r\nEnabled=1\r\nAccount=0\r\nProfile=0\r\nApi=0\r\n"
        ini.write_bytes(text.encode("utf-16"))
    except Exception as exc:
        log.debug("Could not sanitize slot config for %s: %s", terminal_path, exc)


def _wait_for_mt5_pipe(terminal_path: str, timeout_s: float = 20.0) -> bool:
    """Wait until OUR launched terminal64.exe opens its MT5 named pipe (never spawns a 2nd process)."""
    if sys.platform != "win32" or not terminal_path:
        return True
    norm = str(Path(terminal_path))
    digest = hashlib.sha256(("\\\\?\\" + norm.lower()).encode("utf-16le")).hexdigest().upper()
    pipe_name = r"\\.\pipe\MT5.Terminal." + digest
    k32 = ctypes.windll.kernel32
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        # WaitNamedPipeW returns non-zero when a server pipe instance is available to connect
        if k32.WaitNamedPipeW(pipe_name, 250):
            return True
        time.sleep(0.15)
    return False


def _shred_file(path: Path | None) -> None:
    """Overwrite an ephemeral startup config with zeros and unlink it immediately."""
    if path is None:
        return
    try:
        if path.is_file():
            size = max(128, path.stat().st_size)
            path.write_bytes(b"\x00" * size)
            path.unlink()
    except OSError:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass


def _write_ephemeral_login_ini(login: int, password: str, server: str) -> Path:
    """Create a short-lived temp /config ini for MT5 build 6410 startup (shredded within ~2s)."""
    tmp_dir = Path(tempfile.gettempdir())
    ini = tmp_dir / f"fd_mt5_{uuid.uuid4().hex}.ini"
    body = (
        "[Common]\r\n"
        f"Login={int(login)}\r\n"
        f"Password={password}\r\n"
        f"Server={server}\r\n"
        "[Experts]\r\n"
        "AllowLiveTrading=1\r\n"
        "Enabled=1\r\n"
        "Account=0\r\n"
        "Profile=0\r\n"
        "Api=0\r\n"
    )
    ini.write_bytes(body.encode("utf-16"))
    return ini


def _read_recent_mt5_auth_error(terminal_path: str, login: int, since_bytes: int = 0) -> str:
    """Check today's MT5 terminal log for a fast broker auth rejection (e.g. Invalid account)."""
    if not terminal_path:
        return ""
    try:
        logs_dir = Path(terminal_path).parent / "logs"
        if not logs_dir.is_dir():
            logs_dir = Path(terminal_path).parent / "Logs"
        if not logs_dir.is_dir():
            return ""
        files = sorted(logs_dir.glob("*.log"), key=lambda p: p.stat().st_mtime, reverse=True)
        if not files:
            return ""
        raw = files[0].read_bytes()
        chunk = raw[since_bytes:] if since_bytes and len(raw) > since_bytes else raw[-8192:]
        text = chunk.decode("utf-16", errors="ignore") if b"\x00" in chunk[:64] else chunk.decode("utf-8", errors="ignore")
        login_tag = f"'{int(login)}'"
        for line in reversed(text.splitlines()):
            low = line.lower()
            if "authorization" in low and "failed" in low and (login_tag in line or str(login) in line):
                # Extract broker reason like (Invalid account) or [No connection]
                m = re.search(r"failed\s*([(\[][^)\]]+[)\]])", line, re.IGNORECASE)
                reason = m.group(1) if m else line.split("\t")[-1].strip()
                return f"MT5 broker rejected login {login}: {reason}"
            if "not found" in low and "server" in low:
                return f"MT5 broker server not found: {line.split(chr(9))[-1].strip()}"
    except Exception:
        pass
    return ""


def _current_log_size(terminal_path: str) -> int:
    try:
        logs_dir = Path(terminal_path).parent / "logs"
        if not logs_dir.is_dir():
            logs_dir = Path(terminal_path).parent / "Logs"
        files = sorted(logs_dir.glob("*.log"), key=lambda p: p.stat().st_mtime, reverse=True)
        return files[0].stat().st_size if files else 0
    except Exception:
        return 0


class TradeWorkerEngine:
    """Single-threaded MT5 execution engine owning one logged-in master trading session."""

    def __init__(
        self,
        *,
        terminal_path: str,
        login: int,
        password: str,
        server: str,
        init_timeout_ms: int = 45000,
        mt5_module: Any = None,
    ) -> None:
        self.terminal_path = terminal_path
        self.login = int(login)
        self._password: str | None = str(password)
        self.server = str(server)
        self.init_timeout_ms = int(init_timeout_ms)
        self._mt5 = mt5_module
        self._real_mt5 = mt5_module is None

        self._cmd_q: queue.Queue[tuple[str, dict[str, Any], concurrent.futures.Future] | None] = queue.Queue()
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._init_error: str | None = None
        self._thread: threading.Thread | None = None

        self._symbol_cache: dict[str, str] = {}
        self._idempotency: dict[str, tuple[float, dict[str, Any]]] = {}
        self._account_summary: dict[str, Any] = {}
        self._account_summary_ts: float = 0.0
        self.connected = False

    def start(self, wait_timeout: float = 55.0) -> dict[str, Any]:
        self._thread = threading.Thread(target=self._run_loop, name="mt5-trade-owner", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout=wait_timeout):
            self.stop()
            raise RuntimeError("Timed out connecting to MT5 broker terminal")
        if self._init_error:
            err = self._init_error
            self.stop()
            raise RuntimeError(err)
        return dict(self._account_summary)

    def stop(self) -> None:
        self._password = None  # Wipe master password from RAM immediately
        self._stop.set()
        try:
            self._cmd_q.put_nowait(None)
        except Exception:
            pass
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=8.0)

    def call(self, op: str, payload: dict[str, Any] | None = None, timeout: float = 20.0) -> dict[str, Any]:
        if self._stop.is_set() or not self.connected:
            raise RuntimeError("Trading session is not connected")
        fut: concurrent.futures.Future = concurrent.futures.Future()
        self._cmd_q.put((op, payload or {}, fut))
        return fut.result(timeout=timeout)

    def _load_mt5(self) -> Any:
        if self._mt5 is not None:
            return self._mt5
        import MetaTrader5 as mt5  # type: ignore

        self._mt5 = mt5
        return mt5

    def _run_loop(self) -> None:
        mt5 = None
        ephemeral_ini: Path | None = None
        try:
            mt5 = self._load_mt5()
            pw = self._password or ""
            self._password = None

            if self._real_mt5 and self.terminal_path:
                # Real Windows MT5 build 6410: MetaTrader5.pyd's IPC login hangs on new/uncached
                # broker servers. Launch portable terminal with an ephemeral /config ini, shred the
                # ini the moment MT5's pipe opens (~1-2s), and attach MetaTrader5.pyd cleanly.
                _kill_slot_terminal(self.terminal_path)
                _prepare_slot_config(self.terminal_path)
                _sync_broker_servers_dat(self.terminal_path, self.server)
                log_offset = _current_log_size(self.terminal_path)

                slot_dir = Path(self.terminal_path).parent
                portable_txt = slot_dir / "portable.txt"
                if not portable_txt.exists():
                    try:
                        portable_txt.write_text("", encoding="ascii")
                    except OSError:
                        pass

                ephemeral_ini = _write_ephemeral_login_ini(self.login, pw, self.server)
                pw = ""
                try:
                    subprocess.Popen(
                        [self.terminal_path, "/portable", f"/config:{ephemeral_ini}"],
                        cwd=str(slot_dir),
                    )
                    # Wait for OUR /config terminal's named pipe BEFORE calling mt5.initialize(),
                    # otherwise MetaTrader5.pyd spawns a 2nd terminal64.exe without /config!
                    pipe_ready = _wait_for_mt5_pipe(self.terminal_path, timeout_s=20.0)
                finally:
                    # MT5 parses /config on startup; shred ephemeral file immediately once pipe is up
                    _shred_file(ephemeral_ini)
                    ephemeral_ini = None

                if not pipe_ready:
                    self._init_error = "MT5 terminal did not open IPC pipe in time"
                    self._ready.set()
                    return

                ok = bool(mt5.initialize(path=self.terminal_path, timeout=15000, portable=True))
                if not ok:
                    last_err = mt5.last_error() if hasattr(mt5, "last_error") else ("unknown",)
                    err_code = last_err[0] if isinstance(last_err, (tuple, list)) and last_err else None
                    auth_err = _read_recent_mt5_auth_error(self.terminal_path, self.login, since_bytes=log_offset)
                    if auth_err:
                        self._init_error = auth_err
                    elif err_code == -6:
                        self._init_error = (
                            f"MT5 broker rejected login {self.login} on {self.server} — "
                            "check your MT5 Login ID, exact Broker Server, and Master Password."
                        )
                    else:
                        self._init_error = f"MT5 terminal failed to attach IPC: {last_err}"
                    self._ready.set()
                    return

                # Poll until MT5 finishes broker handshake for this exact login (or fast-fail on rejection)
                auth_deadline = time.monotonic() + max(18.0, self.init_timeout_ms / 1000.0)
                acc = None
                term = None
                while time.monotonic() < auth_deadline:
                    auth_err = _read_recent_mt5_auth_error(self.terminal_path, self.login, since_bytes=log_offset)
                    if auth_err:
                        self._init_error = auth_err
                        self._ready.set()
                        return
                    acc = mt5.account_info()
                    term = mt5.terminal_info() if hasattr(mt5, "terminal_info") else None
                    connected = bool(_attr(term, "connected", False)) if term is not None else False
                    cur_login = int(_attr(acc, "login", 0) or 0) if acc is not None else 0
                    cur_server = str(_attr(acc, "server", "") or "").strip().lower() if acc is not None else ""
                    if cur_login == self.login and connected and (not cur_server or cur_server == self.server.strip().lower()):
                        break
                    time.sleep(0.25)
                else:
                    auth_err = _read_recent_mt5_auth_error(self.terminal_path, self.login, since_bytes=log_offset)
                    self._init_error = auth_err or (
                        f"Could not connect to {self.server} with login {self.login}. "
                        "Check your exact MT5 Server name, Login ID, and Master Password."
                    )
                    self._ready.set()
                    return
            else:
                # Unit-test / injected MT5 mock path
                try:
                    ok = bool(
                        mt5.initialize(
                            path=self.terminal_path or None,
                            login=self.login,
                            password=pw,
                            server=self.server,
                            timeout=self.init_timeout_ms,
                            portable=True,
                        )
                    )
                finally:
                    pw = ""
                if not ok:
                    last_err = mt5.last_error() if hasattr(mt5, "last_error") else ("unknown",)
                    self._init_error = f"MT5 login failed: {last_err}"
                    self._ready.set()
                    return
                acc = mt5.account_info()
                term = mt5.terminal_info() if hasattr(mt5, "terminal_info") else None

            if acc is None:
                self._init_error = "MT5 connected but account info could not be read"
                self._ready.set()
                return

            actual_login = int(_attr(acc, "login", 0) or 0)
            if actual_login and actual_login != self.login:
                self._init_error = (
                    f"Broker rejected login {self.login} on {self.server} "
                    "(verify MT5 Login ID, exact Broker Server, and Master Password)."
                )
                self._ready.set()
                return

            trade_allowed = bool(_attr(acc, "trade_allowed", False))
            if not trade_allowed:
                self._init_error = (
                    "Trading is not permitted for this login. Use your Master trading password "
                    "(read-only investor passwords cannot place trades)."
                )
                self._ready.set()
                return

            if term is not None and (
                not bool(_attr(term, "trade_allowed", True))
                or bool(_attr(term, "tradeapi_disabled", False))
            ):
                self._init_error = (
                    "Algo/API trading is disabled in this MT5 trade slot terminal. "
                    "Please contact support to enable AutoTrading on the trade pool."
                )
                self._ready.set()
                return

            self._account_summary = self._serialize_account(acc)
            self._account_summary_ts = time.monotonic()
            self.connected = True
            self._ready.set()

            while not self._stop.is_set():
                try:
                    item = self._cmd_q.get(timeout=0.5)
                except queue.Empty:
                    self._prune_idempotency()
                    continue
                if item is None:
                    break
                op, payload, fut = item
                if fut.cancelled():
                    continue
                try:
                    res = self._dispatch(mt5, op, payload)
                    fut.set_result(res)
                except Exception as exc:
                    fut.set_exception(exc)
        except Exception as exc:
            self._password = None
            self._init_error = str(exc)
            self._ready.set()
        finally:
            _shred_file(ephemeral_ini)
            self._password = None
            self.connected = False
            if mt5 is not None:
                try:
                    mt5.shutdown()
                except Exception:
                    pass
            if self._real_mt5 and self.terminal_path:
                _kill_slot_terminal(self.terminal_path)
                _prepare_slot_config(self.terminal_path)

    def _prune_idempotency(self) -> None:
        now = time.monotonic()
        stale = [k for k, (ts, _) in self._idempotency.items() if now - ts > IDEMPOTENCY_TTL_S]
        for k in stale:
            self._idempotency.pop(k, None)

    def _dispatch(self, mt5: Any, op: str, payload: dict[str, Any]) -> dict[str, Any]:
        if op == "snapshot":
            return self._op_snapshot(mt5, payload.get("symbol"), fast=bool(payload.get("fast")))
        if op == "symbol_spec":
            return self._op_symbol_spec(mt5, str(payload.get("symbol") or ""))
        if op == "place_order":
            return self._op_place_order(mt5, payload)
        if op == "modify_position":
            return self._op_modify_position(mt5, payload)
        if op == "close_position":
            return self._op_close_position(mt5, payload)
        if op == "cancel_order":
            return self._op_cancel_order(mt5, payload)
        raise ValueError(f"Unknown operation: {op}")

    def _serialize_account(self, acc: Any) -> dict[str, Any]:
        trade_mode = int(_attr(acc, "trade_mode", 0) or 0)
        mode_label = {0: "demo", 1: "contest", 2: "live"}.get(trade_mode, "unknown")
        return {
            "login": int(_attr(acc, "login", self.login) or self.login),
            "server": str(_attr(acc, "server", self.server) or self.server),
            "name": str(_attr(acc, "name", "") or ""),
            "company": str(_attr(acc, "company", "") or ""),
            "currency": str(_attr(acc, "currency", "USD") or "USD"),
            "leverage": int(_attr(acc, "leverage", 0) or 0),
            "balance": round(float(_attr(acc, "balance", 0.0) or 0.0), 2),
            "equity": round(float(_attr(acc, "equity", 0.0) or 0.0), 2),
            "profit": round(float(_attr(acc, "profit", 0.0) or 0.0), 2),
            "margin": round(float(_attr(acc, "margin", 0.0) or 0.0), 2),
            "margin_free": round(float(_attr(acc, "margin_free", 0.0) or 0.0), 2),
            "margin_level": round(float(_attr(acc, "margin_level", 0.0) or 0.0), 2),
            "trade_mode": mode_label,
            "trade_allowed": bool(_attr(acc, "trade_allowed", False)),
        }

    @staticmethod
    def _canonical_base_symbol(symbol: str) -> str:
        """Strip common broker suffixes (e.g. XAUUSDm, XAUUSD.raw, EURUSDc, XAUUSD.cent) to a base symbol."""
        raw = str(symbol or "").strip()
        if not raw:
            return ""
        # Strip dotted/delimited suffixes first (.raw, .r, .m, .c, .pro, .cent, .i, _i, #, +)
        base = re.sub(r"(?i)(?:\.(?:raw|r|m|c|pro|cent|micro|std|ecn|i)|_i|[#+]+)$", "", raw)
        # Strip trailing single/word broker suffix when base looks like 6-char FX/metal + suffix (e.g. XAUUSDm, EURUSDc, XAUUSDpro)
        m = re.match(r"^([A-Za-z]{6})(?:m|c|r|z|p|s|i|e|pro|raw|ecn|std|micro|cent)$", base, re.IGNORECASE)
        if m:
            return m.group(1).upper()
        return base.upper()

    def _resolve_broker_symbol(self, mt5: Any, requested: str) -> tuple[str, Any]:
        clean = str(requested or "").strip()
        if not clean:
            raise ValueError("Symbol is required")
        key = clean.upper()
        if key in self._symbol_cache:
            cached = self._symbol_cache[key]
            info = mt5.symbol_info(cached)
            if info is not None:
                mt5.symbol_select(cached, True)
                return cached, info

        # 1) Try exact match first
        info = mt5.symbol_info(clean)
        if info is not None:
            mt5.symbol_select(clean, True)
            self._symbol_cache[key] = clean
            return clean, info

        # 2) Try canonical base symbol + known alias list + common broker suffix variants
        canonical = self._canonical_base_symbol(clean)
        bases: list[str] = []
        for b in (clean, canonical):
            if b and b not in bases:
                bases.append(b)

        candidates: list[str] = []
        for b in bases:
            candidates.append(b)
            candidates.extend(SYMBOL_ALIASES.get(b.upper(), ()))
            candidates.extend(
                [
                    f"{b}m",
                    f"{b}c",
                    f"{b}.r",
                    f"{b}.raw",
                    f"{b}.cent",
                    f"{b}.m",
                    f"{b}.c",
                    f"{b}pro",
                    f"{b}.pro",
                    f"{b}#",
                    f"{b}+",
                ]
            )
        seen_cands: set[str] = set()
        for cand in candidates:
            if not cand or cand in seen_cands:
                continue
            seen_cands.add(cand)
            info = mt5.symbol_info(cand)
            if info is not None:
                mt5.symbol_select(cand, True)
                self._symbol_cache[key] = cand
                return cand, info

        # 3) Fallback prefix scan on broker symbol list (using both raw key and canonical base)
        all_syms = mt5.symbols_get() if hasattr(mt5, "symbols_get") else None
        if all_syms:
            norm_keys = [
                k for k in ("".join(ch for ch in canonical if ch.isalnum()), "".join(ch for ch in key if ch.isalnum()))
                if k
            ]
            best = None
            for target_key in norm_keys:
                for s in all_syms:
                    sname = str(_attr(s, "name", "") or "")
                    norm = "".join(ch for ch in sname.upper() if ch.isalnum())
                    if norm == target_key or (len(target_key) >= 5 and norm.startswith(target_key)):
                        best = sname
                        break
                if best:
                    break
            if best:
                mt5.symbol_select(best, True)
                info = mt5.symbol_info(best)
                if info is not None:
                    self._symbol_cache[key] = best
                    return best, info

        raise ValueError(f"Symbol '{clean}' not found on broker server {self.server}")

    def _serialize_spec(self, mt5: Any, requested: str, broker_sym: str, info: Any, tick: Any) -> dict[str, Any]:
        digits = int(_attr(info, "digits", 2) or 2)
        point = float(_attr(info, "point", 0.01) or 0.01)
        tick_size = float(_attr(info, "trade_tick_size", point) or point)
        tick_value = float(_attr(info, "trade_tick_value", 0.0) or 0.0)
        tick_value_loss = float(_attr(info, "trade_tick_value_loss", tick_value) or tick_value)
        bid = float(_attr(tick, "bid", 0.0) or 0.0) if tick is not None else 0.0
        ask = float(_attr(tick, "ask", 0.0) or 0.0) if tick is not None else 0.0
        spread_pts = round((ask - bid) / point, 1) if (point > 0 and ask > 0 and bid > 0) else 0.0
        return {
            "requested_symbol": requested.upper(),
            "broker_symbol": broker_sym,
            "digits": digits,
            "point": point,
            "tick_size": tick_size,
            "tick_value": tick_value_loss if tick_value_loss > 0 else tick_value,
            "contract_size": float(_attr(info, "trade_contract_size", 100000.0) or 100000.0),
            "volume_min": float(_attr(info, "volume_min", 0.01) or 0.01),
            "volume_max": float(_attr(info, "volume_max", 100.0) or 100.0),
            "volume_step": float(_attr(info, "volume_step", 0.01) or 0.01),
            "stops_level": int(_attr(info, "trade_stops_level", 0) or 0),
            "filling_mode": pick_filling_mode(mt5, info),
            "bid": round(bid, digits) if bid > 0 else None,
            "ask": round(ask, digits) if ask > 0 else None,
            "spread_points": spread_pts,
        }

    def _op_symbol_spec(self, mt5: Any, symbol: str) -> dict[str, Any]:
        broker_sym, info = self._resolve_broker_symbol(mt5, symbol)
        tick = mt5.symbol_info_tick(broker_sym)
        return self._serialize_spec(mt5, symbol, broker_sym, info, tick)

    def _op_snapshot(self, mt5: Any, symbol: str | None, *, fast: bool = False) -> dict[str, Any]:
        now_m = time.monotonic()
        if fast and self._account_summary and (now_m - self._account_summary_ts) < 5.0:
            account = dict(self._account_summary)
        else:
            acc = mt5.account_info()
            if acc is None:
                raise RuntimeError("Lost connection to MT5 account")
            account = self._serialize_account(acc)
            self._account_summary = dict(account)
            self._account_summary_ts = now_m

        raw_positions = mt5.positions_get() or []
        positions = []
        for p in raw_positions:
            ptype = int(_attr(p, "type", 0) or 0)
            positions.append(
                {
                    "ticket": int(_attr(p, "ticket", 0) or 0),
                    "symbol": str(_attr(p, "symbol", "") or ""),
                    "side": "buy" if ptype == 0 else "sell",
                    "volume": round(float(_attr(p, "volume", 0.0) or 0.0), 4),
                    "price_open": float(_attr(p, "price_open", 0.0) or 0.0),
                    "price_current": float(_attr(p, "price_current", 0.0) or 0.0),
                    "sl": float(_attr(p, "sl", 0.0) or 0.0),
                    "tp": float(_attr(p, "tp", 0.0) or 0.0),
                    "profit": round(float(_attr(p, "profit", 0.0) or 0.0), 2),
                    "swap": round(float(_attr(p, "swap", 0.0) or 0.0), 2),
                    "time": int(_attr(p, "time", 0) or 0),
                    "comment": str(_attr(p, "comment", "") or ""),
                }
            )

        raw_orders = mt5.orders_get() or []
        orders = []
        for o in raw_orders:
            otype = int(_attr(o, "type", 0) or 0)
            # Only expose true pending orders (2=buy_limit, 3=sell_limit, 4=buy_stop, 5=sell_stop).
            # Skip transient in-flight market orders (0=buy, 1=sell) and close-by orders while executing.
            if otype not in (2, 3, 4, 5):
                continue
            orders.append(
                {
                    "ticket": int(_attr(o, "ticket", 0) or 0),
                    "symbol": str(_attr(o, "symbol", "") or ""),
                    "order_type": ORDER_TYPE_NAMES.get(otype, str(otype)),
                    "side": "buy" if otype in (0, 2, 4) else "sell",
                    "volume": round(float(_attr(o, "volume_current", _attr(o, "volume_initial", 0.0)) or 0.0), 4),
                    "price_open": float(_attr(o, "price_open", 0.0) or 0.0),
                    "price_current": float(_attr(o, "price_current", 0.0) or 0.0),
                    "sl": float(_attr(o, "sl", 0.0) or 0.0),
                    "tp": float(_attr(o, "tp", 0.0) or 0.0),
                    "time_setup": int(_attr(o, "time_setup", 0) or 0),
                    "comment": str(_attr(o, "comment", "") or ""),
                }
            )

        spec = None
        quote = None
        if symbol:
            try:
                spec = self._op_symbol_spec(mt5, symbol)
                quote = {
                    "symbol": spec["requested_symbol"],
                    "broker_symbol": spec["broker_symbol"],
                    "bid": spec["bid"],
                    "ask": spec["ask"],
                    "spread_points": spec["spread_points"],
                    "digits": spec["digits"],
                }
            except Exception as exc:
                quote = {"symbol": str(symbol).upper(), "error": str(exc)}

        return {
            "account": account,
            "positions": positions,
            "orders": orders,
            "quote": quote,
            "spec": spec,
            "ts": int(time.time() * 1000),
        }

    def _op_place_order(self, mt5: Any, payload: dict[str, Any]) -> dict[str, Any]:
        cid = str(payload.get("client_order_id") or "").strip()
        if not cid:
            raise ValueError("client_order_id is required")
        cached = self._idempotency.get(cid)
        if cached:
            return {**cached[1], "deduplicated": True}

        symbol = str(payload.get("symbol") or "").strip()
        side = str(payload.get("side") or "").strip().lower()
        order_type = str(payload.get("order_type") or "market").strip().lower()
        if side not in ("buy", "sell"):
            raise ValueError("side must be 'buy' or 'sell'")
        if order_type not in ("market", "buy_limit", "sell_limit", "buy_stop", "sell_stop"):
            raise ValueError(f"Unsupported order_type '{order_type}'")

        broker_sym, info = self._resolve_broker_symbol(mt5, symbol)
        tick = mt5.symbol_info_tick(broker_sym)
        if tick is None:
            raise RuntimeError(f"No live quote available for {broker_sym}")

        digits = int(_attr(info, "digits", 2) or 2)
        vol = normalize_volume(
            float(payload.get("volume") or 0),
            vol_min=float(_attr(info, "volume_min", 0.01) or 0.01),
            vol_max=float(_attr(info, "volume_max", 100.0) or 100.0),
            vol_step=float(_attr(info, "volume_step", 0.01) or 0.01),
        )
        sl = _round_price(payload.get("sl"), digits)
        tp = _round_price(payload.get("tp"), digits)
        filling = pick_filling_mode(mt5, info)

        bid = float(_attr(tick, "bid", 0.0) or 0.0)
        ask = float(_attr(tick, "ask", 0.0) or 0.0)
        if bid <= 0 or ask <= 0:
            raise RuntimeError(f"Market quote unavailable (closed market?) for {broker_sym}")

        if order_type == "market":
            action = int(getattr(mt5, "TRADE_ACTION_DEAL", 1))
            mt5_type = int(getattr(mt5, "ORDER_TYPE_BUY", 0)) if side == "buy" else int(getattr(mt5, "ORDER_TYPE_SELL", 1))
            price = round(ask if side == "buy" else bid, digits)

            # Optional inline slippage guard (avoids an extra /symbol-spec round-trip before /orders)
            sg = payload.get("slippage_guard")
            if isinstance(sg, dict):
                max_pips = float(sg.get("max_pips") or 0.0)
                m_px = float(sg.get("master_price") or 0.0)
                if max_pips > 0 and m_px > 0:
                    from trading.copy_mirror import check_slippage_guard

                    spec_lite = {
                        "broker_symbol": broker_sym,
                        "digits": digits,
                        "point": float(_attr(info, "point", 0.01) or 0.01),
                    }
                    slip = check_slippage_guard(
                        master_price=m_px,
                        copier_price=price,
                        spec=spec_lite,
                        max_slippage_pips=max_pips,
                        side=side,
                        symbol=broker_sym,
                    )
                    if not slip["ok"]:
                        out = {
                            "ok": False,
                            "skipped": True,
                            "status": "skipped",
                            "broker_symbol": broker_sym,
                            "volume": vol,
                            "requested_price": price,
                            "filled_price": None,
                            "sl": sl or None,
                            "tp": tp or None,
                            "mt5_ticket": None,
                            "mt5_retcode": None,
                            "error": slip["reason"],
                        }
                        self._idempotency[cid] = (time.monotonic(), out)
                        return out
        else:
            action = int(getattr(mt5, "TRADE_ACTION_PENDING", 5))
            type_map = {
                "buy_limit": int(getattr(mt5, "ORDER_TYPE_BUY_LIMIT", 2)),
                "sell_limit": int(getattr(mt5, "ORDER_TYPE_SELL_LIMIT", 3)),
                "buy_stop": int(getattr(mt5, "ORDER_TYPE_BUY_STOP", 4)),
                "sell_stop": int(getattr(mt5, "ORDER_TYPE_SELL_STOP", 5)),
            }
            mt5_type = type_map[order_type]
            raw_price = payload.get("price")
            price = _round_price(raw_price, digits)
            if price <= 0:
                raise ValueError("Pending orders require a positive entry price")

        comment = str(payload.get("comment") or ORDER_COMMENT_PREFIX).strip()[:31]
        request = {
            "action": action,
            "symbol": broker_sym,
            "volume": vol,
            "type": mt5_type,
            "price": price,
            "deviation": int(payload.get("deviation") or 20),
            "magic": FINHUB_MAGIC,
            "comment": comment,
            "type_time": int(getattr(mt5, "ORDER_TIME_GTC", 0)),
            "type_filling": filling,
        }
        if sl > 0:
            request["sl"] = sl
        if tp > 0:
            request["tp"] = tp

        result = mt5.order_send(request)
        if result is None:
            last_err = mt5.last_error() if hasattr(mt5, "last_error") else ("order_send returned None",)
            out = {
                "ok": False,
                "status": "error",
                "broker_symbol": broker_sym,
                "volume": vol,
                "requested_price": price,
                "filled_price": None,
                "sl": sl or None,
                "tp": tp or None,
                "mt5_ticket": None,
                "mt5_retcode": None,
                "error": f"order_send failed: {last_err}",
            }
            self._idempotency[cid] = (time.monotonic(), out)
            return out

        retcode = int(_attr(result, "retcode", -1) or -1)
        ticket = int(_attr(result, "order", 0) or _attr(result, "deal", 0) or 0) or None
        filled = float(_attr(result, "price", 0.0) or 0.0) or None
        ok = retcode in SUCCESS_RETCODES
        status = ("filled" if order_type == "market" else "placed") if ok else "rejected"
        err_msg = None if ok else (str(_attr(result, "comment", "") or "") or f"MT5 rejected order (retcode {retcode})")

        out = {
            "ok": ok,
            "status": status,
            "broker_symbol": broker_sym,
            "volume": vol,
            "requested_price": price,
            "filled_price": round(filled, digits) if filled else None,
            "sl": sl or None,
            "tp": tp or None,
            "mt5_ticket": ticket,
            "mt5_retcode": retcode,
            "error": err_msg,
        }
        self._idempotency[cid] = (time.monotonic(), out)
        return out

    def _op_modify_position(self, mt5: Any, payload: dict[str, Any]) -> dict[str, Any]:
        ticket = int(payload.get("ticket") or 0)
        if ticket <= 0:
            raise ValueError("Valid position ticket is required")
        positions = mt5.positions_get(ticket=ticket) or []
        if not positions:
            raise ValueError(f"Open position #{ticket} not found")
        pos = positions[0]
        broker_sym = str(_attr(pos, "symbol", "") or "")
        info = mt5.symbol_info(broker_sym)
        digits = int(_attr(info, "digits", 2) or 2) if info is not None else 2

        sl = _round_price(payload.get("sl"), digits) if "sl" in payload else float(_attr(pos, "sl", 0.0) or 0.0)
        tp = _round_price(payload.get("tp"), digits) if "tp" in payload else float(_attr(pos, "tp", 0.0) or 0.0)
        request = {
            "action": int(getattr(mt5, "TRADE_ACTION_SLTP", 6)),
            "position": ticket,
            "symbol": broker_sym,
            "sl": sl,
            "tp": tp,
            "magic": FINHUB_MAGIC,
        }
        result = mt5.order_send(request)
        retcode = int(_attr(result, "retcode", -1) or -1) if result is not None else None
        ok = retcode in SUCCESS_RETCODES if retcode is not None else False
        return {
            "ok": ok,
            "status": "modified" if ok else "rejected",
            "broker_symbol": broker_sym,
            "mt5_ticket": ticket,
            "sl": sl or None,
            "tp": tp or None,
            "mt5_retcode": retcode,
            "error": None if ok else (str(_attr(result, "comment", "") or "") or f"Modify rejected (retcode {retcode})"),
        }

    def _op_close_position(self, mt5: Any, payload: dict[str, Any]) -> dict[str, Any]:
        cid = str(payload.get("client_order_id") or "").strip()
        if cid and cid in self._idempotency:
            return {**self._idempotency[cid][1], "deduplicated": True}

        ticket = int(payload.get("ticket") or 0)
        if ticket <= 0:
            raise ValueError("Valid position ticket is required")
        positions = mt5.positions_get(ticket=ticket) or []
        if not positions:
            raise ValueError(f"Open position #{ticket} not found")
        pos = positions[0]
        broker_sym = str(_attr(pos, "symbol", "") or "")
        ptype = int(_attr(pos, "type", 0) or 0)
        open_vol = float(_attr(pos, "volume", 0.0) or 0.0)
        info = mt5.symbol_info(broker_sym)
        if info is None:
            raise RuntimeError(f"Symbol info missing for {broker_sym}")
        tick = mt5.symbol_info_tick(broker_sym)
        if tick is None:
            raise RuntimeError(f"No live quote available to close {broker_sym}")

        digits = int(_attr(info, "digits", 2) or 2)
        req_vol = payload.get("volume")
        vol = open_vol if req_vol is None else min(open_vol, float(req_vol))
        vol = normalize_volume(
            vol,
            vol_min=float(_attr(info, "volume_min", 0.01) or 0.01),
            vol_max=open_vol,
            vol_step=float(_attr(info, "volume_step", 0.01) or 0.01),
        )

        # Close BUY with SELL at Bid; close SELL with BUY at Ask
        close_type = int(getattr(mt5, "ORDER_TYPE_SELL", 1)) if ptype == 0 else int(getattr(mt5, "ORDER_TYPE_BUY", 0))
        close_price = round(float(_attr(tick, "bid", 0.0) if ptype == 0 else _attr(tick, "ask", 0.0)), digits)
        request = {
            "action": int(getattr(mt5, "TRADE_ACTION_DEAL", 1)),
            "position": ticket,
            "symbol": broker_sym,
            "volume": vol,
            "type": close_type,
            "price": close_price,
            "deviation": int(payload.get("deviation") or 25),
            "magic": FINHUB_MAGIC,
            "comment": f"{ORDER_COMMENT_PREFIX} close",
            "type_time": int(getattr(mt5, "ORDER_TIME_GTC", 0)),
            "type_filling": pick_filling_mode(mt5, info),
        }
        result = mt5.order_send(request)
        retcode = int(_attr(result, "retcode", -1) or -1) if result is not None else None
        ok = retcode in SUCCESS_RETCODES if retcode is not None else False
        filled = float(_attr(result, "price", 0.0) or 0.0) if result is not None else None
        out = {
            "ok": ok,
            "status": "closed" if ok else "rejected",
            "broker_symbol": broker_sym,
            "side": "buy" if ptype == 0 else "sell",
            "volume": vol,
            "requested_price": close_price,
            "filled_price": round(filled, digits) if filled else None,
            "mt5_ticket": ticket,
            "mt5_retcode": retcode,
            "error": None if ok else (str(_attr(result, "comment", "") or "") or f"Close rejected (retcode {retcode})"),
        }
        if cid:
            self._idempotency[cid] = (time.monotonic(), out)
        return out

    def _op_cancel_order(self, mt5: Any, payload: dict[str, Any]) -> dict[str, Any]:
        ticket = int(payload.get("ticket") or 0)
        if ticket <= 0:
            raise ValueError("Valid order ticket is required")
        orders = mt5.orders_get(ticket=ticket) or []
        broker_sym = str(_attr(orders[0], "symbol", "") or "") if orders else ""
        request = {
            "action": int(getattr(mt5, "TRADE_ACTION_REMOVE", 8)),
            "order": ticket,
        }
        result = mt5.order_send(request)
        retcode = int(_attr(result, "retcode", -1) or -1) if result is not None else None
        ok = retcode in SUCCESS_RETCODES if retcode is not None else False
        return {
            "ok": ok,
            "status": "canceled" if ok else "rejected",
            "broker_symbol": broker_sym or None,
            "mt5_ticket": ticket,
            "mt5_retcode": retcode,
            "error": None if ok else (str(_attr(result, "comment", "") or "") or f"Cancel rejected (retcode {retcode})"),
        }


def create_worker_app(engine: TradeWorkerEngine, worker_secret: str) -> FastAPI:
    def _auth(token: str | None) -> None:
        if worker_secret and token != worker_secret:
            raise HTTPException(status_code=401, detail="Unauthorized worker call")

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        yield
        engine.stop()

    app = FastAPI(title="finhubkh-mt5-trade-worker", lifespan=lifespan)

    @app.get("/health")
    def health(x_worker_token: str | None = Header(default=None)):
        _auth(x_worker_token)
        return {
            "ok": engine.connected,
            "account": engine._account_summary,
            "time": datetime.now(timezone.utc).isoformat(),
        }

    @app.get("/snapshot")
    def snapshot(
        symbol: str | None = Query(default=None),
        fast: bool = Query(default=False),
        x_worker_token: str | None = Header(default=None),
    ):
        _auth(x_worker_token)
        try:
            return engine.call("snapshot", {"symbol": symbol, "fast": fast})
        except Exception as exc:
            return JSONResponse({"error": str(exc)}, status_code=502)

    @app.get("/symbol-spec")
    def symbol_spec(symbol: str = Query(""), x_worker_token: str | None = Header(default=None)):
        _auth(x_worker_token)
        try:
            return engine.call("symbol_spec", {"symbol": symbol})
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        except Exception as exc:
            return JSONResponse({"error": str(exc)}, status_code=502)

    @app.post("/orders")
    def place_order(body: dict[str, Any], x_worker_token: str | None = Header(default=None)):
        _auth(x_worker_token)
        try:
            res = engine.call("place_order", body)
            return JSONResponse(res, status_code=200 if res.get("ok") else 422)
        except ValueError as exc:
            return JSONResponse({"ok": False, "status": "error", "error": str(exc)}, status_code=400)
        except Exception as exc:
            return JSONResponse({"ok": False, "status": "error", "error": str(exc)}, status_code=502)

    @app.patch("/positions/{ticket}")
    def modify_position(ticket: int, body: dict[str, Any], x_worker_token: str | None = Header(default=None)):
        _auth(x_worker_token)
        try:
            res = engine.call("modify_position", {**body, "ticket": ticket})
            return JSONResponse(res, status_code=200 if res.get("ok") else 422)
        except ValueError as exc:
            return JSONResponse({"ok": False, "status": "error", "error": str(exc)}, status_code=400)
        except Exception as exc:
            return JSONResponse({"ok": False, "status": "error", "error": str(exc)}, status_code=502)

    @app.post("/positions/{ticket}/close")
    def close_position(ticket: int, body: dict[str, Any], x_worker_token: str | None = Header(default=None)):
        _auth(x_worker_token)
        try:
            res = engine.call("close_position", {**body, "ticket": ticket})
            return JSONResponse(res, status_code=200 if res.get("ok") else 422)
        except ValueError as exc:
            return JSONResponse({"ok": False, "status": "error", "error": str(exc)}, status_code=400)
        except Exception as exc:
            return JSONResponse({"ok": False, "status": "error", "error": str(exc)}, status_code=502)

    @app.delete("/orders/{ticket}")
    def cancel_order(ticket: int, x_worker_token: str | None = Header(default=None)):
        _auth(x_worker_token)
        try:
            res = engine.call("cancel_order", {"ticket": ticket})
            return JSONResponse(res, status_code=200 if res.get("ok") else 422)
        except ValueError as exc:
            return JSONResponse({"ok": False, "status": "error", "error": str(exc)}, status_code=400)
        except Exception as exc:
            return JSONResponse({"ok": False, "status": "error", "error": str(exc)}, status_code=502)

    return app


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()

    # Credentials + worker secret arrive strictly via a single JSON line on stdin (never argv/env/disk)
    raw = sys.stdin.readline()
    if not raw:
        sys.stderr.write("Missing startup credentials on stdin\n")
        sys.exit(2)
    cfg = json.loads(raw)

    engine = TradeWorkerEngine(
        terminal_path=str(cfg.get("terminal_path") or ""),
        login=int(cfg["login"]),
        password=str(cfg["password"]),
        server=str(cfg["server"]),
        init_timeout_ms=int(cfg.get("init_timeout_ms") or 45000),
    )
    worker_secret = str(cfg.get("worker_secret") or "")
    # Scrub local dict reference right after handoff
    cfg["password"] = ""
    del cfg

    try:
        account_info = engine.start(wait_timeout=55.0)
    except Exception as exc:
        # Print structured startup error to stderr so TradePoolManager surfaces the exact message
        sys.stderr.write(json.dumps({"startup_error": str(exc)}) + "\n")
        sys.stderr.flush()
        sys.exit(3)

    # Signal ready to parent pool manager
    sys.stdout.write(json.dumps({"ready": True, "port": args.port, "account": account_info}) + "\n")
    sys.stdout.flush()

    import uvicorn

    app = create_worker_app(engine, worker_secret)
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
