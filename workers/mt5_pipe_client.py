"""Direct MT5 named-pipe IPC client (bypasses broken MetaTrader5.pyd handshake).

Protocol reverse-engineered to match the official Python package / go-mt5.
Pipe name: \\\\.\\pipe\\MT5.Terminal.<SHA256(UTF-16LE('\\\\?\\' + lower(exe_path)))>
"""

from __future__ import annotations

import ctypes
import hashlib
import logging
import struct
import subprocess
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional

from workers.terminal_process import parse_pid_cmdline_table, parse_wmic_csv_pids, terminal_pid_query

GENERIC_READ = 0x80000000
GENERIC_WRITE = 0x40000000
OPEN_EXISTING = 3

CMD_INITIALIZE = 4
CMD_LOGIN = 100
CMD_ACCOUNT_INFO = 190
CMD_TERMINAL_INFO = 180
CMD_HISTORY_DEALS_GET = 151
CMD_HISTORY_DEALS_TOTAL = 150

# A terminal launched just now needs a few seconds before its pipe opens and a
# few more to log in. Wait on those events instead of a fixed sleep.
LAUNCH_PIPE_TIMEOUT_MS = 45000
# A healthy already-running terminal answers its pipe almost immediately; fail
# fast so a wedged/IPC-less process is killed and relaunched instead of hanging.
EXISTING_PIPE_TIMEOUT_MS = 10000
LOGIN_WAIT_S = 20.0
LOGIN_POLL_S = 0.25
KILL_WAIT_S = 5.0
PIPE_GONE_WAIT_S = 2.0
PIPE_SETTLE_AFTER_KILL_S = 0.25

SYNCHRONIZE = 0x00100000

HISTORY_SETTLE_PAUSE_S = 1.5
HISTORY_SETTLE_MAX_READS = 8

log = logging.getLogger(__name__)

# Config-only / offline sessions often report this company with a zero balance.
_METAQUOTES_COMPANIES = {
    "metaquotes ltd",
    "metaquotes ltd.",
    "metaquotes software corp.",
    "metaquotes software corp",
}

try:
    _k32 = ctypes.windll.kernel32
except AttributeError:  # not Windows (unit tests); every pipe call needs Windows
    _k32 = None
try:
    _k32.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
    _k32.OpenProcess.restype = ctypes.c_void_p
    _k32.WaitForSingleObject.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
    _k32.WaitForSingleObject.restype = ctypes.c_uint32
except Exception:
    pass
try:
    _k32.CancelIoEx.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
    _k32.CancelIoEx.restype = ctypes.c_int
except Exception:
    pass


def pipe_name_for_path(terminal_path: str) -> str:
    path = str(Path(terminal_path))
    digest = hashlib.sha256(("\\\\?\\" + path.lower()).encode("utf-16le")).hexdigest().upper()
    return r"\\.\pipe\MT5.Terminal." + digest


def _write_string(s: str) -> bytes:
    data = s.encode("utf-16le")
    return struct.pack("<I", len(s)) + data


def _read_fixed_string(buf: bytes, offset: int, slot_bytes: int) -> tuple[str, int]:
    end = offset + slot_bytes
    chunk = buf[offset:end]
    chars = []
    for i in range(0, len(chunk) - 1, 2):
        c = struct.unpack_from("<H", chunk, i)[0]
        if c == 0:
            break
        chars.append(c)
    return "".join(chr(c) for c in chars), end


@dataclass
class Deal:
    ticket: int
    order: int
    time: int
    time_msc: int
    type: int
    entry: int
    magic: int
    position_id: int
    reason: int
    volume: float
    price: float
    commission: float
    swap: float
    profit: float
    fee: float
    symbol: str
    comment: str
    external_id: str
    sl: float = 0.0


class Mt5PipeClient:
    def __init__(self):
        self._handle = None
        self._last_error = (0, "Success")
        self._path = ""
        self._build = 0
        # True when the last initialize/login started the terminal on a new session.
        self.launched = False

    def last_error(self):
        return self._last_error

    def _set_error(self, code: int, msg: str):
        self._last_error = (code, msg)

    def _open_pipe(self, name: str, timeout_ms: int) -> bool:
        deadline = time.time() + timeout_ms / 1000.0
        name_w = ctypes.create_unicode_buffer(name)
        while time.time() < deadline:
            _k32.SetLastError(0)
            h = _k32.CreateFileW(
                name_w, GENERIC_READ | GENERIC_WRITE, 0, None, OPEN_EXISTING, 0, None
            )
            if h not in (0, -1, None):
                self._handle = h
                return True
            err = _k32.GetLastError()
            # ERROR_PIPE_BUSY = 231
            if err not in (2, 231):  # not found or busy — keep waiting
                pass
            _k32.WaitNamedPipeW(name_w, 2000)
            time.sleep(0.2)
        return False

    def _pids_for_terminal_path(self, terminal_path: str) -> list[int]:
        """PIDs whose CommandLine launched this exact terminal64.exe path."""
        if not terminal_path:
            return []
        # Prefer PowerShell (wmic is deprecated on newer Windows Server).
        try:
            out = subprocess.check_output(
                ["powershell", "-NoProfile", "-Command", terminal_pid_query()],
                text=True,
                errors="replace",
                timeout=15,
            )
            pids = parse_pid_cmdline_table(out, terminal_path)
            if pids:
                return pids
        except Exception:
            pass
        try:
            out = subprocess.check_output(
                [
                    "wmic",
                    "process",
                    "where",
                    "name='terminal64.exe'",
                    "get",
                    "ProcessId,CommandLine",
                    "/FORMAT:CSV",
                ],
                text=True,
                errors="replace",
                timeout=15,
            )
            return parse_wmic_csv_pids(out, terminal_path)
        except Exception:
            return []

    def _kill_terminals(self, terminal_path: str | None = None):
        """Kill only the terminal for `terminal_path` (not every terminal64.exe)."""
        path = terminal_path or self._path
        pids = self._pids_for_terminal_path(path) if path else []
        if pids:
            for pid in pids:
                try:
                    subprocess.run(
                        ["taskkill", "/F", "/PID", str(pid), "/T"],
                        capture_output=True,
                        text=True,
                        timeout=20,
                    )
                except Exception:
                    pass
            self._wait_pids_exit(pids, KILL_WAIT_S)
            self._wait_pipe_gone(path, PIPE_GONE_WAIT_S)
            return
        # Fallback when we cannot resolve PIDs: never wipe sibling slots.
        if path:
            return
        try:
            subprocess.run(
                ["taskkill", "/F", "/IM", "terminal64.exe", "/T"],
                capture_output=True,
                text=True,
            )
        except Exception:
            pass
        time.sleep(2)

    @staticmethod
    def _wait_pids_exit(pids: list[int], timeout_s: float) -> None:
        """Return once every pid has exited (or timeout_s has passed)."""
        deadline = time.time() + timeout_s
        for pid in pids:
            handle = None
            try:
                handle = _k32.OpenProcess(SYNCHRONIZE, False, int(pid))
            except Exception:
                handle = None
            if not handle:
                continue  # already gone
            try:
                left_ms = max(0, int((deadline - time.time()) * 1000))
                _k32.WaitForSingleObject(handle, left_ms)
            except Exception:
                time.sleep(1.5)
            finally:
                try:
                    _k32.CloseHandle(handle)
                except Exception:
                    pass

    @staticmethod
    def _wait_pipe_gone(path: str, timeout_s: float = PIPE_GONE_WAIT_S) -> None:
        """Wait until the killed terminal's named pipe disappears before relaunching.

        Starting a new terminal64.exe while the previous instance's kernel pipe
        handle is still tearing down can make MT5 boot with "IPC dispatcher not
        started", leaving the process alive with no pipe.
        """
        if _k32 is None or not path:
            return
        name_w = ctypes.create_unicode_buffer(pipe_name_for_path(path))
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            _k32.SetLastError(0)
            exists = bool(_k32.WaitNamedPipeW(name_w, 50))
            err = _k32.GetLastError()
            # ERROR_FILE_NOT_FOUND (2): pipe object is gone.
            if not exists and err == 2:
                time.sleep(PIPE_SETTLE_AFTER_KILL_S)
                return
            time.sleep(0.1)

    def _write_login_ini(self, path: str, login: int, password: str, server: str) -> Path:
        cfg_dir = Path(path).parent / "Config"
        cfg_dir.mkdir(parents=True, exist_ok=True)
        ini = cfg_dir / "finhub_bridge_login.ini"
        # MetaTrader /config: login file — IPC Login cmd is broken on build 6230+.
        body = (
            "[Common]\r\n"
            f"Login={int(login)}\r\n"
            f"Password={password}\r\n"
            f"Server={server}\r\n"
        )
        ini.write_text(body, encoding="ascii", errors="replace")
        return ini

    def _start_terminal(
        self,
        path: str,
        *,
        portable: bool,
        login: int | None = None,
        password: str | None = None,
        server: str | None = None,
        restart: bool = False,
    ) -> bool:
        """Launch the terminal unless it is already running. True if it launched."""
        if restart:
            self._kill_terminals(path)
        elif self._pids_for_terminal_path(path):
            # This slot is already up — do not treat a sibling terminal64 as "ready".
            return False

        args = [path]
        if portable:
            args.append("/portable")
            portable_txt = Path(path).parent / "portable.txt"
            if not portable_txt.exists():
                portable_txt.write_text("", encoding="ascii")
        if login is not None and password is not None and server is not None:
            ini = self._write_login_ini(path, int(login), password, server)
            args.append(f"/config:{ini}")
        subprocess.Popen(args, cwd=str(Path(path).parent))
        # No fixed sleep: the caller waits for the pipe, then for the login.
        return True

    def _read_exact(self, size: int) -> bytes:
        buf = bytearray()
        while len(buf) < size:
            chunk = (ctypes.c_char * (size - len(buf)))()
            read = ctypes.c_uint(0)
            if not _k32.ReadFile(self._handle, chunk, size - len(buf), ctypes.byref(read), None):
                raise OSError(f"ReadFile failed ({_k32.GetLastError()})")
            if read.value == 0:
                raise OSError("ReadFile returned 0 bytes")
            buf.extend(bytes(chunk[: read.value]))
        return bytes(buf)

    def _send(self, cmd: int, params: bytes = b"", *, timeout_s: float = 90.0) -> bytes:
        if not self._handle:
            raise RuntimeError("pipe not open")
        payload_len = 4 + len(params)
        req = struct.pack("<II", payload_len, cmd) + params
        written = ctypes.c_uint(0)
        if not _k32.WriteFile(self._handle, req, len(req), ctypes.byref(written), None):
            raise OSError(f"WriteFile failed ({_k32.GetLastError()})")

        # Named-pipe ReadFile can block forever if MT5 freezes — bound it so the
        # worker heartbeat/lock can recover instead of wedging the whole queue.
        import concurrent.futures

        def _read_response() -> bytes:
            raw_len = self._read_exact(4)
            plen = struct.unpack("<I", raw_len)[0]
            if plen > 64 * 1024 * 1024:
                raise OSError(f"absurd pipe payload length {plen}")
            return self._read_exact(plen)

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            fut = pool.submit(_read_response)
            try:
                payload = fut.result(timeout=timeout_s)
            except concurrent.futures.TimeoutError as exc:
                try:
                    _k32.CancelIoEx(self._handle, None)
                except Exception:
                    pass
                self.shutdown()
                raise TimeoutError(f"MT5 pipe read timed out after {timeout_s:.0f}s (cmd {cmd})") from exc

        if len(payload) < 8:
            raise OSError("short response")
        echo, success = struct.unpack_from("<II", payload, 0)
        data = bytes(payload[8:])
        if not success:
            # Remaining may contain error code
            code = struct.unpack_from("<i", data, 0)[0] if len(data) >= 4 else -1
            self._set_error(code, f"cmd {cmd} failed")
            raise RuntimeError(f"MT5 cmd {cmd} failed code={code}")
        return data

    def _connect_and_init(self, path: str, timeout: int) -> bool:
        name = pipe_name_for_path(path)
        if not self._open_pipe(name, timeout):
            self._set_error(-10005, "IPC timeout")
            return False
        try:
            data = self._send(CMD_INITIALIZE, struct.pack("<I", 3) + _write_string("Python"))
        except (OSError, TimeoutError) as exc:
            self.shutdown()
            self._set_error(-10005, f"IPC timeout ({exc})")
            return False
        if len(data) >= 4:
            self._build = struct.unpack("<I", data[:4])[0]
        return True

    def _account_matches(self, info, login: int, server: str) -> bool:
        current = int(getattr(info, "login", 0) or 0) if info else 0
        return current == int(login) and self._session_is_live(info, server)

    def _await_session(self, login: int, server: str, timeout_s: float = LOGIN_WAIT_S):
        """Poll until the terminal is on `login` and connected. Returns (info, ok)."""
        deadline = time.time() + timeout_s
        info = None
        while True:
            info = self.account_info()
            if self._account_matches(info, login, server):
                return info, True
            if time.time() >= deadline:
                return info, False
            time.sleep(LOGIN_POLL_S)

    def _set_session_error(self, info, login: int, server: str) -> None:
        current = int(getattr(info, "login", 0) or 0) if info else 0
        if current != int(login):
            self._set_error(
                -6,
                f"Authorization failed (terminal login={current}, wanted={login})",
            )
            return
        company = getattr(info, "company", "") or "?"
        self._set_error(
            -6,
            "Authorization failed (not connected to trade server"
            f" — company={company})",
        )

    def _relaunch_and_login(self, path: str, login: int, password: str, server: str, *, portable: bool, timeout: int) -> bool:
        """Restart this terminal on `login` via /config and wait until it is live."""
        self.shutdown()
        t_kill = time.time()
        self._start_terminal(
            path,
            portable=portable,
            login=int(login),
            password=password,
            server=server,
            restart=True,
        )
        t0 = time.time()
        if not self._connect_and_init(path, max(int(timeout), LAUNCH_PIPE_TIMEOUT_MS)):
            log.warning("mt5 relaunch pipe unreachable path=%s; killing broken terminal", path)
            self._kill_terminals(path)
            return False
        t_pipe = time.time() - t0
        info, ok = self._await_session(login, server)
        self.launched = True
        log.info(
            "mt5 relaunch path=%s restart=%.1fs pipe=%.1fs live=%.1fs ok=%s",
            path,
            t0 - t_kill,
            t_pipe,
            time.time() - t0,
            ok,
        )
        if not ok:
            self._set_session_error(info, login, server)
            return False
        return True

    def initialize(
        self,
        path: str,
        login: int | None = None,
        password: str | None = None,
        server: str | None = None,
        timeout: int = 60000,
        portable: bool = True,
    ) -> bool:
        path = str(Path(path)) if path else ""
        if not path:
            self._set_error(-10004, "No terminal path")
            return False
        self._path = path
        self.launched = False
        try:
            need_creds = login is not None and password is not None and server is not None
            # Start (or reuse) terminal; if we need a specific account, prefer config login.
            t0 = time.time()
            launched = self._start_terminal(
                path,
                portable=portable,
                login=int(login) if need_creds else None,
                password=password if need_creds else None,
                server=server if need_creds else None,
                restart=False,
            )
            pipe_timeout = (
                max(int(timeout), LAUNCH_PIPE_TIMEOUT_MS)
                if launched
                else min(int(timeout), EXISTING_PIPE_TIMEOUT_MS)
            )
            if not self._connect_and_init(path, pipe_timeout):
                if launched:
                    # Fresh terminal never brought up its IPC pipe — kill it so later
                    # jobs do not keep trying to reuse a dead-IPC process.
                    log.warning("mt5 launch pipe unreachable path=%s; killing broken terminal", path)
                    self._kill_terminals(path)
                    return False
                # Already-running terminal has no working IPC (e.g. "IPC dispatcher
                # not started" or wedged). Kill and relaunch it once to self-heal.
                log.warning("mt5 running terminal pipe unreachable path=%s; restarting", path)
                if need_creds:
                    if not self._relaunch_and_login(
                        path, int(login), password, server, portable=portable, timeout=timeout
                    ):
                        return False
                    self._set_error(0, "Success")
                    return True
                self._start_terminal(path, portable=portable, restart=True)
                if not self._connect_and_init(path, max(int(timeout), LAUNCH_PIPE_TIMEOUT_MS)):
                    self._kill_terminals(path)
                    return False
                self._set_error(0, "Success")
                return True

            if need_creds:
                if launched:
                    # Fresh start with /config: wait for its own login to finish.
                    info, ok = self._await_session(int(login), server)
                    self.launched = True
                    log.info(
                        "mt5 launch path=%s live=%.1fs ok=%s",
                        path,
                        time.time() - t0,
                        ok,
                    )
                    if not ok:
                        self._set_session_error(info, int(login), server)
                        return False
                elif not self._account_matches(self.account_info(), int(login), server):
                    # Wrong/missing/offline account — relaunch with /config login ini.
                    if not self._relaunch_and_login(
                        path, int(login), password, server, portable=portable, timeout=timeout
                    ):
                        return False

            self._set_error(0, "Success")
            return True
        except Exception as e:
            self._set_error(-10005, f"IPC timeout ({e})")
            self.shutdown()
            return False

    def login(self, login: int, password: str, server: str) -> bool:
        """Switch account via terminal relaunch + /config (IPC Login is unreliable)."""
        if not self._path:
            self._set_error(-10004, "No terminal path")
            return False
        self.launched = False
        try:
            if not self._relaunch_and_login(
                self._path, int(login), password, server, portable=True, timeout=60000
            ):
                return False
            self._set_error(0, "Success")
            return True
        except Exception as e:
            self._set_error(-6, f"Authorization failed ({e})")
            return False

    def account_info(self):
        try:
            data = self._send(CMD_ACCOUNT_INFO, b"")
            if len(data) < 8:
                return None

            # Layout matches MetaTrader5.pyd / go-mt5 / mt5-rs (login @0, balance @35,
            # fixed strings @147: name256 + server128 + currency64 + company256).
            class Info:
                pass

            info = Info()
            info.login = struct.unpack_from("<q", data, 0)[0]
            info.balance = struct.unpack_from("<d", data, 35)[0] if len(data) >= 43 else 0.0
            info.equity = struct.unpack_from("<d", data, 59)[0] if len(data) >= 67 else 0.0
            if len(data) >= 147 + 256 + 128 + 64 + 256:
                off = 147
                info.name, off = _read_fixed_string(data, off, 256)
                info.server, off = _read_fixed_string(data, off, 128)
                info.currency, off = _read_fixed_string(data, off, 64)
                info.company, off = _read_fixed_string(data, off, 256)
            else:
                info.name = info.server = info.currency = info.company = ""
            return info
        except Exception as e:
            self._set_error(-1, str(e))
            return None

    def terminal_connected(self) -> bool:
        """True when the terminal has an active trade-server connection."""
        try:
            data = self._send(CMD_TERMINAL_INFO, b"")
            return len(data) > 6 and data[6] != 0
        except Exception:
            return False

    def _session_is_live(self, info, wanted_server: str) -> bool:
        """Reject config-only sessions that never reached the broker."""
        if not info:
            return False
        if not self.terminal_connected():
            return False
        got_server = str(getattr(info, "server", "") or "").strip().lower()
        want_server = str(wanted_server or "").strip().lower()
        if want_server and got_server and got_server != want_server:
            return False
        company = str(getattr(info, "company", "") or "").strip().lower()
        if company in _METAQUOTES_COMPANIES and "metaquotes" not in want_server:
            return False
        return True

    def history_deals_get(self, date_from, date_to, group=None):
        try:
            if isinstance(date_from, datetime):
                date_from = int(date_from.timestamp())
            if isinstance(date_to, datetime):
                date_to = int(date_to.timestamp())
            params = struct.pack("<qq", int(date_from), int(date_to))
            data = self._send(CMD_HISTORY_DEALS_GET, params)
            if len(data) < 4:
                return []
            count = struct.unpack_from("<I", data, 0)[0]
            pos = 4
            deals = []
            for _ in range(count):
                if pos + 8 * 5 + 4 * 3 + 8 * 6 + 64 * 3 > len(data):
                    break
                ticket = struct.unpack_from("<q", data, pos)[0]
                pos += 8
                order = struct.unpack_from("<q", data, pos)[0]
                pos += 8
                t = struct.unpack_from("<q", data, pos)[0]
                pos += 8
                t_msc = struct.unpack_from("<q", data, pos)[0]
                pos += 8
                dtype = struct.unpack_from("<I", data, pos)[0]
                pos += 4
                entry = struct.unpack_from("<I", data, pos)[0]
                pos += 4
                magic = struct.unpack_from("<q", data, pos)[0]
                pos += 8
                position_id = struct.unpack_from("<q", data, pos)[0]
                pos += 8
                reason = struct.unpack_from("<I", data, pos)[0]
                pos += 4
                volume = struct.unpack_from("<d", data, pos)[0]
                pos += 8
                price = struct.unpack_from("<d", data, pos)[0]
                pos += 8
                commission = struct.unpack_from("<d", data, pos)[0]
                pos += 8
                swap = struct.unpack_from("<d", data, pos)[0]
                pos += 8
                profit = struct.unpack_from("<d", data, pos)[0]
                pos += 8
                fee = struct.unpack_from("<d", data, pos)[0]
                pos += 8
                symbol, pos = _read_fixed_string(data, pos, 64)
                comment, pos = _read_fixed_string(data, pos, 64)
                external_id, pos = _read_fixed_string(data, pos, 64)
                deals.append(
                    Deal(
                        ticket=ticket,
                        order=order,
                        time=t,
                        time_msc=t_msc,
                        type=dtype,
                        entry=entry,
                        magic=magic,
                        position_id=position_id,
                        reason=reason,
                        volume=volume,
                        price=price,
                        commission=commission,
                        swap=swap,
                        profit=profit,
                        fee=fee,
                        symbol=symbol,
                        comment=comment,
                        external_id=external_id,
                    )
                )
            return deals
        except Exception as e:
            self._set_error(-1, str(e))
            return None

    def _scrub_login_ini(self, path: str | None = None) -> None:
        terminal = path or ""
        if not terminal:
            return
        ini = Path(terminal).parent / "Config" / "finhub_bridge_login.ini"
        try:
            if ini.is_file():
                ini.unlink()
        except OSError:
            pass

    def shutdown(self):
        if self._handle:
            try:
                _k32.CloseHandle(self._handle)
            except Exception:
                pass
            self._handle = None


class MetaTrader5PipeAdapter:
    """Drop-in replacement for MetaTrader5Adapter using direct pipe IPC."""

    def __init__(self, client: Optional[Mt5PipeClient] = None):
        self._client = client or Mt5PipeClient()
        self._session_ready = False
        self._path = ""
        self._login = None
        self._password = None
        self._server = None
        # Set after a login that (re)started the terminal: its history may still
        # be loading, so history_deals re-reads until the count stops changing.
        self._settle_history = False

    def _same_session(self, path, login, password, server) -> bool:
        return (
            self._session_ready
            and self._path == str(Path(path or ""))
            and self._login == int(login)
            and self._password == password
            and self._server == server
        )

    def initialize(self, path, login, password, server, timeout_ms=15000) -> bool:
        # Keep native Windows path separators — forward slashes hash to the wrong pipe.
        normalized = str(Path(path)) if path else ""
        login_i = int(login)

        if self._same_session(normalized, login_i, password, server):
            return True

        if self._session_ready:
            # Switch accounts in place only on the job's own terminal. A job for
            # another terminal reconnects there instead, so a terminal already on
            # this account is reused without a restart.
            if self._path == normalized:
                try:
                    if self._client.login(login_i, password, server):
                        self._path = normalized
                        self._login = login_i
                        self._password = password
                        self._server = server
                        self._settle_history = True
                        return True
                except Exception:
                    pass
            self.shutdown()

        ok = bool(
            self._client.initialize(
                path=normalized,
                login=login_i,
                password=password,
                server=server,
                timeout=timeout_ms,
                portable=True,
            )
        )
        if ok:
            self._session_ready = True
            self._path = normalized
            self._login = login_i
            self._password = password
            self._server = server
            self._settle_history = bool(getattr(self._client, "launched", False))
        else:
            self._session_ready = False
        return ok

    def last_error(self):
        return self._client.last_error()

    def shutdown(self, force: bool = True):
        if not force:
            return
        path = self._path
        self._session_ready = False
        self._login = None
        self._password = None
        self._server = None
        self._path = ""
        self._client._scrub_login_ini(path)
        self._client.shutdown()

    def history_deals(self, date_from, date_to, on_chunk: Callable | None = None) -> list[dict]:
        from workers.mt5_adapter import (
            HISTORY_CHUNK_DAYS,
            _deal_type_int,
            keep_history_deal,
            map_history_deal,
        )
        from datetime import timedelta

        chunk = timedelta(days=HISTORY_CHUNK_DAYS)

        def fetch() -> list:
            out = []
            cursor = date_from
            while cursor < date_to:
                nxt = min(cursor + chunk, date_to)
                batch = self._client.history_deals_get(cursor, nxt) or []
                out.extend(batch)
                cursor = nxt
                if callable(on_chunk):
                    try:
                        on_chunk()
                    except Exception:
                        pass
            return out

        raw = fetch()
        if self._settle_history:
            # Right after a login/relaunch MT5 may serve stale local cache while still
            # downloading recent deals from the broker. Re-read until settled; on full
            # history fetches also verify deal ledger sum against account_info().balance.
            expected_balance: float | None = None
            is_full_window = False
            try:
                is_full_window = (date_to - date_from).days >= 365
            except Exception:
                is_full_window = False
            acct_fn = getattr(self._client, "account_info", None)
            has_account_info = callable(acct_fn)
            if is_full_window and has_account_info:
                try:
                    info = acct_fn()
                    if info is not None and getattr(info, "balance", None) is not None:
                        expected_balance = float(info.balance)
                except Exception:
                    expected_balance = None

            def _ledger_matches(items: list) -> bool:
                if expected_balance is None:
                    return True
                total = sum(
                    float(getattr(d, "profit", 0) or 0)
                    + float(getattr(d, "swap", 0) or 0)
                    + float(getattr(d, "commission", 0) or 0)
                    + float(getattr(d, "fee", 0) or 0)
                    for d in items
                )
                return abs(total - expected_balance) <= 0.05

            counts = [len(raw)]
            stable = 0
            grew = False
            for _ in range(HISTORY_SETTLE_MAX_READS):
                time.sleep(HISTORY_SETTLE_PAUSE_S)
                again = fetch()
                counts.append(len(again))
                if len(again) != len(raw):
                    raw = again
                    grew = True
                    stable = 0
                    continue
                stable += 1
                if expected_balance is not None and not _ledger_matches(raw):
                    # Balance still disagrees with local cache — give broker more time
                    # (up to 3 stable reads or HISTORY_SETTLE_MAX_READS).
                    if stable >= 3:
                        break
                    continue
                # On real MT5 terminals after relaunch, if the very first read didn't
                # grow yet (e.g. [851, 851]), wait one more tick before assuming settled
                # so broker-side history sync has ~3s to arrive.
                if has_account_info and not grew and stable < 2:
                    continue
                break
            self._settle_history = False
            log.info("mt5 history settle counts=%s", counts)

        mapped = []
        seen = set()
        for d in raw:
            deal_type = _deal_type_int(getattr(d, "type", None))
            if not keep_history_deal(getattr(d, "entry", None), deal_type):
                continue
            row = map_history_deal(d)
            ticket = row["ticket"]
            if not ticket or ticket in seen:
                continue
            seen.add(ticket)
            mapped.append(row)
        return mapped
