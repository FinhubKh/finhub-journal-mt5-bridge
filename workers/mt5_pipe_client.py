"""Direct MT5 named-pipe IPC client (bypasses broken MetaTrader5.pyd handshake).

Protocol reverse-engineered to match the official Python package / go-mt5.
Pipe name: \\\\.\\pipe\\MT5.Terminal.<SHA256(UTF-16LE('\\\\?\\' + lower(exe_path)))>
"""

from __future__ import annotations

import ctypes
import hashlib
import struct
import subprocess
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional

from workers.terminal_process import parse_pid_cmdline_table, parse_wmic_csv_pids

GENERIC_READ = 0x80000000
GENERIC_WRITE = 0x40000000
OPEN_EXISTING = 3

CMD_INITIALIZE = 4
CMD_LOGIN = 100
CMD_ACCOUNT_INFO = 190
CMD_TERMINAL_INFO = 180
CMD_HISTORY_DEALS_GET = 151
CMD_HISTORY_DEALS_TOTAL = 150

# Config-only / offline sessions often report this company with a zero balance.
_METAQUOTES_COMPANIES = {
    "metaquotes ltd",
    "metaquotes ltd.",
    "metaquotes software corp.",
    "metaquotes software corp",
}

_k32 = ctypes.windll.kernel32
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
            ps = (
                "Get-CimInstance Win32_Process -Filter \"Name = 'terminal64.exe'\" | "
                "ForEach-Object { '{0}`t{1}' -f $_.ProcessId, $_.CommandLine }"
            )
            out = subprocess.check_output(
                ["powershell", "-NoProfile", "-Command", ps],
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
            time.sleep(1.5)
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
    ):
        if restart:
            self._kill_terminals(path)
        elif self._pids_for_terminal_path(path):
            # This slot is already up — do not treat a sibling terminal64 as "ready".
            return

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
        time.sleep(12)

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
        data = self._send(CMD_INITIALIZE, struct.pack("<I", 3) + _write_string("Python"))
        if len(data) >= 4:
            self._build = struct.unpack("<I", data[:4])[0]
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
        try:
            need_creds = login is not None and password is not None and server is not None
            # Start (or reuse) terminal; if we need a specific account, prefer config login.
            self._start_terminal(
                path,
                portable=portable,
                login=int(login) if need_creds else None,
                password=password if need_creds else None,
                server=server if need_creds else None,
                restart=False,
            )
            if not self._connect_and_init(path, timeout):
                return False

            if need_creds:
                info = self.account_info()
                current = int(getattr(info, "login", 0) or 0) if info else 0
                if current != int(login) or not self._session_is_live(info, server):
                    # Wrong/missing/offline account — relaunch with /config login ini.
                    self.shutdown()
                    self._start_terminal(
                        path,
                        portable=portable,
                        login=int(login),
                        password=password,
                        server=server,
                        restart=True,
                    )
                    if not self._connect_and_init(path, timeout):
                        return False
                    # Broker history/server handshake can lag a few seconds after /config.
                    info = None
                    for _ in range(6):
                        info = self.account_info()
                        current = int(getattr(info, "login", 0) or 0) if info else 0
                        if current == int(login) and self._session_is_live(info, server):
                            break
                        time.sleep(1.0)
                    current = int(getattr(info, "login", 0) or 0) if info else 0
                    if current != int(login):
                        self._set_error(
                            -6,
                            f"Authorization failed (terminal login={current}, wanted={login})",
                        )
                        return False
                    if not self._session_is_live(info, server):
                        company = getattr(info, "company", "") or "?"
                        self._set_error(
                            -6,
                            "Authorization failed (not connected to trade server"
                            f" — company={company})",
                        )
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
        try:
            self.shutdown()
            self._start_terminal(
                self._path,
                portable=True,
                login=int(login),
                password=password,
                server=server,
                restart=True,
            )
            if not self._connect_and_init(self._path, 60000):
                return False
            info = None
            for _ in range(6):
                info = self.account_info()
                current = int(getattr(info, "login", 0) or 0) if info else 0
                if current == int(login) and self._session_is_live(info, server):
                    break
                time.sleep(1.0)
            current = int(getattr(info, "login", 0) or 0) if info else 0
            if current != int(login):
                self._set_error(
                    -6,
                    f"Authorization failed (terminal login={current}, wanted={login})",
                )
                return False
            if not self._session_is_live(info, server):
                company = getattr(info, "company", "") or "?"
                self._set_error(
                    -6,
                    "Authorization failed (not connected to trade server"
                    f" — company={company})",
                )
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
            try:
                if self._client.login(login_i, password, server):
                    self._path = normalized
                    self._login = login_i
                    self._password = password
                    self._server = server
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
        from workers.mt5_adapter import keep_history_deal, map_history_deal, HISTORY_CHUNK_DAYS
        from datetime import timedelta

        raw = []
        cursor = date_from
        chunk = timedelta(days=HISTORY_CHUNK_DAYS)
        while cursor < date_to:
            nxt = min(cursor + chunk, date_to)
            batch = self._client.history_deals_get(cursor, nxt) or []
            raw.extend(batch)
            cursor = nxt
            if callable(on_chunk):
                try:
                    on_chunk()
                except Exception:
                    pass

        mapped = []
        seen = set()
        for d in raw:
            deal_type = int(getattr(d, "type", -1) or -1)
            if not keep_history_deal(getattr(d, "entry", None), deal_type):
                continue
            row = map_history_deal(d)
            ticket = row["ticket"]
            if not ticket or ticket in seen:
                continue
            seen.add(ticket)
            mapped.append(row)
        return mapped
