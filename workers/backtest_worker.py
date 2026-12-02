"""Run MT5 Strategy Tester via terminal /config ini and save results to Supabase."""

from __future__ import annotations

import os
import shutil
import subprocess
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import quote

import httpx

from jobqueue.redis_lock import RedisLock
from workers.backtest_report_parse import parse_tester_html

PERIOD_MAP = {
    "M1": 1,
    "M5": 5,
    "M15": 15,
    "M30": 30,
    "H1": 16385,
    "H4": 16388,
    "D1": 16408,
}


def _mt_date(ymd: str) -> str:
    # 2024-01-01 → 2024.01.01
    return str(ymd).replace("-", ".")


def _eq_value(value: str) -> str:
    return quote(str(value), safe="")


def _scrub_ini_files(*paths: Path) -> None:
    """Remove tester/login ini files that may contain plaintext passwords."""
    for path in paths:
        if not path:
            continue
        try:
            if path.is_file():
                path.unlink()
        except OSError:
            pass


def _valid_ea_storage_path(user_id: str, backtest_id: str, path: str) -> bool:
    parts = [p for p in str(path or "").split("/") if p]
    if len(parts) < 3 or ".." in parts:
        return False
    return parts[0] == str(user_id) and parts[1] == str(backtest_id)


def _download_ea(
    http: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    storage_path: str,
    dest: Path,
    user_id: str,
    backtest_id: str,
) -> Path:
    if not _valid_ea_storage_path(user_id, backtest_id, storage_path):
        raise RuntimeError("Invalid EA storage path")
    url = f"{supabase_url.rstrip('/')}/storage/v1/object/strategy-eas/{storage_path}"
    res = http.get(url, headers={"Authorization": f"Bearer {service_key}", "apikey": service_key})
    if res.status_code != 200:
        raise RuntimeError(f"Failed to download EA ({res.status_code})")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(res.content)
    return dest


def _find_metaeditor(terminal: Path) -> Path:
    parent = terminal.parent
    for name in ("MetaEditor64.exe", "metaeditor64.exe", "MetaEditor.exe", "metaeditor.exe"):
        cand = parent / name
        if cand.exists():
            return cand
    raise RuntimeError("MetaEditor64.exe not found next to the tester terminal")


def _compile_log_snippet(mq5: Path, limit: int = 12) -> str:
    log_path = mq5.with_suffix(".log")
    if not log_path.exists():
        return ""
    raw = b""
    try:
        raw = log_path.read_bytes()
    except OSError:
        return ""
    text = ""
    for enc in ("utf-16", "utf-8", "cp1252"):
        try:
            text = raw.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    if not text:
        text = raw.decode("utf-8", errors="ignore")
    lines = text.splitlines()
    # Prefer error/warning lines; fall back to the Result footer.
    useful = [
        ln.strip()
        for ln in lines
        if ln.strip()
        and (
            "error" in ln.lower()
            or "warning" in ln.lower()
            or ln.strip().startswith("Result:")
        )
    ]
    if not useful:
        useful = [ln.strip() for ln in lines if ln.strip()][-limit:]
    return " | ".join(useful[-limit:])[:400]


def _compile_mq5(metaeditor: Path, mq5: Path, *, portable_cwd: Path, timeout: int = 180) -> Path:
    """Compile .mq5 that already sits under the portable MQL5 tree (needed for includes)."""
    ex5 = mq5.with_suffix(".ex5")
    if ex5.exists():
        try:
            ex5.unlink()
        except OSError:
            pass
    log_path = mq5.with_suffix(".log")
    if log_path.exists():
        try:
            log_path.unlink()
        except OSError:
            pass

    # /portable makes MetaEditor use this terminal's MQL5/Include, not Program Files.
    subprocess.run(
        [str(metaeditor), "/portable", f"/compile:{mq5}", "/log"],
        cwd=str(portable_cwd),
        timeout=timeout,
        capture_output=True,
        text=True,
        check=False,
    )
    if not ex5.exists():
        detail = _compile_log_snippet(mq5)
        raise RuntimeError(
            "MetaEditor did not produce .ex5 — check the EA compiles in MT5"
            + (f" ({detail})" if detail else "")
        )
    return ex5


def _resolve_symbol(
    symbol: str,
    *,
    terminal_path: str,
    login: str,
    password: str,
    server: str,
) -> str:
    """
    Return the broker symbol for the tester ini.

    Do NOT call mt5.initialize() here — that starts a plain trading terminal, and
    portable MT5 is single-instance, so the later /config:tester.ini launch is
    ignored. The Strategy Tester Common login + Symbol= in the ini is enough;
    Exness trial uses XAUUSD, real often XAUUSDc (UI already picks this).
    """
    _ = (terminal_path, login, password, server)  # kept for call-site compat
    return str(symbol or "").strip()


def _write_tester_ini(
    path: Path,
    *,
    expert_rel: str,
    symbol: str,
    timeframe: str,
    deposit: float,
    from_date: str,
    to_date: str,
    report_path: str,
    login: str,
    password: str,
    server: str,
) -> None:
    period = PERIOD_MAP.get(timeframe.upper(), 16385)
    # [Common] Login is mandatory — without it MT5 exits: "tester not started because the account is not specified".
    body = (
        "[Common]\r\n"
        f"Login={login}\r\n"
        f"Password={password}\r\n"
        f"Server={server}\r\n"
        "KeepPrivate=1\r\n"
        "NewsEnable=0\r\n"
        "\r\n"
        "[Tester]\r\n"
        f"Expert={expert_rel}\r\n"
        f"Symbol={symbol}\r\n"
        f"Period={period}\r\n"
        "Optimization=0\r\n"
        "Model=1\r\n"
        f"FromDate={_mt_date(from_date)}\r\n"
        f"ToDate={_mt_date(to_date)}\r\n"
        "ForwardMode=0\r\n"
        f"Deposit={int(deposit)}\r\n"
        "Currency=USD\r\n"
        "ProfitInPips=0\r\n"
        "Leverage=100\r\n"
        "ExecutionMode=0\r\n"
        "Visual=0\r\n"
        f"Report={report_path}\r\n"
        "ReplaceReport=1\r\n"
        "ShutdownTerminal=1\r\n"
    )
    path.write_text(body, encoding="ascii", errors="replace")


def _read_tester_html(path: Path) -> str:
    """MT5 writes Strategy Tester HTML as UTF-16 on Windows; fall back to UTF-8."""
    raw = path.read_bytes()
    if raw.startswith(b"\xff\xfe") or raw.startswith(b"\xfe\xff"):
        return raw.decode("utf-16", errors="ignore")
    # UTF-16 without BOM still common — null bytes between ASCII chars.
    if b"\x00" in raw[:200]:
        return raw.decode("utf-16-le", errors="ignore")
    for enc in ("utf-8", "cp1252"):
        try:
            text = raw.decode(enc)
            if "Strategy Tester" in text or "Tester Report" in text or "<html" in text.lower():
                return text
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="ignore")


def _force_kill_all_terminal64() -> None:
    """Hard-kill every terminal64.exe — portable MT5 is single-instance and ignores a second /config."""
    try:
        subprocess.run(
            [
                "powershell",
                "-NoProfile",
                "-Command",
                "Get-Process -Name terminal64 -ErrorAction SilentlyContinue | "
                "Stop-Process -Force -ErrorAction SilentlyContinue",
            ],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
    except Exception:
        pass
    time.sleep(1.5)


def _kill_terminals_for_path(terminal_path: str) -> None:
    """Stop any terminal64 already using this portable so /config:tester.ini is not ignored."""
    try:
        from workers.mt5_pipe_client import Mt5PipeClient

        client = Mt5PipeClient()
        client._path = terminal_path
        client._kill_terminals(terminal_path)
    except Exception:
        pass
    # Always also force-kill by image name — path matching often misses the live process.
    _force_kill_all_terminal64()


def _terminal_pids(terminal_path: str) -> list[int]:
    """PIDs for this portable terminal64 (tolerant of doubled-backslash .env paths)."""
    from workers.terminal_process import cmdline_refers_to_exe, normalize_exe_path

    pids: list[int] = []
    try:
        from workers.mt5_pipe_client import Mt5PipeClient

        client = Mt5PipeClient()
        client._path = terminal_path
        pids = list(client._pids_for_terminal_path(terminal_path) or [])
    except Exception:
        pids = []
    if pids:
        return pids

    # Fallback: scan all terminal64.exe and match normalized path / parent folder.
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
    except Exception:
        return []
    needle = normalize_exe_path(terminal_path)
    parent = normalize_exe_path(str(Path(terminal_path).parent))
    for raw in out.splitlines():
        line = raw.strip()
        if "\t" not in line:
            continue
        pid_s, cmdline = line.split("\t", 1)
        if cmdline_refers_to_exe(cmdline, terminal_path):
            pass
        else:
            hay = cmdline.replace("/", "\\").lower()
            if not (needle and needle in hay) and not (parent and parent in hay and "terminal64.exe" in hay):
                continue
        try:
            pids.append(int(pid_s.strip()))
        except ValueError:
            continue
    return pids


def _recent_journal_hint(terminal_dir: Path, *, not_before: float | None = None) -> str:
    logs = terminal_dir / "logs"
    if not logs.exists():
        return ""
    # Only dated terminal journals (YYYYMMDD.log) — skip metaeditor.log (false "Experts" hits).
    files = sorted(
        [p for p in logs.glob("*.log") if p.name[:8].isdigit()],
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    for log in files[:2]:
        try:
            if not_before is not None and log.stat().st_mtime < not_before - 5:
                continue
            text = log.read_text(encoding="utf-16", errors="ignore")
        except OSError:
            continue
        lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
        for ln in reversed(lines[-120:]):
            low = ln.lower()
            if any(
                key in low
                for key in (
                    "tester",
                    "account is not specified",
                    "automatic testing",
                    "successfully finished",
                    "didn't start",
                    "did not start",
                    "expert advisor",
                    "cannot open",
                    "no history",
                )
            ):
                parts = ln.split("\t")
                return (parts[-1] if parts else ln)[:220]
    return ""


def _wait_for_report(candidates: list[Path], timeout_s: int = 900) -> Path:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        for p in candidates:
            if p.exists() and p.stat().st_size > 200:
                # Let MT5 finish flushing
                time.sleep(2)
                return p
        time.sleep(2)
    raise RuntimeError("Strategy Tester timed out — no HTML report produced")


def _launch_tester_interactive(
    terminal: Path,
    cfg_ini: Path,
    *,
    timeout_s: int = 900,
    report_candidates: list[Path] | None = None,
) -> int:
    """
    Start terminal64 in the worker's own desktop session and wait for the tester.

    Do NOT nest `powershell -Command "... /config:C:\\..."` — PowerShell eats the
    `/config:` switch and MT5 starts as a plain trading terminal (no Tester).
    Launch via argv list (or a temp -File script) and poll report / live PIDs.
    """
    cfg_ini = Path(cfg_ini)
    if not cfg_ini.exists():
        raise RuntimeError(f"tester config missing: {cfg_ini}")

    # Primary: direct CreateProcess from this interactive worker session.
    subprocess.Popen(
        [str(terminal), "/portable", f"/config:{cfg_ini}"],
        cwd=str(terminal.parent),
        close_fds=False,
    )

    appear_deadline = time.time() + 45
    seen = False
    while time.time() < appear_deadline:
        # Any terminal64 under this portable counts — path matching can lag.
        if _terminal_pids(str(terminal)) or _any_terminal64():
            seen = True
            break
        time.sleep(1)
    if not seen:
        raise RuntimeError(
            "Strategy Tester failed to start terminal64 — is the bridge worker running "
            "in an interactive desktop session?"
        )

    deadline = time.time() + timeout_s
    report_ready_at: float | None = None
    while time.time() < deadline:
        if report_candidates:
            found = False
            for p in report_candidates:
                try:
                    if p.exists() and p.stat().st_size > 200:
                        found = True
                        if report_ready_at is None:
                            report_ready_at = time.time()
                        elif time.time() - report_ready_at >= 2:
                            return 0
                        break
                except OSError:
                    pass
            if not found:
                report_ready_at = None
        # Prefer report; also succeed once ShutdownTerminal closes the process.
        if not _terminal_pids(str(terminal)) and not _any_terminal64():
            return 0
        time.sleep(2)

    _kill_terminals_for_path(str(terminal))
    if report_candidates and any(
        p.exists() and p.stat().st_size > 200 for p in report_candidates if p
    ):
        return 0
    raise RuntimeError("Strategy Tester process did not exit in time")


def _any_terminal64() -> bool:
    """True if any terminal64.exe is running (portable path match can miss briefly)."""
    try:
        out = subprocess.check_output(
            [
                "powershell",
                "-NoProfile",
                "-Command",
                "(Get-Process -Name terminal64 -ErrorAction SilentlyContinue | Measure-Object).Count",
            ],
            text=True,
            errors="replace",
            timeout=10,
        )
        return int((out or "0").strip() or "0") > 0
    except Exception:
        return False


def _patch_backtest(
    http: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    backtest_id: str,
    user_id: str,
    payload: dict,
) -> None:
    res = http.patch(
        f"{supabase_url}/rest/v1/strategy_backtests"
        f"?id=eq.{_eq_value(backtest_id)}&user_id=eq.{_eq_value(user_id)}",
        headers={
            "Authorization": f"Bearer {service_key}",
            "apikey": service_key,
            "Content-Type": "application/json",
            "Prefer": "return=minimal",
        },
        json=payload,
    )
    if res.status_code >= 300:
        raise RuntimeError(f"Failed to update strategy_backtests ({res.status_code})")


def _replace_daily(
    http: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    user_id: str,
    backtest_id: str,
    daily_rows: list[dict],
) -> None:
    http.delete(
        f"{supabase_url}/rest/v1/strategy_backtest_daily?backtest_id=eq.{_eq_value(backtest_id)}",
        headers={"Authorization": f"Bearer {service_key}", "apikey": service_key},
    )
    if not daily_rows:
        return
    rows = [
        {
            "user_id": user_id,
            "backtest_id": backtest_id,
            "date": d["date"],
            "pnl_usd": d["pnl_usd"],
            "trade_count": d["trade_count"],
            "wins": d["wins"],
            "losses": d["losses"],
            "be_count": d["be_count"],
        }
        for d in daily_rows
    ]
    for i in range(0, len(rows), 200):
        chunk = rows[i : i + 200]
        res = http.post(
            f"{supabase_url}/rest/v1/strategy_backtest_daily?on_conflict=backtest_id,date",
            headers={
                "Authorization": f"Bearer {service_key}",
                "apikey": service_key,
                "Content-Type": "application/json",
                "Prefer": "resolution=merge-duplicates,return=minimal",
            },
            json=chunk,
        )
        if res.status_code >= 300:
            raise RuntimeError(f"Failed to save daily rows ({res.status_code})")


def run_backtest_job(
    *,
    job: dict,
    http: httpx.Client,
    supabase_url: str,
    service_key: str,
    terminal_path: str,
    tester_login: str = "",
    tester_password: str = "",
    tester_server: str = "",
    redis_client=None,
    lock_key: str | None = None,
    lock_ttl_seconds: int = 1200,
    lock_wait_seconds: int = 300,
) -> dict:
    backtest_id = str(job.get("backtest_id") or "")
    user_id = str(job.get("user_id") or "")
    ea_path = str(job.get("ea_storage_path") or "")
    symbol_raw = str(job.get("symbol") or "").upper()
    timeframe = str(job.get("timeframe") or "H1").upper()
    deposit = float(job.get("deposit") or 10000)
    from_date = str(job.get("from_date") or "")
    to_date = str(job.get("to_date") or "")
    login = str(tester_login or os.environ.get("MT5_TESTER_LOGIN") or os.environ.get("MT5_LOGIN") or "").strip()
    password = str(
        tester_password or os.environ.get("MT5_TESTER_PASSWORD") or os.environ.get("MT5_PASSWORD") or ""
    ).strip()
    server = str(
        tester_server or os.environ.get("MT5_TESTER_SERVER") or os.environ.get("MT5_SERVER") or ""
    ).strip()

    if not all([backtest_id, user_id, ea_path, symbol_raw, from_date, to_date]):
        return {"ok": False, "error": "missing_backtest_fields", "backtest_id": backtest_id}
    if not login or not password or not server:
        return {
            "ok": False,
            "error": "MT5_TESTER_LOGIN/PASSWORD/SERVER (or MT5_LOGIN/*) not configured on the bridge",
            "backtest_id": backtest_id,
        }

    term = Path(terminal_path)
    if not term.exists():
        return {"ok": False, "error": f"tester terminal missing: {terminal_path}", "backtest_id": backtest_id}

    symbol = _resolve_symbol(
        symbol_raw,
        terminal_path=str(term),
        login=login,
        password=password,
        server=server,
    )

    work = Path(os.environ.get("TEMP", r"C:\finhubkh\tmp")) / "finhubkh-backtests" / backtest_id
    if work.exists():
        shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True, exist_ok=True)

    ini = work / "tester.ini"
    cfg_ini = term.parent / "Config" / "finhub_bridge_tester.ini"

    try:
        _patch_backtest(
            http,
            supabase_url=supabase_url,
            service_key=service_key,
            backtest_id=backtest_id,
            user_id=user_id,
            payload={"auto_status": "running", "auto_error": None},
        )

        ea_name = Path(ea_path).name
        local_ea = work / ea_name
        _download_ea(
            http,
            supabase_url=supabase_url,
            service_key=service_key,
            storage_path=ea_path,
            dest=local_ea,
            user_id=user_id,
            backtest_id=backtest_id,
        )

        # Install into the portable Experts tree first — MetaEditor only resolves
        # #include paths when the source lives under this terminal's MQL5 folder.
        experts = term.parent / "MQL5" / "Experts" / "Finhubkh"
        experts.mkdir(parents=True, exist_ok=True)
        installed = experts / local_ea.name
        shutil.copy2(local_ea, installed)

        if installed.suffix.lower() == ".mq5":
            meta = _find_metaeditor(term)
            installed = _compile_mq5(meta, installed, portable_cwd=term.parent)

        expert_rel = f"Finhubkh\\{installed.stem}"

        # Relative name only — absolute Report= paths are ignored by MT5; file lands in the portable root as .htm.
        report_stem = f"finhubkh_{backtest_id[:8]}"

        _write_tester_ini(
            ini,
            expert_rel=expert_rel,
            symbol=symbol,
            timeframe=timeframe,
            deposit=deposit,
            from_date=from_date,
            to_date=to_date,
            report_path=report_stem,
            login=login,
            password=password,
            server=server,
        )

        # Also copy ini into terminal Config for /config paths that are relative
        cfg_ini.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ini, cfg_ini)

        def _run():
            # Portable MT5 is single-instance — any leftover trading terminal eats /config.
            _force_kill_all_terminal64()
            if _any_terminal64():
                _force_kill_all_terminal64()
            started_at = time.time()
            candidates = [
                term.parent / f"{report_stem}.htm",
                term.parent / f"{report_stem}.html",
                term.parent / "Tester" / f"{report_stem}.htm",
                term.parent / "reports" / f"{report_stem}.htm",
                Path.home() / "AppData" / "Roaming" / "MetaQuotes" / "Terminal" / f"{report_stem}.htm",
            ]

            rc = _launch_tester_interactive(
                term,
                cfg_ini,
                timeout_s=900,
                report_candidates=candidates,
            )

            if rc not in (0, None):
                hint = _recent_journal_hint(term.parent, not_before=started_at)
                if hint:
                    raise RuntimeError(f"Strategy Tester exited ({rc}): {hint}")

            for p in term.parent.rglob(f"{report_stem}.*"):
                if p.suffix.lower() in (".htm", ".html") and p not in candidates:
                    candidates.append(p)
            try:
                return _wait_for_report(candidates, timeout_s=60)
            except RuntimeError:
                hint = _recent_journal_hint(term.parent, not_before=started_at)
                if hint:
                    raise RuntimeError(f"Strategy Tester timed out — no HTML report produced ({hint})") from None
                raise

        if redis_client is not None and lock_key:
            lock = RedisLock(
                redis_client,
                lock_key,
                ttl_seconds=max(600, int(lock_ttl_seconds)),
                wait_seconds=int(lock_wait_seconds),
            )
            if not lock.acquire():
                raise RuntimeError("mt5_lock_timeout")
            try:
                report_file = _run()
            finally:
                lock.release()
        else:
            report_file = _run()

        html_text = _read_tester_html(report_file)
        if "Strategy Tester Report" not in html_text and "Tester Report" not in html_text:
            # Still try to parse — some builds use localized titles
            pass
        parsed = parse_tester_html(html_text)
        if not parsed.get("dailyRows") and not parsed.get("trades"):
            raise RuntimeError(
                "Tester finished but no deals were parsed — check symbol history on the tester terminal"
            )

        # Archive report next to work dir for ops
        archive = work / report_file.name
        try:
            shutil.copy2(report_file, archive)
        except OSError:
            pass

        payload = {
            "auto_status": "done",
            "auto_error": None,
            "report_symbol": parsed.get("symbol") or symbol_raw or symbol,
            "range_from": parsed.get("rangeFrom") or from_date,
            "range_to": parsed.get("rangeTo") or to_date,
            "total_pnl": parsed.get("totalPnl") or 0,
            "trade_count": parsed.get("tradeCount") or 0,
            "wins": parsed.get("wins") or 0,
            "losses": parsed.get("losses") or 0,
            "be_count": parsed.get("beCount") or 0,
            "profit_factor": None if parsed.get("profitFactorInfinite") else parsed.get("profitFactor"),
            "source_html": __import__("json").dumps(
                {
                    **(parsed.get("breakdown") or {"symbol": [], "session": []}),
                    "trades": parsed.get("trades") or [],
                    "auto": True,
                    "generated_at": datetime.utcnow().isoformat() + "Z",
                }
            ),
        }
        _patch_backtest(
            http,
            supabase_url=supabase_url,
            service_key=service_key,
            backtest_id=backtest_id,
            user_id=user_id,
            payload=payload,
        )
        _replace_daily(
            http,
            supabase_url=supabase_url,
            service_key=service_key,
            user_id=user_id,
            backtest_id=backtest_id,
            daily_rows=parsed.get("dailyRows") or [],
        )
        return {
            "ok": True,
            "backtest_id": backtest_id,
            "trade_count": payload["trade_count"],
            "total_pnl": payload["total_pnl"],
            "report": str(report_file),
        }
    except Exception as exc:
        try:
            _patch_backtest(
                http,
                supabase_url=supabase_url,
                service_key=service_key,
                backtest_id=backtest_id,
                user_id=user_id,
                payload={"auto_status": "error", "auto_error": str(exc)[:500]},
            )
        except Exception:
            pass
        return {"ok": False, "error": str(exc)[:500], "backtest_id": backtest_id}
    finally:
        _scrub_ini_files(ini, cfg_ini)
