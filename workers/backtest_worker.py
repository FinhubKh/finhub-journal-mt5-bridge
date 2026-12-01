"""Run MT5 Strategy Tester via terminal /config ini and save results to Supabase."""

from __future__ import annotations

import os
import shutil
import subprocess
import time
from datetime import datetime
from pathlib import Path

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


def _download_ea(
    http: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    storage_path: str,
    dest: Path,
) -> Path:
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
    """Prefer an exact broker symbol; otherwise pick a close match from the tester account."""
    wanted = str(symbol or "").strip().upper()
    if not wanted:
        return wanted
    try:
        import MetaTrader5 as mt5
    except Exception:
        return wanted

    term = Path(terminal_path)
    init_ok = False
    try:
        _kill_terminals_for_path(str(term))
        init_ok = bool(
            mt5.initialize(
                path=str(term),
                login=int(login),
                password=password,
                server=server,
                portable=True,
                timeout=60000,
            )
        )
        if not init_ok:
            return wanted
        names = [s.name for s in (mt5.symbols_get() or [])]
        exact = next((n for n in names if n.upper() == wanted), None)
        if exact:
            return exact
        # Prefer shorter extras: XAUUSD over XAUUSD247 when user typed XAUUSD
        prefix = [n for n in names if n.upper().startswith(wanted)]
        if prefix:
            prefix.sort(key=lambda n: (len(n), n))
            return prefix[0]
        # Cent/micro suffixes common on Exness real: XAUUSDc
        soft = [n for n in names if n.upper().startswith(wanted.rstrip("C")) and wanted.rstrip("C")]
        if soft:
            soft.sort(key=lambda n: (len(n), n))
            return soft[0]
        return wanted
    except Exception:
        return wanted
    finally:
        if init_ok:
            try:
                mt5.shutdown()
            except Exception:
                pass
        _kill_terminals_for_path(str(term))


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


def _kill_terminals_for_path(terminal_path: str) -> None:
    """Stop any terminal64 already using this portable so /config:tester.ini is not ignored."""
    try:
        from workers.mt5_pipe_client import Mt5PipeClient

        client = Mt5PipeClient()
        client._path = terminal_path
        client._kill_terminals(terminal_path)
        return
    except Exception:
        pass
    # Best-effort fallback scoped by command line when possible
    try:
        ps = (
            "$p='" + terminal_path.replace("'", "''") + "'; "
            "Get-CimInstance Win32_Process -Filter \"Name='terminal64.exe'\" | "
            "Where-Object { $_.CommandLine -and $_.CommandLine.ToLower().Contains($p.ToLower()) } | "
            "ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }"
        )
        subprocess.run(
            ["powershell", "-NoProfile", "-Command", ps],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        time.sleep(1.5)
    except Exception:
        pass


def _terminal_pids(terminal_path: str) -> list[int]:
    try:
        from workers.mt5_pipe_client import Mt5PipeClient

        client = Mt5PipeClient()
        client._path = terminal_path
        return client._pids_for_terminal_path(terminal_path) or []
    except Exception:
        return []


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
                    "symbol",
                    "automatic testing",
                    "successfully finished",
                    "didn't start",
                    "did not start",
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


def _launch_tester_interactive(terminal: Path, cfg_ini: Path, timeout_s: int = 900) -> int:
    """
    Start terminal64 via an interactive one-shot Scheduled Task.

    HTML Strategy Tester reports are only written when the process has a real
    interactive desktop. Workers restarted over SSH often lack that, so a plain
    subprocess.Popen finishes the test but never emits .htm.
    """
    task = f"FinhubkhTester-{os.getpid()}-{int(time.time())}"
    wrapper = Path(os.environ.get("TEMP", r"C:\finhubkh\tmp")) / f"{task}.ps1"
    term_s = str(terminal).replace("'", "''")
    cfg_s = str(cfg_ini).replace("'", "''")
    cwd_s = str(terminal.parent).replace("'", "''")
    # -Wait so the scheduled task stays running until MT5 exits (ShutdownTerminal=1).
    script = (
        f"Set-Location -LiteralPath '{cwd_s}'\r\n"
        f"$p = Start-Process -FilePath '{term_s}' "
        f"-ArgumentList @('/portable','/config:{cfg_s}') "
        f"-WorkingDirectory '{cwd_s}' -PassThru -Wait\r\n"
        f"if ($null -eq $p.ExitCode) {{ exit 0 }} else {{ exit $p.ExitCode }}\r\n"
    )
    wrapper.parent.mkdir(parents=True, exist_ok=True)
    wrapper.write_text(script, encoding="ascii", errors="replace")
    try:
        create = subprocess.run(
            [
                "schtasks",
                "/Create",
                "/TN",
                task,
                "/TR",
                f"powershell.exe -NoProfile -ExecutionPolicy Bypass -File \"{wrapper}\"",
                "/SC",
                "ONCE",
                "/ST",
                "23:59",
                "/RL",
                "LIMITED",
                "/F",
                "/IT",
            ],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if create.returncode != 0:
            raise RuntimeError(
                "Could not create interactive tester task: "
                + ((create.stderr or create.stdout or "")[:240])
            )
        run = subprocess.run(
            ["schtasks", "/Run", "/TN", task],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if run.returncode != 0:
            raise RuntimeError(
                "Could not start interactive tester task: "
                + ((run.stderr or run.stdout or "")[:240])
            )

        # 1) Wait until terminal actually appears (avoid treating "not started yet" as done).
        appear_deadline = time.time() + 60
        seen = False
        while time.time() < appear_deadline:
            if _terminal_pids(str(terminal)):
                seen = True
                break
            time.sleep(1)
        if not seen:
            raise RuntimeError(
                "Interactive tester task did not start terminal64 — is a user logged on to the desktop?"
            )

        # 2) Wait until that terminal exits (ShutdownTerminal=1).
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            time.sleep(2)
            if not _terminal_pids(str(terminal)):
                time.sleep(1.5)
                return 0
        _kill_terminals_for_path(str(terminal))
        raise RuntimeError("Strategy Tester process did not exit in time")
    finally:
        subprocess.run(
            ["schtasks", "/Delete", "/TN", task, "/F"],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        try:
            wrapper.unlink(missing_ok=True)
        except OSError:
            pass


def _patch_backtest(
    http: httpx.Client,
    *,
    supabase_url: str,
    service_key: str,
    backtest_id: str,
    payload: dict,
) -> None:
    res = http.patch(
        f"{supabase_url}/rest/v1/strategy_backtests?id=eq.{backtest_id}",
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
        f"{supabase_url}/rest/v1/strategy_backtest_daily?backtest_id=eq.{backtest_id}",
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

    try:
        _patch_backtest(
            http,
            supabase_url=supabase_url,
            service_key=service_key,
            backtest_id=backtest_id,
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

        ini = work / "tester.ini"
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
        cfg_ini = term.parent / "Config" / "finhub_bridge_tester.ini"
        cfg_ini.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ini, cfg_ini)

        def _run():
            # Existing sync login terminals ignore a second /config launch — kill this portable first.
            _kill_terminals_for_path(str(term))
            started_at = time.time()
            # Must run on the interactive desktop or MT5 skips writing the HTML report.
            try:
                rc = _launch_tester_interactive(term, cfg_ini, timeout_s=900)
            except Exception as exc:
                msg = str(exc)
                # Only fall back when Scheduled Tasks itself is unavailable.
                if "Could not create interactive tester task" in msg or "Could not start interactive tester task" in msg:
                    proc = subprocess.Popen(
                        [str(term), "/portable", f"/config:{cfg_ini}"],
                        cwd=str(term.parent),
                    )
                    try:
                        proc.wait(timeout=900)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        raise RuntimeError("Strategy Tester process did not exit in time") from None
                    rc = proc.returncode if proc.returncode is not None else 0
                else:
                    raise

            if rc not in (0, None):
                hint = _recent_journal_hint(term.parent, not_before=started_at)
                if hint:
                    raise RuntimeError(f"Strategy Tester exited ({rc}): {hint}")

            candidates = [
                term.parent / f"{report_stem}.htm",
                term.parent / f"{report_stem}.html",
                term.parent / "Tester" / f"{report_stem}.htm",
                term.parent / "reports" / f"{report_stem}.htm",
                Path.home() / "AppData" / "Roaming" / "MetaQuotes" / "Terminal" / f"{report_stem}.htm",
            ]
            for p in term.parent.rglob(f"{report_stem}.*"):
                if p.suffix.lower() in (".htm", ".html"):
                    candidates.append(p)
            try:
                return _wait_for_report(candidates, timeout_s=120)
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

        html_text = report_file.read_text(encoding="utf-8", errors="ignore")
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
            "report": str(report_path),
        }
    except Exception as exc:
        try:
            _patch_backtest(
                http,
                supabase_url=supabase_url,
                service_key=service_key,
                backtest_id=backtest_id,
                payload={"auto_status": "error", "auto_error": str(exc)[:500]},
            )
        except Exception:
            pass
        return {"ok": False, "error": str(exc)[:500], "backtest_id": backtest_id}
