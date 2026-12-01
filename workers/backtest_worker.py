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


def _write_tester_ini(
    path: Path,
    *,
    expert_rel: str,
    symbol: str,
    timeframe: str,
    deposit: float,
    from_date: str,
    to_date: str,
    report_stem: str,
) -> None:
    period = PERIOD_MAP.get(timeframe.upper(), 16385)
    body = (
        "[Tester]\r\n"
        f"Expert={expert_rel}\r\n"
        f"Symbol={symbol}\r\n"
        f"Period={period}\r\n"
        "Optimization=0\r\n"
        "Model=1\r\n"
        "FromDate={0}\r\n"
        "ToDate={1}\r\n"
        "ForwardMode=0\r\n"
        f"Deposit={int(deposit)}\r\n"
        "Currency=USD\r\n"
        "ProfitInPips=0\r\n"
        "Leverage=100\r\n"
        "ExecutionMode=0\r\n"
        "Visual=0\r\n"
        f"Report={report_stem}\r\n"
        "ReplaceReport=1\r\n"
        "ShutdownTerminal=1\r\n"
    ).format(_mt_date(from_date), _mt_date(to_date))
    path.write_text(body, encoding="utf-8")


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
    redis_client=None,
    lock_key: str | None = None,
    lock_ttl_seconds: int = 1200,
    lock_wait_seconds: int = 300,
) -> dict:
    backtest_id = str(job.get("backtest_id") or "")
    user_id = str(job.get("user_id") or "")
    ea_path = str(job.get("ea_storage_path") or "")
    symbol = str(job.get("symbol") or "").upper()
    timeframe = str(job.get("timeframe") or "H1").upper()
    deposit = float(job.get("deposit") or 10000)
    from_date = str(job.get("from_date") or "")
    to_date = str(job.get("to_date") or "")

    if not all([backtest_id, user_id, ea_path, symbol, from_date, to_date]):
        return {"ok": False, "error": "missing_backtest_fields", "backtest_id": backtest_id}

    term = Path(terminal_path)
    if not term.exists():
        return {"ok": False, "error": f"tester terminal missing: {terminal_path}", "backtest_id": backtest_id}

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
            report_stem=report_stem,
        )

        # Also copy ini into terminal Config for /config paths that are relative
        cfg_ini = term.parent / "Config" / "finhub_bridge_tester.ini"
        cfg_ini.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ini, cfg_ini)

        def _run():
            # Kill only this tester path if needed is handled by path-aware client elsewhere;
            # Strategy Tester wants a fresh start with ShutdownTerminal=1.
            args = [str(term), "/portable", f"/config:{cfg_ini}"]
            proc = subprocess.Popen(args, cwd=str(term.parent))
            # Wait for process exit (ShutdownTerminal=1) or timeout
            try:
                proc.wait(timeout=900)
            except subprocess.TimeoutExpired:
                proc.kill()
                raise RuntimeError("Strategy Tester process did not exit in time")

            candidates = [
                term.parent / f"{report_stem}.htm",
                term.parent / f"{report_stem}.html",
                term.parent / "reports" / f"{report_stem}.htm",
                term.parent / "reports" / f"{report_stem}.html",
                Path.home() / "AppData" / "Roaming" / "MetaQuotes" / "Terminal" / f"{report_stem}.htm",
            ]
            # Also scan recent htm under portable folder
            for p in term.parent.rglob(f"{report_stem}.*"):
                if p.suffix.lower() in (".htm", ".html"):
                    candidates.append(p)
            return _wait_for_report(candidates, timeout_s=60)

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
                report_path = _run()
            finally:
                lock.release()
        else:
            report_path = _run()

        html_text = report_path.read_text(encoding="utf-8", errors="ignore")
        if "Strategy Tester Report" not in html_text and "Tester Report" not in html_text:
            # Still try to parse — some builds use localized titles
            pass
        parsed = parse_tester_html(html_text)
        if not parsed.get("dailyRows") and not parsed.get("trades"):
            raise RuntimeError(
                "Tester finished but no deals were parsed — check symbol history on the tester terminal"
            )

        # Archive report next to work dir for ops
        archive = work / report_path.name
        try:
            shutil.copy2(report_path, archive)
        except OSError:
            pass

        payload = {
            "auto_status": "done",
            "auto_error": None,
            "report_symbol": parsed.get("symbol") or symbol,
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
