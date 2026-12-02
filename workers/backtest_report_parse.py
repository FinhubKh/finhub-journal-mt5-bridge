"""Minimal MT5 Strategy Tester HTML parser (stdlib only)."""

from __future__ import annotations

import re
from collections import defaultdict
from datetime import datetime
from html.parser import HTMLParser
from typing import Any


class _TableParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.tables: list[list[list[str]]] = []
        self._table: list[list[str]] | None = None
        self._row: list[str] | None = None
        self._cell: list[str] | None = None
        self._in_cell = False

    def handle_starttag(self, tag, attrs):
        t = tag.lower()
        if t == "table":
            self._table = []
        elif t == "tr" and self._table is not None:
            self._row = []
        elif t in ("td", "th") and self._row is not None:
            self._cell = []
            self._in_cell = True

    def handle_endtag(self, tag):
        t = tag.lower()
        if t in ("td", "th") and self._in_cell and self._row is not None:
            text = " ".join("".join(self._cell or []).split())
            self._row.append(text)
            self._cell = None
            self._in_cell = False
        elif t == "tr" and self._row is not None and self._table is not None:
            if any(c.strip() for c in self._row):
                self._table.append(self._row)
            self._row = None
        elif t == "table" and self._table is not None:
            self.tables.append(self._table)
            self._table = None

    def handle_data(self, data):
        if self._in_cell and self._cell is not None:
            self._cell.append(data)


_NUM = re.compile(r"[-+]?\d[\d\s]*\.?\d*")


def _num(text: str) -> float | None:
    m = _NUM.search((text or "").replace(",", "").replace("\xa0", " "))
    if not m:
        return None
    try:
        return float(m.group(0).replace(" ", ""))
    except ValueError:
        return None


def _find_setting(tables: list[list[list[str]]], key: str) -> str | None:
    key_l = key.lower()
    for table in tables:
        for row in table:
            if len(row) >= 2 and key_l in row[0].lower():
                return row[1].strip()
    return None


def _deals_table(tables: list[list[list[str]]]) -> list[list[str]] | None:
    """
    Find the Deals grid inside MT5 HTML.

    Newer builds put Orders + Deals in one giant <table>; the Deals header is a
    mid-table row (Time / Deal / Symbol / Type / …), not table[0].
    """
    for table in tables:
        if not table:
            continue
        # Fast path: first row is already the deals header.
        header0 = [c.lower() for c in table[0]]
        joined0 = " ".join(header0)
        if "time" in joined0 and ("profit" in joined0 or "deal" in joined0) and len(table) > 1:
            return table
        # Scan for a mid-table Deals header row.
        for i, row in enumerate(table):
            if i == 0:
                continue
            header = [c.lower() for c in row]
            joined = " ".join(header)
            if (
                "time" in joined
                and "deal" in joined
                and ("profit" in joined or "direction" in joined)
                and i + 1 < len(table)
            ):
                return table[i:]
    return None


def parse_tester_html(html_text: str) -> dict[str, Any]:
    parser = _TableParser()
    parser.feed(html_text or "")
    tables = parser.tables

    symbol = _find_setting(tables, "Symbol") or _find_setting(tables, "Expert:")
    period = _find_setting(tables, "Period")
    deposit = _num(_find_setting(tables, "Initial Deposit") or "") or 0.0

    range_from = None
    range_to = None
    if period:
        # e.g. H1 (2024.01.01 - 2025.01.01)
        m = re.search(r"(\d{4}\.\d{2}\.\d{2})\s*[-–]\s*(\d{4}\.\d{2}\.\d{2})", period)
        if m:
            range_from = m.group(1).replace(".", "-")
            range_to = m.group(2).replace(".", "-")

    deals = _deals_table(tables) or []
    header = [c.lower() for c in deals[0]] if deals else []
    idx = {name: i for i, name in enumerate(header)}

    def col(*names: str) -> int | None:
        for n in names:
            for k, i in idx.items():
                if n in k:
                    return i
        return None

    i_time = col("time")
    i_type = col("type")
    i_symbol = col("symbol")
    i_profit = col("profit")
    i_volume = col("volume", "lots")
    i_ticket = col("deal", "order", "ticket")

    trades: list[dict[str, Any]] = []
    for row in deals[1:]:
        if i_type is None or i_type >= len(row):
            continue
        typ = row[i_type].strip().lower()
        if typ not in ("buy", "sell", "buy stop", "sell stop", "buy limit", "sell limit"):
            # closed deals often labeled buy/sell at out
            if "buy" not in typ and "sell" not in typ:
                continue
        profit = _num(row[i_profit]) if i_profit is not None and i_profit < len(row) else 0.0
        # Only count closed out deals with profit cells (skip balance)
        if typ in ("balance", "credit"):
            continue
        time_raw = row[i_time] if i_time is not None and i_time < len(row) else ""
        day = None
        try:
            # 2024.01.15 12:00:00 or 2024.01.15
            t = time_raw.replace(".", "-", 2) if time_raw.count(".") >= 2 else time_raw
            day = datetime.fromisoformat(t[:10]).date().isoformat()
        except Exception:
            day = None
        if not day:
            continue
        side = "buy" if "buy" in typ else "sell"
        trades.append(
            {
                "ticket": row[i_ticket] if i_ticket is not None and i_ticket < len(row) else "",
                "time": time_raw,
                "date": day,
                "side": side,
                "symbol": (row[i_symbol] if i_symbol is not None and i_symbol < len(row) else symbol) or "",
                "volume": _num(row[i_volume]) if i_volume is not None and i_volume < len(row) else None,
                "pnl": float(profit or 0.0),
            }
        )

    # Prefer "out" legs: if both in/out present, keep non-zero or last of pair — keep all with pnl for daily.
    closed = [t for t in trades if abs(float(t.get("pnl") or 0)) > 1e-9 or t.get("side")]
    if not closed:
        closed = trades

    daily_map: dict[str, dict[str, float | int]] = defaultdict(
        lambda: {"pnl_usd": 0.0, "trade_count": 0, "wins": 0, "losses": 0, "be_count": 0}
    )
    wins = losses = be = 0
    total = 0.0
    for t in closed:
        pnl = float(t.get("pnl") or 0)
        # Skip entry legs with 0 profit when we also have exits — still count exits
        day = t["date"]
        bucket = daily_map[day]
        bucket["pnl_usd"] = float(bucket["pnl_usd"]) + pnl
        if abs(pnl) < 1e-9:
            continue
        bucket["trade_count"] = int(bucket["trade_count"]) + 1
        total += pnl
        if pnl > 0:
            wins += 1
            bucket["wins"] = int(bucket["wins"]) + 1
        elif pnl < 0:
            losses += 1
            bucket["losses"] = int(bucket["losses"]) + 1
        else:
            be += 1
            bucket["be_count"] = int(bucket["be_count"]) + 1

    daily_rows = [
        {
            "date": d,
            "pnl_usd": round(float(v["pnl_usd"]), 2),
            "trade_count": int(v["trade_count"]),
            "wins": int(v["wins"]),
            "losses": int(v["losses"]),
            "be_count": int(v["be_count"]),
        }
        for d, v in sorted(daily_map.items())
    ]

    gross_profit = sum(float(t["pnl"]) for t in closed if float(t.get("pnl") or 0) > 0)
    gross_loss = abs(sum(float(t["pnl"]) for t in closed if float(t.get("pnl") or 0) < 0))
    pf = None
    pf_inf = False
    if gross_loss > 0:
        pf = round(gross_profit / gross_loss, 4)
    elif gross_profit > 0:
        pf_inf = True

    return {
        "symbol": (symbol or "").split(" ")[0] or None,
        "rangeFrom": range_from,
        "rangeTo": range_to,
        "deposit": deposit,
        "totalPnl": round(total, 2),
        "tradeCount": wins + losses + be,
        "wins": wins,
        "losses": losses,
        "beCount": be,
        "profitFactor": pf,
        "profitFactorInfinite": pf_inf,
        "breakdown": {"symbol": [], "session": []},
        "trades": closed,
        "dailyRows": daily_rows,
    }
