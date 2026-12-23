"""Symbol mapping, timeframe constants, and candle normalization for MT5 chart quotes."""

from __future__ import annotations

import math
from typing import Any, Iterable

REDIS_TICK_CHANNEL = "finhubkh:chart:ticks"
REDIS_LAST_TICKS_KEY = "finhubkh:chart:last_ticks"
REDIS_QUOTES_HEARTBEAT_KEY = "finhubkh:chart:quotes_alive"
REDIS_QUOTES_HEARTBEAT_TTL_SECONDS = 20

# Ordered candidate broker symbol names for each journal chart symbol.
# Standard non-multiplier names come first so indices match Exness/MT5 charts cleanly.
JOURNAL_TO_MT5_CANDIDATES: dict[str, tuple[str, ...]] = {
    "XAUUSD": ("XAUUSD", "XAUUSDm", "XAUUSDc", "XAUUSD.r", "GOLD"),
    "EURUSD": ("EURUSD", "EURUSDm", "EURUSDc", "EURUSD.r"),
    "GBPUSD": ("GBPUSD", "GBPUSDm", "GBPUSDc", "GBPUSD.r"),
    "USDJPY": ("USDJPY", "USDJPYm", "USDJPYc", "USDJPY.r"),
    "NAS100": ("USTEC", "USTECm", "USTECc", "NAS100", "US100", "USTEC_x100"),
    "US30": ("US30", "US30m", "US30c", "DJ30", "WS30", "US30_x10"),
}

# Journal timeframe id -> (MT5 attribute name, bar duration in ms).
TF_SPEC: dict[str, tuple[str, int]] = {
    "1m": ("TIMEFRAME_M1", 60_000),
    "5m": ("TIMEFRAME_M5", 300_000),
    "15m": ("TIMEFRAME_M15", 900_000),
    "30m": ("TIMEFRAME_M30", 1_800_000),
    "1h": ("TIMEFRAME_H1", 3_600_000),
    "4h": ("TIMEFRAME_H4", 14_400_000),
    "1D": ("TIMEFRAME_D1", 86_400_000),
    "1W": ("TIMEFRAME_W1", 604_800_000),
}


def is_supported_symbol(symbol: str) -> bool:
    return str(symbol or "").strip().upper() in JOURNAL_TO_MT5_CANDIDATES


def is_supported_timeframe(tf: str) -> bool:
    return str(tf or "").strip() in TF_SPEC


def timeframe_mt5_attr(tf: str) -> str | None:
    spec = TF_SPEC.get(str(tf or "").strip())
    return spec[0] if spec else None


def resolve_broker_symbols(available_names: Iterable[str]) -> dict[str, str]:
    """Map each journal symbol to the best matching broker symbol available in MT5."""
    names_list = [str(n) for n in available_names if n]
    exact_lookup = {n.upper(): n for n in names_list}
    resolved: dict[str, str] = {}
    for journal_sym, candidates in JOURNAL_TO_MT5_CANDIDATES.items():
        matched = None
        for cand in candidates:
            hit = exact_lookup.get(cand.upper())
            if hit:
                matched = hit
                break
        if matched is None:
            # Fallback prefix match (e.g. XAUUSD.pro)
            for cand in candidates:
                cu = cand.upper()
                for name in names_list:
                    if name.upper().startswith(cu):
                        matched = name
                        break
                if matched:
                    break
        if matched:
            resolved[journal_sym] = matched
    return resolved


def _field(row: Any, name: str, default: Any = 0.0) -> Any:
    if isinstance(row, dict):
        return row.get(name, default)
    try:
        return row[name]
    except Exception:
        return getattr(row, name, default)


def normalize_mt5_rates(rates: Iterable[Any] | None) -> list[dict[str, float | int]]:
    """Convert MT5 copy_rates_* rows into journal candle objects (oldest-first, ms timestamps)."""
    if rates is None:
        return []
    out: list[dict[str, float | int]] = []
    for row in rates:
        try:
            raw_ts = float(_field(row, "time", 0))
            o = float(_field(row, "open", float("nan")))
            h = float(_field(row, "high", float("nan")))
            l = float(_field(row, "low", float("nan")))
            c = float(_field(row, "close", float("nan")))
            vol = float(_field(row, "tick_volume", _field(row, "real_volume", 0)) or 0)
        except (TypeError, ValueError):
            continue
        if raw_ts <= 0 or not all(math.isfinite(v) for v in (o, h, l, c)):
            continue
        ts_ms = int(raw_ts) if raw_ts > 1e12 else int(raw_ts * 1000)
        out.append(
            {
                "timestamp": ts_ms,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": vol if math.isfinite(vol) else 0.0,
            }
        )
    out.sort(key=lambda bar: bar["timestamp"])
    return out


def tick_to_payload(journal_symbol: str, tick: Any, *, fallback_now_ms: int) -> dict[str, Any] | None:
    """Convert an MT5 tick object/dict into {symbol, price, ts} using Bid (matches MT5 bars)."""
    if tick is None:
        return None
    bid = float(_field(tick, "bid", 0.0) or 0.0)
    last = float(_field(tick, "last", 0.0) or 0.0)
    ask = float(_field(tick, "ask", 0.0) or 0.0)
    price = bid if bid > 0 else (last if last > 0 else ask)
    if not math.isfinite(price) or price <= 0:
        return None
    raw_msc = float(_field(tick, "time_msc", 0) or 0)
    raw_sec = float(_field(tick, "time", 0) or 0)
    if raw_msc > 1e12:
        ts_ms = int(raw_msc)
    elif raw_sec > 0:
        ts_ms = int(raw_sec * 1000)
    else:
        ts_ms = int(fallback_now_ms)
    out: dict[str, Any] = {
        "symbol": str(journal_symbol).upper(),
        "price": price,
        "ts": ts_ms,
    }
    if math.isfinite(bid) and bid > 0:
        out["bid"] = bid
    if math.isfinite(ask) and ask > 0:
        out["ask"] = ask
    return out
