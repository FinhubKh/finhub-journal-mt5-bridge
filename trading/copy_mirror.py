"""24/7 Server-side MT5 Copy-Mirror Daemon.

Watches enabled Master MT5 sessions inside the local TradePoolManager (~250ms poll over 127.0.0.1)
and mirrors entries, pending orders, SL/TP edits, partial closes, full closes, and cancellations
to ALL enabled Copier accounts in parallel — even when trades are placed from MT5 mobile, MT5
desktop, or any other device with Finhub Desk completely closed.

Safety invariants:
- Baseline arming: pre-existing open positions/orders when the watcher attaches are recorded as
  baseline and NEVER re-copied (existing `copy_links` rows still stay tracked for edits/closes).
- Desk deduplication: trades placed through Finhub Desk register their master ticket via
  `mark_desk_action()` before returning, so the 250ms watcher never double-opens or double-closes.
- Broker-level idempotency: every copier order/close uses a deterministic `client_order_id`.
- Cycle guard: circular route chains are ignored before execution.
- Encrypted credentials: passwords decrypted strictly in RAM from `terminal_account_credentials`
  and never logged or persisted to disk.
"""

from __future__ import annotations

import collections
import concurrent.futures
import logging
import math
import queue
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Protocol

import httpx

log = logging.getLogger("mt5_copy_mirror")

CENT_CURRENCIES = frozenset({"USC", "CENT", "USX", "EURC", "GBPC"})
PENDING_ORDER_TYPES = frozenset({"buy_limit", "sell_limit", "buy_stop", "sell_stop"})
SPEC_CACHE_TTL_S = 90.0
HANDLED_OPEN_TTL_S = 180.0
HANDLED_MUTATION_TTL_S = 12.0
UNLOCK_BACKOFF_S = 60.0
MAX_EVENTS_PER_USER = 40
DEFAULT_POLL_INTERVAL_S = 0.05
DEFAULT_ROUTE_REFRESH_S = 10.0


# ── Pure Copy Math (100% parity with src/lib/copyTrading/copier.js) ──────────────────────────


def _num(v: Any, fallback: float = 0.0) -> float:
    try:
        n = float(v)
        return n if math.isfinite(n) else fallback
    except (TypeError, ValueError):
        return fallback


def _round_decimals(v: float, decimals: int = 6) -> float:
    factor = 10**decimals
    return round(v * factor) / factor


def _step_decimals(step: float) -> int:
    s = f"{step:.8f}".rstrip("0").rstrip(".")
    if "." not in s:
        return 0
    return min(6, len(s.split(".", 1)[1]))


def is_cent_currency(currency: Any) -> bool:
    return str(currency or "").strip().upper() in CENT_CURRENCIES


def normalized_equity_basis(account: dict[str, Any] | None) -> float | None:
    if not isinstance(account, dict):
        return None
    eq = _num(account.get("equity"))
    bal = _num(account.get("balance"))
    raw = eq if eq > 0 else bal
    if raw <= 0:
        return None
    return raw / 100.0 if is_cent_currency(account.get("currency")) else raw


def _norm_symbol_upper(spec: dict[str, Any] | None, symbol: str | None = None) -> str:
    raw = str(symbol or "").strip()
    if not raw and isinstance(spec, dict):
        raw = str(spec.get("broker_symbol") or spec.get("requested_symbol") or spec.get("symbol") or "").strip()
    return "".join(ch for ch in raw.upper() if ch.isalnum())


def pip_size_for_spec(spec: dict[str, Any] | None, symbol: str | None = None) -> float:
    sym = _norm_symbol_upper(spec, symbol)
    # Metals: Gold/Platinum/Palladium use $0.10 per pip regardless of 2-digit (0.01) or 3-digit (0.001) broker quote.
    if sym.startswith(("XAU", "GOLD", "XPT", "XPD")):
        return 0.1
    if sym.startswith(("XAG", "SILVER")):
        return 0.01
    # Crypto & stock indices: 1.0 price unit per pip/point.
    if sym.startswith(("BTC", "ETH", "US30", "US100", "NAS100", "USTEC", "US500", "SPX", "DE40", "GER40", "UK100", "JP225", "HK50")):
        return 1.0

    if not isinstance(spec, dict):
        return 0.1
    point = _num(spec.get("point"))
    digits_raw = spec.get("digits")
    try:
        digits = int(digits_raw) if digits_raw is not None else None
    except (TypeError, ValueError):
        digits = None
    if digits is not None and point > 0:
        if digits in (5, 3, 2):
            return _round_decimals(point * 10.0, 6)
        return _round_decimals(point, 6)
    if point > 0:
        return _round_decimals(point * 10.0, 6)
    return 0.1


def snap_volume_down(
    raw: float,
    *,
    volume_min: float = 0.01,
    volume_max: float = 100.0,
    volume_step: float = 0.01,
) -> float:
    vmin = volume_min if volume_min > 0 else 0.01
    vmax = volume_max if volume_max >= vmin else max(vmin, 100.0)
    step = volume_step if volume_step > 0 else 0.01
    dec = _step_decimals(step)
    if not math.isfinite(raw) or raw <= 0:
        return 0.0
    capped = min(raw, vmax)
    steps = math.floor((capped + 1e-12) / step)
    return _round_decimals(steps * step, dec)


def compute_copy_volume(
    *,
    master_volume: float,
    rule: dict[str, Any],
    master_account: dict[str, Any] | None = None,
    copier_account: dict[str, Any] | None = None,
    copier_spec: dict[str, Any] | None = None,
) -> dict[str, Any]:
    m_vol = _num(master_volume)
    if m_vol <= 0:
        return {"volume": 0.0, "skipped": True, "reason": "Master volume must be positive."}

    lot_mode = str(rule.get("lot_mode") or "multiplier").strip().lower()
    if lot_mode == "fixed":
        raw = _num(rule.get("fixed_lot"), 0.01)
    elif lot_mode == "equity_ratio":
        m_eq = normalized_equity_basis(master_account)
        c_eq = normalized_equity_basis(copier_account)
        raw = (m_vol * (c_eq / m_eq)) if (m_eq and c_eq) else (m_vol * _num(rule.get("multiplier"), 1.0))
    else:
        raw = m_vol * _num(rule.get("multiplier"), 1.0)

    if not math.isfinite(raw) or raw <= 0:
        return {"volume": 0.0, "skipped": True, "reason": "Computed lot size is zero."}

    spec = copier_spec or {}
    broker_min = _num(spec.get("volume_min"), 0.01) or 0.01
    broker_max = _num(spec.get("volume_max"), 100.0) or 100.0
    broker_step = _num(spec.get("volume_step"), 0.01) or 0.01

    max_lot = _num(rule.get("max_lot"), 0.0)
    effective_max = min(broker_max, max_lot) if max_lot > 0 else broker_max
    if effective_max < broker_min:
        return {"volume": 0.0, "skipped": True, "reason": f"Max lot cap ({max_lot}) is below broker minimum ({broker_min})."}

    snapped = snap_volume_down(raw, volume_min=broker_min, volume_max=effective_max, volume_step=broker_step)
    if snapped < broker_min:
        if bool(rule.get("skip_below_min")):
            return {"volume": 0.0, "skipped": True, "reason": f"Scaled lot ({raw:.4f}) is below broker minimum ({broker_min})."}
        snapped = broker_min

    return {"volume": snapped, "skipped": False, "reason": ""}


def check_slippage_guard(
    *,
    master_price: float | None,
    copier_price: float | None,
    spec: dict[str, Any] | None = None,
    max_slippage_pips: float = 0.0,
    side: str | None = None,
    symbol: str | None = None,
) -> dict[str, Any]:
    limit = _num(max_slippage_pips, 0.0)
    if limit <= 0:
        return {"ok": True, "pips": 0.0, "reason": ""}
    m_px = _num(master_price)
    c_px = _num(copier_price)
    if m_px <= 0 or c_px <= 0:
        return {"ok": True, "pips": 0.0, "reason": ""}
    pip = pip_size_for_spec(spec, symbol=symbol)
    s = str(side or "").strip().lower()
    if s == "buy":
        # Adverse movement for BUY is a HIGHER ask price; lower ask is a better fill!
        delta = c_px - m_px
    elif s == "sell":
        # Adverse movement for SELL is a LOWER bid price; higher bid is a better fill!
        delta = m_px - c_px
    else:
        delta = abs(c_px - m_px)
    pips = _round_decimals(delta / pip, 2) if pip > 0 else 0.0
    if pips > limit + 1e-9:
        return {"ok": False, "pips": pips, "reason": f"Price drift {pips} pips exceeds {limit} pip slippage cap."}
    return {"ok": True, "pips": pips, "reason": ""}


def _invert_order_type(order_type: str) -> str:
    return {
        "buy_limit": "sell_limit",
        "sell_limit": "buy_limit",
        "buy_stop": "sell_stop",
        "sell_stop": "buy_stop",
    }.get(order_type, order_type)


def build_copier_order_payload(
    *,
    symbol: str,
    side: str,
    order_type: str,
    volume: float,
    rule: dict[str, Any],
    price: float | None = None,
    sl: float | None = None,
    tp: float | None = None,
    master_ref_price: float | None = None,
    copier_spec: dict[str, Any] | None = None,
    client_order_id: str,
) -> dict[str, Any]:
    invert = bool(rule.get("invert_side"))
    copy_sl_tp = rule.get("copy_sl_tp", True) is not False
    m_side = "sell" if str(side or "").lower() == "sell" else "buy"
    c_side = ("sell" if m_side == "buy" else "buy") if invert else m_side
    raw_type = str(order_type or "market").strip().lower()
    c_type = _invert_order_type(raw_type) if (invert and raw_type != "market") else raw_type

    digits = int(_num((copier_spec or {}).get("digits"), 2))
    out_sl: float | None = None
    out_tp: float | None = None

    sl_num = _num(sl)
    tp_num = _num(tp)
    if copy_sl_tp and (sl_num > 0 or tp_num > 0):
        if not invert:
            out_sl = _round_decimals(sl_num, digits) if sl_num > 0 else None
            out_tp = _round_decimals(tp_num, digits) if tp_num > 0 else None
        else:
            ref = _num(master_ref_price) or _num(price)
            if c_type == "market":
                c_ref = _num((copier_spec or {}).get("ask" if c_side == "buy" else "bid")) or ref
            else:
                c_ref = _num(price) or ref
            if ref > 0 and c_ref > 0:
                if sl_num > 0:
                    dist = abs(ref - sl_num)
                    cand = (c_ref - dist) if c_side == "buy" else (c_ref + dist)
                    out_sl = _round_decimals(cand, digits) if cand > 0 else None
                if tp_num > 0:
                    dist = abs(tp_num - ref)
                    cand = (c_ref + dist) if c_side == "buy" else (c_ref - dist)
                    out_tp = _round_decimals(cand, digits) if cand > 0 else None

    payload: dict[str, Any] = {
        "client_order_id": client_order_id,
        "symbol": str(symbol or "").strip(),
        "side": c_side,
        "order_type": c_type,
        "volume": volume,
        "sl": out_sl,
        "tp": out_tp,
        "deviation": 50,
        "comment": "FD:CopyMT5",
    }
    if c_type != "market" and _num(price) > 0:
        payload["price"] = _round_decimals(_num(price), digits)
    return payload


def build_modified_sl_tp(
    *,
    master_pos: dict[str, Any],
    rule: dict[str, Any],
    copier_open_price: float | None = None,
    copier_spec: dict[str, Any] | None = None,
) -> dict[str, float | None]:
    invert = bool(rule.get("invert_side"))
    digits = int(_num((copier_spec or {}).get("digits"), 2))
    sl_num = _num(master_pos.get("sl"))
    tp_num = _num(master_pos.get("tp"))
    if not invert:
        return {
            "sl": _round_decimals(sl_num, digits) if sl_num > 0 else None,
            "tp": _round_decimals(tp_num, digits) if tp_num > 0 else None,
        }
    m_side = "sell" if str(master_pos.get("side") or "").lower() == "sell" else "buy"
    c_side = "sell" if m_side == "buy" else "buy"
    m_ref = _num(master_pos.get("price_open")) or _num(master_pos.get("price_current"))
    c_ref = _num(copier_open_price) or m_ref
    out_sl: float | None = None
    out_tp: float | None = None
    if m_ref > 0 and c_ref > 0:
        if sl_num > 0:
            dist = abs(m_ref - sl_num)
            cand = (c_ref - dist) if c_side == "buy" else (c_ref + dist)
            out_sl = _round_decimals(cand, digits) if cand > 0 else None
        if tp_num > 0:
            dist = abs(tp_num - m_ref)
            cand = (c_ref + dist) if c_side == "buy" else (c_ref - dist)
            out_tp = _round_decimals(cand, digits) if cand > 0 else None
    return {"sl": out_sl, "tp": out_tp}


def compute_copier_close_volume(
    *,
    master_closed_vol: float,
    master_prev_vol: float,
    copier_open_vol: float,
    copier_spec: dict[str, Any] | None = None,
) -> float | None:
    """Return partial close volume or None for full close."""
    m_closed = _num(master_closed_vol)
    m_prev = _num(master_prev_vol)
    c_open = _num(copier_open_vol)
    if c_open <= 0:
        return None
    if m_prev <= 0 or m_closed >= m_prev - 1e-6:
        return None
    ratio = min(1.0, max(0.0, m_closed / m_prev))
    spec = copier_spec or {}
    vmin = _num(spec.get("volume_min"), 0.01) or 0.01
    vstep = _num(spec.get("volume_step"), 0.01) or 0.01
    snapped = snap_volume_down(c_open * ratio, volume_min=vmin, volume_max=c_open, volume_step=vstep)
    if snapped >= c_open - 1e-6 or snapped < vmin:
        return None if ratio >= 0.9 else vmin
    return snapped


def _filter_non_circular_routes(routes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep enabled routes that do not form a cycle (defensive server-side guard)."""
    accepted: list[dict[str, Any]] = []
    adj: dict[str, list[str]] = {}
    for r in routes:
        if not r.get("enabled"):
            continue
        m = str(r.get("master_account_id") or "").strip()
        c = str(r.get("copier_account_id") or "").strip()
        if not m or not c or m == c:
            continue
        # Check if m is reachable from c
        stack = [c]
        seen: set[str] = set()
        creates_cycle = False
        while stack:
            cur = stack.pop()
            if cur == m:
                creates_cycle = True
                break
            if cur in seen:
                continue
            seen.add(cur)
            stack.extend(adj.get(cur, []))
        if creates_cycle:
            log.warning("Skipping circular copy route %s (%s -> %s)", r.get("id"), m, c)
            continue
        adj.setdefault(m, []).append(c)
        accepted.append(r)
    return accepted


# ── Storage Protocol + Supabase REST Implementation ──────────────────────────────────────────


class CopyStoreProtocol(Protocol):
    def fetch_active_state(self) -> dict[str, Any]: ...
    def insert_copy_link(self, row: dict[str, Any]) -> dict[str, Any] | None: ...
    def update_copy_link_volumes(self, link_id: str, master_volume: float, copier_volume: float) -> None: ...
    def mark_copy_link_status(self, link_id: str, status: str) -> None: ...
    def record_execution_audit(self, row: dict[str, Any]) -> None: ...


class SupabaseCopyStore:
    """Service-role Supabase REST client with persistent keep-alive TLS pooling."""

    def __init__(self, *, supabase_url: str, service_role_key: str, encryption_key: str) -> None:
        self.sb_url = str(supabase_url or "").rstrip("/")
        self.sb_key = str(service_role_key or "").strip()
        self.enc_key = str(encryption_key or "").strip()
        self._client = httpx.Client(
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
            timeout=10.0,
        )

    def close(self) -> None:
        try:
            self._client.close()
        except Exception:
            pass

    @property
    def configured(self) -> bool:
        return bool(self.sb_url and self.sb_key)

    def _headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        h = {
            "apikey": self.sb_key,
            "Authorization": f"Bearer {self.sb_key}",
        }
        if extra:
            h.update(extra)
        return h

    def fetch_active_state(self) -> dict[str, Any]:
        if not self.configured:
            return {"routes": [], "accounts": {}, "credentials": {}, "open_links": []}

        client = self._client
        r_res = client.get(
            f"{self.sb_url}/rest/v1/copy_routes",
            params={
                "select": "id,user_id,master_account_id,copier_account_id,enabled,lot_mode,multiplier,fixed_lot,max_lot,copy_sl_tp,invert_side,max_slippage_pips,skip_below_min",
                "enabled": "eq.true",
                "order": "created_at.asc",
            },
            headers=self._headers(),
        )
        routes = r_res.json() if r_res.status_code == 200 else []
        if not isinstance(routes, list):
            routes = []

        acc_ids: set[str] = set()
        for r in routes:
            if r.get("master_account_id"):
                acc_ids.add(str(r["master_account_id"]))
            if r.get("copier_account_id"):
                acc_ids.add(str(r["copier_account_id"]))

        accounts: dict[str, dict[str, Any]] = {}
        credentials: dict[str, str] = {}
        open_links: list[dict[str, Any]] = []

        if acc_ids:
            in_clause = f"in.({','.join(sorted(acc_ids))})"
            a_res = client.get(
                f"{self.sb_url}/rest/v1/terminal_accounts",
                params={
                    "select": "id,user_id,label,broker,server,login,account_type,has_saved_credentials",
                    "id": in_clause,
                },
                headers=self._headers(),
            )
            if a_res.status_code == 200 and isinstance(a_res.json(), list):
                for a in a_res.json():
                    accounts[str(a["id"])] = a

            if self.enc_key:
                from workers.crypto_helper import decrypt_secret

                c_res = client.get(
                    f"{self.sb_url}/rest/v1/terminal_account_credentials",
                    params={
                        "select": "terminal_account_id,password_enc",
                        "terminal_account_id": in_clause,
                    },
                    headers=self._headers(),
                )
                if c_res.status_code == 200 and isinstance(c_res.json(), list):
                    for row in c_res.json():
                        tid = str(row.get("terminal_account_id") or "")
                        enc = str(row.get("password_enc") or "")
                        if tid and enc:
                            try:
                                credentials[tid] = decrypt_secret(enc, self.enc_key)
                            except Exception as exc:
                                log.warning("Could not decrypt saved credential for %s: %s", tid, exc)

            l_res = client.get(
                f"{self.sb_url}/rest/v1/copy_links",
                params={
                    "select": "id,user_id,route_id,master_account_id,copier_account_id,master_ticket,copier_ticket,symbol,side,order_type,master_volume,copier_volume,status,created_at",
                    "status": "eq.open",
                    "master_account_id": in_clause,
                    "order": "created_at.asc",
                },
                headers=self._headers(),
            )
            if l_res.status_code == 200 and isinstance(l_res.json(), list):
                open_links = l_res.json()

        return {
            "routes": routes,
            "accounts": accounts,
            "credentials": credentials,
            "open_links": open_links,
        }

    def insert_copy_link(self, row: dict[str, Any]) -> dict[str, Any] | None:
        if not self.configured:
            return None
        try:
            res = self._client.post(
                f"{self.sb_url}/rest/v1/copy_links",
                headers=self._headers({"Content-Type": "application/json", "Prefer": "return=representation"}),
                json=[row],
                timeout=8.0,
            )
            if res.status_code in (200, 201):
                data = res.json()
                if isinstance(data, list) and data:
                    return data[0]
        except Exception as exc:
            log.warning("copy_links insert failed: %s", exc)
        return None

    def update_copy_link_volumes(self, link_id: str, master_volume: float, copier_volume: float) -> None:
        if not self.configured or not link_id:
            return
        try:
            self._client.patch(
                f"{self.sb_url}/rest/v1/copy_links",
                params={"id": f"eq.{link_id}"},
                headers=self._headers({"Content-Type": "application/json", "Prefer": "return=minimal"}),
                json={"master_volume": master_volume, "copier_volume": copier_volume},
                timeout=6.0,
            )
        except Exception as exc:
            log.warning("copy_links volume patch failed for %s: %s", link_id, exc)

    def mark_copy_link_status(self, link_id: str, status: str) -> None:
        if not self.configured or not link_id:
            return
        try:
            self._client.patch(
                f"{self.sb_url}/rest/v1/copy_links",
                params={"id": f"eq.{link_id}"},
                headers=self._headers({"Content-Type": "application/json", "Prefer": "return=minimal"}),
                json={"status": status, "closed_at": datetime.now(timezone.utc).isoformat()},
                timeout=6.0,
            )
        except Exception as exc:
            log.warning("copy_links status patch failed for %s: %s", link_id, exc)

    def record_execution_audit(self, row: dict[str, Any]) -> None:
        if not self.configured:
            return
        try:
            self._client.post(
                f"{self.sb_url}/rest/v1/trade_executions",
                headers=self._headers(
                    {
                        "Content-Type": "application/json",
                        "Prefer": "resolution=ignore-duplicates,return=minimal",
                    }
                ),
                json=[row],
                timeout=6.0,
            )
        except Exception as exc:
            log.warning("trade_executions audit insert failed: %s", exc)


# ── Master Watch State & CopyMirrorDaemon ────────────────────────────────────────────────────


@dataclass
class MasterWatchState:
    armed: bool = False
    session_token: str = ""
    positions: dict[int, dict[str, Any]] = field(default_factory=dict)
    orders: dict[int, dict[str, Any]] = field(default_factory=dict)
    account_info: dict[str, Any] = field(default_factory=dict)
    last_poll_ts: float = 0.0
    last_error: str = ""


class CopyMirrorDaemon:
    """24/7 background watcher inside TradePoolManager for MT5 phone / external copy trading."""

    def __init__(
        self,
        pool: Any,
        store: CopyStoreProtocol,
        *,
        poll_interval_s: float = DEFAULT_POLL_INTERVAL_S,
        route_refresh_s: float = DEFAULT_ROUTE_REFRESH_S,
        max_workers: int = 24,
        inline_slippage_guard: bool = False,
    ) -> None:
        self.pool = pool
        self.store = store
        self.poll_interval_s = max(0.03, float(poll_interval_s))
        self.route_refresh_s = max(1.0, float(route_refresh_s))
        self.inline_slippage_guard = bool(inline_slippage_guard)

        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._sync_nudge = threading.Event()
        self._thread: threading.Thread | None = None
        self._sync_thread: threading.Thread | None = None
        self._db_thread: threading.Thread | None = None
        self._db_q: queue.Queue = queue.Queue()
        self._executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=max(6, int(max_workers)),
            thread_name_prefix="copy-mirror-leg",
        )

        self._routes: list[dict[str, Any]] = []
        self._accounts: dict[str, dict[str, Any]] = {}
        self._credentials: dict[str, str] = {}
        self._open_links: dict[tuple[str, str, int], list[dict[str, Any]]] = {}
        self._master_states: dict[str, MasterWatchState] = {}

        # Track in-flight async DB mutations so periodic sync never clobbers fresh RAM state
        self._pending_db_links: dict[str, tuple[tuple[str, str, int], dict[str, Any]]] = {}
        self._pending_db_closed: set[str] = set()

        # Deduplication caches (prevent Finhub Desk actions from being re-mirrored by the watcher).
        # The optional set[str] holds specific copier_account_ids handled by Desk; None means ALL copiers.
        self._handled_opens: dict[tuple[str, str, int], tuple[float, set[str] | None]] = {}
        self._handled_sltp: dict[tuple[str, str, int], tuple[float, float | None, float | None, set[str] | None]] = {}
        self._handled_closes: dict[tuple[str, str, int], tuple[float, set[str] | None]] = {}

        self._unlock_backoff: dict[str, tuple[float, str]] = {}
        self._spec_cache: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
        self._events: dict[str, collections.deque] = {}

        self._last_sync_mono: float = 0.0
        self._last_poll_ts: float = 0.0
        self._running: bool = False

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._running = True
        self._sync_nudge.set()
        self._db_thread = threading.Thread(target=self._db_loop, name="mt5-copy-db", daemon=True)
        self._db_thread.start()
        self._sync_thread = threading.Thread(target=self._sync_loop, name="mt5-copy-sync", daemon=True)
        self._sync_thread.start()
        self._thread = threading.Thread(target=self._run_loop, name="mt5-copy-mirror", daemon=True)
        self._thread.start()
        log.info(
            "CopyMirrorDaemon started (poll=%.0fms, refresh=%.1fs, inline_slippage=%s)",
            self.poll_interval_s * 1000,
            self.route_refresh_s,
            self.inline_slippage_guard,
        )

    def stop(self) -> None:
        self._running = False
        self._stop.set()
        self._sync_nudge.set()
        try:
            self._db_q.put_nowait(None)
        except Exception:
            pass
        for thr in (self._thread, self._sync_thread, self._db_thread):
            if thr and thr.is_alive():
                thr.join(timeout=4.0)
        self._executor.shutdown(wait=False, cancel_futures=True)
        close_fn = getattr(self.store, "close", None)
        if callable(close_fn):
            close_fn()

    def _submit_db(self, fn: Any) -> None:
        """Persist Supabase audit/link writes asynchronously off the hot trade path when daemon is running."""
        if self._running and self._db_thread and self._db_thread.is_alive():
            self._db_q.put(fn)
        else:
            fn()

    def _db_loop(self) -> None:
        """Ordered single-worker DB persistence loop (guarantees INSERT commits before subsequent PATCH)."""
        while True:
            try:
                fn = self._db_q.get(timeout=0.5)
            except queue.Empty:
                if self._stop.is_set():
                    break
                continue
            if fn is None:
                break
            try:
                fn()
            except Exception as exc:
                log.warning("CopyMirrorDaemon DB write error: %s", exc)

    def _sync_loop(self) -> None:
        """Dedicated background config/credential sync thread — NEVER blocks the 50ms MT5 poll loop."""
        while not self._stop.is_set():
            self._sync_nudge.clear()
            try:
                self.sync_routes_and_sessions()
                self._last_sync_mono = time.monotonic()
            except Exception as exc:
                log.warning("CopyMirrorDaemon sync error: %s", exc)
            # Wake up immediately on request_sync() nudge or after route_refresh_s
            self._sync_nudge.wait(timeout=self.route_refresh_s)

    def request_sync(self, user_id: str | None = None) -> None:
        """Clear unlock backoff for user's accounts and trigger an immediate config reload."""
        with self._lock:
            if user_id:
                for acc_id, acc in list(self._accounts.items()):
                    if str(acc.get("user_id") or "") == str(user_id):
                        self._unlock_backoff.pop(acc_id, None)
            else:
                self._unlock_backoff.clear()
            self._last_sync_mono = 0.0
        self._sync_nudge.set()

    def mark_desk_action(
        self,
        *,
        user_id: str,
        master_account_id: str,
        action: str,
        master_ticket: int,
        links: list[dict[str, Any]] | None = None,
        copier_account_ids: list[str] | None = None,
        sl: float | None = None,
        tp: float | None = None,
    ) -> None:
        """Register a Desk-originated action so the 250ms watcher never double-executes it.

        If copier_account_ids is None, all copiers for this ticket are considered handled.
        If copier_account_ids is provided, only those specific copiers are suppressed so any
        additional 24/7 VPS copiers not unlocked in the browser still mirror cleanly.
        """
        clean_acc = str(master_account_id or "").strip()
        if clean_acc.startswith("ta:"):
            clean_acc = clean_acc[3:]
        ticket = int(master_ticket or 0)
        if not clean_acc or ticket <= 0:
            return
        key = (str(user_id), clean_acc, ticket)
        now = time.monotonic()

        handled_set: set[str] | None = None
        if copier_account_ids is not None:
            handled_set = set()
            for raw_cid in copier_account_ids:
                cid = str(raw_cid or "").strip()
                if cid.startswith("ta:"):
                    cid = cid[3:]
                if cid:
                    handled_set.add(cid)

        with self._lock:
            if action == "open":
                if links:
                    bucket = self._open_links.setdefault(key, [])
                    existing_ct = {int(l.get("copier_ticket") or 0) for l in bucket}
                    for lnk in links:
                        ct = int(lnk.get("copier_ticket") or 0)
                        if ct > 0 and ct not in existing_ct:
                            bucket.append(dict(lnk))
                            existing_ct.add(ct)
                if handled_set is not None and not handled_set:
                    return
                prev = self._handled_opens.get(key)
                if prev and prev[0] > now:
                    merged = None if (prev[1] is None or handled_set is None) else (prev[1] | handled_set)
                else:
                    merged = handled_set
                self._handled_opens[key] = (now + HANDLED_OPEN_TTL_S, merged)
            elif action == "modify":
                if handled_set is not None and not handled_set:
                    return
                self._handled_sltp[key] = (
                    now + HANDLED_MUTATION_TTL_S,
                    round(_num(sl), 5) if _num(sl) > 0 else None,
                    round(_num(tp), 5) if _num(tp) > 0 else None,
                    handled_set,
                )
            elif action in ("close", "cancel"):
                if handled_set is not None and not handled_set:
                    return
                prev = self._handled_closes.get(key)
                if prev and prev[0] > now:
                    merged = None if (prev[1] is None or handled_set is None) else (prev[1] | handled_set)
                else:
                    merged = handled_set
                self._handled_closes[key] = (now + HANDLED_MUTATION_TTL_S, merged)

    def _prune_dedup_caches_locked(self, now: float) -> None:
        for cache in (self._handled_opens, self._handled_sltp, self._handled_closes):
            expired = [k for k, val in cache.items() if val[0] <= now]
            for k in expired:
                cache.pop(k, None)

    def _append_event(self, user_id: str, event: dict[str, Any]) -> None:
        with self._lock:
            dq = self._events.setdefault(str(user_id), collections.deque(maxlen=MAX_EVENTS_PER_USER))
            dq.appendleft({"ts": int(time.time() * 1000), "source": "mt5_external", **event})

    def _run_loop(self) -> None:
        """Hot local-only 50ms MT5 watcher loop — ZERO network/Supabase I/O on this thread."""
        while not self._stop.is_set():
            try:
                self.poll_once()
            except Exception as exc:
                log.warning("CopyMirrorDaemon loop error: %s", exc)
            self._stop.wait(self.poll_interval_s)

    def sync_routes_and_sessions(self) -> None:
        """Reload enabled routes, open copy_links, and auto-unlock accounts with saved credentials."""
        state = self.store.fetch_active_state()
        routes = _filter_non_circular_routes(list(state.get("routes") or []))
        accounts = dict(state.get("accounts") or {})
        credentials = dict(state.get("credentials") or {})
        raw_links = list(state.get("open_links") or [])

        links_map: dict[tuple[str, str, int], list[dict[str, Any]]] = {}
        for lnk in raw_links:
            try:
                k = (str(lnk["user_id"]), str(lnk["master_account_id"]), int(lnk["master_ticket"]))
                links_map.setdefault(k, []).append(dict(lnk))
            except Exception:
                continue

        needed_accounts: list[tuple[str, str]] = []  # (user_id, terminal_account_id)
        seen_acc: set[str] = set()
        for r in routes:
            uid = str(r["user_id"])
            for role_key in ("master_account_id", "copier_account_id"):
                aid = str(r[role_key])
                if aid not in seen_acc:
                    seen_acc.add(aid)
                    needed_accounts.append((uid, aid))

        now_merge = time.monotonic()
        with self._lock:
            self._routes = routes
            self._accounts = accounts
            self._credentials = credentials
            # Filter out links that were already closed locally while their async DB PATCH is in flight
            filtered_db: dict[tuple[str, str, int], list[dict[str, Any]]] = {}
            for k, rows in links_map.items():
                kept = [r for r in rows if str(r.get("id") or "") not in self._pending_db_closed]
                if kept:
                    filtered_db[k] = kept
            # Preserve freshly registered in-memory Desk links still within their short DB-write grace window
            merged: dict[tuple[str, str, int], list[dict[str, Any]]] = {
                k: list(v) for k, v in filtered_db.items()
            }
            for k, v in self._open_links.items():
                if k not in merged and k in self._handled_opens and self._handled_opens[k][0] > now_merge:
                    merged[k] = [r for r in v if str(r.get("id") or "") not in self._pending_db_closed]
            # Preserve links created by async DB inserts that have not yet appeared in Supabase SELECT
            for lid, (pk, prow) in list(self._pending_db_links.items()):
                if lid in self._pending_db_closed:
                    continue
                bucket = merged.setdefault(pk, [])
                if not any(str(r.get("id") or "") == lid or int(r.get("copier_ticket") or 0) == int(prow.get("copier_ticket") or 0) for r in bucket):
                    bucket.append(dict(prow))
            self._open_links = merged
            # Drop stale master baselines for masters no longer in enabled routes
            active_masters = {str(r["master_account_id"]) for r in routes}
            for mid in list(self._master_states.keys()):
                if mid not in active_masters:
                    self._master_states.pop(mid, None)

        # Ensure every needed Master + Copier is unlocked (or touched if already live in pool)
        now = time.monotonic()
        for uid, acc_id in needed_accounts:
            if self._stop.is_set():
                return
            pool_ref = f"ta:{acc_id}"
            sess = self.pool.get_session_by_owner(uid, pool_ref, touch=True)
            if sess is not None:
                with self._lock:
                    self._unlock_backoff.pop(acc_id, None)
                continue

            acc = accounts.get(acc_id)
            pwd = credentials.get(acc_id)
            if not acc or not pwd:
                continue

            with self._lock:
                backoff = self._unlock_backoff.get(acc_id)
                if backoff and backoff[0] > now:
                    continue

            try:
                login_int = int(str(acc.get("login") or "").strip())
                server = str(acc.get("server") or "").strip()
                if not server:
                    continue
                self.pool.unlock_session(
                    user_id=uid,
                    account_id=pool_ref,
                    login=login_int,
                    password=pwd,
                    server=server,
                )
                with self._lock:
                    self._unlock_backoff.pop(acc_id, None)
                log.info("Auto-unlocked 24/7 copy account %s (%s @ %s)", acc.get("label") or acc_id, login_int, server)
            except Exception as exc:
                err_msg = str(exc)[:220]
                log.warning("Auto-unlock failed for copy account %s: %s", acc_id, err_msg)
                with self._lock:
                    self._unlock_backoff[acc_id] = (time.monotonic() + UNLOCK_BACKOFF_S, err_msg)

    def _get_symbol_spec(self, sess: Any, symbol: str, *, force_refresh: bool = False) -> dict[str, Any] | None:
        key = (sess.session_token, str(symbol or "").upper())
        now = time.monotonic()
        if not force_refresh:
            with self._lock:
                cached = self._spec_cache.get(key)
                if cached and now - cached[0] < SPEC_CACHE_TTL_S:
                    return cached[1]
        try:
            status, spec, _ = self.pool.forward(
                sess.session_token,
                "GET",
                "/symbol-spec",
                params={"symbol": symbol},
            )
            if status == 200 and isinstance(spec, dict) and not spec.get("error"):
                with self._lock:
                    self._spec_cache[key] = (now, spec)
                return spec
        except Exception:
            pass
        if force_refresh:
            with self._lock:
                cached = self._spec_cache.get(key)
                if cached:
                    return cached[1]
        return None

    def poll_once(self) -> None:
        """Poll all active Master sessions once and mirror any detected diffs to their Copiers."""
        now = time.monotonic()
        with self._lock:
            self._prune_dedup_caches_locked(now)
            routes_by_master: dict[tuple[str, str], list[dict[str, Any]]] = {}
            for r in self._routes:
                key = (str(r["user_id"]), str(r["master_account_id"]))
                routes_by_master.setdefault(key, []).append(r)

        if not routes_by_master:
            return

        self._last_poll_ts = time.time()

        for (uid, master_id), routes in routes_by_master.items():
            if self._stop.is_set():
                return
            master_sess = self.pool.get_session_by_owner(uid, f"ta:{master_id}", touch=True)
            if master_sess is None:
                continue

            try:
                status, snap, _ = self.pool.forward(
                    master_sess.session_token,
                    "GET",
                    "/snapshot",
                    params={"fast": "1"},
                )
            except Exception as exc:
                with self._lock:
                    st = self._master_states.setdefault(master_id, MasterWatchState())
                    st.last_error = str(exc)[:180]
                continue

            if status != 200 or not isinstance(snap, dict):
                with self._lock:
                    st = self._master_states.setdefault(master_id, MasterWatchState())
                    st.last_error = str((snap or {}).get("error") or f"Snapshot HTTP {status}")
                continue

            cur_pos: dict[int, dict[str, Any]] = {}
            for p in snap.get("positions") or []:
                t = int(p.get("ticket") or 0)
                if t > 0:
                    cur_pos[t] = dict(p)

            cur_ord: dict[int, dict[str, Any]] = {}
            for o in snap.get("orders") or []:
                t = int(o.get("ticket") or 0)
                otype = str(o.get("order_type") or "").strip().lower()
                # Ignore transient in-flight market orders (order_type="buy"/"sell" or price_open<=0);
                # they will appear in cur_pos ~100ms later once the broker fills them.
                if t > 0 and otype in PENDING_ORDER_TYPES and _num(o.get("price_open")) > 0:
                    cur_ord[t] = dict(o)

            master_account_info = dict(snap.get("account") or master_sess.account_info or {})

            with self._lock:
                st = self._master_states.get(master_id)
                if st is None or not st.armed or st.session_token != master_sess.session_token:
                    # Baseline snapshot on first attach / reconnect: NEVER copy already-open trades!
                    self._master_states[master_id] = MasterWatchState(
                        armed=True,
                        session_token=master_sess.session_token,
                        positions=cur_pos,
                        orders=cur_ord,
                        account_info=master_account_info,
                        last_poll_ts=time.time(),
                        last_error="",
                    )
                    continue

                prev_pos = dict(st.positions)
                prev_ord = dict(st.orders)
                st.positions = cur_pos
                st.orders = cur_ord
                st.account_info = master_account_info
                st.last_poll_ts = time.time()
                st.last_error = ""

            # Dispatch ALL detected events in this poll tick concurrently (instant multi-position closes/opens!)
            dispatch_tasks: list[Any] = []

            # 1) New market/filled positions
            for ticket, pos in cur_pos.items():
                if ticket in prev_pos:
                    continue
                if ticket in prev_ord:
                    # Pending order triggered into a position: only skip if we already mirrored it on creation
                    with self._lock:
                        already_linked = bool(self._open_links.get((uid, master_id, ticket)))
                    if already_linked:
                        continue
                dispatch_tasks.append(
                    lambda t=ticket, p=pos: self._handle_new_position(uid, master_id, master_account_info, t, p, routes)
                )

            # 2) Position SL/TP edits & partial closes
            for ticket, pos in cur_pos.items():
                prev = prev_pos.get(ticket)
                if not prev:
                    continue
                prev_sl = round(_num(prev.get("sl")), 5)
                prev_tp = round(_num(prev.get("tp")), 5)
                cur_sl = round(_num(pos.get("sl")), 5)
                cur_tp = round(_num(pos.get("tp")), 5)
                if cur_sl != prev_sl or cur_tp != prev_tp:
                    dispatch_tasks.append(
                        lambda t=ticket, p=pos: self._handle_modify_position(uid, master_id, t, p, routes)
                    )

                prev_vol = _num(prev.get("volume"))
                cur_vol = _num(pos.get("volume"))
                if prev_vol > 0 and cur_vol < prev_vol - 1e-6:
                    dispatch_tasks.append(
                        lambda t=ticket, pv=prev_vol, cv=cur_vol, p=pos: self._handle_partial_close(uid, master_id, t, pv, cv, p)
                    )

            # 3) Full position closes
            for ticket, prev in prev_pos.items():
                if ticket not in cur_pos:
                    dispatch_tasks.append(
                        lambda t=ticket, pr=prev: self._handle_full_close(uid, master_id, t, pr)
                    )

            # 4) New pending orders
            for ticket, order in cur_ord.items():
                if ticket not in prev_ord:
                    dispatch_tasks.append(
                        lambda t=ticket, o=order: self._handle_new_pending_order(uid, master_id, master_account_info, t, o, routes)
                    )

            # 5) Canceled pending orders (ignore orders that filled into a live position with same ticket)
            for ticket, prev in prev_ord.items():
                if ticket not in cur_ord and ticket not in cur_pos:
                    dispatch_tasks.append(
                        lambda t=ticket, pr=prev: self._handle_cancel_order(uid, master_id, t, pr)
                    )

            if len(dispatch_tasks) == 1:
                dispatch_tasks[0]()
            elif len(dispatch_tasks) > 1:
                futs = [self._executor.submit(fn) for fn in dispatch_tasks]
                concurrent.futures.wait(futs, timeout=25.0)

    # ── Mirror Handlers (parallel fan-out across unlimited Copiers) ──────────────────────────

    def _handle_new_position(
        self,
        uid: str,
        master_id: str,
        master_account_info: dict[str, Any],
        master_ticket: int,
        pos: dict[str, Any],
        routes: list[dict[str, Any]],
    ) -> None:
        key = (uid, master_id, master_ticket)
        now = time.monotonic()
        with self._lock:
            entry = self._handled_opens.get(key)
            handled_cids: set[str] = set()
            if entry and entry[0] > now:
                if entry[1] is None:
                    return
                handled_cids.update(entry[1])
            for existing_lnk in self._open_links.get(key) or []:
                cid_ex = str(existing_lnk.get("copier_account_id") or "")
                if cid_ex:
                    handled_cids.add(cid_ex)
            target_routes = [r for r in routes if str(r["copier_account_id"]) not in handled_cids]
            self._handled_opens[key] = (now + HANDLED_OPEN_TTL_S, None)
        if not target_routes:
            return

        def _mirror_leg(route: dict[str, Any]) -> None:
            copier_id = str(route["copier_account_id"])
            copier_sess = self.pool.get_session_by_owner(uid, f"ta:{copier_id}", touch=True)
            if copier_sess is None:
                self._append_event(
                    uid,
                    {
                        "action": "open",
                        "status": "skipped",
                        "master_account_id": master_id,
                        "copier_account_id": copier_id,
                        "symbol": pos.get("symbol"),
                        "side": pos.get("side"),
                        "detail": "Copier session offline (save login credentials for 24/7 sync)",
                    },
                )
                return

            symbol = str(pos.get("symbol") or "").strip()
            max_slip = _num(route.get("max_slippage_pips"), 0.0)
            lot_mode = str(route.get("lot_mode") or "multiplier").strip().lower()
            invert = bool(route.get("invert_side"))
            c_side = ("sell" if pos.get("side") == "buy" else "buy") if invert else pos.get("side")

            # Ultra-fast single-hop path: skip pre-order /symbol-spec when worker handles inline slippage guard
            # (session_worker._op_place_order already normalizes volume/digits and checks live tick slippage).
            use_inline_slip = self.inline_slippage_guard and not invert
            need_spec_prefetch = (
                invert
                or bool(route.get("skip_below_min"))
                or lot_mode == "equity_ratio"
                or (max_slip > 0 and not use_inline_slip)
            )
            spec: dict[str, Any] | None = None
            if need_spec_prefetch:
                spec = self._get_symbol_spec(copier_sess, symbol, force_refresh=(max_slip > 0 or invert))
            else:
                with self._lock:
                    cached = self._spec_cache.get((copier_sess.session_token, symbol.upper()))
                    if cached:
                        spec = cached[1]

            vol_res = compute_copy_volume(
                master_volume=_num(pos.get("volume")),
                rule=route,
                master_account=master_account_info,
                copier_account=copier_sess.account_info,
                copier_spec=spec,
            )
            if vol_res["skipped"]:
                log.warning("Copy open skipped (%s -> %s, %s): %s", master_id, copier_id, symbol, vol_res["reason"])
                self._append_event(
                    uid,
                    {
                        "action": "open",
                        "status": "skipped",
                        "master_account_id": master_id,
                        "copier_account_id": copier_id,
                        "symbol": symbol,
                        "side": pos.get("side"),
                        "detail": vol_res["reason"],
                    },
                )
                return

            # Client-side slippage guard when not delegated inline to session_worker
            if max_slip > 0 and not use_inline_slip:
                copier_px = (spec or {}).get("ask" if c_side == "buy" else "bid")
                slip = check_slippage_guard(
                    master_price=pos.get("price_open"),
                    copier_price=copier_px,
                    spec=spec,
                    max_slippage_pips=max_slip,
                    side=str(c_side or ""),
                    symbol=symbol,
                )
                if not slip["ok"]:
                    log.warning(
                        "Copy open skipped by slippage guard (%s -> %s, %s %s, master=%s, copier=%s): %s",
                        master_id,
                        copier_id,
                        symbol,
                        c_side,
                        pos.get("price_open"),
                        copier_px,
                        slip["reason"],
                    )
                    self._append_event(
                        uid,
                        {
                            "action": "open",
                            "status": "skipped",
                            "master_account_id": master_id,
                            "copier_account_id": copier_id,
                            "symbol": symbol,
                            "side": c_side,
                            "detail": slip["reason"],
                        },
                    )
                    return

            cid = f"cm-open-{route['id']}-{master_ticket}"
            payload = build_copier_order_payload(
                symbol=symbol,
                side=str(pos.get("side") or "buy"),
                order_type="market",
                volume=vol_res["volume"],
                rule=route,
                sl=pos.get("sl"),
                tp=pos.get("tp"),
                master_ref_price=pos.get("price_open"),
                copier_spec=spec,
                client_order_id=cid,
            )
            if max_slip > 0 and use_inline_slip and _num(pos.get("price_open")) > 0:
                payload["slippage_guard"] = {
                    "master_price": _num(pos.get("price_open")),
                    "max_pips": max_slip,
                }

            t0 = time.monotonic()
            status, res, _ = self.pool.forward(
                copier_sess.session_token,
                "POST",
                "/orders",
                json_body=payload,
                is_mutation=True,
            )
            exec_ms = int(round((time.monotonic() - t0) * 1000))
            if res.get("skipped"):
                reason = str(res.get("error") or "Skipped by slippage guard")
                log.warning("Copy open skipped inline (%s -> %s, %s %s, %dms): %s", master_id, copier_id, symbol, c_side, exec_ms, reason)
                self._append_event(
                    uid,
                    {
                        "action": "open",
                        "status": "skipped",
                        "master_account_id": master_id,
                        "copier_account_id": copier_id,
                        "symbol": symbol,
                        "side": c_side,
                        "detail": reason,
                    },
                )
                return

            ok = status == 200 and bool(res.get("ok"))
            copier_ticket = int(res.get("mt5_ticket") or 0)

            audit_row = {
                "user_id": uid,
                "terminal_account_id": copier_id,
                "client_order_id": cid,
                "action": "place_order",
                "symbol": symbol,
                "broker_symbol": res.get("broker_symbol"),
                "side": payload["side"],
                "order_type": "market",
                "volume": res.get("volume") or payload["volume"],
                "requested_price": res.get("requested_price"),
                "filled_price": res.get("filled_price"),
                "sl": res.get("sl"),
                "tp": res.get("tp"),
                "mt5_ticket": copier_ticket or None,
                "mt5_retcode": res.get("mt5_retcode"),
                "status": "filled" if ok else "rejected",
                "error": res.get("error"),
                "setup_tag": "copy:mt5_external",
            }
            self._submit_db(lambda row=audit_row: self.store.record_execution_audit(row))

            if ok and copier_ticket > 0:
                link_id = str(uuid.uuid4())
                link_row = {
                    "id": link_id,
                    "user_id": uid,
                    "route_id": route.get("id"),
                    "master_account_id": master_id,
                    "copier_account_id": copier_id,
                    "master_ticket": master_ticket,
                    "copier_ticket": copier_ticket,
                    "symbol": str(res.get("broker_symbol") or symbol),
                    "side": payload["side"],
                    "order_type": "market",
                    "master_volume": _num(pos.get("volume")),
                    "copier_volume": _num(res.get("volume") or payload["volume"]),
                    "status": "open",
                }
                with self._lock:
                    self._open_links.setdefault(key, []).append(link_row)
                    self._pending_db_links[link_id] = (key, link_row)

                def _persist_open(lid: str = link_id, row: dict[str, Any] = dict(link_row)) -> None:
                    self.store.insert_copy_link(row)
                    with self._lock:
                        self._pending_db_links.pop(lid, None)

                self._submit_db(_persist_open)
                log.info(
                    "Copied external open #%s (%s %s %s lots) -> copier %s #%s (%s lots @ %s) in %dms",
                    master_ticket,
                    symbol,
                    payload["side"],
                    pos.get("volume"),
                    copier_id,
                    copier_ticket,
                    link_row["copier_volume"],
                    res.get("filled_price"),
                    exec_ms,
                )
                self._append_event(
                    uid,
                    {
                        "action": "open",
                        "status": "ok",
                        "master_account_id": master_id,
                        "copier_account_id": copier_id,
                        "master_ticket": master_ticket,
                        "copier_ticket": copier_ticket,
                        "symbol": symbol,
                        "side": payload["side"],
                        "volume": link_row["copier_volume"],
                        "detail": f"#{copier_ticket}" + (f" @ {res['filled_price']}" if res.get("filled_price") else ""),
                    },
                )
            else:
                log.warning(
                    "Copy open failed #%s (%s %s) -> copier %s: %s",
                    master_ticket,
                    symbol,
                    payload["side"],
                    copier_id,
                    res.get("error") or f"HTTP {status}",
                )
                self._append_event(
                    uid,
                    {
                        "action": "open",
                        "status": "error",
                        "master_account_id": master_id,
                        "copier_account_id": copier_id,
                        "master_ticket": master_ticket,
                        "symbol": symbol,
                        "side": payload["side"],
                        "volume": payload["volume"],
                        "detail": str(res.get("error") or f"HTTP {status}"),
                    },
                )

        futs = [self._executor.submit(_mirror_leg, r) for r in target_routes]
        concurrent.futures.wait(futs, timeout=25.0)

    def _handle_new_pending_order(
        self,
        uid: str,
        master_id: str,
        master_account_info: dict[str, Any],
        master_ticket: int,
        order: dict[str, Any],
        routes: list[dict[str, Any]],
    ) -> None:
        raw_otype = str(order.get("order_type") or "").strip().lower()
        if raw_otype not in PENDING_ORDER_TYPES or _num(order.get("price_open")) <= 0:
            return
        key = (uid, master_id, master_ticket)
        now = time.monotonic()
        with self._lock:
            entry = self._handled_opens.get(key)
            handled_cids: set[str] = set()
            if entry and entry[0] > now:
                if entry[1] is None:
                    return
                handled_cids.update(entry[1])
            for existing_lnk in self._open_links.get(key) or []:
                cid_ex = str(existing_lnk.get("copier_account_id") or "")
                if cid_ex:
                    handled_cids.add(cid_ex)
            target_routes = [r for r in routes if str(r["copier_account_id"]) not in handled_cids]
            self._handled_opens[key] = (now + HANDLED_OPEN_TTL_S, None)
        if not target_routes:
            return

        def _mirror_leg(route: dict[str, Any]) -> None:
            copier_id = str(route["copier_account_id"])
            copier_sess = self.pool.get_session_by_owner(uid, f"ta:{copier_id}", touch=True)
            if copier_sess is None:
                return
            symbol = str(order.get("symbol") or "").strip()
            spec = self._get_symbol_spec(copier_sess, symbol)
            vol_res = compute_copy_volume(
                master_volume=_num(order.get("volume")),
                rule=route,
                master_account=master_account_info,
                copier_account=copier_sess.account_info,
                copier_spec=spec,
            )
            if vol_res["skipped"]:
                log.warning("Copy pending skipped (%s -> %s, %s): %s", master_id, copier_id, symbol, vol_res["reason"])
                return

            cid = f"cm-pnd-{route['id']}-{master_ticket}"
            payload = build_copier_order_payload(
                symbol=symbol,
                side=str(order.get("side") or "buy"),
                order_type=raw_otype,
                volume=vol_res["volume"],
                rule=route,
                price=order.get("price_open"),
                sl=order.get("sl"),
                tp=order.get("tp"),
                master_ref_price=order.get("price_open"),
                copier_spec=spec,
                client_order_id=cid,
            )
            status, res, _ = self.pool.forward(
                copier_sess.session_token,
                "POST",
                "/orders",
                json_body=payload,
                is_mutation=True,
            )
            ok = status == 200 and bool(res.get("ok"))
            copier_ticket = int(res.get("mt5_ticket") or 0)
            audit_row = {
                "user_id": uid,
                "terminal_account_id": copier_id,
                "client_order_id": cid,
                "action": "place_order",
                "symbol": symbol,
                "broker_symbol": res.get("broker_symbol"),
                "side": payload["side"],
                "order_type": payload["order_type"],
                "volume": res.get("volume") or payload["volume"],
                "requested_price": res.get("requested_price") or payload.get("price"),
                "filled_price": res.get("filled_price"),
                "sl": res.get("sl"),
                "tp": res.get("tp"),
                "mt5_ticket": copier_ticket or None,
                "mt5_retcode": res.get("mt5_retcode"),
                "status": "placed" if ok else "rejected",
                "error": res.get("error"),
                "setup_tag": "copy:mt5_external",
            }
            self._submit_db(lambda row=audit_row: self.store.record_execution_audit(row))
            if ok and copier_ticket > 0:
                link_id = str(uuid.uuid4())
                link_row = {
                    "id": link_id,
                    "user_id": uid,
                    "route_id": route.get("id"),
                    "master_account_id": master_id,
                    "copier_account_id": copier_id,
                    "master_ticket": master_ticket,
                    "copier_ticket": copier_ticket,
                    "symbol": str(res.get("broker_symbol") or symbol),
                    "side": payload["side"],
                    "order_type": payload["order_type"],
                    "master_volume": _num(order.get("volume")),
                    "copier_volume": _num(res.get("volume") or payload["volume"]),
                    "status": "open",
                }
                with self._lock:
                    self._open_links.setdefault(key, []).append(link_row)
                    self._pending_db_links[link_id] = (key, link_row)

                def _persist_pnd(lid: str = link_id, row: dict[str, Any] = dict(link_row)) -> None:
                    self.store.insert_copy_link(row)
                    with self._lock:
                        self._pending_db_links.pop(lid, None)

                self._submit_db(_persist_pnd)
                log.info(
                    "Copied external pending #%s (%s %s %s lots @ %s) -> copier %s #%s",
                    master_ticket,
                    symbol,
                    payload["order_type"],
                    payload["volume"],
                    payload.get("price"),
                    copier_id,
                    copier_ticket,
                )
                self._append_event(
                    uid,
                    {
                        "action": "pending",
                        "status": "ok",
                        "master_account_id": master_id,
                        "copier_account_id": copier_id,
                        "master_ticket": master_ticket,
                        "copier_ticket": copier_ticket,
                        "symbol": symbol,
                        "side": payload["side"],
                        "volume": payload["volume"],
                        "detail": f"{payload['order_type']} #{copier_ticket}",
                    },
                )
            else:
                log.warning(
                    "Copy pending failed #%s (%s %s) -> copier %s: %s",
                    master_ticket,
                    symbol,
                    payload["order_type"],
                    copier_id,
                    res.get("error") or f"HTTP {status}",
                )
                self._append_event(
                    uid,
                    {
                        "action": "pending",
                        "status": "error",
                        "master_account_id": master_id,
                        "copier_account_id": copier_id,
                        "master_ticket": master_ticket,
                        "symbol": symbol,
                        "side": payload["side"],
                        "volume": payload["volume"],
                        "detail": str(res.get("error") or f"HTTP {status}"),
                    },
                )

        futs = [self._executor.submit(_mirror_leg, r) for r in target_routes]
        concurrent.futures.wait(futs, timeout=25.0)

    def _handle_modify_position(
        self,
        uid: str,
        master_id: str,
        master_ticket: int,
        pos: dict[str, Any],
        routes: list[dict[str, Any]],
    ) -> None:
        key = (uid, master_id, master_ticket)
        now = time.monotonic()
        cur_sl = round(_num(pos.get("sl")), 5) if _num(pos.get("sl")) > 0 else None
        cur_tp = round(_num(pos.get("tp")), 5) if _num(pos.get("tp")) > 0 else None
        with self._lock:
            handled = self._handled_sltp.get(key)
            handled_cids: set[str] = set()
            if handled and handled[0] > now and handled[1] == cur_sl and handled[2] == cur_tp:
                if handled[3] is None:
                    return
                handled_cids = set(handled[3])
            links = [
                lnk for lnk in (self._open_links.get(key) or [])
                if str(lnk.get("copier_account_id") or "") not in handled_cids
            ]

        if not links:
            return
        routes_by_id = {str(r.get("id")): r for r in routes}
        routes_by_copier = {str(r.get("copier_account_id")): r for r in routes}

        def _mod_leg(lnk: dict[str, Any]) -> None:
            copier_id = str(lnk["copier_account_id"])
            route = routes_by_id.get(str(lnk.get("route_id") or "")) or routes_by_copier.get(copier_id) or {}
            if route and route.get("copy_sl_tp") is False:
                return
            copier_sess = self.pool.get_session_by_owner(uid, f"ta:{copier_id}", touch=True)
            if copier_sess is None:
                return
            spec = self._get_symbol_spec(copier_sess, str(pos.get("symbol") or lnk.get("symbol") or ""))
            sl_tp = build_modified_sl_tp(master_pos=pos, rule=route, copier_spec=spec)
            status, res, _ = self.pool.forward(
                copier_sess.session_token,
                "PATCH",
                f"/positions/{int(lnk['copier_ticket'])}",
                json_body=sl_tp,
                is_mutation=True,
            )
            ok = status == 200 and bool(res.get("ok"))
            self._append_event(
                uid,
                {
                    "action": "modify",
                    "status": "ok" if ok else "error",
                    "master_account_id": master_id,
                    "copier_account_id": copier_id,
                    "master_ticket": master_ticket,
                    "copier_ticket": int(lnk["copier_ticket"]),
                    "symbol": str(pos.get("symbol") or lnk.get("symbol") or ""),
                    "detail": (
                        f"SL {sl_tp['sl'] or '—'} / TP {sl_tp['tp'] or '—'}"
                        if ok
                        else str(res.get("error") or f"HTTP {status}")
                    ),
                },
            )

        futs = [self._executor.submit(_mod_leg, lnk) for lnk in links]
        concurrent.futures.wait(futs, timeout=20.0)

    def _handle_partial_close(
        self,
        uid: str,
        master_id: str,
        master_ticket: int,
        prev_vol: float,
        cur_vol: float,
        pos: dict[str, Any],
    ) -> None:
        key = (uid, master_id, master_ticket)
        now = time.monotonic()
        with self._lock:
            handled = self._handled_closes.get(key)
            handled_cids: set[str] = set()
            if handled and handled[0] > now:
                if handled[1] is None:
                    return
                handled_cids = set(handled[1])
            links = [
                lnk for lnk in (self._open_links.get(key) or [])
                if str(lnk.get("copier_account_id") or "") not in handled_cids
            ]
        if not links:
            return

        closed_delta = max(0.0, prev_vol - cur_vol)

        def _partial_leg(lnk: dict[str, Any]) -> None:
            copier_id = str(lnk["copier_account_id"])
            copier_sess = self.pool.get_session_by_owner(uid, f"ta:{copier_id}", touch=True)
            if copier_sess is None:
                return
            spec = self._get_symbol_spec(copier_sess, str(pos.get("symbol") or lnk.get("symbol") or ""))
            c_open = _num(lnk.get("copier_volume"))
            close_vol = compute_copier_close_volume(
                master_closed_vol=closed_delta,
                master_prev_vol=prev_vol,
                copier_open_vol=c_open,
                copier_spec=spec,
            )
            cid = f"cm-part-{lnk.get('id') or lnk['copier_ticket']}-{cur_vol:.4f}"
            body: dict[str, Any] = {"client_order_id": cid}
            if close_vol is not None:
                body["volume"] = close_vol
            status, res, _ = self.pool.forward(
                copier_sess.session_token,
                "POST",
                f"/positions/{int(lnk['copier_ticket'])}/close",
                json_body=body,
                is_mutation=True,
            )
            ok = status == 200 and bool(res.get("ok"))
            if ok:
                actually_closed = _num(res.get("volume"), close_vol or c_open)
                remaining = max(0.0, round(c_open - actually_closed, 4))
                lnk["master_volume"] = cur_vol
                lnk["copier_volume"] = remaining
                if lnk.get("id"):
                    lid = str(lnk["id"])
                    if remaining <= 1e-6:
                        with self._lock:
                            self._pending_db_closed.add(lid)

                        def _mark_part_closed(link_id: str = lid) -> None:
                            self.store.mark_copy_link_status(link_id, "closed")
                            with self._lock:
                                self._pending_db_closed.discard(link_id)

                        self._submit_db(_mark_part_closed)
                    else:
                        self._submit_db(lambda link_id=lid, mv=cur_vol, cv=remaining: self.store.update_copy_link_volumes(link_id, mv, cv))
                self._append_event(
                    uid,
                    {
                        "action": "partial_close",
                        "status": "ok",
                        "master_account_id": master_id,
                        "copier_account_id": copier_id,
                        "master_ticket": master_ticket,
                        "copier_ticket": int(lnk["copier_ticket"]),
                        "symbol": str(pos.get("symbol") or lnk.get("symbol") or ""),
                        "volume": actually_closed,
                        "detail": f"Closed {actually_closed} lots (#{lnk['copier_ticket']})",
                    },
                )

        futs = [self._executor.submit(_partial_leg, lnk) for lnk in links]
        concurrent.futures.wait(futs, timeout=20.0)

    def _handle_full_close(
        self,
        uid: str,
        master_id: str,
        master_ticket: int,
        prev_pos: dict[str, Any],
    ) -> None:
        key = (uid, master_id, master_ticket)
        now = time.monotonic()
        with self._lock:
            handled = self._handled_closes.get(key)
            handled_cids: set[str] = set()
            if handled and handled[0] > now:
                if handled[1] is None:
                    self._open_links.pop(key, None)
                    return
                handled_cids = set(handled[1])
            all_links = self._open_links.pop(key, [])
            links = [lnk for lnk in all_links if str(lnk.get("copier_account_id") or "") not in handled_cids]
        if not links:
            return

        def _close_leg(lnk: dict[str, Any]) -> None:
            copier_id = str(lnk["copier_account_id"])
            copier_sess = self.pool.get_session_by_owner(uid, f"ta:{copier_id}", touch=True)
            if copier_sess is None:
                return
            cid = f"cm-cls-{lnk.get('id') or lnk['copier_ticket']}"
            t0 = time.monotonic()
            status, res, _ = self.pool.forward(
                copier_sess.session_token,
                "POST",
                f"/positions/{int(lnk['copier_ticket'])}/close",
                json_body={"client_order_id": cid},
                is_mutation=True,
            )
            exec_ms = int(round((time.monotonic() - t0) * 1000))
            ok = status == 200 and bool(res.get("ok"))
            already_gone = "not found" in str(res.get("error") or "").lower()
            if (ok or already_gone) and lnk.get("id"):
                lid = str(lnk["id"])
                with self._lock:
                    self._pending_db_closed.add(lid)

                def _mark_closed(link_id: str = lid) -> None:
                    self.store.mark_copy_link_status(link_id, "closed")
                    with self._lock:
                        self._pending_db_closed.discard(link_id)

                self._submit_db(_mark_closed)
            log.info(
                "Copied external close #%s -> copier %s #%s (%s) in %dms",
                master_ticket,
                copier_id,
                lnk["copier_ticket"],
                "ok" if (ok or already_gone) else (res.get("error") or f"HTTP {status}"),
                exec_ms,
            )
            self._append_event(
                uid,
                {
                    "action": "close",
                    "status": "ok" if (ok or already_gone) else "error",
                    "master_account_id": master_id,
                    "copier_account_id": copier_id,
                    "master_ticket": master_ticket,
                    "copier_ticket": int(lnk["copier_ticket"]),
                    "symbol": str(prev_pos.get("symbol") or lnk.get("symbol") or ""),
                    "volume": res.get("volume") or lnk.get("copier_volume"),
                    "detail": (
                        "Already closed on broker"
                        if already_gone
                        else (f"Closed #{lnk['copier_ticket']}" if ok else str(res.get("error") or f"HTTP {status}"))
                    ),
                },
            )

        futs = [self._executor.submit(_close_leg, lnk) for lnk in links]
        concurrent.futures.wait(futs, timeout=25.0)

    def _handle_cancel_order(
        self,
        uid: str,
        master_id: str,
        master_ticket: int,
        prev_order: dict[str, Any],
    ) -> None:
        key = (uid, master_id, master_ticket)
        now = time.monotonic()
        with self._lock:
            handled = self._handled_closes.get(key)
            handled_cids: set[str] = set()
            if handled and handled[0] > now:
                if handled[1] is None:
                    self._open_links.pop(key, None)
                    return
                handled_cids = set(handled[1])
            all_links = self._open_links.pop(key, [])
            links = [lnk for lnk in all_links if str(lnk.get("copier_account_id") or "") not in handled_cids]
        if not links:
            return

        def _cancel_leg(lnk: dict[str, Any]) -> None:
            copier_id = str(lnk["copier_account_id"])
            copier_sess = self.pool.get_session_by_owner(uid, f"ta:{copier_id}", touch=True)
            if copier_sess is None:
                return
            status, res, _ = self.pool.forward(
                copier_sess.session_token,
                "DELETE",
                f"/orders/{int(lnk['copier_ticket'])}",
                is_mutation=True,
            )
            ok = status == 200 and bool(res.get("ok"))
            if lnk.get("id"):
                lid = str(lnk["id"])
                with self._lock:
                    self._pending_db_closed.add(lid)

                def _mark_canceled(link_id: str = lid) -> None:
                    self.store.mark_copy_link_status(link_id, "canceled")
                    with self._lock:
                        self._pending_db_closed.discard(link_id)

                self._submit_db(_mark_canceled)
            self._append_event(
                uid,
                {
                    "action": "cancel",
                    "status": "ok" if ok else "error",
                    "master_account_id": master_id,
                    "copier_account_id": copier_id,
                    "master_ticket": master_ticket,
                    "copier_ticket": int(lnk["copier_ticket"]),
                    "symbol": str(prev_order.get("symbol") or lnk.get("symbol") or ""),
                    "detail": f"Canceled #{lnk['copier_ticket']}" if ok else str(res.get("error") or f"HTTP {status}"),
                },
            )

        futs = [self._executor.submit(_cancel_leg, lnk) for lnk in links]
        concurrent.futures.wait(futs, timeout=20.0)

    # ── Status Inspection (Per-User & Global Health) ─────────────────────────────────────────

    def summary(self) -> dict[str, Any]:
        with self._lock:
            return {
                "running": self._running,
                "poll_ms": int(round(self.poll_interval_s * 1000)),
                "active_routes": len(self._routes),
                "watched_masters": sum(1 for st in self._master_states.values() if st.armed),
                "last_poll_ts": int(self._last_poll_ts * 1000) if self._last_poll_ts else None,
            }

    def status_for_user(self, user_id: str) -> dict[str, Any]:
        uid = str(user_id)
        with self._lock:
            user_routes = [r for r in self._routes if str(r.get("user_id")) == uid]
            accounts = dict(self._accounts)
            creds_present = {aid for aid in self._credentials}
            backoff = dict(self._unlock_backoff)
            master_states = dict(self._master_states)
            events = list(self._events.get(uid) or [])

        master_ids = sorted({str(r["master_account_id"]) for r in user_routes})
        copier_ids = sorted({str(r["copier_account_id"]) for r in user_routes})

        def _acct_entry(aid: str, *, is_master: bool) -> dict[str, Any]:
            acc = accounts.get(aid) or {}
            sess = self.pool.get_session_by_owner(uid, f"ta:{aid}", touch=False)
            st = master_states.get(aid) if is_master else None
            err = ""
            if aid in backoff:
                err = backoff[aid][1]
            elif st and st.last_error:
                err = st.last_error
            return {
                "account_id": aid,
                "label": acc.get("label") or "",
                "login": acc.get("login"),
                "server": acc.get("server") or "",
                "connected": sess is not None,
                "armed": bool(st.armed) if st else False,
                "open_positions": len(st.positions) if st else 0,
                "has_saved_credentials": bool(aid in creds_present or acc.get("has_saved_credentials")),
                "last_error": err or None,
            }

        watched_masters = [_acct_entry(mid, is_master=True) for mid in master_ids]
        copiers = [_acct_entry(cid, is_master=False) for cid in copier_ids]

        pool_h = self.pool.health()
        return {
            "ok": True,
            "daemon_running": self._running,
            "poll_ms": int(round(self.poll_interval_s * 1000)),
            "active_routes": len(user_routes),
            "watched_masters": watched_masters,
            "copiers": copiers,
            "recent_events": events[:30],
            "slots": {
                "active_sessions": pool_h.get("active_sessions", 0),
                "provisioned_slots": pool_h.get("provisioned_slots", pool_h.get("max_slots", 0)),
                "max_slots": pool_h.get("max_slots", 0),
                "auto_provision": bool(pool_h.get("auto_provision")),
            },
        }
