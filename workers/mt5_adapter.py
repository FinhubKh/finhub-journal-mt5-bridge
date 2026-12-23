"""Real MetaTrader5 adapter — import only on Windows VPS."""

from datetime import timedelta

# MT5 can drop or truncate a multi-year history_deals_get. Walk in slices.
HISTORY_CHUNK_DAYS = 90
# Non-trade MT5 ledger deal types:
# 2=BALANCE, 3=CREDIT, 4=CHARGE, 5=CORRECTION, 6=BONUS,
# 7=COMMISSION, 8=COMMISSION_DAILY, 9=COMMISSION_MONTHLY,
# 10=COMMISSION_AGENT_DAILY, 11=COMMISSION_AGENT_MONTHLY,
# 12=INTEREST, 15=DIVIDEND, 16=DIVIDEND_FRANKED, 17=TAX,
# 18=SO_COMPENSATION, 19=SO_COMPENSATION_CREDIT
CASH_DEAL_TYPES = (2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 15, 16, 17, 18, 19)
TRADE_DEAL_TYPES = (0, 1)


def _deal_type_int(value) -> int:
    if value is None:
        return -1
    try:
        return int(value)
    except (TypeError, ValueError):
        return -1


def keep_history_deal(entry, deal_type) -> bool:
    """Keep BUY/SELL trade deals (IN/OUT/INOUT/OUT_BY) and balance/ledger deals."""
    # DEAL_ENTRY_IN=0, OUT=1, INOUT=2 (reversal), OUT_BY=3
    return (deal_type in TRADE_DEAL_TYPES and entry in (0, 1, 2, 3)) or deal_type in CASH_DEAL_TYPES


def map_history_deal(d) -> dict:
    deal_type = _deal_type_int(getattr(d, "type", None))
    entry_i = int(getattr(d, "entry", 1) or 0)
    return {
        "ticket": int(d.ticket),
        "order": int(d.order),
        "position_id": int(d.position_id),
        "entry": "in" if entry_i == 0 else "out",
        "type": "buy" if deal_type == 0 else "sell" if deal_type == 1 else str(deal_type),
        "symbol": d.symbol,
        "price": float(d.price),
        "volume": float(d.volume),
        "profit": float(d.profit),
        "swap": float(d.swap),
        "commission": float(d.commission),
        "fee": float(getattr(d, "fee", 0) or 0),
        "sl": float(getattr(d, "sl", 0) or 0),
        "comment": str(getattr(d, "comment", "") or ""),
        "time": d.time,
    }


class MetaTrader5Adapter:
    def __init__(self, mt5=None):
        if mt5 is None:
            import MetaTrader5 as mt5

        self._mt5 = mt5
        self._session_ready = False
        self._path = ""
        self._login = None
        self._password = None
        self._server = None

    def _same_session(self, path, login, password, server) -> bool:
        from pathlib import Path as _Path

        return (
            self._session_ready
            and self._path == (str(_Path(path)) if path else "")
            and self._login == int(login)
            and self._password == password
            and self._server == server
        )

    def initialize(self, path, login, password, server, timeout_ms=15000) -> bool:
        # Keep native Windows separators. Forward slashes hash to a different
        # named-pipe id, so MetaTrader5.initialize never finds the running terminal.
        from pathlib import Path as _Path

        normalized = str(_Path(path)) if path else ""
        login_i = int(login)

        if self._same_session(normalized, login_i, password, server):
            return True

        # Switch account on a warm terminal when possible.
        if self._session_ready and hasattr(self._mt5, "login"):
            try:
                if bool(self._mt5.login(login_i, password=password, server=server)):
                    self._path = normalized
                    self._login = login_i
                    self._password = password
                    self._server = server
                    return True
            except Exception:
                pass
            try:
                self._mt5.shutdown()
            except Exception:
                pass
            self._session_ready = False

        kwargs = {
            "login": login_i,
            "password": password,
            "server": server,
            "timeout": timeout_ms,
            "portable": True,
        }
        if normalized:
            kwargs["path"] = normalized
        ok = bool(self._mt5.initialize(**kwargs))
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
        return self._mt5.last_error()

    def shutdown(self, force: bool = True):
        if not force:
            return
        self._session_ready = False
        self._login = None
        self._password = None
        self._server = None
        self._path = ""
        self._mt5.shutdown()

    def history_deals(self, date_from, date_to, on_chunk=None) -> list[dict]:
        raw = []
        cursor = date_from
        chunk = timedelta(days=HISTORY_CHUNK_DAYS)
        while cursor < date_to:
            nxt = min(cursor + chunk, date_to)
            batch = self._mt5.history_deals_get(cursor, nxt) or []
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
