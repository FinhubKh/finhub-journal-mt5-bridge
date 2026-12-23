from datetime import datetime, timezone


def _iso(value) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat().replace("+00:00", "Z")
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, tz=timezone.utc).isoformat().replace("+00:00", "Z")
    return str(value)


def _deal_fees(deal: dict) -> float:
    return (
        float(deal.get("profit") or 0)
        + float(deal.get("swap") or 0)
        + float(deal.get("commission") or 0)
        + float(deal.get("fee") or 0)
    )


def _sl_price(ins: list, exit_: dict) -> float:
    for d in (exit_, *(ins or [])):
        sl = float(d.get("sl") or 0)
        if sl > 0:
            return sl
    return 0.0


def _r_multiple(entry_price: float, exit_price: float, sl_price: float, pnl: float) -> float:
    if sl_price <= 0 or entry_price <= 0:
        return 0.0
    risk = abs(entry_price - sl_price)
    if risk <= 0:
        return 0.0
    rr = abs(exit_price - entry_price) / risk
    signed = rr if pnl >= 0 else -rr
    return round(signed, 2)


def _vwap_price(deals: list) -> float:
    total_vol = sum(float(d.get("volume") or 0) for d in deals)
    if total_vol <= 0:
        return float(deals[0].get("price") or 0)
    return sum(float(d.get("price") or 0) * float(d.get("volume") or 0) for d in deals) / total_vol


_CASH_DEAL_TYPES = {
    "2", "3", "4", "5", "6",
    "7", "8", "9", "10", "11",
    "12", "15", "16", "17", "18", "19",
}
_TRADE_DEAL_TYPES = {"buy", "sell"}
_DEAL_TYPE_TO_OP = {
    "3": "credit",
    "4": "charge",
    "5": "correction",
    "6": "bonus",
    "7": "charge",
    "8": "charge",
    "9": "charge",
    "10": "charge",
    "11": "charge",
    "12": "interest",
    "15": "interest",
    "16": "interest",
    "17": "charge",
    "18": "correction",
    "19": "correction",
}


def deals_to_trades(deals: list) -> list:
    """Map MT5 deals to closed journal trades.

    Partial closes: one journal row per OUT deal (volume/PnL from that exit).
    Full single-exit closes keep the previous ticket = entry order id.
    """
    by_pos: dict = {}
    for d in deals:
        deal_type = str(d.get("type") or "").lower()
        if deal_type in _CASH_DEAL_TYPES or deal_type not in _TRADE_DEAL_TYPES:
            continue
        pos_id = d["position_id"]
        bucket = by_pos.get(pos_id)
        if bucket is None:
            bucket = {"ins": [], "outs": []}
            by_pos[pos_id] = bucket
        kind = d.get("entry")
        if kind == "in":
            bucket["ins"].append(d)
        elif kind == "out":
            bucket["outs"].append(d)

    out = []
    for pos_id, group in by_pos.items():
        ins = group["ins"]
        outs = group["outs"]
        if not outs:
            continue

        entry_fees = sum(_deal_fees(d) for d in ins)
        if ins:
            entry_price = _vwap_price(ins)
            entry_type = (ins[0].get("type") or "").lower()
            direction = "buy" if entry_type == "buy" else "sell"
            open_time = _iso(min((d.get("time") for d in ins), default=outs[0].get("time")))
            first_entry = ins[0]
        else:
            # Exit-only history: infer direction from the closing deal.
            exit_type = (outs[0].get("type") or "").lower()
            direction = "buy" if exit_type == "sell" else "sell"
            entry_price = 0.0
            open_time = _iso(outs[0].get("time"))
            first_entry = None

        # The same exit can be saved under two tickets: the entry order (= position id) while it
        # is the position's only exit and the entry is visible, its own exit order otherwise
        # (several exits, or a sync window that starts after the entry). Each row names the
        # other one as replaces_ticket, so ingest_synced_trades keeps a single row (it matches
        # only a row with the same close time, lot and symbol).
        if first_entry is not None:
            entry_ticket = int(first_entry.get("order") or first_entry.get("ticket") or 0)
        else:
            entry_ticket = int(pos_id or 0)

        for idx, exit_ in enumerate(outs):
            pnl_raw = _deal_fees(exit_)
            if idx == 0:
                pnl_raw += entry_fees

            if len(outs) == 1 and first_entry is not None:
                ticket = int(
                    first_entry.get("order")
                    or first_entry.get("ticket")
                    or exit_.get("order")
                    or exit_.get("ticket")
                )
            else:
                ticket = int(exit_.get("order") or exit_.get("ticket"))

            sl_price = _sl_price(ins, exit_)
            exit_price = float(exit_.get("price") or 0)
            row = {
                "ticket": ticket,
                "symbol": exit_.get("symbol") or (first_entry or {}).get("symbol"),
                "direction": direction,
                "entry_price": float(entry_price),
                "exit_price": exit_price,
                "lot_size": float(exit_.get("volume") or 0),
                "pnl_raw": pnl_raw,
                "pnl_usd": pnl_raw,
                "r_value": _r_multiple(float(entry_price), exit_price, sl_price, pnl_raw),
                "sl_price": sl_price,
                "open_time": open_time,
                "close_time": _iso(exit_.get("time")),
            }
            exit_ticket = int(exit_.get("order") or exit_.get("ticket") or 0)
            other = exit_ticket if ticket == entry_ticket else entry_ticket
            if other and other != ticket:
                row["replaces_ticket"] = other
            out.append(row)
    return out


def _cash_op_type(deal_type, profit: float) -> str:
    kind = str(deal_type)
    if kind == "2":
        return "deposit" if profit >= 0 else "withdrawal"
    return _DEAL_TYPE_TO_OP.get(kind, "other")


def deals_to_cashflows(deals: list) -> list:
    """Map MT5 balance / credit / bonus deals to journal cashflows."""
    out = []
    for d in deals or []:
        kind = str(d.get("type") or "")
        if kind not in _CASH_DEAL_TYPES:
            continue
        amount = _deal_fees(d)
        if amount == 0:
            continue
        when = _iso(d.get("time"))
        out.append(
            {
                "ticket": int(d.get("ticket") or 0),
                "op_type": _cash_op_type(kind, amount),
                "amount": amount,
                "pnl_raw": amount,
                "comment": d.get("comment") or None,
                "open_time": when,
                "close_time": when,
            }
        )
    return [row for row in out if row["ticket"]]
