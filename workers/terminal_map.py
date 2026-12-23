"""Resolve which MetaTrader terminal binary to use for a broker server."""

from __future__ import annotations

import json
from pathlib import Path

from jobqueue.redis_lock import lock_held
from workers.terminal_lock import lock_key_for_terminal

# Which account each terminal slot is logged into, so a job can reuse a warm session instead
# of relaunching the terminal to switch accounts (the slowest part of a sync).
SLOT_LOGIN_TTL_SECONDS = 12 * 3600

_map_cache: dict[str, tuple[float, dict]] = {}


def _default_map_path() -> Path:
    return Path(__file__).resolve().parents[1] / "config" / "mt5_terminal_map.json"


def _load_map(map_path: str) -> dict:
    path = Path(map_path)
    try:
        mtime = path.stat().st_mtime if path.is_file() else -1.0
    except OSError:
        mtime = -1.0

    cached = _map_cache.get(map_path)
    if cached and cached[0] == mtime:
        return cached[1]

    if not path.is_file():
        data = {"default": "", "prefixes": {}, "slots": []}
        _map_cache[map_path] = (mtime, data)
        return data

    # PowerShell Set-Content -Encoding UTF8 writes a BOM; utf-8-sig strips it.
    raw = json.loads(path.read_text(encoding="utf-8-sig"))
    prefixes: dict[str, list[str]] = {}
    for k, v in (raw.get("prefixes") or {}).items():
        if str(k).startswith("_") or not v:
            continue
        if isinstance(v, list):
            paths = [str(p).strip() for p in v if str(p).strip()]
        else:
            text = str(v).strip()
            paths = [text] if text else []
        if paths:
            prefixes[str(k)] = paths
    slots = [str(p) for p in (raw.get("slots") or []) if str(p).strip()]
    data = {
        "default": str(raw.get("default") or ""),
        "prefixes": prefixes,
        "slots": slots,
    }
    _map_cache[map_path] = (mtime, data)
    return data


def _resolve_prefix_paths(server: str, cfg: dict) -> list[str]:
    """Return installed terminal path(s) for the longest matching broker prefix."""
    server = (server or "").strip()
    prefixes = cfg.get("prefixes") or {}
    best_prefix = ""
    best_paths: list[str] = []
    for prefix, paths in prefixes.items():
        if server.startswith(prefix) and len(prefix) > len(best_prefix):
            installed = [p for p in paths if Path(p).is_file()]
            if installed:
                best_prefix = prefix
                best_paths = installed
    return best_paths


def list_terminal_slots(*, default_path: str, map_path: str | None = None) -> list[str]:
    """Installed terminal paths from the map's slots list (plus default if present)."""
    cfg = _load_map(str(map_path or _default_map_path()))
    seen: set[str] = set()
    out: list[str] = []
    for path in list(cfg.get("slots") or []) + [cfg.get("default") or "", default_path or ""]:
        text = str(path or "").strip()
        if not text or text in seen:
            continue
        if Path(text).is_file():
            seen.add(text)
            out.append(text)
    return out


def resolve_terminal_path(
    server: str,
    *,
    default_path: str,
    map_path: str | None = None,
) -> str:
    """Pick a terminal binary for this server via longest prefix match."""
    cfg = _load_map(str(map_path or _default_map_path()))
    prefix_paths = _resolve_prefix_paths(server, cfg)
    if prefix_paths:
        return prefix_paths[0]
    fallback = cfg.get("default") or default_path
    if fallback and Path(fallback).is_file():
        return fallback
    return default_path or fallback


def slot_login_key(platform: str, terminal_path: str) -> str:
    """Redis key holding the login a terminal slot was last left logged into."""
    lock_key = lock_key_for_terminal(platform, terminal_path, fallback_key="")
    return lock_key.replace(":lock:", ":slot_login:", 1) if lock_key else ""


def remember_slot_login(redis_client, platform: str, terminal_path: str, login) -> None:
    """Record that this slot's terminal is now logged into ``login`` (None = unknown / shut)."""
    key = slot_login_key(platform, terminal_path)
    if redis_client is None or not key:
        return
    try:
        if login in (None, ""):
            redis_client.delete(key)
        else:
            redis_client.setex(key, SLOT_LOGIN_TTL_SECONDS, str(login))
    except Exception:
        pass


def _slot_login(redis_client, platform: str, terminal_path: str) -> str:
    key = slot_login_key(platform, terminal_path)
    if not key:
        return ""
    try:
        raw = redis_client.get(key)
    except Exception:
        return ""
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    return str(raw or "")


def pick_terminal_path(
    server: str,
    *,
    platform: str,
    default_path: str,
    map_path: str | None = None,
    redis_client=None,
    fallback_lock_key: str = "",
    login=None,
) -> str:
    """Prefer a free slot so concurrent syncs use different portable installs.

    Servers that match a branded broker prefix (e.g. Exness-, Lirunex) stay strictly on
    that broker's dedicated terminal(s) so concurrent jobs never fall back to a generic
    MetaQuotes slot that lacks the broker's server list (causing false Authorization failed).
    """
    cfg = _load_map(str(map_path or _default_map_path()))
    prefix_paths = _resolve_prefix_paths(server, cfg)
    if prefix_paths:
        preferred = prefix_paths[0]
        candidates = list(dict.fromkeys(prefix_paths))
    else:
        preferred = resolve_terminal_path(
            server,
            default_path=default_path,
            map_path=map_path,
        )
        slots = list_terminal_slots(default_path=default_path, map_path=map_path)
        candidates = []
        for path in [preferred, *slots]:
            text = str(path or "").strip()
            if text and text not in candidates:
                candidates.append(text)
    if not candidates:
        return preferred or default_path or ""

    if redis_client is None or not fallback_lock_key:
        return preferred or candidates[0]

    def _free(path: str) -> bool:
        key = lock_key_for_terminal(platform, path, fallback_key=fallback_lock_key)
        try:
            return not lock_held(redis_client, key)
        except Exception:
            return False

    free = [path for path in candidates if _free(path)]
    if not free:
        return preferred or candidates[0]

    wanted = str(login or "").strip()
    held = {path: _slot_login(redis_client, platform, path) for path in free} if wanted else {}
    if wanted:
        for path in free:
            if held[path] == wanted:
                return path
    if preferred in free:
        return preferred
    if wanted:
        # Keep other accounts' warm sessions when an idle slot is available.
        for path in free:
            if not held[path]:
                return path
    return free[0]
