"""Best-effort Telegram notifications for bridge outages and unhandled errors.

Never raises: alerting must never crash API requests, workers, or the supervisor.
"""

from __future__ import annotations

import html
import threading
import time
from datetime import datetime, timezone

import httpx

from workers.logging_setup import get_logger

log = get_logger("telegram_alert")

_TELEGRAM_API_BASE = "https://api.telegram.org"
_MAX_DETAILS_CHARS = 2800
_LOCAL_COOLDOWN_LOCK = threading.Lock()
_LOCAL_COOLDOWN_UNTIL: dict[str, float] = {}

_SEVERITY_ICON = {
    "critical": "🚨",
    "error": "🚨",
    "warning": "⚠️",
    "info": "ℹ️",
    "recovery": "✅",
}


def reset_local_cooldowns() -> None:
    """Clear in-process deduplication cache (for unit tests)."""
    with _LOCAL_COOLDOWN_LOCK:
        _LOCAL_COOLDOWN_UNTIL.clear()


def _cooldown_allows(key: str, cooldown_seconds: int, redis_client=None) -> bool:
    if cooldown_seconds <= 0:
        return True
    dedupe_key = f"finhubkh:alert:cooldown:{key}"
    if redis_client is not None:
        try:
            acquired = redis_client.set(dedupe_key, "1", nx=True, ex=cooldown_seconds)
            return bool(acquired)
        except Exception:
            # Fall through to local cooldown if Redis is the thing that failed.
            pass
    now = time.monotonic()
    with _LOCAL_COOLDOWN_LOCK:
        until = _LOCAL_COOLDOWN_UNTIL.get(dedupe_key, 0.0)
        if now < until:
            return False
        _LOCAL_COOLDOWN_UNTIL[dedupe_key] = now + cooldown_seconds
        return True


def format_alert_html(
    *,
    title: str,
    details: str,
    host_label: str,
    severity: str = "error",
    now: datetime | None = None,
) -> str:
    icon = _SEVERITY_ICON.get(severity.lower(), "🚨")
    ts = (now or datetime.now(timezone.utc)).strftime("%Y-%m-%d %H:%M:%S UTC")
    safe_title = html.escape(str(title or "Bridge alert"))
    safe_host = html.escape(str(host_label or "finhubkh-mt5-bridge"))
    body = str(details or "").strip()
    if len(body) > _MAX_DETAILS_CHARS:
        body = body[: _MAX_DETAILS_CHARS - 12] + "\n…(truncated)"
    lines = [
        f"{icon} <b>[FinHubKh Bridge] {safe_title}</b>",
        f"<b>Host:</b> <code>{safe_host}</code>",
        f"<b>Time:</b> <code>{ts}</code>",
    ]
    if body:
        lines.append(f"<pre>{html.escape(body)}</pre>")
    return "\n".join(lines)


def send_telegram_alert(
    settings,
    *,
    key: str,
    title: str,
    details: str = "",
    severity: str = "error",
    redis_client=None,
    http: httpx.Client | None = None,
    cooldown_seconds: int | None = None,
) -> bool:
    """Send a deduplicated Telegram message. Returns True if delivered."""
    token = str(getattr(settings, "telegram_bot_token", "") or "").strip()
    chat_id = str(getattr(settings, "telegram_chat_id", "") or "").strip()
    if not token or not chat_id:
        return False

    effective_cooldown = (
        int(cooldown_seconds)
        if cooldown_seconds is not None
        else int(getattr(settings, "telegram_alert_cooldown_seconds", 300) or 0)
    )
    if not _cooldown_allows(key, effective_cooldown, redis_client=redis_client):
        return False

    host_label = str(getattr(settings, "bridge_host_label", "") or "finhubkh-mt5-bridge")
    text = format_alert_html(
        title=title,
        details=details,
        host_label=host_label,
        severity=severity,
    )
    url = f"{_TELEGRAM_API_BASE}/bot{token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    try:
        if http is not None:
            res = http.post(url, json=payload, timeout=8.0)
        else:
            with httpx.Client(timeout=httpx.Timeout(8.0, connect=4.0)) as client:
                res = client.post(url, json=payload)
        if res.status_code >= 400:
            log.warning(
                "Telegram alert rejected status=%s key=%s body=%s",
                res.status_code,
                key,
                res.text[:200],
            )
            return False
        return True
    except Exception as exc:
        log.warning("Telegram alert delivery failed key=%s error=%s", key, exc)
        return False
