import re

from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

_HEX_KEY_RE = re.compile(r"^[0-9a-f]{64}$", re.I)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    bridge_service_token: str = ""
    # Same key as the journal (INVESTOR_CRED_ENCRYPTION_KEY) so workers can
    # load encrypted investor passwords from Supabase instead of the Redis queue.
    investor_cred_encryption_key: str = Field(
        default="",
        validation_alias=AliasChoices(
            "INVESTOR_CRED_ENCRYPTION_KEY",
            "INVESTOR_ENCRYPTION_KEY",
        ),
    )
    supabase_url: str = Field(
        default="",
        validation_alias=AliasChoices("SUPABASE_URL", "VITE_SUPABASE_URL"),
    )
    supabase_service_role_key: str = Field(
        default="",
        validation_alias=AliasChoices("SUPABASE_SERVICE_ROLE_KEY"),
    )
    redis_url: str = "redis://127.0.0.1:6379/0"
    redis_queue_key: str = "finhubkh:mt5:sync_jobs"
    mt5_terminal_path: str = ""
    # Optional JSON map (server prefix → terminal64.exe). See config/mt5_terminal_map.json.
    mt5_terminal_map_path: str = ""
    # Dedicated portable used for Strategy Lab auto-backtests (optional; falls back to MT5_TERMINAL_PATH).
    mt5_tester_terminal_path: str = Field(
        default="",
        validation_alias=AliasChoices("MT5_TESTER_TERMINAL_PATH"),
    )
    # Demo/live account the Strategy Tester must log into (required — MT5 refuses tester without Login).
    # Falls back to MT5_LOGIN / MT5_PASSWORD / MT5_SERVER when tester-specific vars are unset.
    mt5_tester_login: str = Field(
        default="",
        validation_alias=AliasChoices("MT5_TESTER_LOGIN", "MT5_LOGIN"),
    )
    mt5_tester_password: str = Field(
        default="",
        validation_alias=AliasChoices("MT5_TESTER_PASSWORD", "MT5_PASSWORD"),
    )
    mt5_tester_server: str = Field(
        default="",
        validation_alias=AliasChoices("MT5_TESTER_SERVER", "MT5_SERVER"),
    )
    # Portable MetaTrader 4 terminal.exe used for investor-password sync.
    mt4_terminal_path: str = ""
    # Optional JSON map (server prefix → terminal.exe). See config/mt4_terminal_map.json.
    mt4_terminal_map_path: str = ""
    # Bound how long a single login attempt can hold the MT5 lock. MT5's own
    # default is 60s, which lets one bad/unreachable broker starve every other
    # queued verify/sync job behind the lock.
    mt5_init_timeout_ms: int = 15000
    mt4_init_timeout_ms: int = 45000
    # Default 4: one worker per terminal slot (overlap DB writes + parallel locks)
    worker_pool_size: int = 4
    history_lookback_days: int = 90
    # One-shot first sync / cashflow backfill window (~20 years ≈ full history).
    history_backfill_days: int = 7300
    bridge_api_host: str = "0.0.0.0"
    bridge_api_port: int = 8788
    mt5_lock_key: str = "finhubkh:mt5:terminal_lock"
    mt5_lock_ttl_seconds: int = 600
    mt5_lock_wait_seconds: int = 120
    mt4_lock_key: str = "finhubkh:mt4:terminal_lock"
    mt4_lock_ttl_seconds: int = 900
    mt4_lock_wait_seconds: int = 180
    worker_heartbeat_key: str = "finhubkh:mt5:worker_heartbeat"
    worker_heartbeat_ttl_seconds: int = 60
    processing_stale_seconds: int = 600
    # Supervisor watchdog: restart a worker whose own heartbeat is older than this.
    # Idle workers beat every few seconds; during a job a pulse keeps it fresh for up to
    # worker_job_max_seconds, so a job stuck past that is restarted too.
    worker_stall_seconds: int = 300
    worker_job_max_seconds: int = 7200
    # Background auto-sync (run by the supervisor). Accounts older than the interval
    # are queued behind user-initiated jobs, a few per tick.
    auto_sync_enabled: bool = True
    auto_sync_interval_minutes: int = 180
    # Short tick: each tick only tops the queue up to auto_sync_max_backlog, so capacity
    # follows how fast workers drain it (300s capped auto-sync at ~72 accounts an hour).
    auto_sync_tick_seconds: int = 60
    auto_sync_batch_size: int = 6
    # Skip a tick while this many jobs are already waiting.
    auto_sync_max_backlog: int = 8
    # After a failed sync, wait before retrying in the background.
    auto_sync_error_backoff_minutes: int = 1440
    auto_sync_terminal_error_backoff_minutes: int = 60
    # Clear sync_stage left behind by a crashed/interrupted job.
    stale_sync_stage_minutes: int = 60
    # Optional Telegram ops alerts (worker crashes, Redis failures, offline rejects).
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    telegram_alert_cooldown_seconds: int = 300
    bridge_host_label: str = "finhubkh-mt5-bridge (GCP)"
    # Local MT5 chart quote server (runs in isolated Session 1 process on 127.0.0.1:8787).
    chart_relay_upstream_url: str = "http://127.0.0.1:8787"
    # Local MT5 live trade-session pool manager (runs in isolated Session 1 process on 127.0.0.1:8790).
    trade_pool_upstream_url: str = "http://127.0.0.1:8790"
    chart_relay_allowed_origins: str = (
        "https://desk.finhubkh.com,https://journal.finhubkh.com,"
        "http://localhost:5173,http://127.0.0.1:5173"
    )


def get_settings() -> Settings:
    settings = Settings()
    if settings.supabase_url:
        object.__setattr__(settings, "supabase_url", settings.supabase_url.rstrip("/"))
    return settings


def validate_config(settings: Settings) -> list[str]:
    """Validate worker/supervisor settings at startup.

    Raises ValueError for fatal misconfiguration; returns non-fatal warnings.
    """
    errors: list[str] = []
    warnings: list[str] = []

    if not settings.supabase_url:
        errors.append("SUPABASE_URL is required")
    elif not settings.supabase_url.startswith(("https://", "http://")):
        errors.append(f"Invalid SUPABASE_URL (expected http:// or https://): {settings.supabase_url}")

    if not settings.supabase_service_role_key:
        errors.append("SUPABASE_SERVICE_ROLE_KEY is required")

    key = (settings.investor_cred_encryption_key or "").strip()
    if not key:
        warnings.append("INVESTOR_CRED_ENCRYPTION_KEY is not set — workers cannot decrypt Supabase credentials")
    elif not _HEX_KEY_RE.match(key):
        errors.append("INVESTOR_CRED_ENCRYPTION_KEY must be a 64-character hex string")

    if int(settings.worker_pool_size) < 1:
        errors.append(f"WORKER_POOL_SIZE must be >= 1 (got {settings.worker_pool_size})")

    if int(settings.processing_stale_seconds) < 1:
        errors.append(f"PROCESSING_STALE_SECONDS must be >= 1 (got {settings.processing_stale_seconds})")

    if not settings.mt5_terminal_path and not settings.mt5_terminal_map_path:
        warnings.append("Neither MT5_TERMINAL_PATH nor MT5_TERMINAL_MAP_PATH is configured")

    if errors:
        raise ValueError("Invalid bridge configuration:\n- " + "\n- ".join(errors))
    return warnings
