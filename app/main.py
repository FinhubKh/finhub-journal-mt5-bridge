from fastapi import FastAPI

from app.config import get_settings
from app.routes_chart_relay import router as chart_relay_router
from app.routes_jobs import router
from app.routes_terminal import router as terminal_router
from jobqueue.redis_client import make_redis


def create_app(redis_client=None, settings_overrides: dict | None = None) -> FastAPI:
    settings = get_settings()
    if settings_overrides:
        settings = settings.model_copy(update=settings_overrides)
    app = FastAPI(title="finhubkh-mt5-bridge")
    app.state.settings = settings
    app.state.redis = redis_client or make_redis(settings.redis_url)
    app.include_router(router)
    app.include_router(chart_relay_router)
    app.include_router(terminal_router)
    return app


app = create_app()
