import redis


def make_redis(url: str, *, max_connections: int = 32) -> redis.Redis:
    """Pooled Redis client tuned for the bridge API and workers."""
    return redis.from_url(
        url,
        decode_responses=True,
        health_check_interval=30,
        socket_keepalive=True,
        # Without a read timeout a silently dropped connection leaves BLPOP waiting forever:
        # the worker stays alive but never claims another job. Workers BLPOP for 5s, so 30s
        # only fires on a dead socket (retry_on_timeout then reconnects once).
        socket_timeout=30,
        socket_connect_timeout=5,
        retry_on_timeout=True,
        max_connections=max_connections,
    )
