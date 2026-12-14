import logging, time
from collections import defaultdict, deque

log = logging.getLogger(__name__)


class RateLimiter:
    """Redis fixed-window limiter; graceful in-memory fallback if Redis is
    down. Redis is never used for idempotency state."""
    def __init__(self, redis_url: str, per_minute: int):
        self.per_minute = per_minute
        self._redis = None
        self._redis_url = redis_url
        self._memory: dict[str, deque] = defaultdict(deque)

    async def _client(self):
        if self._redis is None:
            import redis.asyncio as aioredis
            self._redis = aioredis.from_url(self._redis_url, socket_connect_timeout=1)
        return self._redis

    async def allow(self, key: str) -> bool:
        try:
            client = await self._client()
            bucket = f"ratelimit:{key}:{int(time.time() // 60)}"
            count = await client.incr(bucket)
            if count == 1:
                await client.expire(bucket, 60)
            return count <= self.per_minute
        except Exception:
            log.warning("redis unavailable; using in-memory rate limiter")
            now = time.time()
            q = self._memory[key]
            while q and q[0] < now - 60:
                q.popleft()
            if len(q) >= self.per_minute:
                return False
            q.append(now)
            return True
