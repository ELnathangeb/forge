"""Idempotency tracking so jobs with the same idempotency_key aren't executed twice."""

from .broker import RedisBroker

DEFAULT_TTL_SECONDS = 86400


class IdempotencyStore:
    def __init__(self, broker: RedisBroker, ttl_seconds: int = DEFAULT_TTL_SECONDS):
        self.broker = broker
        self.ttl_seconds = ttl_seconds

    def _key(self, key: str) -> str:
        return f"forge:idempotency:{key}"

    async def is_processed(self, key: str) -> bool:
        return await self.broker.redis.exists(self._key(key)) == 1

    async def mark_processed(self, key: str) -> None:
        await self.broker.redis.setex(self._key(key), self.ttl_seconds, "1")

    async def clear(self, key: str) -> None:
        await self.broker.redis.delete(self._key(key))
