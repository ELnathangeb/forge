import os
from typing import cast

import redis.asyncio as aioredis

from ..models import Job, JobStatus, Priority


class RedisBroker:
    def __init__(self, redis_url: str | None = None):
        url: str = (
            redis_url
            if redis_url is not None
            else os.getenv("REDIS_URL", "redis://localhost:6379")
        )
        self.redis = aioredis.from_url(url)
        self.queue_key = "forge:queue"
        self.dlq_key = "forge:dlq"
        self.priority_key = "forge:priority"

    async def enqueue(self, job: Job) -> None:
        payload = job.to_json()
        if job.priority != Priority.NORMAL:
            await self.redis.zadd(self.priority_key, {payload: job.priority.value})
        else:
            await self.redis.lpush(self.queue_key, payload)

    async def dequeue(self, timeout: int = 5) -> Job | None:
        # zpopmin's stub return type is a broad Union shared with other
        # response shapes (list[bytes | str] | list[tuple[...]] | list[list[...]]),
        # since it can't be distinguished from the others via isinstance at
        # the top level (all three branches are `list`). At runtime, a
        # no-count ZPOPMIN always returns a list of at most one
        # (member, score) tuple, so cast() reflects the real, narrower
        # shape rather than suppressing the check.
        priority_result = cast(
            "list[tuple[bytes | str, float]]",
            await self.redis.zpopmin(self.priority_key),
        )
        if priority_result:
            payload, _ = priority_result[0]
            return Job.from_json(payload)

        # brpop's stub return type is tuple | list | None. Unlike zpopmin,
        # isinstance can cleanly tell the tuple case apart from the others,
        # so no cast is needed here.
        queue_result = await self.redis.brpop(self.queue_key, timeout=timeout)
        if isinstance(queue_result, tuple):
            _, payload = queue_result
            return Job.from_json(payload)

        return None

    async def send_to_dlq(self, job: Job) -> None:
        job.status = JobStatus.DEAD
        payload = job.to_json()
        await self.redis.lpush(self.dlq_key, payload)

    async def queue_size(self) -> int:
        return await self.redis.llen(self.queue_key)

    async def dlq_size(self) -> int:
        return await self.redis.llen(self.dlq_key)

    async def priority_size(self) -> int:
        return await self.redis.zcard(self.priority_key)
