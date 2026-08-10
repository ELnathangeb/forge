import os

import redis.asyncio as aioredis

from ..models import Job, JobStatus, Priority


class RedisBroker:
    def __init__(self, redis_url: str | None = None):
        url = redis_url or os.getenv("REDIS_URL", "redis://localhost:6379")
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
        result = await self.redis.zpopmin(self.priority_key)
        if result:
            payload, _ = result[0]
            return Job.from_json(payload)

        result = await self.redis.brpop(self.queue_key, timeout=timeout)
        if result:
            _, payload = result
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
