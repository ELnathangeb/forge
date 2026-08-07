"""Helpers for inspecting and recovering jobs from the dead-letter queue."""

import json

from forge.broker import RedisBroker
from forge.models import Job, JobStatus


class DeadLetterQueue:
    def __init__(self, broker: RedisBroker):
        self.broker = broker

    async def size(self) -> int:
        return await self.broker.dlq_size()

    async def peek(self, count: int = 10) -> list[Job]:
        payloads = await self.broker.redis.lrange(
            self.broker.dlq_key,
            0,
            count - 1,
        )

        return [Job(**json.loads(payload)) for payload in payloads]

    async def drain(self) -> list[Job]:
        jobs = []

        while True:
            payload = await self.broker.redis.rpop(self.broker.dlq_key)

            if payload is None:
                break

            job = Job(**json.loads(payload))
            jobs.append(job)

        return jobs

    async def retry_all(self) -> int:
        jobs = await self.drain()

        for job in jobs:
            job.retry_count = 0
            job.status = JobStatus.PENDING
            job.error = None

            await self.broker.enqueue(job)

        return len(jobs)