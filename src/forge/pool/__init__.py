import asyncio
import logging

from forge.broker import RedisBroker
from forge.worker import Worker

logger = logging.getLogger(__name__)


class WorkerPool:
    def __init__(self, broker: RedisBroker, registry, concurrency: int = 4):
        self.broker = broker
        self.registry = registry
        self.concurrency = concurrency
        self.workers: list[Worker] = []
        self._tasks: list[asyncio.Task] = []

    async def start(self) -> None:
        logger.info(f"[Pool] Starting {self.concurrency} workers")
        self.workers = [
            Worker(self.broker, self.registry, worker_id=i)
            for i in range(self.concurrency)
        ]
        self._tasks = [
            asyncio.create_task(worker.run())
            for worker in self.workers
        ]

    async def stop(self) -> None:
        logger.info("[Pool] Stopping all workers...")
        for worker in self.workers:
            worker.stop()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        logger.info("[Pool] All workers stopped")

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, *args):
        await self.stop()
