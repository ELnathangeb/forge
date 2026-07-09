import asyncio
import logging
import traceback

from forge.models import Job, JobStatus
from forge.broker import RedisBroker

logger = logging.getLogger(__name__)


class Worker:
    def __init__(self, broker: RedisBroker, registry, worker_id: int = 0):
        self.broker = broker
        self.registry = registry
        self.worker_id = worker_id
        self.running = False

    async def run(self) -> None:
        self.running = True
        logger.info(f"[Worker {self.worker_id}] Started")
        while self.running:
            job = await self.broker.dequeue(timeout=5)
            if job is None:
                continue
            await self._process(job)

    async def _process(self, job: Job) -> None:
        job.status = JobStatus.RUNNING
        logger.info(f"[Worker {self.worker_id}] Processing {job.task_name} ({job.id[:8]})")
        try:
            task_fn = self.registry.get(job.task_name)
            if asyncio.iscoroutinefunction(task_fn):
                await task_fn(*job.args, **job.kwargs)
            else:
                task_fn(*job.args, **job.kwargs)
            job.status = JobStatus.SUCCESS
            logger.info(f"[Worker {self.worker_id}] Job {job.id[:8]} succeeded")
        except Exception as e:
            job.error = traceback.format_exc()
            job.retry_count += 1
            logger.warning(f"[Worker {self.worker_id}] Job {job.id[:8]} failed: {e}")
            if job.retry_count >= job.max_retries:
                logger.error(f"[Worker {self.worker_id}] Job {job.id[:8]} exhausted retries → DLQ")
                await self.broker.send_to_dlq(job)
            else:
                job.status = JobStatus.PENDING
                await self.broker.enqueue(job)

    def stop(self) -> None:
        self.running = False
