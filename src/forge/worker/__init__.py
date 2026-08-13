import asyncio
import logging
import traceback

from opentelemetry import trace
from opentelemetry.trace import Status, StatusCode

from forge.broker import RedisBroker
from forge.idempotency import IdempotencyStore
from forge.models import Job, JobStatus
from forge.retry import RetryPolicy

logger = logging.getLogger(__name__)

# Obtaining a tracer at import time is safe and does not configure
# anything on its own — see forge.telemetry for why. Until
# forge.telemetry.setup_telemetry() is called somewhere, this produces a
# no-op tracer, so importing forge.worker (e.g. in tests) has no tracing
# side effects.
tracer = trace.get_tracer(__name__)


class Worker:
    def __init__(
        self,
        broker: RedisBroker,
        registry,
        worker_id: int = 0,
        retry_policy: RetryPolicy | None = None,
        idempotency_store: IdempotencyStore | None = None,
    ):
        self.broker = broker
        self.registry = registry
        self.worker_id = worker_id
        self.retry_policy = retry_policy or RetryPolicy()
        self.idempotency_store = idempotency_store or IdempotencyStore(broker)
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
        # One span per processing attempt: a retried job goes back through
        # the queue and gets dequeued again later (possibly by a different
        # worker), which means another, separate call to _process() and
        # therefore another, separate span — retry_count on this span is
        # a snapshot taken now, at the start of this attempt.
        with tracer.start_as_current_span(
            "forge.process_job",
            attributes={
                "job.id": job.id,
                "task_name": job.task_name,
                "priority": job.priority.name,
                "retry_count": job.retry_count,
                "worker.id": self.worker_id,
            },
        ) as span:
            job.status = JobStatus.RUNNING

            logger.info(
                f"[Worker {self.worker_id}] "
                f"Processing {job.task_name} ({job.id[:8]})"
            )

            # Skip execution if this idempotency key has already succeeded before.
            if job.idempotency_key and await self.idempotency_store.is_processed(
                job.idempotency_key
            ):
                job.status = JobStatus.SUCCESS
                span.set_attribute("forge.result", "skipped_duplicate")

                logger.info(
                    f"[Worker {self.worker_id}] "
                    f"Job {job.id[:8]} skipped — idempotency key "
                    f"'{job.idempotency_key}' already processed"
                )

                return

            try:
                task_fn = self.registry.get(job.task_name)

                if asyncio.iscoroutinefunction(task_fn):
                    await task_fn(*job.args, **job.kwargs)
                else:
                    task_fn(*job.args, **job.kwargs)

                job.status = JobStatus.SUCCESS

                if job.idempotency_key:
                    await self.idempotency_store.mark_processed(job.idempotency_key)

                span.set_attribute("forge.result", "success")
                span.set_status(Status(StatusCode.OK))

                logger.info(
                    f"[Worker {self.worker_id}] "
                    f"Job {job.id[:8]} succeeded"
                )

            except Exception as error: # noqa: BLE001
                # Telemetry observes the failure; it does not change how
                # the failure is handled below.
                span.set_attribute("forge.result", "failure")
                span.record_exception(error)
                span.set_status(Status(StatusCode.ERROR, str(error)))

                # 1. Save the error
                job.error = traceback.format_exc()

                # 2. Increment the retry count
                job.retry_count += 1

                logger.warning(
                    f"[Worker {self.worker_id}] "
                    f"Job {job.id[:8]} failed: {error}"
                )

                # 3. Check whether another retry is allowed
                if self.retry_policy.should_retry(
                    job.retry_count,
                    job.max_retries,
                ):
                    # 4. Calculate the delay
                    delay = self.retry_policy.get_delay(job.retry_count)

                    # 5. Log the retry and delay
                    logger.warning(
                        f"[Worker {self.worker_id}] "
                        f"Retrying job {job.id[:8]} in {delay:.2f} seconds "
                        f"(retry {job.retry_count}/{self.retry_policy.max_retries})"
                    )

                    # 6. Sleep without blocking the async event loop
                    await asyncio.sleep(delay)

                    # 7. Set the job back to pending
                    job.status = JobStatus.PENDING

                    # 8. Re-enqueue it
                    await self.broker.enqueue(job)

                else:
                    # 9. Retries are exhausted, so send it to the DLQ
                    job.status = JobStatus.FAILED

                    logger.error(
                        f"[Worker {self.worker_id}] "
                        f"Job {job.id[:8]} exhausted retries → DLQ"
                    )

                    await self.broker.send_to_dlq(job)

    def stop(self) -> None:
        self.running = False