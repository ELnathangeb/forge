import asyncio
import logging
import os
import sys

sys.path.insert(
    0,
    os.path.join(os.path.dirname(__file__), "..", "src")
)

from forge.broker import RedisBroker
from forge.registry import registry
from forge.pool import WorkerPool
from forge.models import Job, Priority
from forge.dlq import DeadLetterQueue
from forge.telemetry import setup_telemetry


logging.basicConfig(level=logging.INFO)


@registry.register()
async def send_email(to: str, subject: str) -> None:
    print(f"  📧 Sending email to {to}: {subject}")
    await asyncio.sleep(0.1)


@registry.register()
async def process_payment(amount: float, user_id: str) -> None:
    print(f"  💳 Processing ${amount} for user {user_id}")
    await asyncio.sleep(0.2)


@registry.register()
async def always_fails(reason: str) -> None:
    raise RuntimeError(f"Intentional failure: {reason}")


async def wait_for_completion(
    broker: RedisBroker,
    expected_dlq: int,
    timeout: float,
) -> None:
    """
    Poll until the queue has drained and the expected jobs
    have landed in the DLQ.
    """

    elapsed = 0.0
    interval = 0.05

    while elapsed < timeout:
        queue_empty = await broker.queue_size() == 0
        dlq_ready = await broker.dlq_size() >= expected_dlq

        if queue_empty and dlq_ready:
            return

        await asyncio.sleep(interval)
        elapsed += interval


async def main():
    # Configure tracing before any jobs are processed, so every span from
    # this run is captured. ConsoleSpanExporter prints each span as it's
    # flushed by the BatchSpanProcessor.
    tracer_provider = setup_telemetry()

    broker = RedisBroker()

    try:
        await _run_demo(broker)
    finally:
        # BatchSpanProcessor exports asynchronously on a background
        # thread; shutdown() flushes any spans still queued before the
        # process exits, so nothing gets silently dropped.
        tracer_provider.shutdown()


async def _run_demo(broker: RedisBroker) -> None:
    # Clear old queue/DLQ data so the demo starts fresh
    await broker.redis.delete(broker.queue_key)
    await broker.redis.delete(broker.dlq_key)

    print("\n=== Enqueuing jobs ===")

    await broker.enqueue(
        Job(
            task_name="send_email",
            args=["alice@example.com", "Welcome!"],
        )
    )

    await broker.enqueue(
        Job(
            task_name="process_payment",
            args=[99.99, "user_123"],
            priority=Priority.HIGH,
        )
    )

    await broker.enqueue(
        Job(
            task_name="send_email",
            args=["bob@example.com", "Your order shipped"],
        )
    )

    await broker.enqueue(
        Job(
            task_name="always_fails",
            args=["testing DLQ"],
            max_retries=1,
        )
    )

    print(f"Queue depth: {await broker.queue_size()}")

    print("\n=== Starting 2 workers ===")

    async with WorkerPool(
        broker,
        registry,
        concurrency=2,
    ):
        await wait_for_completion(
            broker,
            expected_dlq=1,
            timeout=5,
        )

    print("\n=== Results ===")

    print(f"Queue size: {await broker.queue_size()}")

    dlq = DeadLetterQueue(broker)

    print(f"DLQ size: {await dlq.size()}")

    print("\n=== Dead Letter Queue ===")

    jobs = await dlq.peek()

    if not jobs:
        print("No failed jobs.")
    else:
        for job in jobs:
            print(f"Task: {job.task_name}")
            print(f"Retry count: {job.retry_count}")
            print(f"Error: {job.error}")
            print()


if __name__ == "__main__":
    asyncio.run(main())