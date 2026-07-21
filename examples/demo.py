import asyncio
import logging
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))
from forge.broker import RedisBroker
from forge.registry import registry
from forge.pool import WorkerPool
from forge.models import Job, Priority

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


async def wait_for_completion(broker: RedisBroker, expected_dlq: int, timeout: float) -> None:
    """Poll until the queue has drained and the expected jobs have landed in
    the DLQ, instead of sleeping for a fixed duration."""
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
    broker = RedisBroker()
    await broker.redis.delete(broker.queue_key)

    print("\n=== Enqueuing jobs ===")
    await broker.enqueue(Job(task_name="send_email",
                             args=["alice@example.com", "Welcome!"]))
    await broker.enqueue(Job(task_name="process_payment",
                             args=[99.99, "user_123"],
                             priority=Priority.HIGH))
    await broker.enqueue(Job(task_name="send_email",
                             args=["bob@example.com", "Your order shipped"]))
    await broker.enqueue(Job(task_name="always_fails",
                             args=["testing DLQ"],
                             max_retries=1))

    print(f"Queue depth: {await broker.queue_size()}")

    print("\n=== Starting 2 workers ===")
    async with WorkerPool(broker, registry, concurrency=2) as pool:
        await wait_for_completion(broker, expected_dlq=1, timeout=3)

    print("\n=== Results ===")
    print(f"Queue size: {await broker.queue_size()}")
    print(f"DLQ size: {await broker.dlq_size()}")


if __name__ == "__main__":
    asyncio.run(main())
