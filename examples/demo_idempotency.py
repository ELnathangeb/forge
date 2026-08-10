"""
Proves that two jobs sharing the same idempotency_key result in exactly
one execution of the underlying task, when run through the real
RedisBroker -> Worker -> IdempotencyStore -> TaskRegistry stack.

Run with a live Redis available (defaults to redis://localhost:6379):

    python examples/demo_idempotency.py
"""

import asyncio
import os
import sys

sys.path.insert(
    0,
    os.path.join(os.path.dirname(__file__), "..", "src")
)

from forge.broker import RedisBroker
from forge.idempotency import IdempotencyStore
from forge.models import Job, JobStatus
from forge.registry import TaskRegistry
from forge.worker import Worker


IDEMPOTENCY_KEY = "test-duplicate-123"

registry = TaskRegistry()
execution_count = 0


@registry.register()
async def charge_customer() -> None:
    global execution_count
    execution_count += 1
    print(f"  >>> TASK ACTUALLY EXECUTED (execution #{execution_count})")
    await asyncio.sleep(0.05)


async def main() -> None:
    broker = RedisBroker()
    store = IdempotencyStore(broker)
    worker = Worker(broker, registry, worker_id=0, idempotency_store=store)

    # Start from a clean slate so re-runs of this demo are deterministic.
    await store.clear(IDEMPOTENCY_KEY)
    await broker.redis.delete(broker.queue_key)
    await broker.redis.delete(broker.dlq_key)

    print("=== Enqueuing two jobs with the SAME idempotency_key ===")

    job1 = Job(task_name="charge_customer", idempotency_key=IDEMPOTENCY_KEY)
    job2 = Job(task_name="charge_customer", idempotency_key=IDEMPOTENCY_KEY)

    await broker.enqueue(job1)
    await broker.enqueue(job2)

    print(f"Job 1: id={job1.id}  idempotency_key={job1.idempotency_key}")
    print(f"Job 2: id={job2.id}  idempotency_key={job2.idempotency_key}")

    queue_depth = await broker.queue_size()
    print(f"Queue depth after enqueuing both: {queue_depth}")
    assert queue_depth == 2, f"expected 2 jobs on the queue, got {queue_depth}"

    print("\n=== Processing through the real Worker (broker.dequeue -> worker._process) ===")

    processed = []

    for attempt in range(1, 3):
        job = await broker.dequeue(timeout=2)
        assert job is not None, f"expected a job on attempt {attempt}, queue was empty"

        print(f"\n--- Attempt {attempt}: dequeued job {job.id} ---")
        print(f"is_processed('{IDEMPOTENCY_KEY}') before handling: "
              f"{await store.is_processed(IDEMPOTENCY_KEY)}")

        await worker._process(job)

        print(f"Job status after _process: {job.status}")
        processed.append(job)

    print("\n=== Results ===")
    print(f"execution_count (task body actually ran): {execution_count}")
    print(f"Queue size after processing: {await broker.queue_size()}")
    print(f"DLQ size after processing: {await broker.dlq_size()}")
    print(f"is_processed('{IDEMPOTENCY_KEY}') final: {await store.is_processed(IDEMPOTENCY_KEY)}")

    assert execution_count == 1, (
        f"expected the task to execute exactly once, it ran {execution_count} times"
    )
    assert await broker.queue_size() == 0, "queue should be fully drained"
    assert await broker.dlq_size() == 0, "neither job should have landed in the DLQ"
    assert processed[0].status == JobStatus.SUCCESS
    assert processed[1].status == JobStatus.SUCCESS

    print(
        "\nVERIFIED: two jobs with the same idempotency_key resulted in "
        "exactly one task execution, and neither hit the DLQ."
    )

    await broker.redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
