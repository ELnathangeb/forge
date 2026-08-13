"""
End-to-end integration tests: real RedisBroker + WorkerPool + Worker +
TaskRegistry + DeadLetterQueue + IdempotencyStore, wired together exactly
as production does (no component is faked or bypassed).
"""

import asyncio

import pytest

from forge.dlq import DeadLetterQueue
from forge.idempotency import IdempotencyStore
from forge.models import Job, JobStatus, Priority
from forge.pool import WorkerPool
from forge.registry import TaskRegistry


async def _wait_until(condition, timeout: float = 5.0, interval: float = 0.05) -> None:
    elapsed = 0.0
    while elapsed < timeout:
        if await condition():
            return
        await asyncio.sleep(interval)
        elapsed += interval
    raise AssertionError(f"condition not met within {timeout}s")


@pytest.fixture
def pipeline_registry():
    registry = TaskRegistry()
    registry.calls = []

    @registry.register()
    async def send_email(to: str):
        registry.calls.append(("send_email", to))

    @registry.register()
    async def charge_card(amount: float):
        registry.calls.append(("charge_card", amount))

    @registry.register()
    async def always_fails():
        raise RuntimeError("simulated failure")

    return registry


async def test_end_to_end_pipeline_via_worker_pool(broker, pipeline_registry):
    """A mix of normal, high-priority, and always-failing jobs settles into
    the right end state after running through a real WorkerPool."""
    await broker.enqueue(Job(task_name="send_email", kwargs={"to": "alice@example.com"}))
    await broker.enqueue(
        Job(task_name="charge_card", kwargs={"amount": 42.0}, priority=Priority.HIGH)
    )
    await broker.enqueue(Job(task_name="send_email", kwargs={"to": "bob@example.com"}))
    await broker.enqueue(Job(task_name="always_fails", max_retries=1))

    assert await broker.queue_size() == 3
    assert await broker.priority_size() == 1

    async def _settled():
        return (
            await broker.queue_size() == 0
            and await broker.priority_size() == 0
            and await broker.dlq_size() >= 1
        )

    async with WorkerPool(broker, pipeline_registry, concurrency=2):
        await _wait_until(_settled)

    assert await broker.queue_size() == 0
    assert await broker.priority_size() == 0
    assert await broker.dlq_size() == 1

    executed_tasks = {call[0] for call in pipeline_registry.calls}
    assert executed_tasks == {"send_email", "charge_card"}
    assert len(pipeline_registry.calls) == 3

    dlq = DeadLetterQueue(broker)
    dead_jobs = await dlq.peek()
    assert len(dead_jobs) == 1
    assert dead_jobs[0].task_name == "always_fails"


async def test_duplicate_idempotent_jobs_via_worker_pool_execute_once(
    broker, pipeline_registry
):
    """Two jobs sharing an idempotency_key, run through the real queue and
    a real WorkerPool, must execute the underlying task exactly once."""
    key = "order-integration-1"

    await broker.enqueue(
        Job(task_name="send_email", kwargs={"to": "dup@example.com"}, idempotency_key=key)
    )
    await broker.enqueue(
        Job(task_name="send_email", kwargs={"to": "dup@example.com"}, idempotency_key=key)
    )

    assert await broker.queue_size() == 2

    async def _drained():
        return await broker.queue_size() == 0

    # concurrency=1: two workers racing the same key is a known limitation
    # (see Block 3 notes), not what this test is verifying.
    async with WorkerPool(broker, pipeline_registry, concurrency=1):
        await _wait_until(_drained)

    assert len(pipeline_registry.calls) == 1
    assert await broker.dlq_size() == 0

    store = IdempotencyStore(broker)
    assert await store.is_processed(key) is True


async def test_dlq_job_recovers_via_retry_all_and_pool(broker, pipeline_registry):
    """A job already sitting in the DLQ can be requeued with retry_all()
    and successfully completed by a real WorkerPool."""
    dlq = DeadLetterQueue(broker)

    dead_job = Job(
        task_name="send_email",
        kwargs={"to": "recovered@example.com"},
        retry_count=3,
        max_retries=3,
        status=JobStatus.DEAD,
        error="RuntimeError: transient outage",
    )
    await broker.send_to_dlq(dead_job)
    assert await dlq.size() == 1

    requeued_count = await dlq.retry_all()
    assert requeued_count == 1
    assert await dlq.size() == 0
    assert await broker.queue_size() == 1

    async def _drained():
        return await broker.queue_size() == 0

    async with WorkerPool(broker, pipeline_registry, concurrency=1):
        await _wait_until(_drained)

    assert len(pipeline_registry.calls) == 1
    assert pipeline_registry.calls[0] == ("send_email", "recovered@example.com")
    assert await broker.dlq_size() == 0
