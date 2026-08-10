import pytest

from forge.broker import RedisBroker
from forge.idempotency import IdempotencyStore
from forge.models import Job, JobStatus
from forge.registry import TaskRegistry
from forge.worker import Worker


@pytest.fixture
async def broker():
    b = RedisBroker(redis_url="redis://localhost:6379/15")
    await b.redis.flushdb()
    yield b
    await b.redis.flushdb()
    await b.redis.aclose()


@pytest.fixture
def failing_registry():
    registry = TaskRegistry()

    @registry.register()
    def always_fails():
        raise RuntimeError("boom")

    return registry


@pytest.fixture
def counting_registry():
    registry = TaskRegistry()
    registry.calls = []

    @registry.register()
    def track_call():
        registry.calls.append(1)

    return registry


async def test_job_reaches_dlq_after_exhausting_retries(broker, failing_registry):
    worker = Worker(broker, failing_registry, worker_id=0)
    job = Job(task_name="always_fails", max_retries=1)

    await worker._process(job)

    assert await broker.dlq_size() == 1
    assert await broker.queue_size() == 0
    assert job.status == JobStatus.DEAD


async def test_job_is_requeued_while_retries_remain(broker, failing_registry):
    worker = Worker(broker, failing_registry, worker_id=0)
    job = Job(task_name="always_fails", max_retries=3)

    await worker._process(job)

    assert await broker.queue_size() == 1
    assert await broker.dlq_size() == 0
    assert job.retry_count == 1


async def test_job_without_idempotency_key_still_works(broker, counting_registry):
    worker = Worker(broker, counting_registry, worker_id=0)
    job = Job(task_name="track_call")

    await worker._process(job)

    assert job.status == JobStatus.SUCCESS
    assert len(counting_registry.calls) == 1


async def test_successful_job_with_idempotency_key_is_marked_processed(
    broker, counting_registry
):
    store = IdempotencyStore(broker)
    worker = Worker(broker, counting_registry, worker_id=0, idempotency_store=store)
    job = Job(task_name="track_call", idempotency_key="order-123")

    await worker._process(job)

    assert job.status == JobStatus.SUCCESS
    assert await store.is_processed("order-123") is True


async def test_duplicate_idempotency_key_is_not_executed_twice(
    broker, counting_registry
):
    store = IdempotencyStore(broker)
    worker = Worker(broker, counting_registry, worker_id=0, idempotency_store=store)

    first_job = Job(task_name="track_call", idempotency_key="order-123")
    await worker._process(first_job)

    second_job = Job(task_name="track_call", idempotency_key="order-123")
    await worker._process(second_job)

    assert len(counting_registry.calls) == 1
    assert second_job.status == JobStatus.SUCCESS


async def test_failed_job_is_not_marked_processed(broker, failing_registry):
    store = IdempotencyStore(broker)
    worker = Worker(broker, failing_registry, worker_id=0, idempotency_store=store)
    job = Job(task_name="always_fails", max_retries=3, idempotency_key="order-123")

    await worker._process(job)

    assert await store.is_processed("order-123") is False
    assert await broker.queue_size() == 1


async def test_dlq_job_is_not_marked_processed(broker, failing_registry):
    store = IdempotencyStore(broker)
    worker = Worker(broker, failing_registry, worker_id=0, idempotency_store=store)
    job = Job(task_name="always_fails", max_retries=1, idempotency_key="order-123")

    await worker._process(job)

    assert job.status == JobStatus.DEAD
    assert await broker.dlq_size() == 1
    assert await store.is_processed("order-123") is False


async def test_clear_allows_reprocessing(broker, counting_registry):
    store = IdempotencyStore(broker)
    worker = Worker(broker, counting_registry, worker_id=0, idempotency_store=store)

    first_job = Job(task_name="track_call", idempotency_key="order-123")
    await worker._process(first_job)

    await store.clear("order-123")

    second_job = Job(task_name="track_call", idempotency_key="order-123")
    await worker._process(second_job)

    assert len(counting_registry.calls) == 2
    assert second_job.status == JobStatus.SUCCESS


async def test_duplicate_jobs_through_real_queue_execute_task_once(
    broker, counting_registry
):
    """
    Full integration path: both jobs are placed on the real broker queue,
    dequeued through broker.dequeue(), and handled by worker._process() —
    the same path Worker.run() uses. No idempotency check happens outside
    the worker.
    """
    store = IdempotencyStore(broker)
    worker = Worker(broker, counting_registry, worker_id=0, idempotency_store=store)

    key = "test-duplicate-123"
    job1 = Job(task_name="track_call", idempotency_key=key)
    job2 = Job(task_name="track_call", idempotency_key=key)

    await broker.enqueue(job1)
    await broker.enqueue(job2)

    assert await broker.queue_size() == 2

    handled = []
    for _ in range(2):
        dequeued = await broker.dequeue(timeout=2)
        assert dequeued is not None
        await worker._process(dequeued)
        handled.append(dequeued)

    assert len(counting_registry.calls) == 1
    assert await broker.queue_size() == 0
    assert await broker.dlq_size() == 0
    assert handled[0].status == JobStatus.SUCCESS
    assert handled[1].status == JobStatus.SUCCESS
