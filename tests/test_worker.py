import pytest

from forge.broker import RedisBroker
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
