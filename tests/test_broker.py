from forge.models import Job


async def test_enqueue_increments_queue_size(broker):
    job = Job(task_name="test_task")
    await broker.enqueue(job)
    assert await broker.queue_size() == 1


async def test_dequeue_returns_none_on_empty_queue(broker):
    result = await broker.dequeue(timeout=1)
    assert result is None
