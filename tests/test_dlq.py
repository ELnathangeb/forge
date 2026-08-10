from forge.dlq import DeadLetterQueue
from forge.models import Job, JobStatus


async def test_size_and_peek_do_not_remove_jobs(broker):
    dlq = DeadLetterQueue(broker)

    await broker.send_to_dlq(Job(task_name="task_one", error="boom-1"))
    await broker.send_to_dlq(Job(task_name="task_two", error="boom-2"))

    assert await dlq.size() == 2

    peeked = await dlq.peek()

    assert len(peeked) == 2
    assert {job.task_name for job in peeked} == {"task_one", "task_two"}

    # peek() must be non-destructive
    assert await dlq.size() == 2


async def test_drain_empties_the_dlq(broker):
    dlq = DeadLetterQueue(broker)

    await broker.send_to_dlq(Job(task_name="task_one", error="boom-1"))
    await broker.send_to_dlq(Job(task_name="task_two", error="boom-2"))

    drained = await dlq.drain()

    assert len(drained) == 2
    assert {job.task_name for job in drained} == {"task_one", "task_two"}
    assert await dlq.size() == 0
    assert await broker.dlq_size() == 0


async def test_retry_all_resets_and_requeues_jobs(broker):
    dlq = DeadLetterQueue(broker)

    job = Job(
        task_name="always_fails",
        retry_count=3,
        max_retries=3,
        status=JobStatus.DEAD,
        error="RuntimeError: boom",
    )
    await broker.send_to_dlq(job)

    requeued_count = await dlq.retry_all()

    assert requeued_count == 1
    assert await dlq.size() == 0
    assert await broker.queue_size() == 1

    requeued_job = await broker.dequeue(timeout=1)

    assert requeued_job.task_name == "always_fails"
    assert requeued_job.retry_count == 0
    assert requeued_job.status == JobStatus.PENDING
    assert requeued_job.error is None
