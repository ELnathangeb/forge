"""
Tests for OpenTelemetry instrumentation in Worker._process().

These use a dedicated TracerProvider backed by InMemorySpanExporter via a
synchronous SimpleSpanProcessor — not the BatchSpanProcessor +
ConsoleSpanExporter combination forge.telemetry.setup_telemetry() installs
for real runs. Spans need to be available for assertions immediately, with
no export delay or background-thread timing to worry about, which is why
BatchSpanProcessor is deliberately avoided here.

OpenTelemetry only allows a global TracerProvider to be installed once per
process, so this test provider is installed once at import time for this
module. Any other module that also calls forge.worker (and therefore
forge.worker's module-level tracer) during the same pytest session will
have its spans routed here too — harmless, since nothing else reads from
this exporter, and cleared between each test in this file for isolation.
"""

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from forge.idempotency import IdempotencyStore
from forge.models import Job, JobStatus, Priority
from forge.registry import TaskRegistry
from forge.telemetry import setup_telemetry
from forge.worker import Worker

_test_exporter = InMemorySpanExporter()


def _install_test_tracer_provider() -> None:
    provider = trace.get_tracer_provider()

    if isinstance(provider, TracerProvider):
        # A real provider is already active (e.g. the whole suite running
        # in one process and something else installed one first) — just
        # attach our exporter to it so assertions still work.
        provider.add_span_processor(SimpleSpanProcessor(_test_exporter))
        return

    new_provider = TracerProvider()
    new_provider.add_span_processor(SimpleSpanProcessor(_test_exporter))
    trace.set_tracer_provider(new_provider)


_install_test_tracer_provider()


@pytest.fixture(autouse=True)
def _clear_spans():
    _test_exporter.clear()
    yield
    _test_exporter.clear()


@pytest.fixture
def registry():
    reg = TaskRegistry()

    @reg.register()
    async def succeeds():
        pass

    @reg.register()
    def fails():
        raise RuntimeError("boom")

    return reg


async def test_successful_job_produces_a_completed_ok_span(broker, registry):
    worker = Worker(broker, registry, worker_id=3)
    job = Job(task_name="succeeds", priority=Priority.HIGH)

    await worker._process(job)

    spans = _test_exporter.get_finished_spans()
    assert len(spans) == 1

    span = spans[0]
    assert span.name == "forge.process_job"
    assert span.status.status_code == StatusCode.OK
    assert span.end_time is not None
    assert span.attributes["job.id"] == job.id
    assert span.attributes["task_name"] == "succeeds"
    assert span.attributes["priority"] == "HIGH"
    assert span.attributes["retry_count"] == 0
    assert span.attributes["worker.id"] == 3
    assert span.attributes["forge.result"] == "success"


async def test_failed_job_records_exception_and_error_status(broker, registry):
    worker = Worker(broker, registry, worker_id=1)
    job = Job(task_name="fails", max_retries=3)

    await worker._process(job)

    spans = _test_exporter.get_finished_spans()
    assert len(spans) == 1

    span = spans[0]
    assert span.status.status_code == StatusCode.ERROR
    assert span.attributes["forge.result"] == "failure"
    assert span.attributes["retry_count"] == 0  # snapshot at start of this attempt

    assert len(span.events) == 1
    assert span.events[0].name == "exception"
    assert span.events[0].attributes["exception.type"] == "RuntimeError"
    assert span.events[0].attributes["exception.message"] == "boom"


async def test_retry_produces_a_new_span_with_incremented_retry_count(broker, registry):
    worker = Worker(broker, registry, worker_id=0)
    job = Job(task_name="fails", max_retries=3)

    # First attempt: fails, gets requeued (retry_count now 1).
    await worker._process(job)
    assert job.retry_count == 1
    assert await broker.queue_size() == 1

    # Second attempt: a fresh call to _process() for the same job,
    # simulating it being dequeued again -> a second, separate span.
    await worker._process(job)
    assert job.retry_count == 2

    spans = _test_exporter.get_finished_spans()
    assert len(spans) == 2
    assert spans[0].attributes["retry_count"] == 0
    assert spans[1].attributes["retry_count"] == 1
    assert all(s.status.status_code == StatusCode.ERROR for s in spans)
    # every span closed -- none left open indefinitely
    assert all(s.end_time is not None for s in spans)


async def test_dlq_job_span_reflects_final_attempt(broker, registry):
    worker = Worker(broker, registry, worker_id=2)
    job = Job(task_name="fails", max_retries=1)

    await worker._process(job)

    assert await broker.dlq_size() == 1

    spans = _test_exporter.get_finished_spans()
    assert len(spans) == 1
    assert spans[0].status.status_code == StatusCode.ERROR
    assert spans[0].attributes["forge.result"] == "failure"


async def test_idempotent_duplicate_skip_still_closes_a_span(broker, registry):
    store = IdempotencyStore(broker)
    worker = Worker(broker, registry, worker_id=0, idempotency_store=store)

    key = "trace-dup-1"
    first = Job(task_name="succeeds", idempotency_key=key)
    await worker._process(first)

    second = Job(task_name="succeeds", idempotency_key=key)
    await worker._process(second)

    spans = _test_exporter.get_finished_spans()
    assert len(spans) == 2
    assert spans[0].attributes["forge.result"] == "success"
    assert spans[1].attributes["forge.result"] == "skipped_duplicate"
    assert second.status == JobStatus.SUCCESS


def test_setup_telemetry_is_idempotent():
    provider_a = setup_telemetry()
    provider_b = setup_telemetry()

    assert provider_a is provider_b
