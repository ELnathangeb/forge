"""
OpenTelemetry tracing setup for Forge.

This module only configures *how* spans are exported (TracerProvider +
BatchSpanProcessor + ConsoleSpanExporter). It intentionally does not run
any of this as an import side effect — call `setup_telemetry()` explicitly
from an entrypoint (examples/demo.py, examples/worker.py, the API, etc.)
when you want spans to actually go anywhere.

Instrumented code elsewhere in Forge (e.g. forge.worker) should obtain its
tracer the normal OpenTelemetry way: `trace.get_tracer(__name__)`. That
call is safe to make at import time even before `setup_telemetry()` runs —
the OpenTelemetry API returns a proxy tracer in that case, which starts
producing real spans once a TracerProvider is installed. This keeps
tracing genuinely optional: importing `forge.worker` (e.g. from tests)
never configures anything on its own.
"""

import logging

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter

logger = logging.getLogger(__name__)

_configured = False


def setup_telemetry(service_name: str = "forge") -> TracerProvider:
    """
    Configure OpenTelemetry tracing for Forge: a TracerProvider tagged with
    `service.name`, exporting spans via a BatchSpanProcessor to
    ConsoleSpanExporter (stdout).

    Safe to call more than once — only the first call actually builds and
    installs a TracerProvider; later calls just return the one already
    installed. This matters because more than one Forge entrypoint
    (demo.py, the worker process, the API) could end up calling this
    within the same process.
    """
    global _configured

    if _configured:
        provider = trace.get_tracer_provider()
        if isinstance(provider, TracerProvider):
            return provider

    resource = Resource.create({"service.name": service_name})
    new_provider = TracerProvider(resource=resource)
    new_provider.add_span_processor(BatchSpanProcessor(ConsoleSpanExporter()))

    trace.set_tracer_provider(new_provider)
    _configured = True

    logger.info(f"OpenTelemetry tracing configured (service.name={service_name})")

    # set_tracer_provider() silently refuses to override an
    # already-installed real TracerProvider (OpenTelemetry only allows
    # the global provider to be set once per process) — return whatever
    # is actually active rather than assuming new_provider won.
    active_provider = trace.get_tracer_provider()
    if isinstance(active_provider, TracerProvider):
        return active_provider

    return new_provider
