"""
Long-running Forge worker process.

Unlike examples/demo.py (which seeds the queue with sample jobs for a
one-off demonstration and then exits), this script only *consumes* jobs:
it registers the same task set as the demo, connects to Redis, and keeps
a WorkerPool running until it receives SIGTERM/SIGINT (e.g. `docker stop`).

This is the entrypoint used by the Forge worker service in
docker-compose.yml.

Run with:
    python examples/worker.py

Configurable via environment variables:
    REDIS_URL           e.g. redis://redis:6379 inside Docker Compose.
                         Resolved by RedisBroker: explicit arg -> REDIS_URL
                         env var -> redis://localhost:6379.
    WORKER_CONCURRENCY   number of concurrent async workers in this
                         process (default: 2).
"""

import asyncio
import logging
import os
import signal
import sys

sys.path.insert(
    0,
    os.path.join(os.path.dirname(__file__), "..", "src")
)

from forge.broker import RedisBroker
from forge.pool import WorkerPool
from forge.registry import registry


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("forge.worker_process")


# Same task set as examples/demo.py, so a worker process can actually
# execute jobs enqueued by the demo (or anything else using this
# shared registry).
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


async def main() -> None:
    concurrency = int(os.getenv("WORKER_CONCURRENCY", "2"))
    broker = RedisBroker()

    logger.info(f"Starting Forge worker process (concurrency={concurrency})")

    stop_event = asyncio.Event()

    def _handle_signal() -> None:
        logger.info("Shutdown signal received")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _handle_signal)

    async with WorkerPool(broker, registry, concurrency=concurrency):
        await stop_event.wait()

    logger.info("Forge worker process stopped")


if __name__ == "__main__":
    asyncio.run(main())
