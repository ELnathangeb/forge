import time

from fastapi import FastAPI, HTTPException

from .broker import RedisBroker
from .scheduler import PriorityScheduler

app = FastAPI(
    title="Forge Monitoring API",
    description=(
        "Operational visibility into a running Forge deployment: service "
        "status, Redis connectivity, and live queue/DLQ depth."
    ),
    version="1.0.0",
    openapi_tags=[
        {
            "name": "Monitoring",
            "description": "Service status, health, and queue statistics.",
        },
    ],
)

broker = RedisBroker()
scheduler = PriorityScheduler(broker)

started_at = time.time()


@app.get(
    "/",
    tags=["Monitoring"],
    summary="Service info",
)
async def root():
    """Basic service identification — confirms the API process is up."""
    return {
        "service": "Forge",
        "status": "running",
    }


@app.get(
    "/stats",
    tags=["Monitoring"],
    summary="Queue statistics",
)
async def get_stats():
    """
    Current queue depth: pending jobs by priority, dead-lettered jobs, and
    the total number still pending (priority + normal, excluding the DLQ),
    alongside how long this API process has been running.
    """
    queue_stats = await scheduler.get_queue_stats()

    return {
        **queue_stats,
        "uptime_seconds": round(time.time() - started_at, 2),
    }


@app.get(
    "/health",
    tags=["Monitoring"],
    summary="Health check",
)
async def health():
    """
    Verifies the API can actually reach Redis (via `PING`), not just that
    the process is running. Returns HTTP 503 if Redis is unreachable.
    """
    try:
        await broker.redis.ping()

        return {
            "status": "healthy",
            "redis": "connected",
            "uptime_seconds": round(time.time() - started_at, 2),
        }

    except Exception: # noqa: BLE001
        raise HTTPException(
            status_code=503,
            detail="Redis is unavailable",
        )
