import time

from fastapi import FastAPI, HTTPException

from .broker import RedisBroker
from .scheduler import PriorityScheduler

app = FastAPI(
    title="Forge Monitoring API",
    version="1.0.0",
)

broker = RedisBroker()
scheduler = PriorityScheduler(broker)

started_at = time.time()


@app.get("/")
async def root():
    return {
        "service": "Forge",
        "status": "running",
    }


@app.get("/stats")
async def get_stats():
    queue_stats = await scheduler.get_queue_stats()

    return {
        **queue_stats,
        "uptime_seconds": round(time.time() - started_at, 2),
    }


@app.get("/health")
async def health():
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
