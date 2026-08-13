# Forge

[![CI](https://github.com/ELnathangeb/forge/actions/workflows/ci.yml/badge.svg)](https://github.com/ELnathangeb/forge/actions/workflows/ci.yml)

A distributed job queue in Python, backed by Redis.

## Features

- ✅ Redis-backed job queue (FIFO list for normal priority)
- ✅ Priority queues (HIGH/LOW jobs via a Redis sorted set, served first)
- ✅ Async workers & `WorkerPool` (concurrent `asyncio` workers)
- ✅ Task registry — decouples job dispatch from task code
- ✅ Retry policy with exponential backoff and full jitter
- ✅ Dead-letter queue (DLQ) for jobs that exhaust their retries
- ✅ Idempotency store — skips re-executing a job by `idempotency_key`
- ✅ Monitoring API (FastAPI): `GET /`, `GET /health`, `GET /stats`
- ✅ Auto-generated OpenAPI/Swagger docs at `GET /docs`
- ✅ Docker & Docker Compose (Redis + API + 2 worker replicas)
- ✅ OpenTelemetry tracing — wired into `examples/demo.py`; not yet enabled
  in the Docker worker/API entrypoints (see [DESIGN.md](DESIGN.md))

For architecture decisions, reliability semantics, trade-offs, and future
work, see [DESIGN.md](DESIGN.md).

## Components

- `forge.models` — `Job`, `JobStatus`, `Priority`
- `forge.broker` — `RedisBroker`: FIFO queue, priority sorted set, dead-letter queue (DLQ)
- `forge.worker` — `Worker`: dequeues and executes jobs, retries on failure, routes exhausted jobs to the DLQ
- `forge.pool` — `WorkerPool`: runs a group of concurrent workers
- `forge.registry` — `TaskRegistry`: maps task names to callables

## Architecture Overview

**RedisBroker** is Forge's queue infrastructure. It enqueues jobs into
Redis — a plain FIFO list for normal-priority jobs, a sorted set for
HIGH/LOW priority jobs — and dequeues with priority jobs served first.
Failed jobs that exhaust their retries are pushed onto a separate
dead-letter list (the DLQ) rather than being discarded.

**Worker / WorkerPool** consume from the broker. A `Worker` runs a loop
that dequeues one job at a time and executes it via whatever callable is
registered under that job's task name in the `TaskRegistry`. `WorkerPool`
runs several `Worker` instances concurrently as separate `asyncio` tasks
— this is what backs the two `forge-worker` replica containers in Docker
Compose. Reliability behavior lives here too:

- a job-specific **retry policy** (`RetryPolicy`) with **exponential
  backoff and jitter** decides whether a failed job is retried or sent to
  the DLQ, and how long to wait before the next attempt — Forge delivers
  jobs **at-least-once**, not exactly-once, so a retried job can run more
  than once
- an **idempotency store**, keyed by a job's `idempotency_key` (if set),
  skips re-executing a task that already completed successfully — useful
  when the same logical job could be enqueued more than once
- **priority handling** ensures HIGH-priority jobs are dequeued ahead of
  normal-priority ones

**Monitoring API** (`forge.api`, served with FastAPI/Uvicorn) gives
operational visibility into a running Forge deployment: `GET /health`
actually pings Redis and returns HTTP 503 if it's unreachable rather than
just confirming the process is alive, `GET /stats` reports live queue
depth (priority/normal/DLQ counts and total pending) plus process
uptime, and interactive documentation is available at `GET /docs`.

**OpenTelemetry** instruments `Worker._process()`: each job-processing
attempt is wrapped in a `forge.process_job` span carrying the job ID,
task name, priority, retry count, and worker ID, with the outcome
(success/failure) and any exception recorded on the span. `examples/demo.py`
configures a `TracerProvider` that exports spans to the console via
`ConsoleSpanExporter`, so running the demo prints structured span data
for every job processed.

```mermaid
flowchart TD
    Producer["Producer / Client"] -->|enqueue Job| Broker["RedisBroker"]
    Broker <--> Redis[("Redis<br/>queue · priority set · DLQ")]
    Broker -->|dequeue| Pool["WorkerPool"]

    Pool --> W1["Worker"]
    Pool --> W2["Worker"]
    W1 --> Tasks["Registered Tasks<br/>(TaskRegistry)"]
    W2 --> Tasks
    W1 -. retry / DLQ .-> Broker
    W2 -. retry / DLQ .-> Broker

    API["Monitoring API<br/>(FastAPI)"] -->|GET /health, /stats| Redis
    API --> Docs["GET /docs — Swagger UI"]

    W1 -. spans .-> OTel["OpenTelemetry<br/>ConsoleSpanExporter"]
    W2 -. spans .-> OTel
```

![Forge Architecture](docs/images/forge-architecture-diagram.png)

## Monitoring API

Forge ships a small FastAPI app (`forge.api`) for operational visibility
into a running deployment:

- **`GET /`** — basic service info; confirms the process is up.
- **`GET /health`** — actually pings Redis and returns `503` if it's
  unreachable, rather than just confirming the process is alive.
- **`GET /stats`** — live queue depth (priority/normal/DLQ counts, total
  pending) plus process uptime.
- **`GET /docs`** — interactive, auto-generated OpenAPI/Swagger UI for
  the endpoints above.

The easiest way to run it is via Docker Compose (Redis + API together) —
see [Running with Docker](#running-with-docker) below for setup, example
requests, and a live Swagger screenshot.

## Quick Start

```bash
# Start Redis
docker run -d -p 6379:6379 --name forge-redis redis:7-alpine

# Run the demo
PYTHONPATH=src python examples/demo.py
```

```
INFO:forge.pool:[Pool] Starting 2 workers
INFO:forge.worker:[Worker 0] Started
INFO:forge.worker:[Worker 1] Started
INFO:forge.worker:[Worker 0] Processing process_payment (e7317f9e)
INFO:forge.worker:[Worker 1] Processing send_email (b46e401e)
INFO:forge.worker:[Worker 1] Job b46e401e succeeded
INFO:forge.worker:[Worker 1] Processing send_email (c4aebf08)
INFO:forge.worker:[Worker 0] Job e7317f9e succeeded
INFO:forge.worker:[Worker 0] Processing always_fails (9290520d)
WARNING:forge.worker:[Worker 0] Job 9290520d failed: Intentional failure: testing DLQ
ERROR:forge.worker:[Worker 0] Job 9290520d exhausted retries → DLQ
INFO:forge.worker:[Worker 1] Job c4aebf08 succeeded
INFO:forge.pool:[Pool] Stopping all workers...
INFO:forge.pool:[Pool] All workers stopped

=== Enqueuing jobs ===
Queue depth: 3

=== Starting 2 workers ===
  💳 Processing $99.99 for user user_123
  📧 Sending email to alice@example.com: Welcome!
  📧 Sending email to bob@example.com: Your order shipped

=== Results ===
Queue size: 0
DLQ size: 1
```

Note: the demo gives `always_fails` a job-specific `max_retries=1`, so it
exhausts its retry budget on the first failure and lands in the DLQ
immediately — no dependency on how fast a given Redis instance wakes
blocking pops. The demo also waits by polling `queue_size()`/`dlq_size()`
until the queue drains and the DLQ has the expected entry (capped at a
3-second timeout) instead of sleeping for a fixed duration, so the result
above is deterministic on both this in-memory Redis stand-in and a real
`forge-redis` container.

## Local Development

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
```

`requirements-dev.txt` installs Forge's runtime dependencies
(`requirements.txt`: `redis`, `fastapi`, `uvicorn`, `opentelemetry-sdk`)
plus `pytest`, `pytest-asyncio`, and `ruff`. Forge isn't installed as a
package for local development — scripts are run with `PYTHONPATH=src`, as
in the Quick Start above (`pyproject.toml` does support `pip install .`,
which is what the Dockerfile uses to build the container image).

Lint:

```bash
ruff check src/
```

## Testing

```bash
PYTHONPATH=src pytest tests/ -v
```

This is the same command CI runs (see `.github/workflows/ci.yml`),
against a real Redis instance provided as a service container. Tests
cover the broker, worker, retry policy, DLQ, idempotency store, task
registry, models, telemetry, and an end-to-end integration path.

## Running with Docker

The Quick Start above runs the demo directly against a standalone Redis
container. For a more complete picture of the system — the monitoring
API and multiple workers running alongside Redis — Forge also ships a
`Dockerfile` and `docker-compose.yml` that bring up the whole stack at
once.

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) / Docker Desktop
- Docker Compose (bundled with Docker Desktop; `docker compose version`
  to check)

### Starting Forge

```bash
docker compose up --build
```

To run it in the background instead:

```bash
docker compose up --build -d
```

### What Docker Compose starts

- **`redis`** — Redis 7 (`redis:7-alpine`), with a healthcheck (`redis-cli
  ping`) that the other services wait on before starting.
- **`forge-api`** — the FastAPI monitoring API, served with Uvicorn on
  port 8000.
- **`forge-worker`** — two replica containers, each running a Forge
  `WorkerPool` that consumes jobs from the shared queue.

All three services communicate over the Docker Compose network rather
than the host network. The API and worker containers are configured
with:

```
REDIS_URL=redis://redis:6379
```

`redis` here is the Compose service name, not `localhost` — Compose's
internal DNS resolves it to the Redis container. This only applies
inside the containers; if you're running Forge directly on your machine
(as in the Quick Start above), `redis://localhost:6379` is correct
instead.

### Verifying the stack

```bash
docker compose ps
```

`redis` should show as `healthy`, and `forge-api` / `forge-worker`
should show as `running` (`Up`), with two `forge-worker` entries listed
for the two replicas.

### API endpoints

| Method | Path      | Description                                                            |
|--------|-----------|--------------------------------------------------------------------------|
| GET    | `/`       | Basic service info (`service`, `status`)                               |
| GET    | `/health` | Pings Redis; returns `status`, `redis`, `uptime_seconds`, or a `503` if Redis is unreachable |
| GET    | `/stats`  | Queue depth: `priority_count`, `normal_count`, `dlq_count`, `total_pending`, `uptime_seconds` |

```bash
curl http://localhost:8000/health
```

```json
{
  "status": "healthy",
  "redis": "connected",
  "uptime_seconds": 289.4
}
```

```bash
curl http://localhost:8000/stats
```

```json
{
  "priority_count": 0,
  "normal_count": 0,
  "dlq_count": 0,
  "total_pending": 0,
  "uptime_seconds": 289.4
}
```

### Swagger UI

Once the stack is running, interactive API documentation is available
at:

```
http://localhost:8000/docs
```

Below is the live `/health` endpoint, executed from Swagger UI against a
Compose-managed Redis instance:

![Forge Monitoring API — Swagger UI, GET /health](docs/images/forge-swagger-ui.png)

### Stopping Forge

```bash
docker compose down
```

