# Forge — Design Document

## Problem Statement

Applications often need to do work a request shouldn't block on:
sending an email, charging a card, calling a slow API. The standard fix
is a background job queue — submit work, return immediately, execute it
elsewhere.

Forge is a personal/educational distributed-systems project exploring
what reliable background processing requires: concurrent workers, job
priorities, retries that don't hammer a recovering dependency, a place
for exhausted jobs to go, protection against duplicate side effects, and
a way to observe whether any of it works. It is not production
infrastructure — no auth, no durability guarantee beyond Redis's own,
and Redis is a single point of failure.

## Architecture

Forge has six components. **`Job`** (`forge.models`) is the unit of
work — task name, arguments, priority, retry state, an optional
idempotency key. **`RedisBroker`** turns Redis into a queue: normal jobs
`LPUSH`/`BRPOP` a list; HIGH/LOW jobs use a sorted set
(`ZADD`/`ZPOPMIN`) scored by priority, checked first on every dequeue.
**`Worker`/`WorkerPool`** consume jobs — a `Worker` loops on
`dequeue()`, running whatever `TaskRegistry` resolves; `WorkerPool` runs
several concurrently as `asyncio` tasks. **`TaskRegistry`** maps names
to callables via `@register()`, decoupling job movement from task code.
The **reliability layer** — `RetryPolicy`, `DeadLetterQueue`,
`IdempotencyStore` — governs failures. **Monitoring & observability** —
FastAPI (`/`, `/health`, `/stats`, `/docs`) and OpenTelemetry spans in
`Worker._process()` — provide visibility.

Lifecycle: enqueue via `RedisBroker` → `Worker` dequeues → `TaskRegistry`
resolves the callable → an already-processed `idempotency_key` skips
execution; otherwise the task runs. On success the job is marked (and
recorded in `IdempotencyStore` if keyed). On exception, `RetryPolicy`
decides: retry after a backoff delay, or exhaust into `DeadLetterQueue`.
Each attempt gets one OpenTelemetry span.

## Key Design Decisions

**1. Redis vs PostgreSQL/RabbitMQ.** Redis's `LIST`/`ZSET` map almost
directly onto FIFO and priority queues — `BRPOP` gives blocking
consumption, `ZPOPMIN` gives priority ordering, both for free, with one
dependency and no schema or broker protocol. PostgreSQL would add
durable, transactional storage (`SELECT ... FOR UPDATE SKIP LOCKED` is a
real alternative) at the cost of migrations for simple queue state.
RabbitMQ would add proper AMQP routing and broker-managed delivery at
the cost of another moving part. Forge trades Redis's weaker durability
for simplicity.

**2. asyncio vs threading.** Worker time is spent mostly waiting — on
Redis round-trips, on whatever a task calls out to. `asyncio` runs many
concurrent workers on one thread, switching whenever one blocks on I/O.
It does **not** parallelize CPU-bound work; a CPU-heavy task would still
block the event loop and needs a different approach.

**3. At-least-once delivery + idempotency.** If a task raises, Forge
can't know whether its side effect already happened (a timeout after
real work succeeded, a crash before bookkeeping completes) — so
`RetryPolicy` retries rather than dropping the job silently. A task can
therefore run more than once; Forge does **not** guarantee exactly-once
execution. `IdempotencyStore` is the opt-in fix: a job with an
`idempotency_key` skips re-execution if a retry lands after success.

**4. Exponential backoff + full jitter.** Retrying immediately hits a
still-recovering dependency, and many jobs retrying together synchronize
into a thundering herd. `get_delay()` grows the delay exponentially
(`base_delay * 2^retry_count`), caps it at `max_delay`, then draws a
random delay in `[0, capped_delay]` — spreading retries out instead of
bunching them.

**5. FastAPI for monitoring.** `/health` calls Redis `PING` (not just "is
the process alive") and returns 503 on failure; `/stats` reports live
queue/DLQ depth and uptime. FastAPI's main win is free, accurate OpenAPI
docs at `/docs` for a small operational surface — not a load-bearing
choice.

## Trade-offs

Redis durability is configurable, not guaranteed by Forge. At-least-once
delivery means duplicates are possible without an idempotency key.
`asyncio` doesn't help CPU-bound tasks. Monitoring endpoints have no
authentication. `ConsoleSpanExporter` is a development tool, not a real
tracing backend. `PriorityScheduler`, despite the name, only aggregates
stats for `/stats` — there's no time-based/delayed scheduling. Forge
depends on one Redis instance with no distributed coordination beyond it.

## Future Work

Wire OpenTelemetry into the Docker worker entrypoint and API (spans
currently only export from `examples/demo.py`); export to Jaeger or a
Collector instead of the console; real metrics; auth on monitoring
endpoints; job cancellation; persisted job results; delayed/scheduled
jobs; Redis HA; and production deployment configuration.
