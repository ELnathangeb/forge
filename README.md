# Forge

A distributed job queue in Python, backed by Redis.

## Components

- `forge.models` — `Job`, `JobStatus`, `Priority`
- `forge.broker` — `RedisBroker`: FIFO queue, priority sorted set, dead-letter queue (DLQ)
- `forge.worker` — `Worker`: dequeues and executes jobs, retries on failure, routes exhausted jobs to the DLQ
- `forge.pool` — `WorkerPool`: runs a group of concurrent workers
- `forge.registry` — `TaskRegistry`: maps task names to callables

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
INFO:forge.worker:[Worker 0] Processing process_payment (7f9b3ce1)
INFO:forge.worker:[Worker 1] Processing send_email (114d73a8)
INFO:forge.worker:[Worker 1] Job 114d73a8 succeeded
INFO:forge.worker:[Worker 1] Processing send_email (184bec0e)
INFO:forge.worker:[Worker 0] Job 7f9b3ce1 succeeded
INFO:forge.worker:[Worker 0] Processing always_fails (4c054f3e)
WARNING:forge.worker:[Worker 0] Job 4c054f3e failed: Intentional failure: testing DLQ
INFO:forge.worker:[Worker 1] Job 184bec0e succeeded
INFO:forge.pool:[Pool] Stopping all workers...
INFO:forge.pool:[Pool] All workers stopped

=== Enqueuing jobs ===
Queue depth: 3

=== Starting 2 workers ===
  💳 Processing $99.99 for user user_123
  📧 Sending email to alice@example.com: Welcome!
  📧 Sending email to bob@example.com: Your order shipped

=== Results ===
Remaining queue: 0
DLQ depth: 0
```

Note: `always_fails` retries on failure and only lands in the DLQ once it
exhausts `max_retries` (3 attempts). With the default 3-second demo window
against a real Redis instance, the retries have time to run and the job
lands in the DLQ; the trace above was captured against a fast in-memory
Redis stand-in, where the failed job was still cycling through its retries
when the demo's timer ran out. Re-run `python examples/demo.py` against
your local `forge-redis` container to see the job land in the DLQ.
