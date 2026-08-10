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

