# Forge — Progress

## Done

- [x] Project scaffold (`pyproject.toml`, `requirements.txt`, `requirements-dev.txt`, `.gitignore`, `README.md`)
- [x] `forge.models` — `Job` dataclass, `JobStatus`, `Priority` enums
- [x] `forge.broker` — `RedisBroker`: FIFO list queue, priority sorted set, dead-letter queue (DLQ)
- [x] `forge.worker` — `Worker`: dequeue loop, job execution, retry/DLQ routing, structured logging
- [x] `forge.pool` — `WorkerPool`: N concurrent workers, graceful shutdown, async context manager
- [x] `forge.registry` — `TaskRegistry`: `@register` decorator, `get()`, `list_tasks()`
- [x] `examples/demo.py` — end-to-end demo (register tasks, enqueue jobs incl. HIGH priority, run pool, report queue/DLQ sizes)
- [x] Tests: `test_models.py` (3), `test_registry.py` (3), `test_broker.py` (2, Redis DB 15), `test_worker.py` (2)
- [x] `v0.1.0` tagged and pushed

## Upcoming

- [ ] Confirm `pytest tests/ -v` passes end-to-end against local Redis (broker/worker tests need Redis up)
- [ ] Confirm GitHub Release published from `v0.1.0` tag
- [ ] REST API layer for submitting/inspecting jobs
- [ ] Job scheduling (delayed/cron-style jobs)
- [ ] Persistent job history / results backend
