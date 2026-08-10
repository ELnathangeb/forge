import pytest

from forge.broker import RedisBroker
from forge.idempotency import DEFAULT_TTL_SECONDS, IdempotencyStore


@pytest.fixture
async def broker():
    b = RedisBroker(redis_url="redis://localhost:6379/15")
    await b.redis.flushdb()
    yield b
    await b.redis.flushdb()
    await b.redis.aclose()


@pytest.fixture
def store(broker):
    return IdempotencyStore(broker)


async def test_is_processed_false_for_unknown_key(store):
    assert await store.is_processed("job-1") is False


async def test_mark_processed_sets_key(store):
    await store.mark_processed("job-1")

    assert await store.is_processed("job-1") is True


async def test_clear_removes_key(store):
    await store.mark_processed("job-1")
    await store.clear("job-1")

    assert await store.is_processed("job-1") is False


async def test_uses_forge_idempotency_namespace(store, broker):
    await store.mark_processed("job-1")

    assert await broker.redis.exists("forge:idempotency:job-1") == 1


async def test_default_ttl_is_86400_seconds(store, broker):
    assert DEFAULT_TTL_SECONDS == 86400

    await store.mark_processed("job-1")
    ttl = await broker.redis.ttl("forge:idempotency:job-1")

    assert 0 < ttl <= 86400
