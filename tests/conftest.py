"""Shared pytest fixtures for the Forge test suite. Tests always run against Redis DB 15."""

import pytest
import redis.asyncio as aioredis

from forge.broker import RedisBroker

TEST_REDIS_URL = "redis://localhost:6379/15"


@pytest.fixture
async def redis_client():
    client = aioredis.from_url(TEST_REDIS_URL)
    await client.flushdb()
    yield client
    await client.flushdb()
    await client.aclose()


@pytest.fixture
async def broker(redis_client):
    b = RedisBroker(redis_url=TEST_REDIS_URL)
    b.redis = redis_client  # reuse the same connection redis_client already flushed
    yield b
