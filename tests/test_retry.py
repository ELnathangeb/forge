from forge.retry import RetryPolicy


def test_defaults():
    policy = RetryPolicy()

    assert policy.max_retries == 3
    assert policy.base_delay == 1.0
    assert policy.max_delay == 60.0
    assert policy.jitter is True


def test_should_retry_allows_retry_while_below_limit():
    policy = RetryPolicy(max_retries=3)

    assert policy.should_retry(0) is True
    assert policy.should_retry(1) is True
    assert policy.should_retry(2) is True
    # explicit override argument takes precedence over self.max_retries
    assert policy.should_retry(4, max_retries=5) is True


def test_should_retry_returns_false_once_exhausted():
    policy = RetryPolicy(max_retries=3)

    assert policy.should_retry(3) is False
    assert policy.should_retry(10) is False
    assert policy.should_retry(5, max_retries=5) is False


def test_exponential_backoff_delay_ranges():
    # jitter off so the exponential curve itself is deterministic and checkable
    policy = RetryPolicy(base_delay=1.0, max_delay=60.0, jitter=False)

    assert policy.get_delay(0) == 1.0
    assert policy.get_delay(1) == 2.0
    assert policy.get_delay(2) == 4.0
    assert policy.get_delay(3) == 8.0
    assert policy.get_delay(4) == 16.0


def test_max_delay_caps_and_jitter_stays_within_range():
    policy = RetryPolicy(base_delay=1.0, max_delay=5.0, jitter=True)

    # With jitter on, only assert the delay lands in a valid range —
    # never compare one random draw against another.
    for retry_count in range(1, 10):
        delay = policy.get_delay(retry_count)
        assert 0 <= delay <= 5.0

    # A high retry_count would blow well past max_delay without capping.
    uncapped = RetryPolicy(base_delay=1.0, max_delay=5.0, jitter=False)
    assert uncapped.get_delay(10) == 5.0
