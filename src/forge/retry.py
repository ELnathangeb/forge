"""Retry/backoff policy used by Worker when a job fails."""

import random
from dataclasses import dataclass


@dataclass
class RetryPolicy:
    max_retries: int = 3
    base_delay: float = 1.0
    max_delay: float = 60.0
    jitter: bool = True

    def should_retry(
        self,
        retry_count: int,
        max_retries: int | None = None,
    ) -> bool:
        retry_limit = self.max_retries if max_retries is None else max_retries
        return retry_count < retry_limit

    def get_delay(self, retry_count: int) -> float:
        delay = min(
            self.base_delay * (2 ** retry_count),
            self.max_delay,
        )

        if self.jitter:
            return random.uniform(0, delay)

        return delay


default_policy = RetryPolicy()