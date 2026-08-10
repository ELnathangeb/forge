import json
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any
from uuid import uuid4


class JobStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    DEAD = "dead"


class Priority(Enum):
    HIGH = 1
    NORMAL = 5
    LOW = 10


@dataclass
class Job:
    id: str = field(default_factory=lambda: str(uuid4()))
    task_name: str = ""
    args: list[Any] = field(default_factory=list)
    kwargs: dict[str, Any] = field(default_factory=dict)
    status: JobStatus = JobStatus.PENDING
    priority: Priority = Priority.NORMAL
    retry_count: int = 0
    max_retries: int = 3
    idempotency_key: str | None = None
    created_at: datetime = field(default_factory=datetime.utcnow)
    error: str | None = None

    def to_json(self) -> str:
        """
        Serialize to a Redis-storable JSON payload. Enum fields (status,
        priority) are stored by their `.value`, not their `default=str`
        repr, so `from_json` can round-trip them back into real Enum
        members instead of leaving them as plain strings.
        """
        payload = dict(self.__dict__)
        payload["status"] = self.status.value
        payload["priority"] = self.priority.value
        return json.dumps(payload, default=str)

    @classmethod
    def from_json(cls, payload) -> "Job":
        data = json.loads(payload)
        data["status"] = JobStatus(data["status"])
        data["priority"] = Priority(data["priority"])
        return cls(**data)