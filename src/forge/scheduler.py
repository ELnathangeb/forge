"""Queue scheduling helpers for inspecting Forge queue state."""

from .broker import RedisBroker
from .dlq import DeadLetterQueue


class PriorityScheduler:
    def __init__(self, broker: RedisBroker):
        self.broker = broker
        self.dlq = DeadLetterQueue(broker)

    async def get_queue_stats(self) -> dict:
        priority_count = await self.broker.priority_size()
        normal_count = await self.broker.queue_size()
        dlq_count = await self.dlq.size()

        return {
            "priority_count": priority_count,
            "normal_count": normal_count,
            "dlq_count": dlq_count,
            "total_pending": priority_count + normal_count,
        }