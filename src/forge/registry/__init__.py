from collections.abc import Callable


class TaskRegistry:
    def __init__(self):
        self._tasks: dict[str, Callable] = {}

    def register(self, name: str | None = None):
        def decorator(fn: Callable) -> Callable:
            task_name = name or fn.__name__
            self._tasks[task_name] = fn
            return fn
        return decorator

    def get(self, name: str) -> Callable:
        if name not in self._tasks:
            raise KeyError(
                f"No task registered with name '{name}'. "
                f"Available tasks: {list(self._tasks.keys())}"
            )
        return self._tasks[name]

    def list_tasks(self) -> list[str]:
        return list(self._tasks.keys())


registry = TaskRegistry()
