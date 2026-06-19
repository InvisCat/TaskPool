from typing import Optional, Protocol

from task_pool.models import Status, TaskRecord


class TaskStore(Protocol):
    def add(self, record: TaskRecord, *, override: bool) -> str:
        ...

    def claim_next(self, *, now: float) -> Optional[TaskRecord]:
        ...

    def mark_done(self, key: str, *, now: float) -> None:
        ...

    def rollback(self, key: str, *, now: float) -> None:
        ...

    def reset(self, *, now: float) -> int:
        ...

    def reset_pending(self, *, now: float) -> int:
        ...

    def reset_pending_older_than(self, *, cutoff: float, now: float) -> int:
        ...

    def get(self, key: str) -> TaskRecord:
        ...

    def count(self, status: Optional[Status] = None) -> int:
        ...

    def list(self, status: Optional[Status] = None) -> list[TaskRecord]:
        ...
