from dataclasses import dataclass
from enum import Enum
from typing import Any, Optional


class Status(str, Enum):
    NOT_START = "not_start"
    PENDING = "pending"
    COMMITTED = "committed"

    def to_dict(self):
        return self.value

    def __str__(self):
        return self.value


@dataclass(frozen=True)
class TaskRecord:
    key: str
    payload_data: str
    status: Status
    created_at: float = 0
    updated_at: float = 0
    leased_at: Optional[float] = None


@dataclass(frozen=True)
class Task:
    key: str
    payload: Any
    status: Status
    created_at: float = 0
    updated_at: float = 0
    leased_at: Optional[float] = None

    def to_dict(self):
        return {
            "key": self.key,
            "payload": self.payload,
            "status": self.status.value,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "leased_at": self.leased_at,
        }
