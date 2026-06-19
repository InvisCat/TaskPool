import json
import os
import tempfile
from contextlib import contextmanager
from typing import Optional

import fcntl

from task_pool.models import Status, TaskRecord


class JSONFileStore:
    def __init__(self, path="task_pool.json"):
        self.path = str(path)
        self.lock_path = f"{self.path}.lock"
        if not os.path.exists(self.path):
            self._write_data({})

    def add(self, record: TaskRecord, *, override: bool) -> str:
        with self._locked_data() as data:
            if override or record.key not in data:
                data[record.key] = self._record_to_dict(record)
        return record.key

    def claim_next(self, *, now: float) -> Optional[TaskRecord]:
        with self._locked_data() as data:
            for key in sorted(
                data,
                key=lambda item: (data[item]["created_at"], item),
            ):
                item = data[key]
                if item["status"] == Status.NOT_START.value:
                    item["status"] = Status.PENDING.value
                    item["leased_at"] = now
                    item["updated_at"] = now
                    return self._dict_to_record(key, item)
        return None

    def mark_done(self, key: str, *, now: float) -> None:
        with self._locked_data() as data:
            item = self._get_item(data, key)
            self._require_status(item, key, Status.PENDING)
            item["status"] = Status.COMMITTED.value
            item["updated_at"] = now
            item["leased_at"] = None

    def rollback(self, key: str, *, now: float) -> None:
        with self._locked_data() as data:
            item = self._get_item(data, key)
            item["status"] = Status.NOT_START.value
            item["updated_at"] = now
            item["leased_at"] = None

    def reset(self, *, now: float) -> int:
        with self._locked_data() as data:
            for item in data.values():
                item["status"] = Status.NOT_START.value
                item["updated_at"] = now
                item["leased_at"] = None
            return len(data)

    def reset_pending(self, *, now: float) -> int:
        count = 0
        with self._locked_data() as data:
            for item in data.values():
                if item["status"] == Status.PENDING.value:
                    item["status"] = Status.NOT_START.value
                    item["updated_at"] = now
                    item["leased_at"] = None
                    count += 1
        return count

    def reset_pending_older_than(self, *, cutoff: float, now: float) -> int:
        count = 0
        with self._locked_data() as data:
            for item in data.values():
                if (
                    item["status"] == Status.PENDING.value
                    and item["leased_at"] is not None
                    and item["leased_at"] <= cutoff
                ):
                    item["status"] = Status.NOT_START.value
                    item["updated_at"] = now
                    item["leased_at"] = None
                    count += 1
        return count

    def get(self, key: str) -> TaskRecord:
        with self._locked_data(write=False) as data:
            return self._dict_to_record(key, self._get_item(data, key))

    def count(self, status: Optional[Status] = None) -> int:
        with self._locked_data(write=False) as data:
            if status is None:
                return len(data)
            return sum(1 for item in data.values() if item["status"] == status.value)

    def list(self, status: Optional[Status] = None) -> list[TaskRecord]:
        with self._locked_data(write=False) as data:
            records = []
            for key in sorted(data, key=lambda item: (data[item]["created_at"], item)):
                item = data[key]
                if status is None or item["status"] == status.value:
                    records.append(self._dict_to_record(key, item))
            return records

    @contextmanager
    def _locked_data(self, write=True):
        os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
        with open(self.lock_path, "a+") as lock:
            fcntl.lockf(lock, fcntl.LOCK_EX)
            data = self._read_data()
            try:
                yield data
            finally:
                if write:
                    self._write_data(data)
                fcntl.lockf(lock, fcntl.LOCK_UN)

    def _read_data(self):
        if not os.path.exists(self.path):
            return {}
        with open(self.path, "r", encoding="utf-8") as f:
            return json.load(f)

    def _write_data(self, data):
        directory = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(directory, exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(
            prefix=".task_pool.",
            suffix=".tmp",
            dir=directory,
            text=True,
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, sort_keys=True)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, self.path)
        except Exception:
            try:
                os.unlink(tmp_path)
            except FileNotFoundError:
                pass
            raise

    @staticmethod
    def _record_to_dict(record):
        return {
            "payload_data": record.payload_data,
            "payload": json.loads(record.payload_data),
            "status": record.status.value,
            "created_at": record.created_at,
            "updated_at": record.updated_at,
            "leased_at": record.leased_at,
        }

    @staticmethod
    def _dict_to_record(key, item):
        payload_data = item.get("payload_data")
        if payload_data is None:
            payload_data = json.dumps(
                item["payload"],
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            )
        return TaskRecord(
            key=key,
            payload_data=payload_data,
            status=Status(item["status"]),
            created_at=item.get("created_at", 0),
            updated_at=item.get("updated_at", 0),
            leased_at=item.get("leased_at"),
        )

    @staticmethod
    def _get_item(data, key):
        try:
            return data[key]
        except KeyError:
            raise KeyError(key) from None

    @staticmethod
    def _require_status(item, key, status):
        if item["status"] != status.value:
            raise ValueError(
                f"task {key} is {item['status']}, expected {status.value}"
            )
