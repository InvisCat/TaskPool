import hashlib
import json
import os
import tempfile
import time
from contextlib import contextmanager

import fcntl

from task_pool.models import Status, TaskRecord


class SourceBackedStore:
    _STATE_VERSION = 1

    def __init__(self, path=None, *, state_path=None):
        if path is None and state_path is None:
            raise ValueError("path or state_path is required")
        self.path = None if path is None else str(path)
        self.state_path = str(
            state_path if state_path is not None else f"{self.path}.task_pool.json"
        )
        self.lock_path = f"{self.state_path}.lock"
        self._payloads = {}
        self._order = []

    def add(self, record: TaskRecord, *, override: bool) -> str:
        raise TypeError("cannot append to a source-backed task pool")

    def claim_next(self, *, now: float):
        with self._locked_state() as state:
            tasks = state["tasks"]
            for key in self._order:
                item = tasks[key]
                if item["status"] == Status.NOT_START.value:
                    item["status"] = Status.PENDING.value
                    item["leased_at"] = now
                    item["updated_at"] = now
                    return self._record(key, item)
        return None

    def mark_done(self, key: str, *, now: float) -> None:
        with self._locked_state() as state:
            item = self._get_item(state, key)
            self._require_status(item, key, Status.PENDING)
            item["status"] = Status.COMMITTED.value
            item["updated_at"] = now
            item["leased_at"] = None

    def rollback(self, key: str, *, now: float) -> None:
        with self._locked_state() as state:
            item = self._get_item(state, key)
            item["status"] = Status.NOT_START.value
            item["updated_at"] = now
            item["leased_at"] = None

    def reset(self, *, now: float) -> int:
        with self._locked_state() as state:
            tasks = state["tasks"]
            for key in self._order:
                item = tasks[key]
                item["status"] = Status.NOT_START.value
                item["updated_at"] = now
                item["leased_at"] = None
            return len(self._order)

    def reset_pending(self, *, now: float) -> int:
        count = 0
        with self._locked_state() as state:
            tasks = state["tasks"]
            for key in self._order:
                item = tasks[key]
                if item["status"] == Status.PENDING.value:
                    item["status"] = Status.NOT_START.value
                    item["updated_at"] = now
                    item["leased_at"] = None
                    count += 1
        return count

    def reset_pending_older_than(self, *, cutoff: float, now: float) -> int:
        count = 0
        with self._locked_state() as state:
            tasks = state["tasks"]
            for key in self._order:
                item = tasks[key]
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
        with self._locked_state(write=False) as state:
            return self._record(key, self._get_item(state, key))

    def count(self, status=None) -> int:
        with self._locked_state(write=False) as state:
            tasks = state["tasks"]
            if status is None:
                return len(self._order)
            return sum(
                1
                for key in self._order
                if tasks[key]["status"] == status.value
            )

    def list(self, status=None) -> list[TaskRecord]:
        with self._locked_state(write=False) as state:
            tasks = state["tasks"]
            return [
                self._record(key, tasks[key])
                for key in self._order
                if status is None or tasks[key]["status"] == status.value
            ]

    def _sync_payloads(self, payloads):
        payload_data_by_key = {}
        order = []
        for payload in payloads:
            try:
                payload_data = json.dumps(
                    payload,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                )
            except (TypeError, ValueError) as exc:
                raise TypeError("payload must be JSON-serializable") from exc
            key = self._make_source_key(payload_data)
            previous = payload_data_by_key.get(key)
            if previous is None:
                payload_data_by_key[key] = payload_data
                order.append(key)
            elif previous != payload_data:
                raise ValueError(f"task key collision for {key}")

        self._payloads = payload_data_by_key
        self._order = order
        now = time.time()
        with self._locked_state() as state:
            tasks = state["tasks"]
            current_keys = set(order)
            for key in list(tasks):
                if key not in current_keys:
                    del tasks[key]
            for key in order:
                if key not in tasks:
                    tasks[key] = {
                        "status": Status.NOT_START.value,
                        "created_at": now,
                        "updated_at": now,
                        "leased_at": None,
                    }

    def _record(self, key, item):
        try:
            payload_data = self._payloads[key]
        except KeyError:
            raise KeyError(key) from None
        return TaskRecord(
            key=key,
            payload_data=payload_data,
            status=Status(item["status"]),
            created_at=item["created_at"],
            updated_at=item["updated_at"],
            leased_at=item["leased_at"],
        )

    @staticmethod
    def _make_source_key(payload_data):
        return hashlib.sha256(payload_data.encode("utf-8")).hexdigest()[:12]

    @contextmanager
    def _locked_state(self, write=True):
        directory = os.path.dirname(os.path.abspath(self.state_path))
        os.makedirs(directory, exist_ok=True)
        with open(self.lock_path, "a+") as lock:
            fcntl.lockf(lock, fcntl.LOCK_EX)
            state = self._read_state()
            try:
                yield state
            finally:
                if write:
                    self._write_state(state)
                fcntl.lockf(lock, fcntl.LOCK_UN)

    def _read_state(self):
        if not os.path.exists(self.state_path):
            return {"version": self._STATE_VERSION, "tasks": {}}
        with open(self.state_path, "r", encoding="utf-8") as f:
            state = json.load(f)
        if state == {}:
            return {"version": self._STATE_VERSION, "tasks": {}}
        if (
            not isinstance(state, dict)
            or state.get("version") != self._STATE_VERSION
            or not isinstance(state.get("tasks"), dict)
        ):
            raise ValueError(
                f"incompatible source state file {self.state_path}; remove it to rebuild"
            )
        return state

    def _write_state(self, state):
        directory = os.path.dirname(os.path.abspath(self.state_path))
        fd, tmp_path = tempfile.mkstemp(
            prefix=".task_pool.",
            suffix=".tmp",
            dir=directory,
            text=True,
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(state, f, ensure_ascii=False, sort_keys=True)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, self.state_path)
        except Exception:
            try:
                os.unlink(tmp_path)
            except FileNotFoundError:
                pass
            raise

    @staticmethod
    def _get_item(state, key):
        try:
            return state["tasks"][key]
        except KeyError:
            raise KeyError(key) from None

    @staticmethod
    def _require_status(item, key, status):
        if item["status"] != status.value:
            raise ValueError(
                f"task {key} is {item['status']}, expected {status.value}"
            )
