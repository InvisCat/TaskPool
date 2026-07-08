import asyncio
import hashlib
import os
import time
import uuid
from typing import Any, Callable, Optional

from task_pool.codecs import JsonPayloadCodec
from task_pool.models import Status, Task, TaskRecord
from task_pool.stores.base import TaskStore
from task_pool.stores.json_file import JSONFileStore


class LeasedTask:
    def __init__(self, pool, task: Task):
        self._pool = pool
        self._task = task
        self._closed = False

    @property
    def key(self):
        return self._task.key

    @property
    def payload(self):
        return self._task.payload

    @property
    def status(self):
        return self._task.status

    @property
    def closed(self):
        return self._closed

    def commit(self):
        self._pool.commit(self.key)
        self._closed = True

    def rollback(self):
        self._pool.rollback(self.key)
        self._closed = True

    def to_task(self):
        return self._task


class _LeaseContext:
    def __init__(self, pool):
        self.pool = pool
        self.task = None

    def __enter__(self):
        task = self.pool.acquire()
        if task is None:
            return None
        self.task = LeasedTask(self.pool, task)
        return self.task

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.task is None or self.task.closed:
            return False
        if exc_type is None:
            self.task.commit()
        else:
            self.task.rollback()
        return False


class _AsyncLeaseContext:
    def __init__(self, pool):
        self.pool = pool
        self.task = None

    async def __aenter__(self):
        task = await asyncio.to_thread(self.pool.acquire)
        if task is None:
            return None
        self.task = LeasedTask(self.pool, task)
        return self.task

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.task is None or self.task.closed:
            return False
        if exc_type is None:
            await asyncio.to_thread(self.task.commit)
        else:
            await asyncio.to_thread(self.task.rollback)
        return False


class TaskPool:
    def __init__(
        self,
        store: Optional[TaskStore] = None,
        *,
        unique_payload=True,
        payload_codec=None,
    ):
        if store is None:
            self.store = JSONFileStore()
        elif isinstance(store, (str, os.PathLike)):
            self.store = self._store_from_path(store)
        else:
            self.store = store
        self.unique_payload = unique_payload
        self.payload_codec = payload_codec or JsonPayloadCodec()

    @classmethod
    def json(cls, path="task_pool.json", **kwargs):
        return cls(JSONFileStore(path), **kwargs)

    @classmethod
    def sqlite(cls, path="task_pool.db", **kwargs):
        from task_pool.stores.sqlite import SQLiteStore

        return cls(SQLiteStore(path), **kwargs)

    @classmethod
    def csv(
        cls,
        path,
        *,
        has_header=True,
        state_path=None,
        encoding="utf-8",
        **kwargs,
    ):
        from task_pool.stores.csv_file import CSVRowStore

        return cls(
            CSVRowStore(
                path,
                has_header=has_header,
                state_path=state_path,
                encoding=encoding,
            ),
            **kwargs,
        )

    @classmethod
    def tsv(
        cls,
        path,
        *,
        has_header=True,
        state_path=None,
        encoding="utf-8",
        **kwargs,
    ):
        from task_pool.stores.csv_file import CSVRowStore

        return cls(
            CSVRowStore(
                path,
                delimiter="\t",
                has_header=has_header,
                state_path=state_path,
                encoding=encoding,
            ),
            **kwargs,
        )

    @classmethod
    def text(
        cls,
        path,
        *,
        state_path=None,
        encoding="utf-8",
        skip_blank=True,
        **kwargs,
    ):
        from task_pool.stores.text_file import TextLineStore

        return cls(
            TextLineStore(
                path,
                state_path=state_path,
                encoding=encoding,
                skip_blank=skip_blank,
            ),
            **kwargs,
        )

    @classmethod
    def from_iterable(cls, iterable, name=None, *, state_path=None):
        from task_pool.stores.iterable import IterableStore

        resolved_state_path = cls._iterable_state_path(name, state_path)
        return cls(IterableStore(iterable, state_path=resolved_state_path))

    def append(self, payload, key=None, override=False, unique_payload=None):
        if unique_payload is None:
            unique_payload = self.unique_payload

        payload_data = self.payload_codec.encode(payload)
        if key is None:
            key = self._make_key(payload_data, unique_payload)

        now = self._now()
        record = TaskRecord(
            key=key,
            payload_data=payload_data,
            status=Status.NOT_START,
            created_at=now,
            updated_at=now,
            leased_at=None,
        )
        return self.store.add(record, override=override)

    def acquire(self):
        record = self.store.claim_next(now=self._now())
        if record is None:
            return None
        return self._task_from_record(record)

    def lease(self):
        return _LeaseContext(self)

    def alease(self):
        return _AsyncLeaseContext(self)

    def __iter__(self):
        for task in self.iter_with_metadata():
            yield task.payload

    def iter_with_metadata(self):
        while True:
            with self.lease() as task:
                if task is None:
                    break
                yield task

    def commit(self, key):
        self.store.mark_done(key, now=self._now())

    def rollback(self, key):
        self.store.rollback(key, now=self._now())

    def reset(self):
        return self.store.reset(now=self._now())

    def reset_pending(self):
        return self.store.reset_pending(now=self._now())

    def reset_pending_older_than(self, age_seconds):
        if age_seconds < 0:
            raise ValueError("age_seconds must be >= 0")
        now = self._now()
        return self.store.reset_pending_older_than(
            cutoff=now - age_seconds,
            now=now,
        )

    def count(self, status=None):
        return self.store.count(self._status_value(status))

    def stats(self):
        counts = {status.value: self.count(status) for status in Status}
        return {"total": self.count(), **counts}

    def get_all(self, status=None):
        return [
            self._task_from_record(record)
            for record in self.store.list(self._status_value(status))
        ]

    def for_each(self, action: Callable[[Any], Any]):
        while True:
            with self.lease() as task:
                if task is None:
                    break
                action(task.payload)

    def map(self, action: Callable[[Any], Any]):
        results = []
        while True:
            with self.lease() as task:
                if task is None:
                    break
                results.append(action(task.payload))
        return results

    def _task_from_record(self, record):
        return Task(
            key=record.key,
            payload=self.payload_codec.decode(record.payload_data),
            status=record.status,
            created_at=record.created_at,
            updated_at=record.updated_at,
            leased_at=record.leased_at,
        )

    @staticmethod
    def _make_key(payload_data, unique_payload):
        seed = payload_data
        if not unique_payload:
            seed = f"{payload_data}:{uuid.uuid4().hex}"
        return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:12]

    @staticmethod
    def _store_from_path(path):
        suffix = os.fspath(path).lower().rsplit(".", 1)
        if len(suffix) == 1:
            raise ValueError("store path must have a supported suffix")
        suffix = "." + suffix[1]

        if suffix == ".json":
            return JSONFileStore(path)
        if suffix in {".sqlite", ".sqlite3", ".db"}:
            from task_pool.stores.sqlite import SQLiteStore

            return SQLiteStore(path)
        if suffix == ".csv":
            from task_pool.stores.csv_file import CSVRowStore

            return CSVRowStore(path)
        if suffix == ".tsv":
            from task_pool.stores.csv_file import CSVRowStore

            return CSVRowStore(path, delimiter="\t")
        if suffix == ".txt":
            from task_pool.stores.text_file import TextLineStore

            return TextLineStore(path)
        raise ValueError(f"unsupported store suffix {suffix}")

    @staticmethod
    def _iterable_state_path(name, state_path):
        if name is None and state_path is None:
            raise ValueError("name or state_path is required")
        if name is not None and state_path is not None:
            raise ValueError("name and state_path cannot be used together")

        if state_path is not None:
            path = os.fspath(state_path)
            if not path:
                raise ValueError("state_path must not be empty")
            return path

        if not isinstance(name, str):
            raise TypeError("name must be a string")
        if not name or name in {".", ".."} or "/" in name or "\\" in name:
            raise ValueError("name must be a non-empty file name")
        return os.path.join(".task_pool", f"{name}.json")

    @staticmethod
    def _status_value(status):
        if status is None:
            return None
        if isinstance(status, Status):
            return status
        if isinstance(status, str):
            if status in Status._value2member_map_:
                return Status(status)
            name = status.upper()
            if name in Status.__members__:
                return Status[name]
        raise ValueError(f"invalid status {status}")

    @staticmethod
    def _now():
        return time.time()


def checkpoint(iterable, name=None, *, state_path=None):
    return TaskPool.from_iterable(
        iterable,
        name,
        state_path=state_path,
    )
