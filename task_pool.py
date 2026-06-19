#!/usr/bin/env python3
import asyncio
import hashlib
import json
import sqlite3
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Optional


class Status(str, Enum):
    NOT_START = "not_start"
    PENDING = "pending"
    COMMITTED = "committed"
    FAILED = "failed"

    def to_dict(self):
        return self.value

    def __str__(self):
        return self.value


@dataclass(frozen=True)
class Task:
    key: str
    payload: Any
    status: Status
    attempts: int = 0
    created_at: float = 0
    updated_at: float = 0
    leased_at: Optional[float] = None
    available_at: float = 0
    last_error: Optional[str] = None

    def to_dict(self):
        return {
            "key": self.key,
            "payload": self.payload,
            "status": self.status.value,
            "attempts": self.attempts,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "leased_at": self.leased_at,
            "available_at": self.available_at,
            "last_error": self.last_error,
        }

    @staticmethod
    def from_row(row):
        return Task(
            key=row["key"],
            payload=json.loads(row["payload_json"]),
            status=Status(row["status"]),
            attempts=row["attempts"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            leased_at=row["leased_at"],
            available_at=row["available_at"],
            last_error=row["last_error"],
        )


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
    def attempts(self):
        return self._task.attempts

    @property
    def closed(self):
        return self._closed

    def done(self):
        self._pool.commit(self.key)
        self._closed = True

    commit = done

    def rollback(self):
        self._pool.rollback(self.key)
        self._closed = True

    def fail(self, error=None):
        self._pool._mark_failed(self.key, error)
        self._closed = True

    def retry(self, error=None, delay_seconds=None):
        self._pool._mark_retry(self.key, error, delay_seconds)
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
            self.task.done()
        else:
            self.pool._handle_failure(self.task.key, exc_type, exc_val)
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
            await asyncio.to_thread(self.task.done)
        else:
            await asyncio.to_thread(
                self.pool._handle_failure,
                self.task.key,
                exc_type,
                exc_val,
            )
        return False


class TaskPool:
    def __init__(
        self,
        db_path,
        *,
        unique_payload=True,
        max_retries=None,
        retry_delay_seconds=0,
        lease_timeout_seconds=None,
    ):
        if max_retries is not None and max_retries < 0:
            raise ValueError("max_retries must be None or >= 0")
        if retry_delay_seconds < 0:
            raise ValueError("retry_delay_seconds must be >= 0")
        if lease_timeout_seconds is not None and lease_timeout_seconds < 0:
            raise ValueError("lease_timeout_seconds must be None or >= 0")

        self.db_path = str(db_path)
        self.unique_payload = unique_payload
        self.max_retries = max_retries
        self.retry_delay_seconds = retry_delay_seconds
        self.lease_timeout_seconds = lease_timeout_seconds
        self._init_db()

    def append(self, payload, key=None, override=False, unique_payload=None):
        if unique_payload is None:
            unique_payload = self.unique_payload

        payload_json = self._encode_payload(payload)
        if key is None:
            key = self._make_key(payload_json, unique_payload)

        now = self._now()
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if override:
                conn.execute(
                    """
                    INSERT INTO tasks (
                        key, payload_json, status, attempts, created_at,
                        updated_at, leased_at, available_at, last_error
                    )
                    VALUES (?, ?, ?, 0, ?, ?, NULL, ?, NULL)
                    ON CONFLICT(key) DO UPDATE SET
                        payload_json = excluded.payload_json,
                        status = excluded.status,
                        attempts = 0,
                        updated_at = excluded.updated_at,
                        leased_at = NULL,
                        available_at = excluded.available_at,
                        last_error = NULL
                    """,
                    (
                        key,
                        payload_json,
                        Status.NOT_START.value,
                        now,
                        now,
                        now,
                    ),
                )
            else:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO tasks (
                        key, payload_json, status, attempts, created_at,
                        updated_at, leased_at, available_at, last_error
                    )
                    VALUES (?, ?, ?, 0, ?, ?, NULL, ?, NULL)
                    """,
                    (
                        key,
                        payload_json,
                        Status.NOT_START.value,
                        now,
                        now,
                        now,
                    ),
                )
            conn.commit()
        return key

    def acquire(self):
        if self.lease_timeout_seconds is not None:
            self.reset_stale(self.lease_timeout_seconds)

        now = self._now()
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                """
                SELECT * FROM tasks
                WHERE status = ? AND available_at <= ?
                ORDER BY created_at, key
                LIMIT 1
                """,
                (Status.NOT_START.value, now),
            ).fetchone()
            if row is None:
                conn.commit()
                return None

            conn.execute(
                """
                UPDATE tasks
                SET status = ?, leased_at = ?, updated_at = ?
                WHERE key = ?
                """,
                (Status.PENDING.value, now, now, row["key"]),
            )
            updated = conn.execute(
                "SELECT * FROM tasks WHERE key = ?",
                (row["key"],),
            ).fetchone()
            conn.commit()
        return Task.from_row(updated)

    def lease(self):
        return _LeaseContext(self)

    def alease(self):
        return _AsyncLeaseContext(self)

    def commit(self, key):
        now = self._now()
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = self._ensure_exists(conn, key)
            if row["status"] != Status.PENDING.value:
                raise ValueError(
                    f"task {key} is {row['status']}, expected {Status.PENDING.value}"
                )
            conn.execute(
                """
                UPDATE tasks
                SET status = ?, updated_at = ?, leased_at = NULL
                WHERE key = ? AND status = ?
                """,
                (
                    Status.COMMITTED.value,
                    now,
                    key,
                    Status.PENDING.value,
                ),
            )
            conn.commit()

    def rollback(self, key):
        now = self._now()
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            self._ensure_exists(conn, key)
            conn.execute(
                """
                UPDATE tasks
                SET status = ?, updated_at = ?, leased_at = NULL,
                    available_at = ?
                WHERE key = ?
                """,
                (Status.NOT_START.value, now, now, key),
            )
            conn.commit()

    def reset(self):
        now = self._now()
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                UPDATE tasks
                SET status = ?, attempts = 0, updated_at = ?,
                    leased_at = NULL, available_at = ?, last_error = NULL
                """,
                (Status.NOT_START.value, now, now),
            )
            changed = conn.total_changes
            conn.commit()
        return changed

    def reset_stale(self, age_seconds):
        if age_seconds < 0:
            raise ValueError("age_seconds must be >= 0")
        now = self._now()
        cutoff = now - age_seconds
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = ?, updated_at = ?, leased_at = NULL,
                    available_at = ?
                WHERE status = ? AND leased_at IS NOT NULL AND leased_at <= ?
                """,
                (
                    Status.NOT_START.value,
                    now,
                    now,
                    Status.PENDING.value,
                    cutoff,
                ),
            )
            conn.commit()
        return cur.rowcount

    def count(self, status=None):
        status_value = self._status_value(status)
        with self._connection() as conn:
            if status_value is None:
                row = conn.execute("SELECT COUNT(*) AS count FROM tasks").fetchone()
            else:
                row = conn.execute(
                    "SELECT COUNT(*) AS count FROM tasks WHERE status = ?",
                    (status_value,),
                ).fetchone()
        return row["count"]

    def get_all(self, status=None):
        status_value = self._status_value(status)
        with self._connection() as conn:
            if status_value is None:
                rows = conn.execute(
                    "SELECT * FROM tasks ORDER BY created_at, key"
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM tasks
                    WHERE status = ?
                    ORDER BY created_at, key
                    """,
                    (status_value,),
                ).fetchall()
        return [Task.from_row(row) for row in rows]

    def for_each(self, action: Callable[[Any], Any], *, stop_on_error=True):
        while True:
            try:
                with self.lease() as task:
                    if task is None:
                        break
                    action(task.payload)
            except Exception:
                if stop_on_error:
                    raise

    def map(self, action: Callable[[Any], Any], *, stop_on_error=True):
        results = []
        while True:
            try:
                with self.lease() as task:
                    if task is None:
                        break
                    results.append(action(task.payload))
            except Exception:
                if stop_on_error:
                    raise
        return results

    def _handle_failure(self, key, exc_type, exc_val):
        error = self._format_error(exc_type, exc_val)
        attempts = self._attempts_for(key) + 1
        if self.max_retries is not None and attempts <= self.max_retries:
            self._mark_retry(key, error, self.retry_delay_seconds, attempts)
        else:
            self._mark_failed(key, error, attempts)

    def _mark_retry(self, key, error=None, delay_seconds=None, attempts=None):
        if delay_seconds is None:
            delay_seconds = self.retry_delay_seconds
        if delay_seconds < 0:
            raise ValueError("delay_seconds must be >= 0")
        if attempts is None:
            attempts = self._attempts_for(key) + 1

        now = self._now()
        available_at = now + delay_seconds
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            self._ensure_exists(conn, key)
            conn.execute(
                """
                UPDATE tasks
                SET status = ?, attempts = ?, updated_at = ?,
                    leased_at = NULL, available_at = ?, last_error = ?
                WHERE key = ?
                """,
                (
                    Status.NOT_START.value,
                    attempts,
                    now,
                    available_at,
                    self._error_text(error),
                    key,
                ),
            )
            conn.commit()

    def _mark_failed(self, key, error=None, attempts=None):
        if attempts is None:
            attempts = self._attempts_for(key) + 1
        now = self._now()
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            self._ensure_exists(conn, key)
            conn.execute(
                """
                UPDATE tasks
                SET status = ?, attempts = ?, updated_at = ?,
                    leased_at = NULL, last_error = ?
                WHERE key = ?
                """,
                (
                    Status.FAILED.value,
                    attempts,
                    now,
                    self._error_text(error),
                    key,
                ),
            )
            conn.commit()

    def _attempts_for(self, key):
        with self._connection() as conn:
            row = self._ensure_exists(conn, key)
        return row["attempts"]

    def _ensure_exists(self, conn, key):
        row = conn.execute(
            "SELECT * FROM tasks WHERE key = ?",
            (key,),
        ).fetchone()
        if row is None:
            raise KeyError(key)
        return row

    def _init_db(self):
        with self._connection() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA busy_timeout=30000")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    key TEXT PRIMARY KEY,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    leased_at REAL,
                    available_at REAL NOT NULL,
                    last_error TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_tasks_claim
                ON tasks(status, available_at, created_at, key)
                """
            )
            conn.commit()

    @contextmanager
    def _connection(self):
        conn = sqlite3.connect(
            self.db_path,
            timeout=30,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA busy_timeout=30000")
            yield conn
        finally:
            conn.close()

    @staticmethod
    def _encode_payload(payload):
        try:
            return json.dumps(
                payload,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            )
        except (TypeError, ValueError) as exc:
            raise TypeError("payload must be JSON-serializable") from exc

    @staticmethod
    def _make_key(payload_json, unique_payload):
        seed = payload_json
        if not unique_payload:
            seed = f"{payload_json}:{uuid.uuid4().hex}"
        return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:12]

    @staticmethod
    def _status_value(status):
        if status is None:
            return None
        if isinstance(status, Status):
            return status.value
        if isinstance(status, str):
            if status in Status._value2member_map_:
                return status
            name = status.upper()
            if name in Status.__members__:
                return Status[name].value
        raise ValueError(f"invalid status {status}")

    @staticmethod
    def _now():
        return time.time()

    @staticmethod
    def _format_error(exc_type, exc_val):
        name = exc_type.__name__
        msg = str(exc_val)
        if msg:
            return f"{name}: {msg}"
        return name

    @staticmethod
    def _error_text(error):
        if error is None:
            return None
        if isinstance(error, BaseException):
            return f"{error.__class__.__name__}: {error}"
        return str(error)


__all__ = ["TaskPool", "Status", "Task", "LeasedTask"]
