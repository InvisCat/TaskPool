import sqlite3
from contextlib import contextmanager
from typing import Optional

from task_pool.models import Status, TaskRecord


class SQLiteStore:
    def __init__(self, path="task_pool.db"):
        self.path = str(path)
        self._init_db()

    def add(self, record: TaskRecord, *, override: bool) -> str:
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if override:
                conn.execute(
                    """
                    INSERT INTO tasks (
                        key, payload_data, status, created_at,
                        updated_at, leased_at
                    )
                    VALUES (?, ?, ?, ?, ?, NULL)
                    ON CONFLICT(key) DO UPDATE SET
                        payload_data = excluded.payload_data,
                        status = excluded.status,
                        updated_at = excluded.updated_at,
                        leased_at = NULL
                    """,
                    (
                        record.key,
                        record.payload_data,
                        record.status.value,
                        record.created_at,
                        record.updated_at,
                    ),
                )
            else:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO tasks (
                        key, payload_data, status, created_at,
                        updated_at, leased_at
                    )
                    VALUES (?, ?, ?, ?, ?, NULL)
                    """,
                    (
                        record.key,
                        record.payload_data,
                        record.status.value,
                        record.created_at,
                        record.updated_at,
                    ),
                )
            conn.commit()
        return record.key

    def claim_next(self, *, now: float) -> Optional[TaskRecord]:
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                """
                SELECT * FROM tasks
                WHERE status = ?
                ORDER BY created_at, key
                LIMIT 1
                """,
                (Status.NOT_START.value,),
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
        return self._row_to_record(updated)

    def mark_done(self, key: str, *, now: float) -> None:
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = self._ensure_exists(conn, key)
            self._require_status(row, key, Status.PENDING)
            conn.execute(
                """
                UPDATE tasks
                SET status = ?, updated_at = ?, leased_at = NULL
                WHERE key = ?
                """,
                (Status.COMMITTED.value, now, key),
            )
            conn.commit()

    def rollback(self, key: str, *, now: float) -> None:
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            self._ensure_exists(conn, key)
            conn.execute(
                """
                UPDATE tasks
                SET status = ?, updated_at = ?, leased_at = NULL
                WHERE key = ?
                """,
                (Status.NOT_START.value, now, key),
            )
            conn.commit()

    def reset(self, *, now: float) -> int:
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = ?, updated_at = ?, leased_at = NULL
                """,
                (Status.NOT_START.value, now),
            )
            conn.commit()
        return cur.rowcount

    def reset_pending(self, *, now: float) -> int:
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = ?, updated_at = ?, leased_at = NULL
                WHERE status = ?
                """,
                (
                    Status.NOT_START.value,
                    now,
                    Status.PENDING.value,
                ),
            )
            conn.commit()
        return cur.rowcount

    def reset_pending_older_than(self, *, cutoff: float, now: float) -> int:
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = ?, updated_at = ?, leased_at = NULL
                WHERE status = ? AND leased_at IS NOT NULL AND leased_at <= ?
                """,
                (
                    Status.NOT_START.value,
                    now,
                    Status.PENDING.value,
                    cutoff,
                ),
            )
            conn.commit()
        return cur.rowcount

    def get(self, key: str) -> TaskRecord:
        with self._connection() as conn:
            return self._row_to_record(self._ensure_exists(conn, key))

    def count(self, status: Optional[Status] = None) -> int:
        with self._connection() as conn:
            if status is None:
                row = conn.execute("SELECT COUNT(*) AS count FROM tasks").fetchone()
            else:
                row = conn.execute(
                    "SELECT COUNT(*) AS count FROM tasks WHERE status = ?",
                    (status.value,),
                ).fetchone()
        return row["count"]

    def list(self, status: Optional[Status] = None) -> list[TaskRecord]:
        with self._connection() as conn:
            if status is None:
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
                    (status.value,),
                ).fetchall()
        return [self._row_to_record(row) for row in rows]

    def _init_db(self):
        with self._connection() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA busy_timeout=30000")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    key TEXT PRIMARY KEY,
                    payload_data TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    leased_at REAL
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_tasks_claim
                ON tasks(status, created_at, key)
                """
            )
            conn.commit()

    @contextmanager
    def _connection(self):
        conn = sqlite3.connect(
            self.path,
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
    def _row_to_record(row):
        return TaskRecord(
            key=row["key"],
            payload_data=row["payload_data"],
            status=Status(row["status"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            leased_at=row["leased_at"],
        )

    @staticmethod
    def _ensure_exists(conn, key):
        row = conn.execute(
            "SELECT * FROM tasks WHERE key = ?",
            (key,),
        ).fetchone()
        if row is None:
            raise KeyError(key)
        return row

    @staticmethod
    def _require_status(row, key, status):
        if row["status"] != status.value:
            raise ValueError(
                f"task {key} is {row['status']}, expected {status.value}"
            )
