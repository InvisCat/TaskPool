import asyncio
import multiprocessing
import os
import sys
import tempfile
import time
import unittest


sys.path.insert(0, os.path.dirname(__file__))

from sqlite_task_pool import Status, TaskPool


def consume_tasks(db_path, seen_dir):
    pool = TaskPool(db_path)
    while True:
        with pool.lease() as task:
            if task is None:
                break
            with open(os.path.join(seen_dir, task.key), "x") as f:
                f.write(task.key)
            time.sleep(0.001)


class SqliteTaskPoolTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "pool.db")

    def tearDown(self):
        self.tmp.cleanup()

    def test_append_count_and_get_all(self):
        pool = TaskPool(self.db_path)
        key1 = pool.append({"url": "https://example.com/a"})
        key2 = pool.append({"url": "https://example.com/b"})

        self.assertNotEqual(key1, key2)
        self.assertEqual(pool.count(), 2)
        self.assertEqual(pool.count(Status.NOT_START), 2)
        self.assertEqual(pool.count("not_start"), 2)

        tasks = pool.get_all()
        self.assertEqual([task.key for task in tasks], [key1, key2])
        self.assertEqual(tasks[0].payload, {"url": "https://example.com/a"})
        self.assertEqual(tasks[0].status, Status.NOT_START)

    def test_duplicate_payload_is_skipped_by_default(self):
        pool = TaskPool(self.db_path)
        key1 = pool.append({"a": 1, "b": 2})
        key2 = pool.append({"b": 2, "a": 1})

        self.assertEqual(key1, key2)
        self.assertEqual(pool.count(), 1)

    def test_unique_payload_can_be_disabled(self):
        pool = TaskPool(self.db_path, unique_payload=False)
        key1 = pool.append({"a": 1})
        key2 = pool.append({"a": 1})

        self.assertNotEqual(key1, key2)
        self.assertEqual(pool.count(), 2)

    def test_lease_auto_commits_on_success(self):
        pool = TaskPool(self.db_path)
        pool.append("hello")

        with pool.lease() as task:
            self.assertIsNotNone(task)
            self.assertEqual(task.payload, "hello")
            self.assertEqual(task.status, Status.PENDING)

        self.assertEqual(pool.count(Status.COMMITTED), 1)
        self.assertIsNone(pool.acquire())

    def test_lease_marks_failed_on_exception_by_default(self):
        pool = TaskPool(self.db_path)
        pool.append("hello")

        with self.assertRaises(RuntimeError):
            with pool.lease() as task:
                self.assertEqual(task.payload, "hello")
                raise RuntimeError("boom")

        self.assertEqual(pool.count(Status.FAILED), 1)
        failed = pool.get_all(Status.FAILED)[0]
        self.assertEqual(failed.attempts, 1)
        self.assertIn("RuntimeError: boom", failed.last_error)

    def test_max_retries_requeues_then_fails(self):
        pool = TaskPool(self.db_path, max_retries=1)
        pool.append("hello")

        with self.assertRaises(ValueError):
            with pool.lease():
                raise ValueError("first")

        self.assertEqual(pool.count(Status.NOT_START), 1)
        retry_task = pool.get_all(Status.NOT_START)[0]
        self.assertEqual(retry_task.attempts, 1)

        with self.assertRaises(ValueError):
            with pool.lease():
                raise ValueError("second")

        self.assertEqual(pool.count(Status.FAILED), 1)
        failed = pool.get_all(Status.FAILED)[0]
        self.assertEqual(failed.attempts, 2)
        self.assertIn("ValueError: second", failed.last_error)

    def test_rollback_reset_and_reset_stale(self):
        pool = TaskPool(self.db_path)
        pool.append("hello")
        pool.append("world")

        task = pool.acquire()
        self.assertEqual(pool.count(Status.PENDING), 1)
        pool.rollback(task.key)
        self.assertEqual(pool.count(Status.NOT_START), 2)

        with pool.lease():
            pass
        self.assertEqual(pool.count(Status.COMMITTED), 1)

        pool.reset()
        self.assertEqual(pool.count(Status.NOT_START), 2)

        stale = pool.acquire()
        self.assertEqual(stale.status, Status.PENDING)
        self.assertEqual(pool.reset_stale(0), 1)
        self.assertEqual(pool.count(Status.NOT_START), 2)

    def test_for_each_and_map(self):
        pool = TaskPool(self.db_path)
        for item in [1, 2, 3]:
            pool.append(item)

        seen = []
        pool.for_each(seen.append)

        self.assertEqual(seen, [1, 2, 3])
        self.assertEqual(pool.count(Status.COMMITTED), 3)

        map_db = os.path.join(self.tmp.name, "map.db")
        map_pool = TaskPool(map_db)
        for item in [1, 2, 3]:
            map_pool.append(item)

        self.assertEqual(map_pool.map(lambda x: x * 2), [2, 4, 6])
        self.assertEqual(map_pool.count(Status.COMMITTED), 3)

    def test_for_each_can_continue_after_error(self):
        pool = TaskPool(self.db_path)
        for item in ["ok1", "bad", "ok2"]:
            pool.append(item)

        seen = []

        def action(payload):
            if payload == "bad":
                raise RuntimeError("bad item")
            seen.append(payload)

        pool.for_each(action, stop_on_error=False)

        self.assertEqual(seen, ["ok1", "ok2"])
        self.assertEqual(pool.count(Status.COMMITTED), 2)
        self.assertEqual(pool.count(Status.FAILED), 1)

    def test_async_lease_success_and_failure(self):
        async def run():
            pool = TaskPool(self.db_path)
            pool.append("ok")
            async with pool.alease() as task:
                self.assertEqual(task.payload, "ok")

            self.assertEqual(pool.count(Status.COMMITTED), 1)

            pool.append("bad")
            with self.assertRaises(RuntimeError):
                async with pool.alease() as task:
                    self.assertEqual(task.payload, "bad")
                    raise RuntimeError("async boom")

            self.assertEqual(pool.count(Status.FAILED), 1)

        asyncio.run(run())

    def test_payload_must_be_json_serializable(self):
        pool = TaskPool(self.db_path)

        with self.assertRaisesRegex(TypeError, "JSON-serializable"):
            pool.append({"bad": {1, 2, 3}})

    def test_multiprocessing_consumes_each_task_once(self):
        if "fork" not in multiprocessing.get_all_start_methods():
            self.skipTest("multiprocessing fork is not available")

        task_count = 80
        process_count = 6
        pool = TaskPool(self.db_path)
        for i in range(task_count):
            pool.append({"task": i})

        seen_dir = os.path.join(self.tmp.name, "seen")
        os.mkdir(seen_dir)
        ctx = multiprocessing.get_context("fork")
        processes = [
            ctx.Process(
                target=consume_tasks,
                args=(self.db_path, seen_dir),
            )
            for _ in range(process_count)
        ]

        for process in processes:
            process.start()
        for process in processes:
            process.join()

        self.assertTrue(
            all(process.exitcode == 0 for process in processes),
            [process.exitcode for process in processes],
        )
        seen_keys = os.listdir(seen_dir)

        self.assertEqual(len(seen_keys), task_count)
        self.assertEqual(len(set(seen_keys)), task_count)
        self.assertEqual(pool.count(Status.COMMITTED), task_count)


if __name__ == "__main__":
    unittest.main()
