import asyncio
import json
import multiprocessing
import os
import tempfile
import time
import unittest

from task_pool import (
    CSVRowStore,
    JSONFileStore,
    SQLiteStore,
    Status,
    TaskPool,
    TextLineStore,
    checkpoint,
)


def consume_tasks_with_store(store_name, path, seen_dir):
    if store_name == "json":
        store = JSONFileStore(path)
    elif store_name == "sqlite":
        store = SQLiteStore(path)
    else:
        store = TextLineStore(path)
    pool = TaskPool(store)
    while True:
        with pool.lease() as task:
            if task is None:
                break
            with open(os.path.join(seen_dir, task.key), "x") as f:
                f.write(task.key)
            time.sleep(0.001)


class StoreBehaviorMixin:
    store_name = None

    def make_pool(self, filename="pool"):
        path = os.path.join(self.tmp.name, filename)
        if self.store_name == "json":
            return TaskPool(JSONFileStore(path + ".json"))
        if self.store_name == "sqlite":
            return TaskPool(SQLiteStore(path + ".db"))
        raise AssertionError("unknown store")

    def test_append_count_and_get_all(self):
        pool = self.make_pool()
        key1 = pool.append({"url": "https://example.com/a"})
        key2 = pool.append({"url": "https://example.com/b"})

        self.assertNotEqual(key1, key2)
        self.assertEqual(pool.count(), 2)
        self.assertEqual(pool.count(Status.NOT_START), 2)
        self.assertEqual(pool.count("not_start"), 2)

        tasks = pool.get_all()
        self.assertEqual([task.key for task in tasks], [key1, key2])
        self.assertEqual(tasks[0].payload, {"url": "https://example.com/a"})

    def test_duplicate_payload_is_skipped_by_default(self):
        pool = self.make_pool()
        key1 = pool.append({"a": 1, "b": 2})
        key2 = pool.append({"b": 2, "a": 1})

        self.assertEqual(key1, key2)
        self.assertEqual(pool.count(), 1)

    def test_unique_payload_can_be_disabled(self):
        pool = self.make_pool()
        pool.unique_payload = False
        key1 = pool.append({"a": 1})
        key2 = pool.append({"a": 1})

        self.assertNotEqual(key1, key2)
        self.assertEqual(pool.count(), 2)

    def test_lease_auto_commits_on_success(self):
        pool = self.make_pool()
        pool.append("hello")

        with pool.lease() as task:
            self.assertEqual(task.payload, "hello")
            self.assertEqual(task.status, Status.PENDING)

        self.assertEqual(pool.count(Status.COMMITTED), 1)
        self.assertIsNone(pool.acquire())

    def test_exception_rolls_back_by_default(self):
        pool = self.make_pool()
        pool.append("hello")

        with self.assertRaises(RuntimeError):
            with pool.lease() as task:
                self.assertEqual(task.payload, "hello")
                raise RuntimeError("boom")

        self.assertEqual(pool.count(Status.NOT_START), 1)
        self.assertEqual(pool.count(Status.PENDING), 0)
        self.assertEqual(pool.count(Status.COMMITTED), 0)

    def test_keyboard_interrupt_rolls_back_by_default(self):
        pool = self.make_pool()
        pool.append("hello")

        with self.assertRaises(KeyboardInterrupt):
            with pool.lease():
                raise KeyboardInterrupt

        self.assertEqual(pool.count(Status.NOT_START), 1)
        self.assertEqual(pool.count(Status.PENDING), 0)

    def test_rollback_reset_and_reset_pending(self):
        pool = self.make_pool()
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
        self.assertEqual(pool.reset_pending(), 1)
        self.assertEqual(pool.count(Status.NOT_START), 2)

    def test_reset_pending_older_than(self):
        pool = self.make_pool()
        pool.append("hello")
        pool.acquire()

        self.assertEqual(pool.reset_pending_older_than(3600), 0)
        self.assertEqual(pool.count(Status.PENDING), 1)
        self.assertEqual(pool.reset_pending_older_than(0), 1)
        self.assertEqual(pool.count(Status.NOT_START), 1)

        with self.assertRaisesRegex(ValueError, "age_seconds must be >= 0"):
            pool.reset_pending_older_than(-1)

    def test_stats(self):
        pool = self.make_pool()
        self.assertEqual(pool.stats(), {
            "total": 0,
            "not_start": 0,
            "pending": 0,
            "committed": 0,
        })

        pool.append("hello")
        pool.append("world")
        task = pool.acquire()

        self.assertEqual(pool.stats(), {
            "total": 2,
            "not_start": 1,
            "pending": 1,
            "committed": 0,
        })

        pool.commit(task.key)
        self.assertEqual(pool.stats(), {
            "total": 2,
            "not_start": 1,
            "pending": 0,
            "committed": 1,
        })

    def test_for_each_and_map(self):
        pool = self.make_pool()
        for item in [1, 2, 3]:
            pool.append(item)

        seen = []
        pool.for_each(seen.append)

        self.assertEqual(seen, [1, 2, 3])
        self.assertEqual(pool.count(Status.COMMITTED), 3)

        map_pool = self.make_pool("map")
        for item in [1, 2, 3]:
            map_pool.append(item)

        self.assertEqual(map_pool.map(lambda x: x * 2), [2, 4, 6])
        self.assertEqual(map_pool.count(Status.COMMITTED), 3)

    def test_iter_with_metadata_commits_completed_iterations(self):
        pool = self.make_pool()
        for item in [1, 2, 3]:
            pool.append(item)

        seen = []
        for task in pool.iter_with_metadata():
            seen.append(task.payload)

        self.assertEqual(seen, [1, 2, 3])
        self.assertEqual(pool.count(Status.COMMITTED), 3)

    def test_pool_iterator_yields_payloads(self):
        pool = self.make_pool()
        for item in [1, 2, 3]:
            pool.append(item)

        seen = []
        for task in pool:
            seen.append(task)

        self.assertEqual(seen, [1, 2, 3])
        self.assertEqual(pool.count(Status.COMMITTED), 3)

    def test_pool_iterator_rolls_back_on_error(self):
        pool = self.make_pool()
        for item in ["ok", "bad", "later"]:
            pool.append(item)

        seen = []
        with self.assertRaises(RuntimeError):
            for task in pool:
                if task == "bad":
                    raise RuntimeError("bad item")
                seen.append(task)

        self.assertEqual(seen, ["ok"])
        self.assertEqual(pool.count(Status.COMMITTED), 1)
        self.assertEqual(pool.count(Status.NOT_START), 2)
        self.assertEqual(pool.count(Status.PENDING), 0)

    def test_pool_iterator_rolls_back_on_break(self):
        pool = self.make_pool()
        for item in [1, 2, 3]:
            pool.append(item)

        for task in pool:
            self.assertEqual(task, 1)
            break

        self.assertEqual(pool.count(Status.COMMITTED), 0)
        self.assertEqual(pool.count(Status.NOT_START), 3)
        self.assertEqual(pool.count(Status.PENDING), 0)

    def test_for_each_rolls_back_and_stops_on_error(self):
        pool = self.make_pool()
        for item in ["ok1", "bad", "ok2"]:
            pool.append(item)

        seen = []

        def action(payload):
            if payload == "bad":
                raise RuntimeError("bad item")
            seen.append(payload)

        with self.assertRaises(RuntimeError):
            pool.for_each(action)

        self.assertEqual(seen, ["ok1"])
        self.assertEqual(pool.count(Status.COMMITTED), 1)
        self.assertEqual(pool.count(Status.NOT_START), 2)
        self.assertEqual(pool.count(Status.PENDING), 0)

    def test_async_lease_success_and_failure(self):
        async def run():
            pool = self.make_pool()
            pool.append("ok")
            async with pool.alease() as task:
                self.assertEqual(task.payload, "ok")

            self.assertEqual(pool.count(Status.COMMITTED), 1)

            pool.append("bad")
            with self.assertRaises(RuntimeError):
                async with pool.alease() as task:
                    self.assertEqual(task.payload, "bad")
                    raise RuntimeError("async boom")

            self.assertEqual(pool.count(Status.NOT_START), 1)
            self.assertEqual(pool.count(Status.PENDING), 0)

        asyncio.run(run())

    def test_payload_must_be_json_serializable(self):
        pool = self.make_pool()

        with self.assertRaisesRegex(TypeError, "JSON-serializable"):
            pool.append({"bad": {1, 2, 3}})


class JSONFileStoreTestCase(StoreBehaviorMixin, unittest.TestCase):
    store_name = "json"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()


class SQLiteStoreTestCase(StoreBehaviorMixin, unittest.TestCase):
    store_name = "sqlite"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()


class PackageEntrypointTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cwd = os.getcwd()
        os.chdir(self.tmp.name)

    def tearDown(self):
        os.chdir(self.cwd)
        self.tmp.cleanup()

    def test_default_pool_uses_json_file_store(self):
        pool = TaskPool()
        pool.append("hello")

        self.assertIsInstance(pool.store, JSONFileStore)
        self.assertTrue(os.path.exists("task_pool.json"))
        self.assertEqual(pool.count(Status.NOT_START), 1)

    def test_path_suffix_selects_store(self):
        with open("rows.csv", "w", encoding="utf-8") as f:
            f.write("name,amount\nitem-one,10\n")
        with open("rows.tsv", "w", encoding="utf-8") as f:
            f.write("name\tamount\nitem-two\t20\n")
        with open("urls.txt", "w", encoding="utf-8") as f:
            f.write("https://example.com/a\nhttps://example.com/b\n")

        json_pool = TaskPool("pool.json")
        sqlite_pool = TaskPool("pool.sqlite")
        csv_pool = TaskPool("rows.csv")
        tsv_pool = TaskPool("rows.tsv")
        text_pool = TaskPool("urls.txt")

        self.assertIsInstance(json_pool.store, JSONFileStore)
        self.assertIsInstance(sqlite_pool.store, SQLiteStore)
        self.assertIsInstance(csv_pool.store, CSVRowStore)
        self.assertIsInstance(tsv_pool.store, CSVRowStore)
        self.assertIsInstance(text_pool.store, TextLineStore)
        self.assertEqual(csv_pool.count(Status.NOT_START), 1)
        self.assertEqual(tsv_pool.get_all()[0].payload, {
            "name": "item-two",
            "amount": "20",
        })
        self.assertEqual(text_pool.count(Status.NOT_START), 2)
        self.assertEqual(text_pool.get_all()[0].payload, "https://example.com/a")

    def test_path_without_suffix_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "supported suffix"):
            TaskPool("pool")

    def test_factory_helpers(self):
        json_pool = TaskPool.json("factory.json")
        sqlite_pool = TaskPool.sqlite("factory.db")

        self.assertIsInstance(json_pool.store, JSONFileStore)
        self.assertIsInstance(sqlite_pool.store, SQLiteStore)

    def test_csv_and_tsv_factory_helpers(self):
        with open("factory.csv", "w", encoding="utf-8") as f:
            f.write("id,name\njob-1,First\njob-2,Second\n")
        with open("factory.tsv", "w", encoding="utf-8") as f:
            f.write("id\tname\njob-3\tThird\n")
        with open("factory.txt", "w", encoding="utf-8") as f:
            f.write("one\n\ntwo\n")

        csv_pool = TaskPool.csv("factory.csv")
        tsv_pool = TaskPool.tsv("factory.tsv")
        text_pool = TaskPool.text("factory.txt")

        self.assertIsInstance(csv_pool.store, CSVRowStore)
        self.assertEqual(csv_pool.count(Status.NOT_START), 2)
        self.assertEqual(tsv_pool.get_all()[0].payload, {
            "id": "job-3",
            "name": "Third",
        })
        self.assertIsInstance(text_pool.store, TextLineStore)
        self.assertEqual(text_pool.count(Status.NOT_START), 2)
        self.assertEqual(text_pool.get_all()[1].payload, "two")

    def test_csv_and_tsv_without_header(self):
        with open("no_header.csv", "w", encoding="utf-8") as f:
            f.write("job-1,First\njob-2,Second\n")
        with open("no_header.tsv", "w", encoding="utf-8") as f:
            f.write("job-3\tThird\n")

        csv_pool = TaskPool.csv("no_header.csv", has_header=False)
        tsv_pool = TaskPool.tsv("no_header.tsv", has_header=False)

        self.assertEqual(csv_pool.get_all()[0].payload, {
            "col1": "job-1",
            "col2": "First",
        })
        self.assertEqual(tsv_pool.get_all()[0].payload, {
            "col1": "job-3",
            "col2": "Third",
        })

    def test_csv_rows_are_tasks_with_sidecar_state(self):
        with open("source.csv", "w", encoding="utf-8") as f:
            f.write("id,name\njob-1,First\njob-2,Second\n")

        pool = TaskPool("source.csv")
        self.assertEqual(pool.count(Status.NOT_START), 2)
        self.assertTrue(os.path.exists("source.csv.task_pool.json"))

        with pool.lease() as task:
            self.assertEqual(task.payload, {"id": "job-1", "name": "First"})

        self.assertEqual(pool.count(Status.COMMITTED), 1)
        self.assertEqual(pool.count(Status.NOT_START), 1)

    def test_text_lines_are_tasks_with_sidecar_state(self):
        with open("urls.txt", "w", encoding="utf-8") as f:
            f.write("https://example.com/a\n\nhttps://example.com/b\n")

        pool = TaskPool("urls.txt")
        self.assertEqual(pool.count(Status.NOT_START), 2)
        self.assertTrue(os.path.exists("urls.txt.task_pool.json"))

        with pool.lease() as task:
            self.assertEqual(task.payload, "https://example.com/a")

        self.assertEqual(pool.count(Status.COMMITTED), 1)

    def test_source_keys_follow_content_and_duplicate_payloads_are_merged(self):
        with open("source.txt", "w", encoding="utf-8") as f:
            f.write("first\nsecond\n")

        pool = TaskPool("source.txt")
        initial_keys = {task.payload: task.key for task in pool.get_all()}
        with pool.lease() as task:
            self.assertEqual(task.payload, "first")

        with open("source.txt", "w", encoding="utf-8") as f:
            f.write("new\nsecond\nfirst\nfirst\n")

        reopened = TaskPool("source.txt")
        tasks = reopened.get_all()
        self.assertEqual([task.payload for task in tasks], ["new", "second", "first"])
        current_keys = {task.payload: task.key for task in tasks}
        self.assertEqual(current_keys["first"], initial_keys["first"])
        self.assertEqual(current_keys["second"], initial_keys["second"])
        self.assertEqual(
            reopened.get_all(Status.COMMITTED)[0].payload,
            "first",
        )

    def test_source_sync_removes_missing_tasks_and_payloads_from_sidecar(self):
        with open("source.txt", "w", encoding="utf-8") as f:
            f.write("keep\nremove\n")

        pool = TaskPool("source.txt")
        keys = {task.payload: task.key for task in pool.get_all()}

        with open("source.txt", "w", encoding="utf-8") as f:
            f.write("keep\n")

        reopened = TaskPool("source.txt")
        self.assertEqual([task.payload for task in reopened.get_all()], ["keep"])
        with self.assertRaises(KeyError):
            reopened.store.get(keys["remove"])

        with open("source.txt.task_pool.json", encoding="utf-8") as f:
            state = json.load(f)
        self.assertEqual(set(state), {"version", "tasks"})
        self.assertEqual(set(state["tasks"]), {keys["keep"]})
        self.assertNotIn("keep", json.dumps(state))

    def test_csv_keys_are_stable_when_rows_move(self):
        with open("source.csv", "w", encoding="utf-8") as f:
            f.write("id,name\njob-1,First\njob-2,Second\n")

        pool = TaskPool("source.csv")
        initial_keys = {task.payload["id"]: task.key for task in pool.get_all()}

        with open("source.csv", "w", encoding="utf-8") as f:
            f.write("id,name\njob-3,Third\njob-2,Second\njob-1,First\n")

        reopened = TaskPool("source.csv")
        tasks = reopened.get_all()
        self.assertEqual(
            [task.payload["id"] for task in tasks],
            ["job-3", "job-2", "job-1"],
        )
        current_keys = {task.payload["id"]: task.key for task in tasks}
        self.assertEqual(current_keys["job-1"], initial_keys["job-1"])
        self.assertEqual(current_keys["job-2"], initial_keys["job-2"])

    def test_source_backed_pool_rejects_append(self):
        with open("source.txt", "w", encoding="utf-8") as f:
            f.write("one\n")

        pool = TaskPool("source.txt")
        with self.assertRaisesRegex(TypeError, "source-backed"):
            pool.append("two")

    def test_checkpoint_uses_named_default_state_path(self):
        pool = checkpoint(["first", "second"], "items")

        self.assertIsInstance(pool, TaskPool)
        self.assertEqual(pool.store.state_path, ".task_pool/items.json")
        self.assertEqual(list(pool), ["first", "second"])
        self.assertTrue(os.path.exists(".task_pool/items.json"))

        reopened = checkpoint(["second", "first"], "items")
        self.assertEqual(reopened.count(Status.COMMITTED), 2)
        self.assertEqual(list(reopened), [])

    def test_checkpoint_accepts_generator_and_explicit_state_path(self):
        generated = []

        def items():
            for item in ["first", "second"]:
                generated.append(item)
                yield item

        state_path = os.path.join("state", "items.json")
        pool = TaskPool.from_iterable(items(), state_path=state_path)

        self.assertEqual(generated, ["first", "second"])
        self.assertEqual(pool.store.state_path, state_path)
        self.assertEqual(list(pool), ["first", "second"])

    def test_checkpoint_syncs_current_iterable_snapshot(self):
        pool = checkpoint(["first", "second"], "items")
        initial_keys = {task.payload: task.key for task in pool.get_all()}
        with pool.lease() as task:
            self.assertEqual(task.payload, "first")

        reopened = checkpoint(
            ["new", "second", "first", "first"],
            "items",
        )
        tasks = reopened.get_all()
        self.assertEqual(
            [task.payload for task in tasks],
            ["new", "second", "first"],
        )
        current_keys = {task.payload: task.key for task in tasks}
        self.assertEqual(current_keys["first"], initial_keys["first"])
        self.assertEqual(current_keys["second"], initial_keys["second"])
        self.assertEqual(
            reopened.get_all(Status.COMMITTED)[0].payload,
            "first",
        )

        reduced = checkpoint(["first"], "items")
        self.assertEqual([task.payload for task in reduced.get_all()], ["first"])

    def test_checkpoint_resumes_after_interruption(self):
        seen = []
        with self.assertRaisesRegex(RuntimeError, "stop"):
            for item in checkpoint(["first", "second", "third"], "items"):
                if item == "second":
                    raise RuntimeError("stop")
                seen.append(item)

        self.assertEqual(seen, ["first"])

        resumed = []
        for item in checkpoint(["first", "second", "third"], "items"):
            resumed.append(item)

        self.assertEqual(resumed, ["second", "third"])

    def test_checkpoint_requires_name_or_state_path(self):
        with self.assertRaisesRegex(ValueError, "name or state_path"):
            checkpoint(["first"])

        with self.assertRaisesRegex(ValueError, "cannot be used together"):
            checkpoint(
                ["first"],
                "items",
                state_path="state/items.json",
            )

        for invalid_name in ["", ".", "..", "nested/items", "nested\\items"]:
            with self.subTest(name=invalid_name):
                with self.assertRaisesRegex(ValueError, "file name"):
                    checkpoint(["first"], invalid_name)

        with self.assertRaisesRegex(TypeError, "name must be a string"):
            checkpoint(["first"], 1)

        with self.assertRaisesRegex(ValueError, "must not be empty"):
            checkpoint(["first"], state_path="")

    def test_checkpoint_payload_must_be_json_serializable(self):
        with self.assertRaisesRegex(TypeError, "JSON-serializable"):
            checkpoint([{"bad": {1, 2, 3}}], "items")


class MultiprocessingStoreTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def run_multiprocessing_case(self, store_name, path):
        if "fork" not in multiprocessing.get_all_start_methods():
            self.skipTest("multiprocessing fork is not available")

        task_count = 60
        process_count = 5
        store = JSONFileStore(path) if store_name == "json" else SQLiteStore(path)
        pool = TaskPool(store)
        for i in range(task_count):
            pool.append({"task": i})

        seen_dir = os.path.join(self.tmp.name, f"seen-{store_name}")
        os.mkdir(seen_dir)
        ctx = multiprocessing.get_context("fork")
        processes = [
            ctx.Process(
                target=consume_tasks_with_store,
                args=(store_name, path, seen_dir),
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

    def test_json_store_multiprocessing(self):
        self.run_multiprocessing_case(
            "json",
            os.path.join(self.tmp.name, "parallel.json"),
        )

    def test_sqlite_store_multiprocessing(self):
        self.run_multiprocessing_case(
            "sqlite",
            os.path.join(self.tmp.name, "parallel.db"),
        )

    def test_text_store_multiprocessing(self):
        if "fork" not in multiprocessing.get_all_start_methods():
            self.skipTest("multiprocessing fork is not available")

        path = os.path.join(self.tmp.name, "parallel.txt")
        task_count = 60
        with open(path, "w", encoding="utf-8") as f:
            for i in range(task_count):
                f.write(f"task-{i}\n")

        pool = TaskPool(TextLineStore(path))
        seen_dir = os.path.join(self.tmp.name, "seen-text")
        os.mkdir(seen_dir)
        ctx = multiprocessing.get_context("fork")
        processes = [
            ctx.Process(
                target=consume_tasks_with_store,
                args=("text", path, seen_dir),
            )
            for _ in range(5)
        ]

        for process in processes:
            process.start()
        for process in processes:
            process.join()

        self.assertTrue(
            all(process.exitcode == 0 for process in processes),
            [process.exitcode for process in processes],
        )
        self.assertEqual(len(os.listdir(seen_dir)), task_count)
        self.assertEqual(pool.count(Status.COMMITTED), task_count)


if __name__ == "__main__":
    unittest.main()
