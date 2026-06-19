import json
import os
import unittest
from random import uniform
from time import sleep
from task_pool import TaskPool, Status

def test_worker_success():
    tp = TaskPool("task_pool_test.json")

    def action(payload):
        print("start:" + payload)
        sleep(uniform(0, 3))
        print("end:" + payload)

    tp.for_each(action)
def test_worker_failed():
    tp = TaskPool("task_pool_test.json")

    def action(payload):
        print("start:" + payload)
        sleep(uniform(1, 3))
        print(f"mock exception:{payload} DON'T PANIC")
        raise KeyboardInterrupt
        # print("end:"+payload)

    try:
        tp.for_each(action)
    except KeyboardInterrupt:
        pass


class MyTestCase(unittest.TestCase):
    def setUp(self) -> None:
        if os.path.exists("task_pool_test.json"):
            os.remove("task_pool_test.json")

    def test_if_all_committed(self):
        tp = TaskPool("task_pool_test.json")
        tp.append("hello")
        tp.append("world")
        tp.append("foo")
        tp.append("bar")

        def action(payload):
            print("start:" + payload)
            sleep(0.1)
            print("end:" + payload)

        tp.for_each(action)
        self.assertEqual(tp.count(
            Status.COMMITTED
        ), 4)
        self.assertEqual(tp.count(
            Status.NOT_START
        ), 0)
        self.assertEqual(tp.count(
            Status.PENDING
        ), 0)

        with open("task_pool_test.json", "r+") as f:
            pool = json.load(f)
            self.assertTrue(len(pool.items()) == 4)
            is_all_committed = all(
                map(
                    lambda x: x[1]["status"] == Status.COMMITTED,
                    pool.items(),
                )
            )
            self.assertTrue(is_all_committed)
            print("Test pass: all committed")
    def test_with_exception(self):
        tp = TaskPool("task_pool_test.json")
        tp.append("hello")
        tp.append("world")
        tp.append("foo")

        def action(payload):
            print("start:" + payload)
            sleep(0.5)
            if payload == "world":
                print(f"mock exception:{payload} DON'T PANIC")
                raise KeyboardInterrupt
            print("end:" + payload)

        try:
            tp.for_each(action)
        except KeyboardInterrupt:
            pass

        with open("task_pool_test.json", "r+") as f:
            pool = json.load(f)
            self.assertTrue(len(pool.items()) == 3)
            try:
                hello = next(filter(
                    lambda x: x[1]["payload"] == "hello"
                              and x[1]["status"] == Status.COMMITTED,
                    pool.items(),
                ))
                world = next(filter(
                    lambda x: x[1]["payload"] == "world"
                              and x[1]["status"] == Status.NOT_START,
                    pool.items(),
                ))
                foo = next(filter(
                    lambda x: x[1]["payload"] == "foo"
                              and x[1]["status"] == Status.NOT_START,
                    pool.items(),
                ))
            except StopIteration:
                self.assertTrue(False)
            print("Test pass: with exception")

    def test_parallel(self):
        import multiprocessing
        TASK_NUM = 300
        PROCESS_NUM = 20

        tp = TaskPool("task_pool_test.json")

        for i in range(TASK_NUM):
            tp.append(f"Task {i}")

        processes = []
        for i in range(PROCESS_NUM):
            if i == PROCESS_NUM - 1:
                process = multiprocessing.Process(
                    target=test_worker_failed
                )
            else:
                process = multiprocessing.Process(
                    target=test_worker_success
                )
            processes.append(process)
            process.start()

        for process in processes:
            process.join()

        with open("task_pool_test.json", "r+") as f:
            pool = json.load(f)
            self.assertTrue(len(pool.items()) == TASK_NUM)
            is_all_committed = all(
                map(
                    lambda x: x[1]["status"] == Status.COMMITTED,
                    pool.items(),
                )
            )
            self.assertTrue(is_all_committed)
            print("Test pass: parallel consuming")



if __name__ == '__main__':
    unittest.main()




















