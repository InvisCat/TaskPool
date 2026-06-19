#!/usr/bin/env python3
import json
import sys
import uuid
import hashlib
import os
from enum import Enum
from random import uniform
from time import sleep
from typing import Callable, Any, TypeVar, Union, TextIO, Dict
import logging
# Only Available in Unix/Linux/macOS
import fcntl


# TODO: NEED TO VERIFY THE CORRECTNESS OF THE PARALLEL PART
# TODO: Add a CLI to manage the task pool
# (such as rollback all pending)

logger = logging.getLogger(__name__)
class Status(Enum):
    NOT_START = "not_start"
    PENDING = "pending"
    COMMITTED = "committed"

    def to_dict(self):
        return self.value

    def __str__(self):
        return self.value

    def __repr__(self):
        return self.value

    def __eq__(self, other):
        if isinstance(other, Status):
            return self.value == other.value
        elif isinstance(other, str):
            return self.value == other
        else:
            raise TypeError(f"unsupported type {type(other)}")


T = TypeVar('T')


class Task(object):
    key: str = None
    payload: T = None
    status: Status = None

    def __init__(self, key, payload, status):
        self.key = key
        self.payload = payload
        self.status = status

    def __str__(self):
        if self.payload.__str__ is None:
            return f"{self.key}"
        if len(str(self.payload)) > 20:
            return f"{self.key}"
        else:
            return f"{self.key} -> {self.payload}"

        # return json.dumps({
        #     "key": self.key,
        #     "payload": self.payload,
        #     "status": self.status,
        # },
        #     default=lambda x: x.to_dict(),
        # )

    def __repr__(self):
        return self.__str__()

    def to_str(self):
        return self.__str__()

    def to_dict(self):
        assert self.status is not None
        return {
            # not need to store key when serializing
            # "key": self.key,
            "payload": self.payload,
            "status": self.status,
        }

    @staticmethod
    def from_dict(d, key=None):
        return Task(
            key=d["key"] if key is None else key,
            payload=d["payload"],
            status=d["status"],
        )


# This pool assume that few re-consumption of task
# and forever pending (lost committed) is valid

# TODO: add watch mode

# (key->task)
Data = Dict[str, Union[Dict, Task]]

class TaskPool(object):
    pool_path: str = None
    unique_payload: bool = False

    # type of the persistent storage data
    # TODO: support different data source provider
    #  such as sqlite, mongodb, redis, etc.,
    # maybe using combination inheritance
    # backend = PlainFileBackend()

    def __init__(
            self,
            pool_path,
            unique_payload=True,
    ):
        self.pool_path = pool_path
        self.unique_payload=unique_payload
        if not os.path.exists(pool_path):
            with open(pool_path, "w+") as f:
                json.dump({}, f)

    #TODO:add param unique_payload
    def append(
            self,
            payload: T,
            key: str = None,
            override: bool = False,
            unique_payload: bool = None,
    ):
        if unique_payload is None:
            unique_payload = self.unique_payload

        if unique_payload and key is None:
            m = hashlib.sha256()
            m.update(str(payload).encode())
            key = m.hexdigest()[0:12]
        elif not unique_payload and key is None:
            m = hashlib.sha256()
            m.update(str(payload).encode())
            m.update(uuid.uuid4().bytes)
            key = m.hexdigest()[0:12]

        storge = self.open_storage(self.pool_path)
        with storge as data:

            if not unique_payload and not override:
                # hash collision
                assert key not in data

            if override:
                data[key] = Task(
                    key=key,
                    payload=payload,
                    status=Status.NOT_START,
                )
                logger.debug(f"Append Task {data[key]}")
            else:
                if key in data:
                    logger.info(f"Duplicate key {key} -> {data[key]}, skip")
                    pass
                else:
                    data[key] = Task(
                        key=key,
                        payload=payload,
                        status=Status.NOT_START,
                    )
                    logger.debug(f"Append Task {data[key]}")


    def acquire(self) -> Union[Task, None]:

        storge = self.open_storage(self.pool_path)
        with storge as data:
            try:
                (key, task) = \
                    next(
                        filter(
                            lambda x: x[1]['status'] == Status.NOT_START,
                            data.items(),
                        )
                    )
            except StopIteration:
                return None

            task = Task.from_dict(task, key)
            assert task.status == Status.NOT_START
            task.status = Status.PENDING
            data[key] = task
            logger.debug(f"Acquire Task {task}")
            return task

    def commit(self, key: str):
        storge = self.open_storage(self.pool_path)
        with storge as data:
            assert key in data
            task = self.get_task(data, key)
            assert task.status == Status.PENDING
            task.status = Status.COMMITTED
            data[key] = task
        logger.debug(f"Commit Task {task}")

    def rollback(self, key: str):

        storge = self.open_storage(self.pool_path)
        with storge as data:
            task = self.get_task(data, key)
            task.status = Status.NOT_START
            data[key] = task
        logger.warning(f"Rollback Task {task}")

    def for_each(
            self,
            action: Callable[[T], Any],
    ):
        logger.debug("Start for each task")
        while True:
            task = self.acquire()
            if task is None:
                break
            key = task.key
            try:
                action(task.payload)
                self.commit(key)
            except (Exception, KeyboardInterrupt) as e:
                #TODO: add logging to print detailed error
                logger.error(
                    f"Exception when traverse task {key} with payload {task.payload}:",
                    exc_info=True,
                )
                self.rollback(key)
                raise e
                # break
        logger.debug("End for each task")

    # Add unit test for this function
    def map(
            self,
            action: Callable[[T], Any],
    ):
        logger.debug("Start map task")
        results = []
        while True:
            task = self.acquire()
            if task is None:
                break
            key = task.key
            try:
                result = action(task.payload)
                self.commit(key)
                results.append(result)
            except (Exception, KeyboardInterrupt) as e:
                #TODO: add logging to print detailed error
                logger.error(
                    f"Exception when traverse task {key} with payload {task.payload}:",
                    exc_info=True,
                )
                self.rollback(key)
                raise e
                # break
        logger.debug("End map task")
        return results


    # make a duplicate of the pool
    def duplicate(
            self,
            reset:bool=False,
            path:str=None,
    ):
        if path is None:
            base_path = \
                os.path.splitext(
                    self.pool_path
                )[0]
            path = f"{base_path}.dup.json"
        new = TaskPool(
            path,
            unique_payload=self.unique_payload,
        )
        src = self.open_storage(self.pool_path)
        dst = new.open_storage(new.pool_path)
        with src as src_data:
            with dst as dst_data:
                # deep copy src to dst
                # TODO: clean all old data in dst
                dst_data.update(src_data)

        if reset:
            new.reset()

        logger.info(f"Duplicate pool to {path}")
        return new


    def get_task(self, data, key):
        item = data[key]
        task = Task.from_dict(item, key)
        return task

    class open_storage(object):
        def __init__(self, pool_path):
            self.pool_path = pool_path
            self.f = None
            self.data = None

        def __enter__(self):
            data = self.read()
            return data

        def __exit__(self, exc_type, exc_val, exc_tb):
            try:
                self.write()
            except KeyboardInterrupt:
                logger.warning("KeyboardInterrupt when writing back")
                # even if keyboard interrupt, we still need to write back
                self.write()
                raise KeyboardInterrupt

        def read(self):
            f = open(self.pool_path, "r+")
            fcntl.lockf(f, fcntl.LOCK_EX)
            data = json.load(f)
            self.f = f
            self.data = data
            return data

        def write(self):
            f: TextIO = self.f
            f.truncate(0)
            f.seek(0)
            json.dump(
                self.data,
                f,
                default=lambda o: o.to_dict(),
            )
            f.flush()
            fcntl.lockf(f, fcntl.LOCK_UN)
            f.close()

    # set all task to NOT_START
    # TODO: add test
    def reset(self):
        storge = self.open_storage(self.pool_path)
        with storge as data:
            for key in data.keys():
                task = self.get_task(data, key)
                task.status = Status.NOT_START
                data[key] = task
        logger.debug("Reset Task Pool")

    def count(
            self,
            status:Status=None,
    ):
        return len(self.get_all(status))

    def get_all(
            self,
            # filter of status
            status=None,
    )-> [{str: Task}]:
        storge = self.open_storage(self.pool_path)
        with storge as data:
            if status is None:
                return list(data.items())
            else:
                return list(
                    filter(
                        lambda x: x[1]['status'] == status,
                        data.items(),
                    )
                )



# add a CLI for TaskPool,
# feature: reset all, duplicate, etc.
import argparse
if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    # first arguments
    parser.add_argument(
        "path",
        type=str,
        help="path to the pool file",
    )
    parser.add_argument(
        "dist",
        nargs="?",
        default=None,
        help="path to the output file"+\
        " (optional for --duplicate feature)",
    )
    parser.add_argument(
        "-r",
        "--reset",
        action="store_true",
        help="reset the duplicate pool "+ \
             "(set all task to NOT_START)",
    )
    parser.add_argument(
        "-d",
        "--duplicate",
        action="store_true",
        help="duplicate the pool",
    )
    parser.add_argument(
        "-c",
        "--count-all",
        action="store_true",
        help="count the number of tasks",
    )
    parser.add_argument(
        "-f",
        "--filter",
        type=str,
        help="filter the task by status"+\
        " (for --print and --count features)",
    )
    parser.add_argument(
        "-p",
        "--print",
        action="store_true",
        help="print the task",
    )
    parser.add_argument(
        "-s",
        "--status",
        action="store_true",
        help="print tasks count by status",
    )

    args = parser.parse_args()
    # print(args)
    pool = TaskPool(args.path)


    status = None
    if args.filter is not None:
        type = args.filter.upper()
        if type not in Status.__members__:
            raise ValueError(f"Invalid status {args.count}")
        status = Status.__members__[type]

    if args.duplicate:
        pool.duplicate(
            reset=args.reset,
            path=args.dist,
        )
    elif args.reset:
        pool.reset()
    elif args.count_all:
        print(pool.count(
            status=status
        ))
    elif args.print:
        tasks = pool.get_all(
                status=status
        )
        lines=[
            f"{key}\t{task['status']}\t{task['payload']}"
            for key,task in tasks
        ]
        print("\n".join(lines))
    elif args.status:
        tasks = pool.get_all()
        status = {}
        for key, task in tasks:
            s = task['status'].upper()
            if s in status:
                status[s] += 1
            else:
                status[s] = 1
        for s in Status.__members__.keys():
            if s in status:
                print(f"{s}:\t{status[s]}")
            else:
                print(f"{s}:\t0")
    else:
        raise NotImplementedError
















