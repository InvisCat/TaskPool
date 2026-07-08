from task_pool.stores.source_backed import SourceBackedStore


class IterableStore(SourceBackedStore):
    def __init__(self, iterable, *, state_path):
        super().__init__(state_path=state_path)
        self._sync_payloads(iterable)
