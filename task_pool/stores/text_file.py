import os

from task_pool.stores.source_backed import SourceBackedStore


class TextLineStore(SourceBackedStore):
    def __init__(
        self,
        path,
        *,
        state_path=None,
        encoding="utf-8",
        skip_blank=True,
    ):
        super().__init__(path, state_path=state_path)
        self.encoding = encoding
        self.skip_blank = skip_blank
        self._import_lines()

    def _import_lines(self):
        self._sync_payloads(self._read_lines())

    def _read_lines(self):
        if not os.path.exists(self.path):
            raise FileNotFoundError(self.path)
        with open(self.path, "r", encoding=self.encoding) as f:
            for line in f:
                line = line.rstrip("\r\n")
                if self.skip_blank and not line:
                    continue
                yield line
