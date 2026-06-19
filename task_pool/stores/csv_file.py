import csv
import os

from task_pool.stores.source_backed import SourceBackedStore


class CSVRowStore(SourceBackedStore):
    def __init__(
        self,
        path,
        *,
        delimiter=",",
        has_header=True,
        state_path=None,
        encoding="utf-8",
    ):
        super().__init__(path, state_path=state_path)
        self.delimiter = delimiter
        self.has_header = has_header
        self.encoding = encoding
        self._import_rows()

    def _import_rows(self):
        self._sync_payloads(self._read_rows())

    def _read_rows(self):
        if not os.path.exists(self.path):
            raise FileNotFoundError(self.path)
        with open(self.path, "r", newline="", encoding=self.encoding) as f:
            if self.has_header:
                reader = csv.DictReader(f, delimiter=self.delimiter)
                if reader.fieldnames is None:
                    return
                for row in reader:
                    yield dict(row)
            else:
                reader = csv.reader(f, delimiter=self.delimiter)
                for row in reader:
                    yield self._unnamed_row_to_dict(row)

    @staticmethod
    def _unnamed_row_to_dict(row):
        return {
            f"col{index}": value
            for index, value in enumerate(row, start=1)
        }
