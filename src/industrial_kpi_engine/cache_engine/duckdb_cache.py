"""Private, file-backed DuckDB artifacts written from bounded Arrow batches."""

from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from shutil import disk_usage
from tempfile import TemporaryDirectory
from uuid import uuid4

import duckdb
import pyarrow as pa  # type: ignore[import-untyped]

from industrial_kpi_engine.cache_engine.cache_key import CacheError

_SETTINGS: dict[str, str | bool | int | float | list[str]] = {
    "threads": 1,
    "preserve_insertion_order": True,
    "memory_limit": "256MB",
}


@dataclass(frozen=True, slots=True)
class DiskArtifact:
    path: Path
    schema: pa.Schema
    rows: int
    size: int

    @contextmanager
    def reader(self) -> Iterator[pa.RecordBatchReader]:
        connection = duckdb.connect(str(self.path), read_only=True, config=_SETTINGS)
        try:
            reader = connection.execute("SELECT * FROM dataset").fetch_record_batch(8192)
            try:
                yield reader
            finally:
                reader.close()
        finally:
            connection.close()

    def remove(self) -> None:
        self.path.unlink(missing_ok=True)
        self.path.with_suffix(".duckdb.wal").unlink(missing_ok=True)


class DuckDBCache:
    def __init__(self, directory: Path) -> None:
        self._directory = directory
        self._scratch: TemporaryDirectory[str] | None = None

    def materialize(
        self, schema: pa.Schema, batches: Iterable[pa.RecordBatch], budget: int
    ) -> DiskArtifact:
        if (
            budget <= 0
            or not schema.names
            or len({name.lower() for name in schema.names}) != len(schema)
        ):
            raise CacheError("Disk cache requires free space and distinct Arrow column names")
        if self._scratch is None:
            self._directory.mkdir(parents=True, exist_ok=True)
            self._scratch = TemporaryDirectory(prefix="kpi-cache-", dir=self._directory)
        root = Path(self._scratch.name)
        budget = min(budget, max(0, disk_usage(root).free - 16 * 1024 * 1024))
        if budget < 1024 * 1024:
            raise CacheError("Insufficient disk cache capacity")
        path = root / f"{uuid4().hex}.duckdb"
        rows = 0
        connection = None
        try:
            connection = duckdb.connect(
                str(path), config={**_SETTINGS, "max_temp_directory_size": "0B"}
            )
            connection.register("_cache_batch", pa.Table.from_batches([], schema=schema))
            connection.execute("CREATE TABLE dataset AS SELECT * FROM _cache_batch LIMIT 0")
            connection.unregister("_cache_batch")
            arrow_schema = (
                connection.execute("SELECT * FROM dataset LIMIT 0").fetch_arrow_table().schema
            )
            if not arrow_schema.equals(schema, check_metadata=True):
                raise CacheError("DuckDB would change the result's Arrow schema")
            for batch in batches:
                # Leave room for one write's storage blocks and WAL before committing it.
                if _size(path) + batch.nbytes * 2 + 1024 * 1024 > budget:
                    raise CacheError("Disk cache budget exceeded")
                connection.register("_cache_batch", pa.Table.from_batches([batch], schema=schema))
                try:
                    connection.execute("INSERT INTO dataset SELECT * FROM _cache_batch")
                finally:
                    connection.unregister("_cache_batch")
                rows += batch.num_rows
                if _size(path) > budget:
                    raise CacheError("Disk cache budget exceeded")
            connection.execute("CHECKPOINT")
            connection.close()
            connection = None
            size = _size(path)
            if size > budget:
                raise CacheError("Disk cache budget exceeded")
            return DiskArtifact(path, schema, rows, size)
        except BaseException:
            if connection is not None:
                connection.close()
            DiskArtifact(path, schema, 0, 0).remove()
            raise

    def close(self) -> None:
        if self._scratch is not None:
            self._scratch.cleanup()
            self._scratch = None


def _size(path: Path) -> int:
    return sum(
        file.stat().st_size for file in (path, path.with_suffix(".duckdb.wal")) if file.exists()
    )
