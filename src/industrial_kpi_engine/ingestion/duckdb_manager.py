"""File-backed DuckDB access with bounded per-thread connections."""

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from threading import Lock, RLock, get_ident, local
from typing import Any, Self
from uuid import uuid4

import duckdb
import pyarrow as pa  # type: ignore[import-untyped]

from industrial_kpi_engine.configuration.models import DuckDBConfig
from industrial_kpi_engine.core.exceptions import KPIEngineError


class StagingError(KPIEngineError):
    """Staging operation failed."""


def identifier(name: str) -> str:
    if not name.strip() or any(ord(char) < 32 for char in name):
        raise StagingError("Invalid DuckDB identifier")
    return '"' + name.replace('"', '""') + '"'


def fetch_arrow(result: duckdb.DuckDBPyConnection, max_bytes: int | None) -> pa.Table:
    if max_bytes is None:
        return result.fetch_arrow_table()
    reader = result.fetch_record_batch(4096)
    try:
        size = 0
        batches: list[pa.RecordBatch] = []
        for batch in reader:
            size += batch.nbytes
            if size > max_bytes:
                raise StagingError(f"Query result exceeds {max_bytes // (1024 * 1024)} MiB")
            batches.append(batch)
        return pa.Table.from_batches(batches, schema=reader.schema)
    finally:
        reader.close()


class DuckDBManager:
    def __init__(self, config: DuckDBConfig) -> None:
        if str(config.path) == ":memory:" or config.path.is_dir():
            raise StagingError("DuckDB staging needs a persistent file path")
        config.path.parent.mkdir(parents=True, exist_ok=True)
        config.temp_directory.mkdir(parents=True, exist_ok=True)
        self._owner = duckdb.connect(
            str(config.path.resolve()),
            config={
                "memory_limit": config.memory_limit,
                "threads": config.threads,
                "temp_directory": str(config.temp_directory.resolve()),
                "preserve_insertion_order": False,
            },
        )
        self._local = local()
        self._workers: dict[int, duckdb.DuckDBPyConnection] = {}
        self._limit = config.max_worker_connections
        self._guard = Lock()
        self._closed = False
        self.write_lock = RLock()
        self.cache_identity = uuid4().hex

    def _connection(self) -> duckdb.DuckDBPyConnection:
        with self._guard:
            if self._closed:
                raise StagingError("DuckDB manager is closed")
            connection = getattr(self._local, "connection", None)
            if connection is None:
                if get_ident() in self._workers:
                    # The previous worker with this recycled thread ID exited.
                    self._workers.pop(get_ident()).close()
                if len(self._workers) >= self._limit:
                    raise StagingError("DuckDB worker connection limit reached")
                connection = self._owner.cursor()
                self._workers[get_ident()] = connection
                self._local.connection = connection
            return connection

    def execute(self, sql: str, params: Sequence[Any] = ()) -> list[tuple[Any, ...]]:
        return self._connection().execute(sql, list(params)).fetchall()

    def query_arrow(self, sql: str, params: Sequence[Any] = ()) -> pa.Table:
        return self._connection().execute(sql, list(params)).fetch_arrow_table()

    @contextmanager
    def isolated_reader(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """Sibling transaction for optional reads while the caller pins the writer lock."""
        if not self.in_transaction:
            raise StagingError("An active staging snapshot is required")
        with self._guard:
            if self._closed:
                raise StagingError("DuckDB manager is closed")
            connection = self._owner.cursor()
        try:
            connection.execute("BEGIN TRANSACTION")
            yield connection
        finally:
            connection.close()

    def execute_query(
        self, sql: str, params: Mapping[str, Any], *,
        arrow: bool, arrow_max_bytes: int | None = None,
    ) -> Any:
        """Execute compiler-validated SQL with a second native statement-type check."""
        connection = self._connection()
        statements = connection.extract_statements(sql)
        if len(statements) != 1 or statements[0].type.name not in {"SELECT", "EXPLAIN"}:
            raise StagingError("DuckDB rejected a non-query statement")
        result = connection.execute(sql, dict(params))
        if arrow:
            return fetch_arrow(result, arrow_max_bytes)
        return tuple(column[0] for column in result.description), result.fetchall()

    @contextmanager
    def stream_query(self, sql: str, params: Mapping[str, Any]) -> Iterator[pa.RecordBatchReader]:
        connection = self._connection()
        statements = connection.extract_statements(sql)
        if len(statements) != 1 or statements[0].type.name != "SELECT":
            raise StagingError("DuckDB rejected a non-query statement")
        reader = connection.execute(sql, dict(params)).fetch_record_batch(8192)
        try:
            yield reader
        finally:
            reader.close()

    @contextmanager
    def register_arrow(self, batch: pa.Table) -> Iterator[str]:
        connection = self._connection()
        name = "_kpi_arrow_" + uuid4().hex
        connection.register(name, batch)
        try:
            yield identifier(name)
        except BaseException:
            with suppress(duckdb.Error):
                connection.unregister(name)
            raise
        else:
            connection.unregister(name)

    @property
    def in_transaction(self) -> bool:
        return bool(getattr(self._local, "in_transaction", False))

    def begin(self) -> None:
        if self.in_transaction:
            raise StagingError("DuckDB transactions cannot be nested")
        self.write_lock.acquire()
        try:
            self.execute("BEGIN TRANSACTION")
            self._local.in_transaction = True
        except BaseException:
            self.write_lock.release()
            raise

    def commit(self) -> None:
        if not self.in_transaction:
            raise StagingError("No active DuckDB transaction")
        self.execute("COMMIT")
        self._local.in_transaction = False
        self.write_lock.release()

    def rollback(self) -> None:
        if not self.in_transaction:
            raise StagingError("No active DuckDB transaction")
        try:
            self.execute("ROLLBACK")
        finally:
            self._local.in_transaction = False
            self.write_lock.release()

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self.begin()
        try:
            yield
            self.commit()
        except BaseException:
            with suppress(duckdb.Error):
                self.rollback()
            raise

    @contextmanager
    def cycle_reader(self) -> Iterator[None]:
        """Read on a worker while the cycle coordinator holds the writer lock."""
        if self.in_transaction:
            raise StagingError("DuckDB transactions cannot be nested")
        self.execute("BEGIN TRANSACTION")
        self._local.in_transaction = True
        try:
            yield
        finally:
            try:
                self.execute("ROLLBACK")
            finally:
                self._local.in_transaction = False

    @contextmanager
    def mutation(self) -> Iterator[None]:
        """Join an existing transaction or own a new one."""
        if self.in_transaction:
            yield
        else:
            with self.transaction():
                yield

    def cancel(self, worker_thread_id: int) -> bool:
        """Interrupt the active query on a worker connection from another thread."""
        with self._guard:
            connection = self._workers.get(worker_thread_id)
            if connection is None:
                return False
            connection.interrupt()
            return True

    def close_worker(self) -> None:
        if self.in_transaction:
            self.rollback()
        with self._guard:
            if connection := getattr(self._local, "connection", None):
                self._workers.pop(get_ident(), None)
                connection.close()
                del self._local.connection

    def close(self) -> None:
        """Close the manager after all worker threads have finished."""
        if self.in_transaction:
            self.rollback()
        with self.write_lock, self._guard:
            if not self._closed:
                self._closed = True
                for connection in self._workers.values():
                    connection.close()
                self._workers.clear()
                self._owner.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
