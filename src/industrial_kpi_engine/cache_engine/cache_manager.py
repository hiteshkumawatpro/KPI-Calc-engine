"""Optional staged SQL result caching and reusable intermediate datasets."""

from collections import OrderedDict
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import AbstractContextManager, ExitStack, contextmanager
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import chain
from sys import getsizeof
from threading import Lock
from time import perf_counter_ns
from typing import Any, Literal, cast

import duckdb
import pyarrow as pa  # type: ignore[import-untyped]
from sqlglot import exp
from sqlglot.errors import SqlglotError

from industrial_kpi_engine.cache_engine.cache_key import (
    CacheContext,
    CacheError,
    CacheKey,
    build_key,
    execution_settings,
    source_dependencies,
    verify_settings,
)
from industrial_kpi_engine.cache_engine.cache_metrics import CacheMetrics
from industrial_kpi_engine.cache_engine.duckdb_cache import DiskArtifact, DuckDBCache
from industrial_kpi_engine.cache_engine.invalidation import InvalidationProof, prove, still_valid
from industrial_kpi_engine.cache_engine.memory_cache import CacheMetadata, MemoryCache
from industrial_kpi_engine.cache_engine.subquery_cache import rewrite
from industrial_kpi_engine.configuration.models import CacheConfig
from industrial_kpi_engine.core.exceptions import UnsupportedSQLError
from industrial_kpi_engine.ingestion.change_journal import ChangeJournal
from industrial_kpi_engine.ingestion.duckdb_manager import StagingError, fetch_arrow
from industrial_kpi_engine.sql_engine.analyzer import ColumnRef, TableIdentity
from industrial_kpi_engine.sql_engine.executor import (
    CompiledPlan,
    SQLExecutionError,
    SQLQuerySession,
)
from industrial_kpi_engine.sql_engine.subquery_analyzer import Subquery

_MB = 1024 * 1024
_MISS = object()
_OPTIONAL = (
    CacheError,
    StagingError,
    SQLExecutionError,
    UnsupportedSQLError,
    SqlglotError,
    duckdb.Error,
    OSError,
    pa.ArrowException,
    MemoryError,
    OverflowError,
    RecursionError,
    ValueError,
)
Output = Literal["rows", "arrow", "scalar"]


@dataclass(slots=True)
class _Observation:
    requests: int = 0
    elapsed_ns: int = 0
    estimated_bytes: int = 0


class CacheManager:
    def __init__(self, config: CacheConfig, *, journal: ChangeJournal | None = None) -> None:
        self.config = config.model_copy(deep=True)
        self._journal = journal
        self._metrics = CacheMetrics()
        self._store = MemoryCache(
            config.max_entries,
            config.memory_limit_mb * _MB,
            config.disk_limit_mb * _MB,
            config.ttl_seconds,
            self._metrics,
        )
        self._disk = DuckDBCache(config.scratch_directory)
        self._disk_lock = Lock()
        self._guard = Lock()
        self._history: OrderedDict[str, _Observation] = OrderedDict()
        self._versions: OrderedDict[tuple[str, TableIdentity], tuple[int, str]] = OrderedDict()
        self._flights: dict[str, tuple[Any, int]] = {}

    def key(
        self,
        session: SQLQuerySession,
        fingerprint: str,
        params: Mapping[str, Any],
        context: CacheContext,
        *,
        tables: tuple[TableIdentity, ...],
        columns: tuple[ColumnRef, ...] = (),
        kind: str = "manual",
        frozen: bool = False,
        correlations: Mapping[str, Any] | None = None,
    ) -> CacheKey:
        session.require_snapshot()
        result = build_key(
            session,
            fingerprint,
            params,
            source_dependencies(session, tables, columns),
            context,
            kind=kind,
            cross_cycle=self.config.cross_cycle_cache,
            shared=self.config.shared_cache,
            frozen=frozen,
            correlations=correlations,
        )
        if not self.config.granular_invalidation:
            self._retire_stale(result)
        return result

    def _retire_stale(self, key: CacheKey) -> None:
        changed = {}
        with self._guard:
            for dep in key.dependencies:
                table = key.store, dep.identity
                observed = self._versions.get(table)
                current = dep.version, dep.schema_version
                if observed != current and (observed is None or dep.version >= observed[0]):
                    self._versions[table] = current
                    self._versions.move_to_end(table)
                    changed[dep.identity] = dep
            while len(self._versions) > self.config.max_entries * 2:
                self._versions.popitem(last=False)
        if changed:
            self._store.invalidate(
                lambda old: old.store == key.store
                and any(
                    dep.identity in changed
                    and (
                        dep.version < changed[dep.identity].version
                        or (
                            dep.version == changed[dep.identity].version
                            and dep.schema_version != changed[dep.identity].schema_version
                        )
                    )
                    for dep in old.dependencies
                )
            )

    def _validate(self, key: CacheKey, session: SQLQuerySession) -> None:
        session.require_snapshot()
        if (
            key.store != session.staging.cache_identity
            or key.staging_version != session.staging_version
        ):
            raise CacheError("Build the cache key in the caller's current pinned snapshot")
        if key.settings != execution_settings(session):
            raise CacheError("Cache key execution settings differ from the pinned snapshot")
        columns = tuple((dep.identity, col) for dep in key.dependencies for col in dep.columns)
        if (
            source_dependencies(session, tuple(dep.identity for dep in key.dependencies), columns)
            != key.dependencies
        ):
            raise CacheError("Cache key dependencies differ from the pinned snapshot")

    def get(self, key: CacheKey, *, session: SQLQuerySession) -> Any | None:
        self._validate(key, session)
        if not self.config.enabled:
            return None
        try:
            result = self._read(key)
        except _OPTIONAL as exc:
            self._fallback(exc)
            self._store.invalidate(lambda old: old.address == key.address)
            return None
        return None if result is _MISS else result

    def get_metadata(self, key: CacheKey, *, session: SQLQuerySession) -> CacheMetadata | None:
        self._validate(key, session)
        return self._store.metadata(key)

    def put(
        self, key: CacheKey, value: Any, *, session: SQLQuerySession, execution_ns: int = 0
    ) -> bool:
        self._validate(key, session)
        try:
            return self.config.enabled and self._put(key, value, execution_ns, explicit=True)
        except _OPTIONAL as exc:
            self._fallback(exc)
            return False

    def get_or_compute(
        self, key: CacheKey, compute_fn: Callable[[], Any], *, session: SQLQuerySession
    ) -> Any:
        self._validate(key, session)
        if not self.config.enabled:
            return compute_fn()
        with self._flight(key.address):
            try:
                existing = self._read(key)
                if existing is not _MISS:
                    return existing
            except _OPTIONAL as exc:
                self._fallback(exc)
                self._store.invalidate(lambda old: old.address == key.address)
            started = perf_counter_ns()
            value = compute_fn()
            try:
                self._put(key, value, perf_counter_ns() - started, explicit=True)
            except _OPTIONAL as exc:
                self._fallback(exc)
            return value

    def execute_cached(
        self,
        sql: str,
        params: Mapping[str, Any] | None,
        context: CacheContext,
        *,
        session: SQLQuerySession,
        output: Output = "rows",
    ) -> Any:
        session.require_snapshot()
        if not self.config.enabled:
            return _ordinary(session, sql, params, output)
        plan = session.compile(sql)
        values = session.resolved_bindings(plan, params)
        try:
            key = self._query_key(session, plan, values, context, output)
        except _OPTIONAL as exc:
            self._fallback(exc)
            return _ordinary(session, sql, params, output)

        # Admission uses prior uncached cost and repetition. No cache entry is mandatory.
        observed = self._observe(key.logical)
        hot = self._hot(observed, context)
        cacheable = self.config.query_result_cache and _deterministic(plan)
        if cacheable:
            with self._flight(key.address):
                result = self._cached_result(session, key, plan, values)
                if result is not _MISS:
                    return result
                if hot and output == "arrow":
                    result = self._materialized_result(session, key, plan, values, observed)
                    if result is not _MISS:
                        return result
                return self._measure_query(
                    session,
                    sql,
                    params,
                    context,
                    output,
                    plan,
                    values,
                    key,
                    hot,
                    cacheable,
                    observed.requests,
                )
        return self._measure_query(
            session,
            sql,
            params,
            context,
            output,
            plan,
            values,
            key,
            hot,
            False,
            observed.requests,
        )

    @contextmanager
    def query_batches_cached(
        self,
        sql: str,
        params: Mapping[str, Any] | None,
        context: CacheContext,
        *,
        session: SQLQuerySession,
    ) -> Iterator[pa.RecordBatchReader]:
        """Stream Arrow batches. Keep the lease and pinned snapshot until the reader closes."""
        session.require_snapshot()
        plan = session.compile(sql)
        values = session.resolved_bindings(plan, params)
        key = None
        if self.config.enabled and self.config.query_result_cache and _deterministic(plan):
            try:
                key = self._query_key(session, plan, values, context, "arrow")
                observed = self._observe(key.logical)
                with self._flight(key.address):
                    if not self._store.has(key) and self._hot(observed, context):
                        self._spool(session, key, plan, values, observed.estimated_bytes)
            except _OPTIONAL as exc:
                self._fallback(exc)
        if key is not None:
            with ExitStack() as stack:
                cached_reader = None
                started = perf_counter_ns()
                try:
                    hit = stack.enter_context(self._store.lease(key))
                    if hit is not None:
                        cached_reader = stack.enter_context(_value_reader(hit[1]))
                except _OPTIONAL as exc:
                    self._fallback(exc)
                    self._store.invalidate(lambda entry: entry.address == key.address)
                if cached_reader is not None:
                    self._metrics.add("retrieval_ns", perf_counter_ns() - started)
                    yield cached_reader
                    return
        started = perf_counter_ns()
        with session.query_batches(sql, params) as reader:
            yield reader
        if key is not None:
            self._record(key.logical, perf_counter_ns() - started, 0)

    def _measure_query(
        self,
        session: SQLQuerySession,
        sql: str,
        params: Mapping[str, Any] | None,
        context: CacheContext,
        output: Output,
        plan: CompiledPlan,
        values: dict[str, Any],
        key: CacheKey,
        hot: bool,
        cacheable: bool,
        requests: int,
    ) -> Any:
        started = perf_counter_ns()
        result = _MISS
        if (
            self.config.automatic_subquery_cache
            and _deterministic(plan)
            and plan.subqueries
            and (
                hot
                or requests >= self.config.min_reuse_count
                or context.reuse_hint > 1
                or len({query.fingerprint for query in plan.subqueries}) < len(plan.subqueries)
            )
        ):
            result = self._subqueries(session, plan, values, context, output, key.settings)
        if result is _MISS:
            result = _ordinary(session, sql, params, output)
        elapsed = perf_counter_ns() - started
        size = self._size(result)
        self._record(key.logical, elapsed, size)
        if cacheable and hot:
            try:
                self._put(key, result, elapsed, explicit=False)
            except _OPTIONAL as exc:
                self._fallback(exc)
        return result

    def _cached_result(
        self,
        session: SQLQuerySession,
        key: CacheKey,
        plan: CompiledPlan,
        values: dict[str, Any],
    ) -> Any:
        try:
            value = self._read(key)
            if value is not _MISS or not self.config.granular_invalidation:
                return value
            old = self._store.predecessor(key)
            proof = prove(plan.optimized_ast, session.catalog, values, key) if old else None
            if old and proof and self._promote(session, old, key, proof):
                return self._read(key, count_miss=False)
            if old:
                self._store.invalidate(lambda item: item.address == old.address)
        except _OPTIONAL as exc:
            self._fallback(exc)
            self._store.invalidate(lambda candidate: candidate.address == key.address)
        return _MISS

    def _promote(
        self, session: SQLQuerySession, old: CacheKey, key: CacheKey, proof: InvalidationProof
    ) -> bool:
        if self._journal is None or self._journal.db is not session.staging:
            return False
        with _optional_reader(session, key.settings) as connection:
            return still_valid(self._journal, connection, old, key, proof) and self._store.promote(
                old, key
            )

    def _query_key(
        self,
        session: SQLQuerySession,
        plan: CompiledPlan,
        values: dict[str, Any],
        output_context: CacheContext,
        output: Output,
    ) -> CacheKey:
        actual_tables = {
            entry.identity
            for table in plan.optimized_ast.find_all(exp.Table)
            if (entry := session.catalog.physical(table)) is not None
        }
        if not actual_tables <= set(plan.analysis.tables):
            raise CacheError("Cache analysis did not establish complete source dependencies")
        return self.key(
            session,
            plan.optimized_fingerprint,
            values,
            output_context,
            kind=output,
            tables=plan.analysis.tables,
            columns=plan.analysis.columns,
            frozen=bool(plan.system_parameters),
        )

    def _subqueries(
        self,
        session: SQLQuerySession,
        plan: CompiledPlan,
        values: dict[str, Any],
        context: CacheContext,
        output: Output,
        settings: tuple[Any, ...],
    ) -> Any:
        try:
            with (
                _optional_reader(session, settings) as connection,
                rewrite(
                    connection,
                    plan,
                    session.catalog,
                    values,
                    lambda candidate, sql, params: self._subquery(
                        session,
                        connection,
                        context,
                        candidate,
                        sql,
                        params,
                    ),
                ) as (sql, params, count),
            ):
                if not count:
                    return _MISS
                result = connection.execute(sql, params)
                if output == "arrow":
                    value = fetch_arrow(result, session.arrow_max_bytes)
                else:
                    names = tuple(column[0] for column in result.description)
                    rows = result.fetchall()
                    if output == "scalar":
                        if len(names) != 1 or len(rows) != 1:
                            return _MISS
                        value = rows[0][0]
                    else:
                        if len(set(names)) != len(names):
                            return _MISS
                        value = [dict(zip(names, row, strict=True)) for row in rows]
                self._metrics.add("reused_subqueries", count)
                return value
        except _OPTIONAL as exc:
            self._fallback(exc)
            return _MISS

    @contextmanager
    def _subquery(
        self,
        session: SQLQuerySession,
        connection: duckdb.DuckDBPyConnection,
        context: CacheContext,
        candidate: Subquery,
        sql: str,
        values: dict[str, Any],
    ) -> Iterator[pa.Table | None]:
        key = self.key(
            session,
            candidate.fingerprint,
            values,
            context,
            kind="subquery",
            tables=candidate.tables,
            columns=candidate.columns,
        )
        with self._flight(key.address):
            if not self._store.has(key):
                self._metrics.add("misses")
                self._collect_subquery(connection, key, sql, values)
        with self._store.lease(key, count_miss=False) as materialized:
            value = materialized[1] if materialized is not None else None
            yield value if isinstance(value, pa.Table) else None

    def _collect_subquery(
        self,
        connection: duckdb.DuckDBPyConnection,
        key: CacheKey,
        sql: str,
        values: dict[str, Any],
    ) -> bool:
        started = perf_counter_ns()
        with _reader(connection, sql, values) as reader:
            batches: list[pa.RecordBatch] = []
            size = 0
            for batch in reader:
                size += batch.nbytes
                if size > min(self.config.subquery_limit_mb, self.config.memory_limit_mb) * _MB:
                    return False
                batches.append(batch)
            value = pa.Table.from_batches(batches, schema=reader.schema)
        elapsed = perf_counter_ns() - started
        self._metrics.add("materialization_ns", elapsed)
        if elapsed < self.config.min_compute_time_ms * 1_000_000:
            return False
        return self._put(key, value, elapsed, explicit=False, allow_disk=False)

    def _materialized_result(
        self,
        session: SQLQuerySession,
        key: CacheKey,
        plan: CompiledPlan,
        values: dict[str, Any],
        observed: _Observation,
    ) -> Any:
        try:
            if self._spool(session, key, plan, values, observed.estimated_bytes):
                return self._read(key, count_miss=False)
        except _OPTIONAL as exc:
            self._fallback(exc)
            self._store.invalidate(lambda item: item.address == key.address)
        return _MISS

    def _spool(
        self,
        session: SQLQuerySession,
        key: CacheKey,
        plan: CompiledPlan,
        values: dict[str, Any],
        estimated: int,
    ) -> bool:
        started = perf_counter_ns()
        threshold = min(self.config.memory_limit_mb, self.config.disk_threshold_mb) * _MB
        with (
            _optional_reader(session, key.settings) as connection,
            _reader(connection, plan.optimized_sql, values) as reader,
        ):
            batches: list[pa.RecordBatch] = []
            size = 0
            for batch in reader:
                size += batch.nbytes
                if size > threshold:
                    with self._disk_lock:
                        artifact = self._disk.materialize(
                            reader.schema,
                            chain(batches, (batch,), reader),
                            self._store.disk_budget(max(size * 2, estimated)),
                        )
                        return self._admit_disk(key, artifact, started)
                batches.append(batch)
            table = pa.Table.from_batches(batches, schema=reader.schema)
        elapsed = perf_counter_ns() - started
        self._metrics.add("materialization_ns", elapsed)
        return self._put(key, table, elapsed, explicit=False, allow_disk=False)

    def _admit_disk(self, key: CacheKey, artifact: DiskArtifact, started: int) -> bool:
        elapsed = perf_counter_ns() - started
        self._metrics.add("materialization_ns", elapsed)
        try:
            if self._store.put(_metadata(key, artifact, _key_size(key), elapsed), artifact):
                return True
        except BaseException:
            artifact.remove()
            raise
        artifact.remove()
        return False

    def _put(
        self,
        key: CacheKey,
        value: Any,
        elapsed: int,
        *,
        explicit: bool,
        allow_disk: bool = True,
    ) -> bool:
        weight = self._size(value)
        if (
            isinstance(value, pa.Table)
            and allow_disk
            and weight > self.config.disk_threshold_mb * _MB
        ):
            with self._disk_lock:
                started = perf_counter_ns()
                artifact = self._disk.materialize(
                    value.schema,
                    iter(value.to_reader(max_chunksize=8192)),
                    self._store.disk_budget(weight),
                )
                return self._admit_disk(key, artifact, started)
        if weight + _key_size(key) > self.config.memory_limit_mb * _MB:
            return False
        if not explicit and elapsed < self.config.min_compute_time_ms * 1_000_000:
            return False
        started = perf_counter_ns()
        owned = value if isinstance(value, pa.Table) else deepcopy(value)
        self._metrics.add("materialization_ns", perf_counter_ns() - started)
        return self._store.put(_metadata(key, owned, weight + _key_size(key), elapsed), owned)

    def _read(self, key: CacheKey, *, count_miss: bool = True) -> Any:
        started = perf_counter_ns()
        with self._store.lease(key, count_miss=count_miss) as hit:
            if hit is None:
                return _MISS
            metadata, value = hit
            if isinstance(value, DiskArtifact):
                with value.reader() as reader:
                    value = reader.read_all()
            elif not isinstance(value, pa.Table):
                value = deepcopy(value)
            elapsed = perf_counter_ns() - started
            self._metrics.add("retrieval_ns", elapsed)
            self._metrics.add("estimated_saved_ns", max(0, metadata.execution_ns - elapsed))
            return value

    def _observe(self, key: str) -> _Observation:
        with self._guard:
            entry = self._history.setdefault(key, _Observation())
            entry.requests += 1
            self._history.move_to_end(key)
            while len(self._history) > self.config.max_entries:
                self._history.popitem(last=False)
            return _Observation(entry.requests, entry.elapsed_ns, entry.estimated_bytes)

    def _record(self, key: str, elapsed: int, size: int) -> None:
        with self._guard:
            if entry := self._history.get(key):
                entry.elapsed_ns, entry.estimated_bytes = elapsed, size

    def _hot(self, entry: _Observation, context: CacheContext) -> bool:
        expected = max(entry.requests, context.reuse_hint)
        threshold = max(
            self.config.min_compute_time_ms * 1_000_000,
            entry.estimated_bytes * 2,  # Conservative charge for materialization and retrieval.
        )
        return expected >= self.config.min_reuse_count and entry.elapsed_ns > threshold

    def _size(self, value: Any) -> int:
        if isinstance(value, pa.Table):
            return int(value.get_total_buffer_size()) + 1024
        return _python_size(value, self.config.memory_limit_mb * _MB)

    @contextmanager
    def _flight(self, address: str) -> Iterator[None]:
        if not self.config.single_flight_enabled:
            yield
            return
        with self._guard:
            lock, owners = self._flights.get(address, (Lock(), 0))
            self._flights[address] = lock, owners + 1
        try:
            with lock:
                yield
        finally:
            with self._guard:
                _, owners = self._flights[address]
                if owners == 1:
                    del self._flights[address]
                else:
                    self._flights[address] = lock, owners - 1

    def _fallback(self, error: BaseException) -> None:
        if isinstance(error, duckdb.InterruptException):
            raise SQLExecutionError("Cached query was cancelled") from None
        self._metrics.add("fallbacks")

    def invalidate_table(self, source_table: TableIdentity) -> int:
        return self._store.invalidate(
            lambda key: any(dep.identity == source_table for dep in key.dependencies)
        )

    def invalidate_version(self, source_table: TableIdentity, version: int) -> int:
        return self._store.invalidate(
            lambda key: any(
                dep.identity == source_table and dep.version == version for dep in key.dependencies
            )
        )

    def invalidate_kpi(self, kpi_id: str) -> int:
        return self._store.invalidate(lambda key: key.namespace == f"kpi:{kpi_id}")

    def clear_cycle(self, cycle_id: str) -> int:
        return self._store.invalidate(lambda key: key.cycle_local and key.cycle_id == cycle_id)

    def get_stats(self) -> dict[str, int | float]:
        return {**self._store.usage(), **self._metrics.snapshot()}

    def bind(self, session: SQLQuerySession, context: CacheContext) -> "CachedQueryExecutor":
        session.require_snapshot()
        return CachedQueryExecutor(self, session, context)

    def close(self) -> None:
        with self._disk_lock:
            if not self._store.close():
                raise CacheError("Close active cache readers before closing the manager")
            self._disk.close()

    def __enter__(self) -> "CacheManager":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


@dataclass(frozen=True, slots=True)
class CachedQueryExecutor:
    manager: CacheManager
    session: SQLQuerySession
    context: CacheContext

    def execute(
        self, sql: str, parameters: Mapping[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        return cast(
            list[dict[str, Any]],
            self.manager.execute_cached(sql, parameters, self.context, session=self.session),
        )

    def scalar(self, sql: str, params: Mapping[str, Any] | None = None) -> Any:
        return self.manager.execute_cached(
            sql, params, self.context, session=self.session, output="scalar"
        )

    def query_arrow(self, sql: str, params: Mapping[str, Any] | None = None) -> pa.Table:
        return self.manager.execute_cached(
            sql, params, self.context, session=self.session, output="arrow"
        )

    def query_batches(
        self, sql: str, params: Mapping[str, Any] | None = None
    ) -> AbstractContextManager[pa.RecordBatchReader]:
        return self.manager.query_batches_cached(sql, params, self.context, session=self.session)

    def explain(
        self, sql: str, params: Mapping[str, Any] | None = None, *, analyze: bool = False
    ) -> str:
        return self.session.explain(sql, params, analyze=analyze)

    def cancel(self) -> bool:
        return self.session.cancel()


def _ordinary(
    session: SQLQuerySession, sql: str, params: Mapping[str, Any] | None, output: Output
) -> Any:
    if output == "arrow":
        return session.query_arrow(sql, params)
    if output == "scalar":
        return session.scalar(sql, params)
    return session.execute(sql, params)


def _deterministic(plan: CompiledPlan) -> bool:
    return not (set(plan.analysis.nondeterminism) - {"clock-dependent expression"})


def _key_size(key: CacheKey) -> int:
    return 1024 + len(key.bindings.encode()) + 256 * len(key.dependencies)


def _metadata(key: CacheKey, value: Any, weight: int, elapsed: int) -> CacheMetadata:
    now = datetime.now(UTC)
    rows: int | None
    location = None
    if isinstance(value, DiskArtifact):
        storage, schema, rows, size = "duckdb", str(value.schema), value.rows, value.size
        location = str(value.path)
    elif isinstance(value, pa.Table):
        storage, schema, rows, size = "arrow", str(value.schema), value.num_rows, 0
    else:
        storage, schema, rows, size = (
            "memory",
            None,
            len(value) if isinstance(value, list) else None,
            0,
        )
    return CacheMetadata(
        key, storage, location, type(value).__name__, schema, rows, weight, size, now, now, elapsed
    )


@contextmanager
def _optional_reader(
    session: SQLQuerySession,
    settings: tuple[Any, ...],
) -> Iterator[duckdb.DuckDBPyConnection]:
    with session.cache_reader() as connection:
        verify_settings(connection, settings)
        yield connection


@contextmanager
def _reader(
    connection: duckdb.DuckDBPyConnection,
    sql: str,
    params: dict[str, Any],
) -> Iterator[pa.RecordBatchReader]:
    reader = connection.execute(sql, params).fetch_record_batch(8192)
    try:
        yield reader
    finally:
        reader.close()


@contextmanager
def _value_reader(value: Any) -> Iterator[pa.RecordBatchReader]:
    if isinstance(value, DiskArtifact):
        with value.reader() as reader:
            yield reader
    elif isinstance(value, pa.Table):
        reader = value.to_reader(max_chunksize=8192)
        try:
            yield reader
        finally:
            reader.close()
    else:
        raise CacheError("Cached value is not an Arrow or DuckDB dataset")


def _python_size(value: Any, limit: int) -> int:
    def walk(item: Any, remaining: int, depth: int) -> int:
        size = getsizeof(item)
        if depth > 16 or remaining < size:
            return remaining + 1
        if isinstance(item, dict | tuple | list | set | frozenset):
            children: Iterable[Any] = (
                chain.from_iterable(item.items()) if isinstance(item, dict) else item
            )
            for child in children:
                size += walk(child, remaining - size, depth + 1)
                if size > remaining:
                    break
            return size
        if (
            item is not None
            and not isinstance(item, bool | int | float | str | bytes | bytearray)
            and (type(item).__module__ not in {"decimal", "datetime", "uuid"})
        ):
            return remaining + 1
        return size

    return walk(value, limit, 0)
