"""SQL compilation and snapshot-bound execution for the KPI SDK."""

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from threading import Lock, get_ident
from time import perf_counter
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import pyarrow as pa  # type: ignore[import-untyped]
from sqlglot import exp
from sqlglot.errors import SqlglotError

from industrial_kpi_engine.configuration.models import SQLEngineConfig
from industrial_kpi_engine.core.exceptions import KPIEngineError, UnsupportedSQLError
from industrial_kpi_engine.core.logging import get_logger
from industrial_kpi_engine.ingestion.staging_manager import StagingManager
from industrial_kpi_engine.ingestion.synchronization_manager import SynchronizationManager
from industrial_kpi_engine.sql_engine.analyzer import (
    QueryAnalysis,
    SQLCatalog,
    TableIdentity,
    bind_tree,
    inspect,
    parameters,
)
from industrial_kpi_engine.sql_engine.fingerprint import fingerprint, normalized, semantics
from industrial_kpi_engine.sql_engine.optimizer import optimize_tree, repeated_expressions
from industrial_kpi_engine.sql_engine.parser import FROZEN_DATE, FROZEN_PARAM, parse_query
from industrial_kpi_engine.sql_engine.plan_cache import PlanCache
from industrial_kpi_engine.sql_engine.subquery_analyzer import Subquery, extract
from industrial_kpi_engine.sql_engine.translator import parameter_types, render, translate_tree


class SQLExecutionError(KPIEngineError):
    """SQL execution failed within the pinned staging snapshot."""


@dataclass(frozen=True, slots=True)
class CompiledPlan:
    original_sql: str
    translated_sql: str
    optimized_sql: str
    original_fingerprint: str
    translated_fingerprint: str
    optimized_fingerprint: str
    analysis: QueryAnalysis
    subqueries: tuple[Subquery, ...]
    repeated: tuple[tuple[str, int], ...]
    parameter_types: tuple[tuple[str, str], ...]
    system_parameters: tuple[str, ...]
    _ast: exp.Expression = field(repr=False, compare=False)
    _optimized_ast: exp.Expression = field(repr=False, compare=False)

    @property
    def ast(self) -> exp.Expression:
        return self._ast.copy()

    @property
    def optimized_ast(self) -> exp.Expression:
        return self._optimized_ast.copy()

    def cache_weight(self) -> int:
        sql_bytes = sum(
            len(sql.encode())
            for sql in (
                self.original_sql,
                self.translated_sql,
                self.optimized_sql,
                *(
                    text
                    for query in self.subqueries
                    for text in (query.original_sql, query.normalized_sql)
                ),
            )
        )
        return sql_bytes + 384 * sum(1 for _ in self._ast.walk())


class SQLEngine:
    def __init__(
        self,
        config: SQLEngineConfig,
        *,
        catalog: SQLCatalog | None = None,
        source_timezone: str = "UTC",
    ) -> None:
        self.config = config.model_copy(deep=True)
        self.catalog = catalog if catalog is not None else SQLCatalog()
        self.timezone = ZoneInfo(config.source_timezone or source_timezone)
        self._cache: PlanCache[CompiledPlan] = PlanCache(self.config.max_cached_plans)

    def parse(self, sql: str, dialect: str | None = None) -> exp.Expression:
        return parse_query(sql, dialect or self.config.source_dialect)

    def analyze(self, sql: str) -> QueryAnalysis:
        tree = bind_tree(self.parse(sql), self.catalog, self.config.source_dialect)
        return inspect(tree, self.catalog)

    def translate(self, sql: str) -> str:
        return self.compile(sql).translated_sql

    def optimize(self, sql: str) -> str:
        return self.compile(sql).optimized_sql

    def extract_subqueries(
        self,
        sql: str,
        params: Mapping[str, Any] | None = None,
    ) -> tuple[Subquery, ...]:
        if not self.config.subquery_analysis_enabled:
            return ()
        original = self.parse(sql)
        bound = bind_tree(original, self.catalog, self.config.source_dialect)
        subqueries = extract(
            original,
            bound,
            self.catalog,
            context=lambda refs: semantics(self.catalog, self.config, self.timezone.key, refs),
            source_dialect=self.config.source_dialect,
        )
        return (
            tuple(query.with_bindings(params) for query in subqueries)
            if params is not None
            else subqueries
        )

    def fingerprint(self, sql: str) -> str:
        tree = self.parse(sql)
        bound = bind_tree(tree, self.catalog, self.config.source_dialect)
        selected = inspect(bound, self.catalog).tables
        context = semantics(self.catalog, self.config, self.timezone.key, selected)
        return fingerprint(tree, context, stage="original", dialect=self.config.source_dialect)

    def normalize(self, sql: str, *, source_dialect: str = "tsql") -> str:
        return normalized(self.parse(sql, source_dialect), source_dialect)

    def dependencies(self, sql: str) -> Mapping[str, frozenset[str]]:
        analysis = self.analyze(sql)
        return {
            ".".join(table): frozenset(
                column for identity, column in analysis.columns if identity == table
            )
            for table in analysis.tables
        }

    def compile(self, sql: str) -> CompiledPlan:
        return self._compile(sql, self.catalog)

    def _compile(self, sql: str, catalog: SQLCatalog) -> CompiledPlan:
        cache_key = sql, semantics(catalog, self.config, self.timezone.key)
        if self.config.compilation_cache_enabled and (cached := self._cache.get(cache_key)):
            return cached
        dialect = self.config.source_dialect
        try:
            original = self.parse(sql)
            bound = bind_tree(original, catalog, dialect)
            analysis = inspect(bound, catalog)
            context = semantics(catalog, self.config, self.timezone.key, analysis.tables)
            required_types = parameter_types(bound) if dialect == "tsql" else ()
            translated = translate_tree(bound, catalog, dialect)
            optimized = optimize_tree(translated, enabled=self.config.optimization_enabled)
            system = set(parameters(translated)) & {FROZEN_PARAM, FROZEN_DATE}
            expected = set(analysis.parameters) | system
            if any(set(parameters(tree)) != expected for tree in (translated, optimized)):
                raise UnsupportedSQLError("Translation or optimization changed query bindings")
            translated_sql = render(translated, catalog, strict=self.config.strict_translation)
            optimized_sql = render(optimized, catalog, strict=self.config.strict_translation)
            for generated in (translated_sql, optimized_sql):
                if set(parameters(parse_query(generated, "duckdb", generated=True))) != expected:
                    raise UnsupportedSQLError("Generated SQL changed query bindings")
            subqueries = (
                extract(
                    original,
                    bound,
                    catalog,
                    context=lambda refs: semantics(catalog, self.config, self.timezone.key, refs),
                    source_dialect=dialect,
                )
                if self.config.subquery_analysis_enabled
                else ()
            )
            plan = CompiledPlan(
                sql,
                translated_sql,
                optimized_sql,
                fingerprint(original, context, stage="original", dialect=dialect),
                fingerprint(translated, context, stage="translated"),
                fingerprint(optimized, context, stage="optimized"),
                analysis,
                subqueries,
                repeated_expressions(bound),
                required_types,
                tuple(sorted(system)),
                original,
                optimized,
            )
        except (SqlglotError, RecursionError, ValueError):
            raise UnsupportedSQLError("Unable to compile the SQL with verified semantics") from None
        if self.config.compilation_cache_enabled:
            self._cache.put(cache_key, plan, plan.cache_weight())
        return plan

    @contextmanager
    def snapshot(
        self,
        cdc: SynchronizationManager,
        *,
        calculated_at: datetime,
        source_id: str | None = None,
        database: str | None = None,
        staging_version: int | None = None,
    ) -> Iterator["SQLQuerySession"]:
        with cdc.read_version() as committed:
            if staging_version is not None and committed != staging_version:
                raise SQLExecutionError(
                    "Requested staging version is no longer the committed snapshot"
                )
            with self.bind(
                cdc.staging,
                staging_version=committed,
                calculated_at=calculated_at,
                source_id=source_id,
                database=database,
            ) as session:
                yield session

    @contextmanager
    def bind(
        self,
        staging: StagingManager,
        *,
        staging_version: int,
        calculated_at: datetime,
        source_id: str | None = None,
        database: str | None = None,
        sources: frozenset[TableIdentity] | None = None,
        arrow_max_bytes: int | None = None,
    ) -> Iterator["SQLQuerySession"]:
        """Use the caller's already-pinned read_version transaction."""
        if not staging.in_transaction or staging_version < 1 or calculated_at.utcoffset() is None:
            raise SQLExecutionError(
                "A pinned staging transaction and aware calculation time are required"
            )
        rows = staging.execute("""
            SELECT version, is_baseline FROM _kpi_meta.cdc_publications
            ORDER BY version DESC LIMIT 1
        """)
        if rows != [(staging_version, False)]:
            raise SQLExecutionError(
                "Staging snapshot does not match the caller's published version"
            )
        catalog = SQLCatalog.from_staging(
            staging, source_id=source_id, database=database, sources=sources
        )
        session = SQLQuerySession(
            self, staging, catalog, staging_version, calculated_at, arrow_max_bytes,
        )
        try:
            yield session
        finally:
            session._close()


class SQLQuerySession:
    """QueryExecutor implementation suitable for KPICalculationContext.query_executor."""

    def __init__(
        self,
        compiler: SQLEngine,
        staging: StagingManager,
        catalog: SQLCatalog,
        version: int,
        calculated_at: datetime,
        arrow_max_bytes: int | None = None,
    ) -> None:
        self._compiler, self._staging, self._catalog = compiler, staging, catalog
        self.staging_version = version
        self.calculated_at = calculated_at
        self.arrow_max_bytes = arrow_max_bytes
        self._thread = get_ident()
        self._guard = Lock()
        self._active = True
        self._running = False
        self._optional_connection: duckdb.DuckDBPyConnection | None = None
        self.last_elapsed_seconds: float | None = None

    def _close(self) -> None:
        with self._guard:
            self._active = False

    def compile(self, sql: str) -> CompiledPlan:
        return self._compiler._compile(sql, self._catalog)

    def require_snapshot(self) -> None:
        if get_ident() != self._thread or not self._active or not self._staging.in_transaction:
            raise SQLExecutionError("SQL session must run on its owning pinned snapshot thread")

    @property
    def staging(self) -> StagingManager:
        self.require_snapshot()
        return self._staging

    @property
    def catalog(self) -> SQLCatalog:
        self.require_snapshot()
        return self._catalog

    def resolved_bindings(
        self, plan: CompiledPlan, params: Mapping[str, Any] | None
    ) -> dict[str, Any]:
        self.require_snapshot()
        return self._bindings(plan, params)

    @contextmanager
    def cache_reader(self) -> Iterator[duckdb.DuckDBPyConnection]:
        self.require_snapshot()
        with self._staging.isolated_reader() as connection:
            with self._guard:
                previous = self._optional_connection
                self._optional_connection = connection
            try:
                rows = connection.execute(
                    "SELECT version, is_baseline FROM _kpi_meta.cdc_publications "
                    "ORDER BY version DESC LIMIT 1"
                ).fetchall()
                if rows != [(self.staging_version, False)]:
                    raise SQLExecutionError(
                        "Optional reader could not pin the same staging version"
                    )
                yield connection
            finally:
                with self._guard:
                    self._optional_connection = previous

    def extract_subqueries(
        self,
        sql: str,
        params: Mapping[str, Any] | None = None,
    ) -> tuple[Subquery, ...]:
        subqueries = self.compile(sql).subqueries
        return (
            tuple(query.with_bindings(params) for query in subqueries)
            if params is not None
            else subqueries
        )

    def _bindings(self, plan: CompiledPlan, params: Mapping[str, Any] | None) -> dict[str, Any]:
        values = dict(params) if params is not None else {}
        if set(values) != set(plan.analysis.parameters):
            raise SQLExecutionError("Missing or extra named SQL parameters")
        for name, kind in plan.parameter_types:
            value = values[name]
            if value is not None:
                values[name] = _check_binding(value, kind, self._compiler.timezone)
        if plan.system_parameters:
            local = self.calculated_at.astimezone(self._compiler.timezone)
            if FROZEN_DATE in plan.system_parameters:
                values[FROZEN_DATE] = local.date()
            if self._compiler.config.source_dialect == "tsql":
                # SQL Server datetime stores 300 ticks per second.
                ticks = (local.microsecond * 300 + 500_000) // 1_000_000
                local = local.replace(tzinfo=None, microsecond=0) + timedelta(
                    milliseconds=(ticks * 1000 + 150) // 300
                )
            if FROZEN_PARAM in plan.system_parameters:
                values[FROZEN_PARAM] = local
        return values

    def _run(
        self,
        sql: str,
        params: Mapping[str, Any] | None,
        *,
        arrow: bool,
        prefix: str = "",
    ) -> Any:
        self.require_snapshot()
        plan = self.compile(sql)
        bindings = self._bindings(plan, params)
        started = perf_counter()
        with self._guard:
            self._running = True
        try:
            return self._staging.execute_query(
                prefix + plan.optimized_sql,
                bindings,
                arrow=arrow,
                arrow_max_bytes=self.arrow_max_bytes,
            )
        except duckdb.Error as exc:
            raise SQLExecutionError(
                f"DuckDB {type(exc).__name__} for compiled plan {plan.optimized_fingerprint[:12]}"
            ) from None
        finally:
            with self._guard:
                self._running = False
            self.last_elapsed_seconds = perf_counter() - started
            if self._compiler.config.query_profiling_enabled:
                get_logger("sql").info(
                    "kpi_sql_finished",
                    query=plan.optimized_fingerprint,
                    version=self.staging_version,
                    elapsed_seconds=self.last_elapsed_seconds,
                )

    def execute(
        self, sql: str, parameters: Mapping[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        names, rows = self._run(sql, parameters, arrow=False)
        if len(set(names)) != len(names):
            raise SQLExecutionError("Use unique result column aliases for row output")
        return [dict(zip(names, row, strict=True)) for row in rows]

    def scalar(self, sql: str, params: Mapping[str, Any] | None = None) -> Any:
        names, rows = self._run(sql, params, arrow=False)
        if len(names) != 1 or len(rows) != 1:
            raise SQLExecutionError("Scalar execution requires exactly one row and one column")
        return rows[0][0]

    def query_arrow(self, sql: str, params: Mapping[str, Any] | None = None) -> pa.Table:
        return self._run(sql, params, arrow=True)

    @contextmanager
    def query_batches(
        self, sql: str, params: Mapping[str, Any] | None = None
    ) -> Iterator[pa.RecordBatchReader]:
        self.require_snapshot()
        plan = self.compile(sql)
        bindings = self._bindings(plan, params)
        started = perf_counter()
        with self._guard:
            self._running = True
        try:
            with self._staging.stream_query(plan.optimized_sql, bindings) as reader:
                yield reader
        finally:
            with self._guard:
                self._running = False
            self.last_elapsed_seconds = perf_counter() - started

    def explain(
        self,
        sql: str,
        params: Mapping[str, Any] | None = None,
        *,
        analyze: bool = False,
    ) -> str:
        _, rows = self._run(
            sql, params, arrow=False, prefix="EXPLAIN ANALYZE " if analyze else "EXPLAIN "
        )
        return "\n".join(str(row[-1]) for row in rows)

    def cancel(self) -> bool:
        with self._guard:
            if self._active and self._optional_connection is not None:
                self._optional_connection.interrupt()
                return True
            return self._active and self._running and self._staging.cancel(self._thread)


def _check_binding(value: Any, kind: str, timezone: ZoneInfo) -> Any:
    if kind == "timestamp" and isinstance(value, datetime):
        return (
            value.astimezone(timezone).replace(tzinfo=None)
            if value.utcoffset() is not None
            else value
        )
    if kind == "zoned" and isinstance(value, datetime) and value.utcoffset() is not None:
        return value.astimezone(UTC)
    if kind == "date" and type(value) is date:
        return value
    if kind == "integer" and type(value) is int and -(2**63) <= value < 2**63:
        return value
    if kind == "decimal":
        if type(value) is int and -(10**38) < value < 10**38:
            return Decimal(value)
        if isinstance(value, Decimal) and value.is_finite():
            _, digits, exponent = value.as_tuple()
            if isinstance(exponent, int) and max(len(digits) + max(0, exponent), -exponent) <= 38:
                return value
    if kind == "float" and type(value) is float and abs(value) < float("inf"):
        return value
    if (kind == "text" and isinstance(value, str)) or (kind == "boolean" and type(value) is bool):
        return value
    raise SQLExecutionError(f"Binding must be a compatible {kind} value")
