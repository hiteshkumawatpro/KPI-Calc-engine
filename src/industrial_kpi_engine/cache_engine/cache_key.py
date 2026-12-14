"""Type-preserving cache identities scoped to a committed staging snapshot."""

from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from json import dumps
from struct import pack
from typing import TYPE_CHECKING, Any
from uuid import UUID

from industrial_kpi_engine.core.exceptions import KPIEngineError
from industrial_kpi_engine.sql_engine.analyzer import ColumnRef, TableIdentity
from industrial_kpi_engine.sql_engine.fingerprint import digest

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection

    from industrial_kpi_engine.sql_engine.executor import SQLQuerySession


class CacheError(KPIEngineError):
    """The optional cache cannot safely use the supplied request."""


def typed(value: Any) -> Any:
    if value is None or type(value) in {bool, int, str}:
        return [type(value).__name__, value]
    if type(value) is float:
        return ["float64", pack("!d", value).hex()]
    if isinstance(value, Decimal):
        return ["decimal", value.as_tuple()]
    if isinstance(value, datetime | time):
        return [
            type(value).__name__,
            value.isoformat(),
            value.fold,
            getattr(value.tzinfo, "key", None),
        ]
    if isinstance(value, date):
        return ["date", value.isoformat()]
    if isinstance(value, timedelta):
        return ["timedelta", value.days, value.seconds, value.microseconds]
    if isinstance(value, bytes | bytearray | memoryview):
        return [type(value).__name__, bytes(value).hex()]
    if isinstance(value, UUID):
        return ["uuid", value.hex]
    if isinstance(value, list | tuple):
        return [type(value).__name__, [typed(part) for part in value]]
    if isinstance(value, Mapping) and all(isinstance(name, str) for name in value):
        return ["mapping", {name: typed(part) for name, part in value.items()}]
    raise CacheError(f"Unsupported cache binding type: {type(value).__name__}")


@dataclass(frozen=True, slots=True)
class CacheContext:
    kpi_id: str
    shared_namespace: str | None = None
    cycle_id: str | None = None
    cycle_local: bool = False
    window_start: date | datetime | None = None
    window_end: date | datetime | None = None
    reuse_hint: int = 0


@dataclass(frozen=True, slots=True)
class Dependency:
    identity: TableIdentity
    version: int
    schema_version: str
    columns: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class CacheKey:
    address: str
    logical: str
    fingerprint: str
    store: str
    namespace: str
    cycle_id: str | None
    cycle_local: bool
    staging_version: int
    dependencies: tuple[Dependency, ...]
    bindings: str
    window_start: date | datetime | None
    window_end: date | datetime | None
    settings: tuple[Any, ...]


_SETTINGS_SQL = """
    SELECT name, value FROM duckdb_settings()
    WHERE lower(name) IN (
        'timezone', 'default_collation', 'default_order', 'default_null_order',
        'preserve_insertion_order', 'scalar_subquery_error_on_multiple_rows',
        'ieee_floating_point_ops', 'old_implicit_casting', 'arrow_output_version',
        'arrow_lossless_conversion', 'produce_arrow_string_view'
    ) ORDER BY name
"""


def execution_settings(session: "SQLQuerySession") -> tuple[Any, ...]:
    return tuple(session.staging.execute(_SETTINGS_SQL))


def verify_settings(connection: "DuckDBPyConnection", expected: tuple[Any, ...]) -> None:
    if tuple(connection.execute(_SETTINGS_SQL).fetchall()) != expected:
        raise CacheError("Optional cache reader has different execution settings")


def source_dependencies(
    session: "SQLQuerySession", tables: tuple[TableIdentity, ...], columns: tuple[ColumnRef, ...]
) -> tuple[Dependency, ...]:
    available = {entry.identity: entry for entry in session.catalog.tables}
    output = []
    for identity in sorted(set(tables)):
        entry = available.get(identity)
        if entry is None:
            raise CacheError("Cache dependency is absent from the pinned catalog")
        rows = session.staging.execute(
            "SELECT version FROM _kpi_meta.source_tables WHERE source_key = ?", (dumps(identity),)
        )
        if not rows or rows[0][0] is None or not 1 <= rows[0][0] <= session.staging_version:
            raise CacheError("Cache dependency has no verified version in the pinned snapshot")
        output.append(
            Dependency(
                identity,
                int(rows[0][0]),
                digest(asdict(entry)),
                tuple(sorted({column for source, column in columns if source == identity})),
            )
        )
    return tuple(output)


def build_key(
    session: "SQLQuerySession",
    fingerprint: str,
    values: Mapping[str, Any],
    dependencies: tuple[Dependency, ...],
    context: CacheContext,
    *,
    kind: str,
    cross_cycle: bool,
    shared: bool,
    frozen: bool = False,
    correlations: Mapping[str, Any] | None = None,
) -> CacheKey:
    if not context.kpi_id.strip() or not fingerprint:
        raise CacheError("A KPI ID and a fingerprint are required")
    cycle_local = context.cycle_local or not cross_cycle
    if cycle_local and not context.cycle_id:
        raise CacheError("Cycle-local caching requires a cycle ID")
    if context.shared_namespace is not None and not context.shared_namespace.strip():
        raise CacheError("Shared cache namespace cannot be empty")
    namespace = (
        f"shared:{context.shared_namespace}"
        if shared and context.shared_namespace is not None
        else f"kpi:{context.kpi_id}"
    )
    bindings = dumps(typed(values), sort_keys=True, separators=(",", ":"))
    if len(bindings) > 64_000:
        raise CacheError("Cache binding metadata is too large")
    settings = execution_settings(session)
    store = session.staging.cache_identity
    logical = digest(
        (
            "kpi-result-v1",
            store,
            namespace,
            kind,
            fingerprint,
            settings,
            context.cycle_id if cycle_local else None,
            bindings,
            typed(correlations),
            typed(context.window_start),
            typed(context.window_end),
            typed(session.calculated_at) if frozen else None,
            [(dep.identity, dep.schema_version, dep.columns) for dep in dependencies],
        )
    )
    address = digest((logical, [(dep.identity, dep.version) for dep in dependencies]))
    return CacheKey(
        address,
        logical,
        fingerprint,
        store,
        namespace,
        context.cycle_id,
        cycle_local,
        session.staging_version,
        dependencies,
        bindings,
        context.window_start,
        context.window_end,
        settings,
    )
