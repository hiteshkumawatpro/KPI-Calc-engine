"""Create and maintain metadata-backed DuckDB staging tables."""

from collections.abc import Sequence
from dataclasses import dataclass, replace
from hashlib import sha256
from json import dumps

import pyarrow as pa  # type: ignore[import-untyped]

from industrial_kpi_engine.configuration.models import DuckDBConfig, MSSQLTableOverride
from industrial_kpi_engine.ingestion.arrow_converter import arrow_type
from industrial_kpi_engine.ingestion.duckdb_manager import DuckDBManager, StagingError, identifier
from industrial_kpi_engine.ingestion.schema_discovery import ColumnMetadata
from industrial_kpi_engine.ingestion.source_registry import (
    INTERNAL_SCHEMAS,
    SourceTable,
    target_schema,
)
from industrial_kpi_engine.ingestion.staging_metadata import StagingMetadata
from industrial_kpi_engine.ingestion.type_mapper import TypeMapping

_SHADOW_PREFIX = "_kpi_shadow_"
_TYPE_ALIASES = {"TIMESTAMPTZ": "TIMESTAMP WITH TIME ZONE"}


@dataclass(frozen=True, slots=True)
class TableRef:
    schema: str
    name: str

    @property
    def sql(self) -> str:
        return f"{identifier(self.schema)}.{identifier(self.name)}"


def _shadow_table(target: TableRef, source_key: str) -> TableRef:
    return TableRef(target.schema, _SHADOW_PREFIX + sha256(source_key.encode("utf-8")).hexdigest())


@dataclass(frozen=True, slots=True)
class StagedTable:
    source: SourceTable
    source_key: str
    target: TableRef
    columns: tuple[tuple[ColumnMetadata, TypeMapping], ...]

    @property
    def shadow(self) -> TableRef:
        return _shadow_table(self.target, self.source_key)


def plan_table(
    source: SourceTable,
    override: MSSQLTableOverride | None = None,
    *,
    required_only: bool = True,
    include_capture_columns: bool = True,
) -> StagedTable:
    table = source.table
    source_key = dumps((table.source_id, table.database, table.schema_name, table.table_name))
    schema = target_schema(table.database, override)
    target = TableRef(schema, source.target_table)
    if schema.lower() in INTERNAL_SCHEMAS or target.name.lower().startswith(_SHADOW_PREFIX):
        raise StagingError(f"Reserved staging target name: {target.sql}")
    required = set(override.required_columns if override else ())
    if override and override.incremental_column:
        required.add(override.incremental_column)
    if override and override.hybrid_history_start is not None:
        required.update(override.hybrid_summary_columns)
    allowed = set(override.allow_lossy_columns if override else ())
    known = {column.name for column in source.columns}
    if unknown := (required | allowed) - known:
        raise StagingError(f"Unknown columns in staging configuration: {sorted(unknown)}")
    if required_only and required:
        required.update(source.unique_key)
        if source.event_timestamp_column:
            required.add(source.event_timestamp_column)
        if include_capture_columns:
            for instance in source.cdc.instances:
                required.update(instance.captured_columns)
                required.update(instance.key_columns)
        if missing := required - known:
            raise StagingError(f"CDC or key columns are no longer in the source: {sorted(missing)}")
    else:
        required = known
    columns = tuple(
        (column, mapping)
        for column, mapping in zip(source.columns, source.type_mappings, strict=True)
        if column.name in required
    )
    if not columns or len({column.name.lower() for column, _ in columns}) != len(columns):
        raise StagingError("Source column names cannot be represented uniquely in DuckDB")
    for column, mapping in columns:
        if mapping.duckdb_type is None:
            raise StagingError(f"Unsupported source column {column.name!r}: {mapping.warning}")
        if mapping.warning and column.name not in allowed:
            raise StagingError(
                f"Column {column.name!r}: {mapping.warning}. "
                "Use allow_lossy_columns to accept this mapping."
            )
    keys = source.unique_key
    if len(set(keys)) != len(keys) or any(
        key not in required or next(c for c in source.columns if c.name == key).is_nullable
        for key in keys
    ):
        raise StagingError("Invalid source unique key")
    return StagedTable(source, source_key, target, columns)


class StagingManager(DuckDBManager):
    def __init__(self, config: DuckDBConfig) -> None:
        super().__init__(config)
        try:
            self.metadata = StagingMetadata(self)
        except BaseException:
            self.close()
            raise

    def table_exists(self, table: TableRef) -> bool:
        return bool(
            self.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_catalog = current_database() "
                "AND table_schema = ? AND table_name = ? AND table_type = 'BASE TABLE'",
                (table.schema, table.name),
            )
        )

    def row_count(self, table: TableRef) -> int:
        return int(self.execute(f"SELECT count(*) FROM {table.sql}")[0][0])

    def get_source_mapping(self, source_identity: tuple[str, str, str, str]) -> TableRef | None:
        row = self.metadata.mapping(dumps(source_identity))
        return TableRef(row[0], row[1]) if row and row[2] is not None else None

    def get_table_version(self, table: TableRef) -> int | None:
        return self.metadata.version(table.schema, table.name)

    def _columns(self, table: TableRef) -> list[tuple[str, str, str]]:
        return self.execute(
            "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
            "WHERE table_catalog = current_database() AND table_schema = ? AND table_name = ? "
            "ORDER BY ordinal_position",
            (table.schema, table.name),
        )

    def _key(self, table: TableRef) -> tuple[str, ...]:
        rows = self.execute(
            "SELECT constraint_column_names FROM duckdb_constraints() "
            "WHERE database_name = current_database() AND schema_name = ? AND table_name = ? "
            "AND constraint_type = 'PRIMARY KEY'",
            (table.schema, table.name),
        )
        return tuple(rows[0][0]) if rows else ()

    def validate_schema(self, table: TableRef, plan: StagedTable) -> None:
        expected = [
            (
                column.name,
                _TYPE_ALIASES.get(mapping.duckdb_type or "", mapping.duckdb_type),
                "YES" if column.is_nullable else "NO",
            )
            for column, mapping in plan.columns
        ]
        if self._columns(table) != expected or self._key(table) != plan.source.unique_key:
            raise StagingError(f"Staging schema mismatch for {table.sql}")

    def previous_poll_projection(
        self, plan: StagedTable, configured_columns: Sequence[str],
    ) -> StagedTable | None:
        current = {name for name, _, _ in self._columns(plan.target)}
        added = {column.name for column, _ in plan.columns} - current
        if not added:
            self.validate_schema(plan.target, plan)
            return None
        if not added <= set(configured_columns):
            raise StagingError(f"Review and configure new source columns for {plan.target.sql}: {sorted(added)}")
        previous = replace(plan, columns=tuple(pair for pair in plan.columns if pair[0].name in current))
        self.validate_schema(plan.target, previous)
        self.metadata.validate_projection(previous)
        return previous

    def create_table(self, plan: StagedTable) -> TableRef:
        with self.mutation():
            owned = self.metadata.reserve(plan)
            if owned:
                self.validate_schema(plan.target, plan)
            else:
                self._create(plan.target, plan)
                self.metadata.update_version(plan.target.schema, plan.target.name)
        return plan.target

    def _create(self, table: TableRef, plan: StagedTable, *, with_key: bool = True) -> None:
        self.execute(f"CREATE SCHEMA IF NOT EXISTS {identifier(table.schema)}")
        columns = [
            f"{identifier(column.name)} {mapping.duckdb_type}"
            + ("" if column.is_nullable else " NOT NULL")
            for column, mapping in plan.columns
        ]
        if with_key and plan.source.unique_key:
            columns.append("PRIMARY KEY (" + _names(plan.source.unique_key) + ")")
        self.execute(f"CREATE TABLE {table.sql} ({', '.join(columns)})")

    def _prepare_shadow(self, plan: StagedTable) -> None:
        owned = self.metadata.reserve(plan)
        if self.table_exists(plan.target) != owned:
            raise StagingError(f"Staging target ownership or existence mismatch: {plan.target.sql}")
        self.execute(f"CREATE SCHEMA IF NOT EXISTS {identifier(plan.target.schema)}")
        self.execute(f"DROP TABLE IF EXISTS {plan.shadow.sql}")
        self._create(plan.shadow, plan, with_key=False)

    def _publish_shadow(self, plan: StagedTable, *, archive_existing: bool = False) -> None:
        prior = self.get_table_version(plan.target)
        if prior is not None:
            if archive_existing:
                digest = sha256(plan.source_key.encode("utf-8")).hexdigest()[:20]
                archive = identifier(f"{_SHADOW_PREFIX}archive_{digest}_{prior}")
                self.execute(f"ALTER TABLE {plan.target.sql} RENAME TO {archive}")
            else:
                self.execute(f"DROP TABLE {plan.target.sql}")
        self.execute(f"ALTER TABLE {plan.shadow.sql} RENAME TO {identifier(plan.target.name)}")
        if plan.source.unique_key:
            self.execute(
                f"ALTER TABLE {plan.target.sql} ADD PRIMARY KEY ({_names(plan.source.unique_key)})"
            )
        self.validate_schema(plan.target, plan)

    def replace_table(self, plan: StagedTable, batch: pa.Table) -> int:
        """Validate and atomically replace a registered staging table."""
        with self.mutation():
            self.metadata.require_uncheckpointed(plan.source_key)
            self._prepare_shadow(plan)
            count = self.bulk_insert(plan.shadow, batch)
            self._publish_shadow(plan)
            self.metadata.publish_version(plan)
            self.metadata.supersede_snapshot(plan.source_key)
            return count

    def drop_replica(self, key: str) -> None:
        """Drop the registered replica and its active staging state, retaining history."""
        if not self.in_transaction:
            raise StagingError("Replica deletion requires an active staging transaction")
        if mapping := self.metadata.mapping(key):
            schema, name, version = mapping
            target = TableRef(schema, name)
            if schema.lower() in INTERNAL_SCHEMAS or name.lower().startswith(_SHADOW_PREFIX):
                raise StagingError("Cannot delete an internal staging table")
            if version is not None:
                self.execute(f"DROP TABLE IF EXISTS {target.sql}")
            self.execute(f"DROP TABLE IF EXISTS {_shadow_table(target, key).sql}")
        for table in (
            "source_tables", "snapshots", "cdc_sources", "cdc_checkpoints", "cdc_bounds",
            "cdc_version_links", "cdc_only_baselines", "mirror_windows", "hybrid_scopes",
            "hybrid_days", "poll_sources", "poll_watermarks",
        ):
            self.execute(f"DELETE FROM _kpi_meta.{table} WHERE source_key = ?", (key,))

    def _validate_columns(self, table: TableRef, batch: pa.Table, *, complete: bool) -> None:
        names = batch.column_names
        actual = {name for name, _, _ in self._columns(table)}
        if (
            not names
            or len(set(names)) != len(names)
            or not set(names) <= actual
            or (complete and set(names) != actual)
        ):
            raise StagingError(f"Arrow column names do not match {table.sql}")

    def _validate_keys(
        self,
        table: TableRef,
        batch: pa.Table,
        relation: str,
        keys: Sequence[str],
        types: dict[str, str],
    ) -> None:
        actual = self._key(table)
        if not actual or tuple(keys) != actual or not set(keys) <= set(batch.column_names):
            raise StagingError(f"Batch requires the declared unique key of {table.sql}")
        for name in keys:
            if batch.schema.field(name).type != arrow_type(types[name]):
                raise StagingError(f"Arrow key type does not match {table.sql}.{identifier(name)}")
        nulls = " OR ".join(f"{identifier(name)} IS NULL" for name in keys)
        if self.execute(f"SELECT 1 FROM {relation} WHERE {nulls} LIMIT 1") or self.execute(
            f"SELECT 1 FROM {relation} GROUP BY {_names(keys)} HAVING count(*) > 1 LIMIT 1"
        ):
            raise StagingError("Batch key values must be unique and non-null")

    def bulk_insert(self, table: TableRef, batch: pa.Table) -> int:
        with self.mutation(), self.register_arrow(batch) as relation:
            self._validate_columns(table, batch, complete=True)
            names = _names(batch.column_names)
            count = self._affected(
                f"INSERT INTO {table.sql} ({names}) SELECT {names} FROM {relation}"
            )
            self._bump(table, count)
            return count

    def bulk_upsert(
        self, table: TableRef, batch: pa.Table, keys: Sequence[str], *, track_version: bool = True
    ) -> int:
        return self._merge(table, batch, keys, delete=False, track_version=track_version)

    def bulk_delete(
        self, table: TableRef, batch: pa.Table, keys: Sequence[str], *, track_version: bool = True
    ) -> int:
        return self._merge(table, batch, keys, delete=True, track_version=track_version)

    def _merge(
        self,
        table: TableRef,
        batch: pa.Table,
        keys: Sequence[str],
        *,
        delete: bool,
        track_version: bool,
    ) -> int:
        with self.mutation(), self.register_arrow(batch) as relation:
            self._validate_columns(table, batch, complete=not delete)
            types = dict((name, dtype) for name, dtype, _ in self._columns(table))
            projection = ", ".join(
                f"CAST({identifier(name)} AS {types[name]}) AS {identifier(name)}"
                for name in batch.column_names
            )
            typed = f"(SELECT {projection} FROM {relation})"
            self._validate_keys(table, batch, typed, keys, types)
            predicate = " AND ".join(f"t.{identifier(key)} = s.{identifier(key)}" for key in keys)
            action = "WHEN MATCHED THEN DELETE"
            if not delete:
                updates = ", ".join(
                    f"{identifier(name)} = s.{identifier(name)}"
                    for name in batch.column_names
                    if name not in keys
                )
                action = f"WHEN MATCHED THEN UPDATE SET {updates} " if updates else ""
                values = ", ".join(f"s.{identifier(name)}" for name in batch.column_names)
                action += (
                    f"WHEN NOT MATCHED THEN INSERT ({_names(batch.column_names)}) VALUES ({values})"
                )
            count = self._affected(
                f"MERGE INTO {table.sql} AS t USING {typed} AS s ON {predicate} {action}"
            )
            if track_version:
                self._bump(table, count)
            return count

    def _affected(self, sql: str, params: Sequence[object] = ()) -> int:
        return int(self.execute(sql, params)[0][0])

    def _bump(self, table: TableRef, count: int) -> None:
        if count and not table.name.startswith(_SHADOW_PREFIX):
            self.metadata.update_version(table.schema, table.name)


def _names(names: Sequence[str]) -> str:
    return ", ".join(map(identifier, names))
