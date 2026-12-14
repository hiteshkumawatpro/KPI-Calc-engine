"""Register discovered tables with stable identities and explicit key eligibility."""

import re
from collections.abc import Iterable
from dataclasses import dataclass
from hashlib import sha256
from json import dumps

from industrial_kpi_engine.configuration.models import MSSQLTableOverride
from industrial_kpi_engine.core.exceptions import ConfigurationError
from industrial_kpi_engine.ingestion.cdc_discovery import CDCDiscovery, CDCMetadata
from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector
from industrial_kpi_engine.ingestion.schema_discovery import (
    ColumnMetadata,
    IndexMetadata,
    SchemaDiscovery,
    TableMetadata,
)
from industrial_kpi_engine.ingestion.type_mapper import TypeMapping, map_type

TableKey = tuple[str, str, str, str]
INTERNAL_SCHEMAS = {"temp", "information_schema", "pg_catalog", "_kpi_meta"}


def target_schema(database: str, override: MSSQLTableOverride | None) -> str:
    if override and override.target_schema:
        return override.target_schema
    name = re.sub(r"[^a-z0-9_]", "_", database.lower())
    if not name or name[0].isdigit() or name in INTERNAL_SCHEMAS:
        return "stg_" + name
    return name


@dataclass(frozen=True, slots=True)
class SourceTable:
    table: TableMetadata
    columns: tuple[ColumnMetadata, ...]
    indexes: tuple[IndexMetadata, ...]
    unique_key: tuple[str, ...]
    cdc: CDCMetadata
    event_timestamp_column: str | None
    target_table: str
    type_mappings: tuple[TypeMapping, ...]

    @property
    def has_reliable_key(self) -> bool:
        return bool(self.unique_key)


def _table_key(table: TableMetadata) -> TableKey:
    return table.source_id, table.database, table.schema_name, table.table_name


class SourceRegistry:
    def __init__(self, overrides: Iterable[MSSQLTableOverride] = ()) -> None:
        self._overrides: dict[TableKey, MSSQLTableOverride] = {}
        self._tables: dict[TableKey, SourceTable] = {}
        for override in overrides:
            key = (override.source_id, override.database, override.schema_name, override.table)
            if key in self._overrides:
                raise ConfigurationError(f"Duplicate MSSQL table override: {key}")
            self._overrides[key] = override

    def get(self, source_id: str, database: str, schema: str, table: str) -> SourceTable:
        return self._tables[(source_id, database, schema, table)]

    def discover(
        self,
        connector: MSSQLConnector,
        database: str | None = None,
        *,
        only: tuple[str, str] | None = None,
        include_cdc_metadata: bool = True,
    ) -> tuple[SourceTable, ...]:
        name = database if database is not None else connector.config.database
        schema = SchemaDiscovery(connector)
        cdc = CDCDiscovery(schema)
        enabled = include_cdc_metadata and cdc.database_enabled(name)
        found = (schema.get_table(name, *only),) if only else schema.list_tables(name)
        expected = {
            key
            for key in self._overrides
            if key[:2] == (connector.config.source_id, name) and (only is None or key[2:] == only)
        }
        if missing := expected.difference(_table_key(table) for table in found):
            raise ConfigurationError(
                f"Configured MSSQL tables are missing or invisible: {sorted(missing)}"
            )
        entries = []
        for table in found:
            key = _table_key(table)
            columns = schema.columns(table)
            indexes = schema.indexes(table)
            override = self._overrides.get(key)
            event_time = override.event_timestamp_column if override else None
            by_name = {column.name: column for column in columns}
            if event_time is not None and (
                event_time not in by_name
                or by_name[event_time].base_type.lower()
                not in {
                    "date",
                    "datetime",
                    "datetime2",
                    "datetimeoffset",
                    "smalldatetime",
                }
            ):
                raise ConfigurationError(f"Invalid event timestamp column {event_time!r} for {key}")
            target = override.target_table if override else None
            target = target or "mssql_" + sha256(dumps(key).encode("utf-8")).hexdigest()
            entries.append(
                SourceTable(
                    table,
                    columns,
                    indexes,
                    _unique_key(indexes, by_name, override),
                    cdc.metadata(table, database_enabled=enabled),
                    event_time,
                    target,
                    tuple(map_type(column) for column in columns),
                )
            )

        updated = {
            key: entry
            for key, entry in self._tables.items()
            if key[:2] != (connector.config.source_id, name)
        }
        updated.update((_table_key(entry.table), entry) for entry in entries)
        if only is not None:
            updated = self._tables | {_table_key(entry.table): entry for entry in entries}
        targets = {
            (target_schema(entry.table.database, self._overrides.get(key)), entry.target_table)
            for key, entry in updated.items()
        }
        if len(targets) != len(updated):
            raise ConfigurationError("Duplicate DuckDB target table name in source registry")
        self._tables = updated
        return tuple(entries)


def _unique_key(
    indexes: tuple[IndexMetadata, ...],
    columns: dict[str, ColumnMetadata],
    override: MSSQLTableOverride | None,
) -> tuple[str, ...]:
    candidates = [
        index
        for index in indexes
        if index.is_unique
        and index.key_columns
        and not (index.has_filter or index.is_disabled or index.is_hypothetical)
        and all(
            name in columns and not (columns[name].is_nullable or columns[name].is_computed)
            for name in index.key_columns
        )
    ]
    if override and override.key_index:
        for index in candidates:
            if index.name == override.key_index:
                if override.primary_key and index.key_columns != override.primary_key:
                    raise ConfigurationError(
                        "Configured primary_key differs from the verified index"
                    )
                return index.key_columns
        raise ConfigurationError(
            f"Configured key index {override.key_index!r} is absent or ineligible"
        )
    if override and override.primary_key:
        if any(index.key_columns == override.primary_key for index in candidates):
            return override.primary_key
        raise ConfigurationError(
            "Configured primary_key must match an eligible unique source index"
        )
    chosen = next((index for index in candidates if index.is_primary_key), None)
    return chosen.key_columns if chosen else candidates[0].key_columns if candidates else ()
