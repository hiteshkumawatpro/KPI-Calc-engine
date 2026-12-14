"""Discover visible SQL Server catalogs with their database identity intact."""

from collections import defaultdict
from dataclasses import dataclass

from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector, MSSQLError, Row

_TABLES = """
SELECT s.name AS schema_name, t.name AS table_name, t.object_id, t.is_tracked_by_cdc
FROM sys.tables AS t JOIN sys.schemas AS s ON s.schema_id = t.schema_id
WHERE t.is_ms_shipped = 0
"""
_COLUMNS = """
SELECT c.name, c.column_id AS ordinal, declared.name AS data_type,
       COALESCE(base.name, declared.name) AS base_type, c.max_length,
       c.precision, c.scale, c.is_nullable, c.is_identity, c.is_computed, c.collation_name
FROM sys.columns AS c
JOIN sys.types AS declared ON declared.user_type_id = c.user_type_id
LEFT JOIN sys.types AS base ON base.user_type_id = c.system_type_id
    AND base.system_type_id = c.system_type_id AND declared.is_assembly_type = 0
WHERE c.object_id = ? ORDER BY c.column_id
"""
_INDEXES = """
SELECT i.index_id, i.name, i.type_desc, i.is_unique, i.is_primary_key,
       i.is_disabled, i.has_filter, i.is_hypothetical, c.name AS column_name,
       ic.key_ordinal, ic.is_included_column
FROM sys.indexes AS i
LEFT JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
LEFT JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
WHERE i.object_id = ? AND i.index_id > 0
ORDER BY i.index_id, ic.key_ordinal, ic.index_column_id
"""


@dataclass(frozen=True, slots=True)
class DatabaseMetadata:
    name: str
    cdc_enabled: bool


@dataclass(frozen=True, slots=True)
class TableMetadata:
    source_id: str
    database: str
    schema_name: str
    table_name: str
    object_id: int
    cdc_enabled: bool


@dataclass(frozen=True, slots=True)
class ColumnMetadata:
    name: str
    ordinal: int
    data_type: str
    base_type: str
    max_length: int  # SQL Server catalog length in bytes; -1 indicates MAX.
    precision: int
    scale: int
    is_nullable: bool
    is_identity: bool
    is_computed: bool
    collation_name: str | None


@dataclass(frozen=True, slots=True)
class IndexMetadata:
    name: str
    type_desc: str
    is_unique: bool
    is_primary_key: bool
    is_disabled: bool
    has_filter: bool
    is_hypothetical: bool
    key_columns: tuple[str, ...]
    included_columns: tuple[str, ...]


class SchemaDiscovery:
    def __init__(self, connector: MSSQLConnector) -> None:
        self.connector = connector

    def list_databases(self) -> tuple[DatabaseMetadata, ...]:
        rows = self.connector.execute(
            "SELECT name, is_cdc_enabled FROM sys.databases "
            "WHERE state = 0 AND HAS_DBACCESS(name) = 1 ORDER BY name",
            database="master",
        )
        return tuple(DatabaseMetadata(row["name"], bool(row["is_cdc_enabled"])) for row in rows)

    def list_tables(self, database: str) -> tuple[TableMetadata, ...]:
        return self._tables(database)

    def list_schemas(self, database: str) -> tuple[str, ...]:
        rows = self.connector.execute(
            "SELECT name FROM sys.schemas ORDER BY name", database=database
        )
        return tuple(str(row["name"]) for row in rows)

    def _tables(
        self, database: str, names: tuple[str, str] | None = None
    ) -> tuple[TableMetadata, ...]:
        where = " AND s.name = ? AND t.name = ?" if names else ""
        rows = self.connector.execute(
            _TABLES + where + " ORDER BY s.name, t.name", names or (), database=database
        )
        return tuple(
            TableMetadata(
                self.connector.config.source_id,
                database,
                row["schema_name"],
                row["table_name"],
                row["object_id"],
                bool(row["is_tracked_by_cdc"]),
            )
            for row in rows
        )

    def get_table(self, database: str, schema: str, table: str) -> TableMetadata:
        tables = self._tables(database, (schema, table))
        if len(tables) != 1:
            raise MSSQLError(f"MSSQL table {database}/{schema}/{table} is missing or not visible")
        return tables[0]

    def columns(self, table: TableMetadata) -> tuple[ColumnMetadata, ...]:
        rows = self.connector.execute(_COLUMNS, (table.object_id,), database=table.database)
        if not rows:
            raise MSSQLError(f"No visible columns for {table.database}/{table.table_name}")
        return tuple(ColumnMetadata(**row) for row in rows)

    def get_columns(self, database: str, schema: str, table: str) -> tuple[ColumnMetadata, ...]:
        return self.columns(self.get_table(database, schema, table))

    def indexes(self, table: TableMetadata) -> tuple[IndexMetadata, ...]:
        rows = self.connector.execute(_INDEXES, (table.object_id,), database=table.database)
        groups: dict[int, list[Row]] = defaultdict(list)
        for row in rows:
            groups[row["index_id"]].append(row)
        indexes = []
        for entries in groups.values():
            first = entries[0]
            indexes.append(
                IndexMetadata(
                    first["name"],
                    first["type_desc"],
                    bool(first["is_unique"]),
                    bool(first["is_primary_key"]),
                    bool(first["is_disabled"]),
                    bool(first["has_filter"]),
                    bool(first["is_hypothetical"]),
                    tuple(r["column_name"] for r in entries if (r["key_ordinal"] or 0) > 0),
                    tuple(r["column_name"] for r in entries if r["is_included_column"]),
                )
            )
        return tuple(indexes)

    def get_indexes(self, database: str, schema: str, table: str) -> tuple[IndexMetadata, ...]:
        return self.indexes(self.get_table(database, schema, table))

    def get_primary_key(self, database: str, schema: str, table: str) -> tuple[str, ...]:
        return next(
            (i.key_columns for i in self.get_indexes(database, schema, table) if i.is_primary_key),
            (),
        )

    def get_unique_indexes(
        self, database: str, schema: str, table: str
    ) -> tuple[IndexMetadata, ...]:
        return tuple(i for i in self.get_indexes(database, schema, table) if i.is_unique)
