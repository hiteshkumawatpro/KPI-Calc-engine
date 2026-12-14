"""Read-only discovery of CDC capture instances and available LSN bounds."""

from dataclasses import dataclass
from datetime import datetime

from industrial_kpi_engine.ingestion.mssql_connector import MSSQLError
from industrial_kpi_engine.ingestion.schema_discovery import SchemaDiscovery, TableMetadata


@dataclass(frozen=True, slots=True)
class CaptureInstance:
    name: str
    captured_columns: tuple[str, ...]
    supports_net_changes: bool
    key_index: str | None
    key_columns: tuple[str, ...]
    minimum_lsn: bytes | None
    object_id: int | None = None
    created_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class CDCMetadata:
    database_enabled: bool
    table_enabled: bool
    maximum_lsn: bytes | None = None
    instances: tuple[CaptureInstance, ...] = ()


def _lsn(value: bytes | bytearray | memoryview | None) -> bytes | None:
    if value is None:
        return None
    if not isinstance(value, bytes | bytearray | memoryview) or len(value) != 10:
        raise MSSQLError("SQL Server returned an invalid binary CDC LSN")
    data = bytes(value)
    return data if any(data) else None


class CDCDiscovery:
    def __init__(self, schema: SchemaDiscovery) -> None:
        self.schema = schema

    def get_cdc_metadata(self, database: str, schema: str, table: str) -> CDCMetadata:
        return self.metadata(self.schema.get_table(database, schema, table))

    def database_enabled(self, database: str) -> bool:
        rows = self.schema.connector.execute(
            "SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()",
            database=database,
        )
        if len(rows) != 1:
            raise MSSQLError(f"Cannot determine CDC status of database {database}")
        return bool(rows[0]["is_cdc_enabled"])

    def metadata(
        self, table: TableMetadata, *, database_enabled: bool | None = None
    ) -> CDCMetadata:
        connector = self.schema.connector
        database = table.database
        enabled = self.database_enabled(database) if database_enabled is None else database_enabled
        if not enabled:
            return CDCMetadata(False, table.cdc_enabled)
        maximum = connector.execute("SELECT sys.fn_cdc_get_max_lsn() AS lsn", database=database)
        if not table.cdc_enabled:
            return CDCMetadata(True, False, _lsn(maximum[0]["lsn"]))
        rows = connector.execute(
            """
            SELECT object_id, capture_instance, supports_net_changes, index_name, create_date,
                   sys.fn_cdc_get_min_lsn(capture_instance) AS minimum_lsn
            FROM cdc.change_tables WHERE source_object_id = ? ORDER BY capture_instance
            """,
            (table.object_id,),
            database=database,
        )
        if not rows:
            raise MSSQLError(
                f"CDC is enabled but no capture instances are visible for {table.table_name}"
            )
        instances = []
        for row in rows:
            object_id = (row["object_id"],)
            columns = connector.execute(
                "SELECT column_name FROM cdc.captured_columns "
                "WHERE object_id = ? ORDER BY column_ordinal",
                object_id,
                database=database,
            )
            keys = connector.execute(
                "SELECT column_name FROM cdc.index_columns "
                "WHERE object_id = ? ORDER BY index_ordinal",
                object_id,
                database=database,
            )
            instances.append(
                CaptureInstance(
                    row["capture_instance"],
                    tuple(c["column_name"] for c in columns),
                    bool(row["supports_net_changes"]),
                    row["index_name"],
                    tuple(k["column_name"] for k in keys),
                    _lsn(row["minimum_lsn"]),
                    row["object_id"],
                    row.get("create_date"),
                )
            )
        return CDCMetadata(True, True, _lsn(maximum[0]["lsn"]), tuple(instances))
