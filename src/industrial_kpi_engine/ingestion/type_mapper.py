"""Describe DuckDB target types and explicitly flag conversion limitations."""

from dataclasses import dataclass

from industrial_kpi_engine.ingestion.schema_discovery import ColumnMetadata

_TYPES = {
    "tinyint": "UTINYINT",
    "smallint": "SMALLINT",
    "int": "INTEGER",
    "bigint": "BIGINT",
    "real": "FLOAT",
    "bit": "BOOLEAN",
    "date": "DATE",
    "datetime": "TIMESTAMP",
    "smalldatetime": "TIMESTAMP",
    "uniqueidentifier": "UUID",
    "binary": "BLOB",
    "varbinary": "BLOB",
    "timestamp": "BLOB",
    "rowversion": "BLOB",
    "char": "VARCHAR",
    "varchar": "VARCHAR",
    "text": "VARCHAR",
    "nchar": "VARCHAR",
    "nvarchar": "VARCHAR",
    "ntext": "VARCHAR",
}


@dataclass(frozen=True, slots=True)
class TypeMapping:
    duckdb_type: str | None
    nullable: bool
    warning: str | None = None


def map_type(column: ColumnMetadata) -> TypeMapping:
    source = column.base_type.lower()
    nullable = column.is_nullable
    if source in {"decimal", "numeric"}:
        if not 0 <= column.scale <= column.precision <= 38 or column.precision == 0:
            return TypeMapping(None, nullable, "Decimal precision or scale exceeds target limits")
        return TypeMapping(f"DECIMAL({column.precision},{column.scale})", nullable)
    if source == "float":
        return TypeMapping("FLOAT" if column.precision <= 24 else "DOUBLE", nullable)
    if source in {"time", "datetime2", "datetimeoffset"}:
        target = {"time": "TIME", "datetime2": "TIMESTAMP", "datetimeoffset": "TIMESTAMPTZ"}[source]
        warnings = []
        if column.scale > 6:
            warnings.append("fractional seconds can lose precision beyond microseconds")
        if source == "datetimeoffset":
            warnings.append("the original UTC offset is not retained")
        return TypeMapping(target, nullable, ", ".join(warnings) or None)
    if simple_target := _TYPES.get(source):
        warning = None
        if simple_target == "VARCHAR":
            warning = "SQL Server length and collation semantics require separate review"
        return TypeMapping(simple_target, nullable, warning)
    return TypeMapping(None, nullable, f"Unsupported SQL Server type: {column.data_type}")
