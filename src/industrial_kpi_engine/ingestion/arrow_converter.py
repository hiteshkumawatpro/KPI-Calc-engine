"""Convert ODBC rows into metadata-typed Arrow batches."""

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pyarrow as pa  # type: ignore[import-untyped]

from industrial_kpi_engine.ingestion.duckdb_manager import StagingError
from industrial_kpi_engine.ingestion.schema_discovery import ColumnMetadata
from industrial_kpi_engine.ingestion.type_mapper import TypeMapping

_ARROW_TYPES = {
    "UTINYINT": pa.uint8(),
    "SMALLINT": pa.int16(),
    "INTEGER": pa.int32(),
    "BIGINT": pa.int64(),
    "FLOAT": pa.float32(),
    "DOUBLE": pa.float64(),
    "BOOLEAN": pa.bool_(),
    "DATE": pa.date32(),
    "TIME": pa.time64("us"),
    "TIMESTAMP": pa.timestamp("us"),
    "TIMESTAMPTZ": pa.timestamp("us", tz="UTC"),
    "BLOB": pa.binary(),
    "VARCHAR": pa.string(),
    "UUID": pa.string(),
}


def arrow_type(target: str) -> pa.DataType:
    if target.startswith("DECIMAL("):
        precision, scale = target.removeprefix("DECIMAL(").removesuffix(")").split(",")
        return pa.decimal128(int(precision), int(scale))
    if target == "TIMESTAMP WITH TIME ZONE":
        target = "TIMESTAMPTZ"
    if target not in _ARROW_TYPES:
        raise StagingError(f"No Arrow mapping for DuckDB type {target}")
    return _ARROW_TYPES[target]


def to_arrow(
    rows: Sequence[Mapping[str, Any]],
    columns: Sequence[tuple[ColumnMetadata, TypeMapping]],
) -> pa.Table:
    fields = []
    arrays = []
    for column, mapping in columns:
        target = mapping.duckdb_type or ""
        dtype = arrow_type(target)
        try:
            values = [normalize_value(row[column.name], target) for row in rows]
            if target == "UUID":
                values = [str(value) if value is not None else None for value in values]
            array = pa.array(values, type=dtype, safe=True)
            if not column.is_nullable and array.null_count:
                raise ValueError("NULL in a nonnullable source column")
        except (KeyError, TypeError, ValueError, OverflowError, pa.ArrowException):
            raise StagingError(
                f"Cannot convert source column {column.name!r} to {target}"
            ) from None
        fields.append(pa.field(column.name, dtype, nullable=column.is_nullable))
        arrays.append(array)
    return pa.Table.from_arrays(arrays, schema=pa.schema(fields))


def normalize_value(value: Any, target: str | None) -> Any:
    if value is None:
        return None
    if target == "TIMESTAMPTZ":
        return _utc(value)
    if target == "UUID":
        return UUID(str(value))
    if target == "BLOB":
        return bytes(value)
    return value


def _utc(value: str | datetime) -> datetime:
    if isinstance(value, str):
        value = datetime.fromisoformat(value.strip().replace(" ", "T", 1).replace(" ", ""))
    if value.utcoffset() is None:
        raise ValueError("Datetimeoffset value has no offset")
    return value.astimezone(UTC)
