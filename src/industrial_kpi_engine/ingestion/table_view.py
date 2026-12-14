"""Inspect one committed DuckDB replica, independently of CDC cycle readiness."""

from json import dumps, loads
from typing import Any

import duckdb

from industrial_kpi_engine.core.exceptions import KPIEngineError
from industrial_kpi_engine.core.json_response import json_response
from industrial_kpi_engine.ingestion.duckdb_manager import identifier
from industrial_kpi_engine.ingestion.staging_manager import StagingManager, TableRef

_PAGE_ROWS = 50
_PAGE_BYTES = 2 * 1024 * 1024


def table_page(staging: StagingManager, request: dict[str, Any]) -> dict[str, Any]:
    source = request.get("source")
    direction = request.get("direction", "asc")
    offset = request.get("offset", 0)
    filters = request.get("filters", {})
    if (not isinstance(source, list) or len(source) != 4
            or not all(isinstance(part, str) and part for part in source)):
        raise KPIEngineError("Select a staged table")
    if direction not in ("asc", "desc") or type(offset) is not int or not 0 <= offset < 2**63:
        raise KPIEngineError("Choose ascending or descending order and a valid page offset")
    if (not isinstance(filters, dict) or len(filters) > 32
            or not all(isinstance(value, str) and len(value) <= 2048 for value in filters.values())):
        raise KPIEngineError("Enter valid primary key filters")

    with staging.cycle_reader():
        metadata = staging.execute("""
            SELECT s.target_schema, s.target_table, s.schema_metadata, s.version, n.sync_status
            FROM _kpi_meta.source_tables AS s
            JOIN _kpi_meta.snapshots AS n USING (source_key)
            WHERE s.source_key = ? AND s.version IS NOT NULL AND n.status = 'loaded'
        """, (dumps(source),))
        if not metadata:
            raise KPIEngineError("This table has no committed DuckDB copy yet")
        schema, name, description, version, status = metadata[0]
        plan = loads(description)
        columns = [column["source"]["name"] for column in plan["columns"]]
        primary_key = plan["key"]
        if filters.keys() - set(primary_key):
            raise KPIEngineError("Only staged primary key columns can be used as filters")
        if request.get("version") is not None and request["version"] != version:
            raise KPIEngineError("The staged version changed. Apply the filters again.")
        if not primary_key and offset:
            raise KPIEngineError("Paging requires a staged primary key")
        table = TableRef(schema, name)
        predicate = " AND ".join(f"{identifier(key)} = ?" for key in filters)
        order = ", ".join(f"{identifier(key)} {direction.upper()}" for key in primary_key)
        sql = "SELECT " + ", ".join(map(identifier, columns)) + f" FROM {table.sql}"
        if predicate:
            sql += " WHERE " + predicate
        if order:
            sql += " ORDER BY " + order
        try:
            records = staging.execute(
                sql + " LIMIT ? OFFSET ?", (*filters.values(), _PAGE_ROWS + 1, offset),
            )
        except duckdb.ConversionException:
            raise KPIEngineError("A filter value does not match its primary key column type") from None

    rows = []
    size = 0
    for record in records[:_PAGE_ROWS]:
        encoded = json_response(record)
        size += len(encoded)
        if size > _PAGE_BYTES:
            if not rows:
                raise KPIEngineError("A staged row exceeds the preview size")
            break
        rows.append(loads(encoded))
    has_more = len(rows) < len(records)
    return {
        "source": source, "version": version, "status": status, "columns": columns,
        "primary_key": primary_key, "rows": rows, "offset": offset,
        "next_offset": offset + len(rows) if primary_key and has_more else None,
        "truncated": not primary_key and has_more,
    }
