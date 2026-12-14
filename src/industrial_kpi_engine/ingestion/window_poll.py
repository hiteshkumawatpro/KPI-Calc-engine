"""Reconcile bounded MSSQL windows when a table does not use CDC."""

from collections.abc import Callable
from contextlib import closing
from dataclasses import replace
from datetime import datetime
from typing import Any

from industrial_kpi_engine.configuration.models import MSSQLTableOverride
from industrial_kpi_engine.ingestion.arrow_converter import to_arrow
from industrial_kpi_engine.ingestion.duckdb_manager import StagingError, identifier
from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector, quote_identifier
from industrial_kpi_engine.ingestion.schema_discovery import ColumnMetadata
from industrial_kpi_engine.ingestion.snapshot_loader import source_projection
from industrial_kpi_engine.ingestion.staging_manager import StagedTable, StagingManager
from industrial_kpi_engine.ingestion.type_mapper import TypeMapping
from industrial_kpi_engine.state_engine.serialization import pack_value, unpack_value

GROUP_COLUMN = "_kpi_group_id"


def reconcile_window(
    staging: StagingManager,
    plan: StagedTable,
    override: MSSQLTableOverride,
    connector: MSSQLConnector,
    *,
    start: datetime | None,
    end: datetime,
    captured_at: datetime,
    version: int,
    batch_size: int,
    stopping: Callable[[], bool] | None = None,
) -> tuple[int, int, int]:
    """Reconcile a bounded window or a full reference table in one staging transaction."""
    if not staging.in_transaction:
        raise StagingError("Rolling reconciliation requires an active staging transaction")
    keys = plan.source.unique_key
    if not keys:
        raise StagingError("Rolling reconciliation requires a verified nonnullable unique key")
    columns = {column.name: column for column, _ in plan.columns}
    if override.sync_mode == "incremental_append":
        watermark_column = columns.get(override.incremental_column or "")
        if (
            watermark_column is None
            or watermark_column.is_nullable
            or override.poll_group_by
            or (
                watermark_column.base_type.lower()
                not in {"int", "bigint", "smallint", "tinyint", "datetime", "datetime2"}
            )
        ):
            raise StagingError(
                "Append watermark needs a nonnullable integer or datetime column "
                "and no synthetic groups"
            )
    event = columns.get(override.event_timestamp_column or "")
    if start is not None and (
        event is None
        or event.base_type.lower() not in {"datetime", "datetime2", "smalldatetime"}
        or event.scale > 6
    ):
        raise StagingError("Rolling reconciliation requires a staged local datetime column")

    projection = [
        source_projection(column.name, mapping.duckdb_type) for column, mapping in plan.columns
    ]
    if override.poll_group_by:
        if any(name.lower() == GROUP_COLUMN for name in columns) or (
            set(override.poll_group_by) - columns.keys()
        ):
            raise StagingError(
                "Polling group columns must exist in staging; the rank name is reserved"
            )
        ordering = ", ".join(map(quote_identifier, override.poll_group_by))
        projection.append(
            f"DENSE_RANK() OVER (ORDER BY {ordering}) AS {quote_identifier(GROUP_COLUMN)}"
        )
        rank = ColumnMetadata(
            GROUP_COLUMN,
            max(column.ordinal for column in columns.values()) + 1,
            "bigint",
            "bigint",
            8,
            19,
            0,
            False,
            False,
            False,
            None,
        )
        plan = replace(plan, columns=(*plan.columns, (rank, TypeMapping("BIGINT", False))))

    staging.metadata.require_uncheckpointed(plan.source_key)
    prior = staging.get_table_version(plan.target)
    previous_window = None
    if prior is not None and start is None and override.sync_mode == "incremental_append":
        windows = staging.execute(
            "SELECT window_start FROM _kpi_meta.poll_sources WHERE source_key = ? AND NOT full_scan",
            (plan.source_key,),
        )
        previous_window = windows[0][0] if windows else None
    previous_projection = (
        staging.previous_poll_projection(plan, override.required_columns) if prior is not None else None
    )
    staging.metadata.start_snapshot(
        plan,
        captured_at,
        start.date() if start is not None else None,
        end.date() if start is not None else None,
    )
    staging._prepare_shadow(plan)
    if start is None or end > start:
        source = plan.source.table
        origin = f"{quote_identifier(source.schema_name)}.{quote_identifier(source.table_name)}"
        sql = f"SELECT {', '.join(projection)} FROM {origin}"
        params: tuple[datetime, ...] = ()
        if start is not None:
            assert event is not None
            field = quote_identifier(event.name)
            sql += (
                f" WHERE {field} >= CAST(? AS datetime2(6)) AND {field} < CAST(? AS datetime2(6))"
            )
            params = (start, end)
        with closing(
            connector.fetch_batches(
                sql, params, batch_size, database=source.database, poll_isolation=override.poll_isolation
            )
        ) as batches:
            for batch in batches:
                if stopping is not None and stopping():
                    raise InterruptedError("Polling shutdown requested")
                inserted = staging.bulk_insert(plan.shadow, to_arrow(batch, plan.columns))
                staging.metadata.record_batch(plan.source_key, inserted, captured_at)

    if stopping is not None and stopping():
        raise InterruptedError("Polling shutdown requested")
    if prior is None:
        staging._create(plan.target, plan)
        inserted = staging._affected(
            f"INSERT INTO {plan.target.sql} SELECT * FROM {plan.shadow.sql}"
        )
        staging.execute(f"DROP TABLE {plan.shadow.sql}")
        updated = deleted = 0
    else:
        if override.sync_mode == "incremental_append":
            _verify_append(staging, previous_projection or plan, override, start, previous_window)
        event_field = identifier(event.name) if event is not None else None
        if previous_projection is not None:
            inserted, updated, deleted = _publish_expansion(
                staging, plan, event=event_field, start=start, version=version,
            )
        else:
            inserted, updated, deleted = _apply_diff(
                staging, plan, event=event_field, start=start, version=version,
            )
    if override.sync_mode == "incremental_append":
        assert override.incremental_column is not None
        field = identifier(override.incremental_column)
        current = staging.execute(f"SELECT MAX({field}) FROM {plan.target.sql}")[0][0]
        previous = _watermark(staging, plan.source_key)
        if current is not None and (previous is None or current > previous):
            staging.execute(
                "INSERT OR REPLACE INTO _kpi_meta.poll_watermarks VALUES (?, ?)",
                (plan.source_key, pack_value(current)),
            )
    if prior is None or previous_projection is not None:
        source_version = version
        staging.metadata.save_projection(plan, version)
    else:
        source_version = version if inserted or updated or deleted else prior
        staging.execute(
            "UPDATE _kpi_meta.source_tables SET version = ? WHERE source_key = ?",
            (source_version, plan.source_key),
        )
    staging.execute(
        """
        UPDATE _kpi_meta.snapshots SET status = 'loaded', sync_status = 'rolling_polled',
               version = ?, finished_at = ? WHERE source_key = ?
        """,
        (source_version, captured_at, plan.source_key),
    )
    if start is None and source_version == version:
        staging.execute(
            "INSERT INTO _kpi_meta.poll_full_changes VALUES (?, ?)", (plan.source_key, version)
        )
    staging.execute(
        """INSERT OR REPLACE INTO _kpi_meta.poll_sources
           (source_key, version, cycle_version, window_start, data_before, refreshed_at, full_scan)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        (plan.source_key, source_version, version, start or end, end, captured_at, start is None),
    )
    return inserted, updated, deleted


def _publish_expansion(
    staging: StagingManager, plan: StagedTable, *, event: str | None,
    start: datetime | None, version: int,
) -> tuple[int, int, int]:
    table, shadow = plan.target.sql, plan.shadow.sql
    keys = tuple(map(identifier, plan.source.unique_key))
    match = " AND ".join(f"t.{key} = s.{key}" for key in keys)
    ((inserted, updated, deleted),) = staging.execute(f"""
        SELECT count(*) FILTER (WHERE t.{keys[0]} IS NULL),
               count(*) FILTER (WHERE t.{keys[0]} IS NOT NULL AND s.{keys[0]} IS NOT NULL),
               count(*) FILTER (WHERE s.{keys[0]} IS NULL)
        FROM {table} AS t FULL OUTER JOIN {shadow} AS s ON {match}
    """)
    if start is not None:
        assert event is not None
        staging.execute(f"""
            INSERT INTO _kpi_meta.poll_impacts
            WITH impacts AS (
                SELECT {event} AS event_time FROM {table} WHERE {event} >= ?
                UNION ALL
                SELECT {event} AS event_time FROM {shadow}
            )
            SELECT ?, ?, CAST(event_time AS DATE), min(event_time), max(event_time)
            FROM impacts WHERE event_time IS NOT NULL GROUP BY CAST(event_time AS DATE)
        """, (start, plan.source_key, version))
    staging._publish_shadow(plan)
    return inserted, updated, deleted


def _watermark(staging: StagingManager, key: str) -> Any:
    rows = staging.execute(
        "SELECT watermark FROM _kpi_meta.poll_watermarks WHERE source_key = ?", (key,)
    )
    return unpack_value(rows[0][0]) if rows else None


def _verify_append(
    staging: StagingManager, plan: StagedTable, override: MSSQLTableOverride,
    start: datetime | None, previous_window: datetime | None,
) -> None:
    assert override.incremental_column
    event = identifier(override.event_timestamp_column) if override.event_timestamp_column else None
    watermark = identifier(override.incremental_column)
    target, shadow = plan.target.sql, plan.shadow.sql
    keys = tuple(map(identifier, plan.source.unique_key))
    match = " AND ".join(f"t.{key} = s.{key}" for key in keys)
    columns = [identifier(column.name) for column, _ in plan.columns]
    changed = " OR ".join(f"t.{column} IS DISTINCT FROM s.{column}" for column in columns)
    current_window = f"t.{event} >= ? AND " if start is not None else ""
    if staging.execute(
        f"""
        SELECT 1 FROM {target} AS t LEFT JOIN {shadow} AS s ON {match}
        WHERE {current_window}(s.{keys[0]} IS NULL OR ({changed})) LIMIT 1
        """,
        (start,) if start is not None else (),
    ):
        raise StagingError(
            "An append-only source row was updated or deleted inside the retained window"
        )
    prior = _watermark(staging, plan.source_key)
    if previous_window is not None and event is None:
        raise StagingError("The previous append window requires its configured event timestamp")
    previous_filter = f" AND s.{event} >= ?" if previous_window is not None else ""
    if prior is not None and staging.execute(
        f"""
        SELECT 1 FROM {shadow} AS s WHERE s.{watermark} <= ?{previous_filter}
            AND NOT EXISTS (SELECT 1 FROM {target} AS t WHERE {match}) LIMIT 1
        """,
        (prior, previous_window) if previous_window is not None else (prior,),
    ):
        raise StagingError("A new append row is at or below the committed incremental watermark")


def _apply_diff(
    staging: StagingManager,
    plan: StagedTable,
    *,
    event: str | None,
    start: datetime | None,
    version: int,
) -> tuple[int, int, int]:
    table, shadow = plan.target.sql, plan.shadow.sql
    keys = tuple(map(identifier, plan.source.unique_key))
    if staging.execute(
        f"SELECT 1 FROM {shadow} GROUP BY {', '.join(keys)} HAVING COUNT(*) > 1 LIMIT 1"
    ):
        raise StagingError("The rolling MSSQL window returned duplicate primary keys")
    match = " AND ".join(f"t.{key} = s.{key}" for key in keys)
    names = [identifier(column.name) for column, _ in plan.columns]
    values = [name for name in names if name not in keys]
    changed = " OR ".join(f"t.{name} IS DISTINCT FROM s.{name}" for name in values)
    source_changed = (
        " OR ".join(
            f"t.{name} IS DISTINCT FROM s.{name}"
            for name in values
            if name != identifier(GROUP_COLUMN)
        )
        or "FALSE"
    )
    # The rank represents equality within a snapshot. Renumbering alone leaves groups intact.
    if start is not None:
        assert event is not None
        staging.execute(
            f"""
        INSERT INTO _kpi_meta.poll_impacts
        WITH impacts AS (
            SELECT unnest([t.{event}, s.{event}]) AS event_time
            FROM {table} AS t FULL OUTER JOIN {shadow} AS s ON {match}
            WHERE t.{keys[0]} IS NULL
               OR (s.{keys[0]} IS NULL AND t.{event} >= ?)
               OR (s.{keys[0]} IS NOT NULL AND t.{keys[0]} IS NOT NULL AND ({source_changed}))
        )
        SELECT ?, ?, CAST(event_time AS DATE), min(event_time), max(event_time)
        FROM impacts WHERE event_time IS NOT NULL GROUP BY CAST(event_time AS DATE)
        """,
            (start, plan.source_key, version),
        )
    assignments = ", ".join(f"{name} = s.{name}" for name in values)
    deleted = staging._affected(
        f"DELETE FROM {table} AS t WHERE NOT EXISTS (SELECT 1 FROM {shadow} AS s WHERE {match})"
    )
    updated = (
        staging._affected(
            f"UPDATE {table} AS t SET {assignments} FROM {shadow} AS s "
            f"WHERE {match} AND ({changed})"
        )
        if assignments
        else 0
    )
    inserted = staging._affected(f"""
        INSERT INTO {table} ({", ".join(names)}) SELECT {", ".join(f"s.{name}" for name in names)}
        FROM {shadow} AS s WHERE NOT EXISTS (SELECT 1 FROM {table} AS t WHERE {match})
        """)
    staging.execute(f"DROP TABLE {shadow}")
    return inserted, updated, deleted
