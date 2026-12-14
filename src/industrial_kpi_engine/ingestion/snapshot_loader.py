"""Load a bounded Arrow stream and publish the initial snapshot atomically."""

from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime

from industrial_kpi_engine.configuration.models import IngestionConfig, MSSQLTableOverride
from industrial_kpi_engine.core.logging import get_logger
from industrial_kpi_engine.ingestion.arrow_converter import to_arrow
from industrial_kpi_engine.ingestion.cdc_discovery import CDCDiscovery
from industrial_kpi_engine.ingestion.duckdb_manager import StagingError, identifier
from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector, quote_identifier
from industrial_kpi_engine.ingestion.schema_discovery import SchemaDiscovery
from industrial_kpi_engine.ingestion.source_registry import SourceTable
from industrial_kpi_engine.ingestion.staging_manager import (
    StagedTable,
    StagingManager,
    TableRef,
    plan_table,
)


@dataclass(frozen=True, slots=True)
class SnapshotResult:
    table: TableRef
    extracted_rows: int
    inserted_rows: int
    batches: int
    staging_version: int
    synchronization_status: str = "pending_cdc_initialization"


class SnapshotLoader:
    def __init__(
        self, connector: MSSQLConnector, staging: StagingManager, config: IngestionConfig
    ) -> None:
        self.connector = connector
        self.staging = staging
        self.config = config

    def load(
        self,
        source: SourceTable,
        override: MSSQLTableOverride | None = None,
        *,
        start: date | None = None,
        end: date | None = None,
        full: bool = False,
        batch_size: int | None = None,
        before_load: Callable[[StagedTable], None] | None = None,
        on_publish: Callable[[StagedTable, int], None] | None = None,
        hybrid_from: datetime | None = None,
        prune_before: datetime | None = None,
        replace_existing: bool = False,
        archive_existing: bool = False,
        stopping: Callable[[], bool] | None = None,
    ) -> SnapshotResult:
        if source.table.source_id != self.connector.config.source_id:
            raise StagingError("Snapshot source and connector identifiers do not match")
        if self.staging.in_transaction:
            raise StagingError("Snapshot loading must manage its own batch transactions")
        if override is not None and (override.poll_full or override.poll_window_days is not None):
            raise StagingError(
                "This table uses rolling polling; refresh it with --sync --poll-only"
            )
        snapshot_only = override is not None and override.initial_load == "snapshot_only"
        if snapshot_only and (not full or on_publish is not None):
            raise StagingError("Use load-history --full for a snapshot-only table")
        if on_publish is not None and not full:
            raise StagingError("CDC initialization requires a full snapshot")
        if hybrid_from is not None and (on_publish is None or not full or hybrid_from.tzinfo):
            raise StagingError("A hybrid cutoff requires controlled initialization and local time")
        if prune_before is not None and (
            on_publish is None or hybrid_from is not None or prune_before.tzinfo
        ):
            raise StagingError("Snapshot pruning requires an unbounded controlled load and local time")
        size = self.config.initial_batch_size if batch_size is None else batch_size
        if size < 1:
            raise StagingError("Snapshot batch size must be positive")
        if full and (start is not None or end is not None):
            raise StagingError("Full loading cannot be combined with explicit date bounds")
        if full or (override and override.full_history and start is None and end is None):
            start = end = None
        else:
            start = start if start is not None else self.config.historical_start_date
            end = end if end is not None else self.config.historical_end_date
        if start is not None and end is not None and start >= end:
            raise StagingError("Snapshot start date must precede its exclusive end date")

        # Serialize publication and other staging writes. Existing readers may continue.
        with self.staging.write_lock:
            started = datetime.now(UTC)
            cdc = CDCDiscovery(SchemaDiscovery(self.connector)).metadata(source.table)
            plan = plan_table(
                replace(source, cdc=cdc),
                override,
                required_only=self.config.load_required_columns_only,
                include_capture_columns=(
                    not snapshot_only and on_publish is None and start is None and end is None
                ),
            )
            if (
                snapshot_only and not replace_existing
                and self.staging.get_table_version(plan.target) is not None
            ):
                raise StagingError("Existing staging requires explicit --replace for a new snapshot")
            sql, params = _select(plan, hybrid_from or start, end)
            if before_load is not None:
                before_load(plan)
            retained_from = hybrid_from or prune_before

            def begin_snapshot() -> None:
                self.staging.metadata.start_snapshot(
                    plan,
                    started,
                    retained_from.date() if retained_from else start,
                    end,
                    controlled=on_publish is not None,
                )

            with self.staging.transaction():
                if not archive_existing:
                    begin_snapshot()
                self.staging._prepare_shadow(plan)
            return self._extract(
                plan, sql, params, size, on_publish, prune_before, snapshot_only,
                begin_snapshot if archive_existing else None,
                stopping,
            )

    def _extract(
        self,
        plan: StagedTable,
        sql: str,
        params: tuple[date | datetime | str, ...],
        size: int,
        on_publish: Callable[[StagedTable, int], None] | None,
        prune_before: datetime | None,
        snapshot_only: bool,
        deferred_snapshot: Callable[[], None] | None,
        stopping: Callable[[], bool] | None,
    ) -> SnapshotResult:
        logger = get_logger("snapshot").bind(target=plan.target.sql)
        extracted = inserted = count = last_batch_rows = 0
        try:
            with closing(
                self.connector.fetch_batches(
                    sql,
                    params,
                    size,
                    database=plan.source.table.database,
                    poll_isolation="snapshot" if snapshot_only else None,
                )
            ) as batches:
                for rows in batches:
                    if stopping is not None and stopping():
                        raise InterruptedError("Snapshot shutdown requested")
                    extracted += len(rows)
                    batch = to_arrow(rows, plan.columns)
                    with self.staging.transaction():
                        written = self.staging.bulk_insert(plan.shadow, batch)
                        if written != len(rows):
                            raise StagingError("Snapshot insert count does not match extraction")
                        if deferred_snapshot is None:
                            self.staging.metadata.record_batch(plan.source_key, written, datetime.now(UTC))
                    inserted += written
                    count += 1
                    last_batch_rows = written
                    logger.info(
                        "snapshot_batch_loaded",
                        batch=count,
                        extracted_rows=extracted,
                        inserted_rows=inserted,
                    )
            if stopping is not None and stopping():
                raise InterruptedError("Snapshot shutdown requested")
            with self.staging.transaction():
                if deferred_snapshot is not None:
                    deferred_snapshot()
                    if count:
                        self.staging.metadata.record_batch(plan.source_key, inserted, datetime.now(UTC),
                                                           batches=count, last_batch_rows=last_batch_rows)
                if prune_before is not None:
                    event = plan.source.event_timestamp_column
                    if event is None:
                        raise StagingError("Snapshot retention requires a staged event timestamp")
                    field = identifier(event)
                    inserted -= self.staging._affected(
                        f"DELETE FROM {plan.shadow.sql} WHERE {field} IS NULL OR {field} < ?",
                        (prune_before,),
                    )
                self.staging._publish_shadow(plan, archive_existing=deferred_snapshot is not None)
                version = self.staging.metadata.finish_snapshot(plan, datetime.now(UTC))
                if on_publish is not None:
                    on_publish(plan, version)
                elif snapshot_only:
                    self.staging.execute(
                        "UPDATE _kpi_meta.snapshots SET sync_status = 'snapshot_only' WHERE source_key = ?",
                        (plan.source_key,),
                    )
        except BaseException:
            if deferred_snapshot is None:
                try:
                    with self.staging.transaction():
                        self.staging.metadata.fail_snapshot(plan.source_key, datetime.now(UTC))
                except Exception as status_error:
                    logger.error("snapshot_status_update_failed", error_type=type(status_error).__name__)
            raise
        return SnapshotResult(
            plan.target,
            extracted,
            inserted,
            count,
            version,
            "synchronized" if on_publish else "snapshot_only" if snapshot_only else "pending_cdc_initialization",
        )


def _select(
    plan: StagedTable,
    start: date | datetime | None,
    end: date | None,
) -> tuple[str, tuple[date | datetime | str, ...]]:
    columns = []
    for column, mapping in plan.columns:
        columns.append(source_projection(column.name, mapping.duckdb_type))
    table = plan.source.table
    source = f"{quote_identifier(table.schema_name)}.{quote_identifier(table.table_name)}"
    sql = f"SELECT {', '.join(columns)} FROM {source}"
    if start is None and end is None:
        return sql, ()
    event = plan.source.event_timestamp_column
    if event is None:
        raise StagingError("Date ranges require an event timestamp column; use a full snapshot")
    offset = any(
        column.name == event and column.base_type.lower() == "datetimeoffset"
        for column, _ in plan.columns
    )
    predicates = []
    params: list[date | datetime | str] = []
    for operator, bound in ((">=", start), ("<", end)):
        if bound is None:
            continue
        placeholder = "CAST(? AS datetimeoffset)" if offset else "?"
        predicates.append(f"{quote_identifier(event)} {operator} {placeholder}")
        params.append(f"{bound.isoformat()}T00:00:00+00:00" if offset else bound)
    return sql + " WHERE " + " AND ".join(predicates), tuple(params)


def source_projection(name: str, target_type: str | None, prefix: str = "") -> str:
    quoted = quote_identifier(name)
    expr = prefix + quoted
    if target_type in {"TIMESTAMPTZ", "UUID"}:
        return f"CAST({expr} AS varchar(48)) AS {quoted}"
    return expr
