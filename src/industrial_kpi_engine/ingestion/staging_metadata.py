"""Durable registry, snapshot lifecycle, versions and future checkpoints."""

from dataclasses import asdict
from datetime import date, datetime
from json import dumps, loads
from typing import TYPE_CHECKING, Any

from industrial_kpi_engine.ingestion.duckdb_manager import DuckDBManager, StagingError

if TYPE_CHECKING:
    from industrial_kpi_engine.ingestion.staging_manager import StagedTable

_META = "_kpi_meta"


class StagingMetadata:
    def __init__(self, db: DuckDBManager) -> None:
        self.db = db
        with db.transaction():
            db.execute(f"CREATE SCHEMA IF NOT EXISTS {_META}")
            db.execute(f"CREATE SEQUENCE IF NOT EXISTS {_META}.versions START 1")
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_META}.source_tables (
                    source_key VARCHAR PRIMARY KEY,
                    target_schema VARCHAR NOT NULL,
                    target_table VARCHAR NOT NULL,
                    object_id BIGINT NOT NULL,
                    schema_metadata JSON NOT NULL,
                    version BIGINT,
                    UNIQUE(target_schema, target_table)
                )
            """)
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_META}.replica_deletions (source_key VARCHAR PRIMARY KEY)
            """)
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_META}.snapshots (
                    source_key VARCHAR PRIMARY KEY, started_at TIMESTAMPTZ NOT NULL,
                    status VARCHAR NOT NULL, sync_status VARCHAR NOT NULL,
                    loaded_rows BIGINT NOT NULL, batch_number BIGINT NOT NULL,
                    last_batch_rows BIGINT, last_batch_at TIMESTAMPTZ,
                    maximum_lsn BLOB, version BIGINT, start_date DATE, end_date DATE,
                    finished_at TIMESTAMPTZ
                )
            """)
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_META}.cdc_bounds (
                    source_key VARCHAR, capture_instance VARCHAR, minimum_lsn BLOB,
                    PRIMARY KEY(source_key, capture_instance)
                )
            """)
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_META}.cdc_checkpoints (
                    source_key VARCHAR, capture_instance VARCHAR, checkpoint_lsn BLOB,
                    staging_version BIGINT, PRIMARY KEY(source_key, capture_instance)
                )
            """)
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_META}.hybrid_scopes (
                    source_key VARCHAR PRIMARY KEY, history_start DATE NOT NULL,
                    live_from TIMESTAMP NOT NULL, timezone VARCHAR NOT NULL,
                    measures VARCHAR[] NOT NULL, seed_version BIGINT NOT NULL,
                    live_days INTEGER NOT NULL
                )
            """)
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_META}.hybrid_days (
                    source_key VARCHAR NOT NULL, day DATE NOT NULL, payload BLOB NOT NULL,
                    version BIGINT NOT NULL, PRIMARY KEY(source_key, day)
                )
            """)
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_META}.poll_sources (
                    source_key VARCHAR PRIMARY KEY, version BIGINT NOT NULL,
                    cycle_version BIGINT NOT NULL,
                    window_start TIMESTAMP NOT NULL, data_before TIMESTAMP NOT NULL,
                    refreshed_at TIMESTAMPTZ NOT NULL
                )
            """)
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_META}.mirror_windows (
                    source_key VARCHAR PRIMARY KEY, window_start TIMESTAMP NOT NULL,
                    days INTEGER NOT NULL, timezone VARCHAR NOT NULL
                )
            """)
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_META}.cdc_only_baselines (
                    source_key VARCHAR PRIMARY KEY, complete_events_from TIMESTAMP
                )
            """)
            db.execute(f"""
                ALTER TABLE {_META}.cdc_only_baselines
                ADD COLUMN IF NOT EXISTS changes_only BOOLEAN DEFAULT FALSE
            """)
            db.execute(f"""
                ALTER TABLE {_META}.poll_sources
                ADD COLUMN IF NOT EXISTS full_scan BOOLEAN DEFAULT FALSE
            """)
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_META}.poll_full_changes (
                    source_key VARCHAR NOT NULL, version BIGINT NOT NULL,
                    PRIMARY KEY (source_key, version)
                )
            """)
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_META}.poll_watermarks (
                    source_key VARCHAR PRIMARY KEY, watermark BLOB NOT NULL
                )
            """)
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_META}.poll_impacts (
                    source_key VARCHAR NOT NULL, version BIGINT NOT NULL, event_day DATE NOT NULL,
                    first_event TIMESTAMP NOT NULL, last_event TIMESTAMP NOT NULL,
                    PRIMARY KEY (source_key, version, event_day)
                )
            """)

    def reserve(self, plan: "StagedTable") -> bool:
        """Reserve a target for a source and return whether it already has a published version."""
        key, target = plan.source_key, plan.target
        owned = self.db.execute(
            f"SELECT target_schema, target_table, version FROM {_META}.source_tables "
            "WHERE source_key = ?",
            (key,),
        )
        if owned:
            schema, table, version = owned[0]
            if (schema, table) != (target.schema, target.name):
                raise StagingError("The source already owns a different staging target")
            return version is not None
        self.db.execute(
            f"INSERT INTO {_META}.source_tables VALUES (?, ?, ?, ?, ?, NULL)",
            (key, target.schema, target.name, plan.source.table.object_id, _describe(plan)),
        )
        return False

    def start_snapshot(
        self,
        plan: "StagedTable",
        started: datetime,
        start: date | None,
        end: date | None,
        *,
        controlled: bool = False,
    ) -> None:
        key = plan.source_key
        if not controlled:
            self.require_uncheckpointed(key)
        self.db.execute(f"DELETE FROM {_META}.snapshots WHERE source_key = ?", (key,))
        self.db.execute(
            f"INSERT INTO {_META}.snapshots "
            "(source_key, started_at, status, sync_status, loaded_rows, batch_number, "
            "maximum_lsn, start_date, end_date) "
            "VALUES (?, ?, 'loading', 'pending_cdc_initialization', 0, 0, ?, ?, ?)",
            (key, started, plan.source.cdc.maximum_lsn, start, end),
        )
        self.db.execute(f"DELETE FROM {_META}.cdc_bounds WHERE source_key = ?", (key,))
        for instance in plan.source.cdc.instances:
            self.db.execute(
                f"INSERT INTO {_META}.cdc_bounds VALUES (?, ?, ?)",
                (key, instance.name, instance.minimum_lsn),
            )
            self.db.execute(
                f"INSERT INTO {_META}.cdc_checkpoints VALUES (?, ?, NULL, NULL) "
                "ON CONFLICT DO NOTHING",
                (key, instance.name),
            )

    def require_uncheckpointed(self, key: str) -> None:
        if self.db.execute(
            f"SELECT 1 FROM {_META}.cdc_checkpoints WHERE source_key = ? "
            "AND checkpoint_lsn IS NOT NULL LIMIT 1",
            (key,),
        ):
            raise StagingError("Snapshot rebuild would invalidate active CDC checkpoints")

    def record_batch(
        self, key: str, inserted: int, now: datetime, *, batches: int = 1,
        last_batch_rows: int | None = None,
    ) -> None:
        self.db.execute(
            f"UPDATE {_META}.snapshots SET loaded_rows = loaded_rows + ?, "
            "batch_number = batch_number + ?, last_batch_rows = ?, last_batch_at = ? "
            "WHERE source_key = ?",
            (inserted, batches, inserted if last_batch_rows is None else last_batch_rows, now, key),
        )

    def finish_snapshot(self, plan: "StagedTable", now: datetime) -> int:
        version = self.publish_version(plan)
        self.db.execute(
            f"UPDATE {_META}.snapshots SET status = 'loaded', version = ?, finished_at = ? "
            "WHERE source_key = ?",
            (version, now, plan.source_key),
        )
        return version

    def publish_version(self, plan: "StagedTable") -> int:
        version = self.update_version(plan.target.schema, plan.target.name)
        if version is None:
            raise StagingError("Cannot publish an unregistered staging target")
        self.save_projection(plan, version)
        return version

    def save_projection(self, plan: "StagedTable", version: int) -> None:
        self.db.execute(
            f"UPDATE {_META}.source_tables SET object_id = ?, schema_metadata = ?, version = ? "
            "WHERE source_key = ?",
            (plan.source.table.object_id, _describe(plan), version, plan.source_key),
        )

    def validate_projection(self, plan: "StagedTable") -> None:
        ((object_id, metadata),) = self.db.execute(
            f"SELECT object_id, schema_metadata FROM {_META}.source_tables WHERE source_key = ?",
            (plan.source_key,),
        )
        previous = loads(metadata)
        # Unstaged columns and catalog ordinals can change without changing stored values.
        current_columns = {column.name: (asdict(column), asdict(mapping)) for column, mapping in plan.columns}
        saved_columns = {item["source"]["name"]: (item["source"], item["target"])
                         for item in previous["columns"]}
        for columns in (saved_columns, current_columns):
            for source, _ in columns.values():
                source.pop("ordinal", None)
        if (
            object_id != plan.source.table.object_id or previous["key"] != list(plan.source.unique_key)
            or previous["event_timestamp_column"] != plan.source.event_timestamp_column
            or saved_columns != current_columns
        ):
            raise StagingError(f"Existing source columns or keys changed for {plan.target.sql}")

    def supersede_snapshot(self, key: str) -> None:
        self.db.execute(
            f"UPDATE {_META}.snapshots SET status = 'superseded' WHERE source_key = ?",
            (key,),
        )

    def fail_snapshot(self, key: str, now: datetime) -> None:
        self.db.execute(
            f"UPDATE {_META}.snapshots SET status = 'failed', finished_at = ? "
            "WHERE source_key = ? AND status = 'loading'",
            (now, key),
        )

    def update_version(self, schema: str, table: str) -> int | None:
        rows = self.db.execute(
            f"UPDATE {_META}.source_tables SET version = nextval('{_META}.versions') "
            "WHERE target_schema = ? AND target_table = ? RETURNING version",
            (schema, table),
        )
        return int(rows[0][0]) if rows else None

    def mapping(self, key: str) -> tuple[Any, ...] | None:
        rows = self.db.execute(
            f"SELECT target_schema, target_table, version FROM {_META}.source_tables "
            "WHERE source_key = ?",
            (key,),
        )
        return rows[0] if rows else None

    def version(self, schema: str, table: str) -> int | None:
        rows = self.db.execute(
            f"SELECT version FROM {_META}.source_tables "
            "WHERE target_schema = ? AND target_table = ?",
            (schema, table),
        )
        return int(rows[0][0]) if rows and rows[0][0] is not None else None


def _describe(plan: "StagedTable") -> str:
    return dumps(
        {
            "source": asdict(plan.source.table),
            "key": plan.source.unique_key,
            "event_timestamp_column": plan.source.event_timestamp_column,
            "columns": [
                dict(source=asdict(column), target=asdict(mapping))
                for column, mapping in plan.columns
            ],
            "cdc": asdict(plan.source.cdc),
        },
        default=_encode_metadata,
        sort_keys=True,
    )


def _encode_metadata(value: object) -> str:
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"Unsupported staging metadata value: {type(value).__name__}")
