"""Controlled initialization and independently committed table replication."""

from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from json import dumps, loads
from threading import Event
from typing import Any
from zoneinfo import ZoneInfo

from industrial_kpi_engine.configuration.models import AppConfig, MSSQLTableOverride
from industrial_kpi_engine.core.exceptions import ConfigurationError, KPIEngineError
from industrial_kpi_engine.core.logging import get_logger
from industrial_kpi_engine.ingestion.cdc_discovery import CaptureInstance
from industrial_kpi_engine.ingestion.cdc_reader import CDCReader
from industrial_kpi_engine.ingestion.cdc_sync import CDCApply, capture_for, capture_signature
from industrial_kpi_engine.ingestion.change_journal import ChangeJournal
from industrial_kpi_engine.ingestion.duckdb_manager import StagingError, identifier
from industrial_kpi_engine.ingestion.hybrid import ArchiveChanges, HybridArchive, HybridScope
from industrial_kpi_engine.ingestion.lsn_manager import (
    CDCFence,
    CDCRetentionGap,
    Checkpoint,
    LSNManager,
    LSNWindow,
    ResyncRequired,
    capture_fence,
    window,
)
from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector, MSSQLError, quote_identifier
from industrial_kpi_engine.ingestion.snapshot_loader import SnapshotLoader, SnapshotResult
from industrial_kpi_engine.ingestion.source_registry import SourceRegistry, SourceTable, TableKey
from industrial_kpi_engine.ingestion.staging_manager import (
    StagedTable,
    StagingManager,
    TableRef,
    plan_table,
)
from industrial_kpi_engine.ingestion.window_poll import reconcile_window
from industrial_kpi_engine.models.enums import OperationType


@dataclass(frozen=True, slots=True)
class CycleResult:
    version: int | None
    journal_entries: int
    errors: dict[str, str]
    inserts: int = 0
    updates: int = 0
    deletes: int = 0
    archived_days_updated: int = 0
    sources_rolled_over: int = 0
    polled_tables: int = 0
    catching_up: tuple[str, ...] = ()
    capture_lag_seconds: dict[str, int | None] = field(default_factory=dict)
    captured_through: dict[str, datetime] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class _Work:
    reader: CDCReader
    bounds: LSNWindow
    previous: bytes
    net: bool
    batch_size: int
    signature: str
    hybrid: HybridScope | None
    retained_from: datetime | None
    append_only: bool
    changes_only: bool


class SynchronizationManager:
    def __init__(self, config: AppConfig, staging: StagingManager) -> None:
        self.config = config
        self.staging = staging
        self.lsn = LSNManager(staging)
        self.journal = ChangeJournal(staging)
        self.history = HybridArchive(staging)
        self._overrides = {
            (t.source_id, t.database, t.schema_name, t.table): t for t in config.mssql.tables
        }
        self.snapshot_keys = tuple(
            dumps(identity) for identity, table in self._overrides.items()
            if table.initial_load == "snapshot_only"
        )
        self._sources = {source.source_id: source for source in config.mssql.sources}
        self._stack = ExitStack()
        self._connections: dict[str, MSSQLConnector] = {}
        self._stop = Event()

    @property
    def configured_tables(self) -> tuple[MSSQLTableOverride, ...]:
        return tuple(self._overrides.values())

    def add_new_cdc_only_tables(self, saved: AppConfig) -> None:
        if (
            not saved.cdc.enabled or saved.duckdb.path.resolve() != self.config.duckdb.path.resolve()
            or saved.calendar != self.config.calendar or saved.shifts != self.config.shifts
        ):
            return
        compatible = {
            source.source_id for source in saved.mssql.sources
            if source.cdc_enabled and self._sources.get(source.source_id) == source
        }
        for table in saved.mssql.tables:
            if table.initial_load == "cdc_only" and table.source_id in compatible:
                identity = (table.source_id, table.database, table.schema_name, table.table)
                self._overrides.setdefault(identity, table)

    def register_polled_tables(self, saved: AppConfig) -> frozenset[TableKey]:
        if (
            saved.duckdb.path.resolve() != self.config.duckdb.path.resolve()
            or saved.calendar != self.config.calendar or saved.shifts != self.config.shifts
            or saved.ingestion != self.config.ingestion
        ):
            return frozenset()
        compatible = {
            source.source_id for source in saved.mssql.sources
            if self._sources.get(source.source_id) == source
        }
        polled = {
            (table.source_id, table.database, table.schema_name, table.table): table
            for table in saved.mssql.tables
            if table.is_polled and table.source_id in compatible
        }
        new = polled.keys() - self._overrides.keys()
        if new:
            protected = set(self.lsn.keys())
            protected.update(key for (key,) in self.staging.execute(
                "SELECT source_key FROM _kpi_meta.snapshots WHERE sync_status = 'snapshot_only'"
            ))
            self._overrides.update({
                identity: polled[identity] for identity in sorted(new)
                if dumps(identity) not in protected
            })
        return frozenset(
            identity for identity, table in polled.items() if self._overrides.get(identity) == table
        )

    def initialize_configured_table(
        self, saved: AppConfig, source: TableKey, expected: dict[str, Any], *,
        controlled: bool, replace_existing: bool,
    ) -> SnapshotResult:
        source_config = next((item for item in saved.mssql.sources if item.source_id == source[0]), None)
        if (
            saved.duckdb.path.resolve() != self.config.duckdb.path.resolve()
            or saved.calendar != self.config.calendar or saved.shifts != self.config.shifts
            or saved.cdc != self.config.cdc or source_config != self._sources.get(source[0])
            or saved.ingestion != self.config.ingestion
        ):
            raise ConfigurationError("Restart DuckDB to load the saved replication settings before starting CDC")
        table = next((item for item in saved.mssql.tables
                      if (item.source_id, item.database, item.schema_name, item.table) == source), None)
        if table is None or not table.cdc_enabled or table.model_dump(mode="json") != expected:
            raise ConfigurationError("The table configuration changed. Review the CDC action again")
        previous = self._overrides.get(source)
        self._overrides[source] = table
        try:
            result = self.initialize_source(source, controlled=controlled, replace_existing=replace_existing,
                                            archive_existing=replace_existing)
        except BaseException:
            if previous is None:
                self._overrides.pop(source)
            else:
                self._overrides[source] = previous
            raise
        self.snapshot_keys = tuple(key for key in self.snapshot_keys if key != dumps(source))
        return result

    def pending_deletions(self) -> tuple[str, ...]:
        return tuple(row[0] for row in self.staging.execute(
            "SELECT source_key FROM _kpi_meta.replica_deletions ORDER BY source_key"
        ))

    def prepare_deletion(self, source: TableKey) -> None:
        with self.staging.transaction():
            self.staging.execute(
                "INSERT INTO _kpi_meta.replica_deletions VALUES (?) ON CONFLICT DO NOTHING",
                (dumps(source),),
            )

    def recover_deletions(self, saved: AppConfig) -> set[str]:
        if saved.duckdb.path.resolve() != self.config.duckdb.path.resolve():
            raise ConfigurationError("Restart DuckDB before deleting a replica after changing its file path")
        configured = {
            dumps((table.source_id, table.database, table.schema_name, table.table))
            for table in saved.mssql.tables
        }
        removed = set()
        with self.staging.write_lock:
            for key in self.pending_deletions():
                with self.staging.transaction():
                    if key not in configured:
                        self.staging.drop_replica(key)
                        self.lsn.publish(self.lsn.next_version(), baseline=True, reset_source=key)
                    self.staging.execute(
                        "DELETE FROM _kpi_meta.replica_deletions WHERE source_key = ?", (key,)
                    )
                if key not in configured:
                    self._overrides.pop(tuple(loads(key)), None)
                    self.snapshot_keys = tuple(item for item in self.snapshot_keys if item != key)
                    removed.add(key)
        return removed

    def _hybrid_cutoff(self, now: datetime, live_days: int) -> datetime:
        from industrial_kpi_engine.bucket_engine.calendar import ProductionCalendar

        if self.config.calendar.production_day_start is None:
            raise ConfigurationError(
                "Set the production day start before initializing hybrid staging"
            )
        calendar = ProductionCalendar(self.config.calendar, self.config.shifts, allow_gaps=True)
        first_day = calendar.production_date(now) - timedelta(days=live_days - 1)
        cutoff = calendar.day_boundary(first_day).astimezone(calendar.zone)
        if cutoff.replace(fold=0).utcoffset() != cutoff.replace(fold=1).utcoffset():
            raise StagingError("Hybrid cutover cannot be an ambiguous local time")
        return cutoff.replace(tzinfo=None)

    def _lookup(self, identity: TableKey) -> tuple[MSSQLConnector, MSSQLTableOverride | None]:
        config = self._sources.get(identity[0])
        override = self._overrides.get(identity)
        if config is None:
            raise ConfigurationError(f"Unknown CDC source: {identity[0]}")
        if not config.cdc_enabled or (override and not override.cdc_enabled):
            raise ConfigurationError(f"CDC is disabled for {identity}")
        if identity[0] not in self._connections:
            self._connections[identity[0]] = self._stack.enter_context(MSSQLConnector(config))
        return self._connections[identity[0]], override

    def _discover(self, connector: MSSQLConnector, identity: TableKey) -> SourceTable:
        (source,) = SourceRegistry(self.configured_tables).discover(
            connector,
            identity[1],
            only=(identity[2], identity[3]),
        )
        return source

    def _scope(self) -> tuple[str, ...]:
        enrolled = set(self.lsn.keys())
        required = {
            dumps(identity)
            for identity, table in self._overrides.items()
            if table.cdc_enabled and self._sources[identity[0]].cdc_enabled
        }
        for key in self.lsn.registered_scope():
            identity: TableKey = tuple(loads(key))
            override = self._overrides.get(identity)
            source = self._sources.get(identity[0])
            if key in enrolled or (
                (source is None or source.cdc_enabled)
                and (override is None or override.cdc_enabled)
            ):
                required.add(key)
        return tuple(sorted(required))

    def _require_enabled(self) -> None:
        if not self.config.cdc.enabled:
            raise ConfigurationError("CDC synchronization is disabled")
        if self._stop.is_set():
            raise InterruptedError("CDC shutdown requested")

    def initialize_source(
        self, source: TableKey, *, controlled: bool = False, replace_existing: bool = False,
        archive_existing: bool = False,
    ) -> SnapshotResult:
        self._require_enabled()
        connector, override = self._lookup(source)
        initial_load = override.initial_load if override else None
        cdc_only = initial_load == "cdc_only"
        changes_only = cdc_only and override is not None and override.sync_mode == "cdc_mirror"
        if archive_existing and not replace_existing:
            raise StagingError("Archiving requires explicit staging replacement")
        if not controlled and not cdc_only:
            raise StagingError(
                "A controlled snapshot requires source writes paused and CDC drained"
            )
        selection: tuple[CaptureInstance, bool, str] | None = None
        hybrid = None
        retained_from = None
        complete_events_from = None
        if override is not None and override.retention_days is not None:
            retained_from = self._hybrid_cutoff(datetime.now(UTC), override.retention_days)
        if override is not None and override.hybrid_history_start is not None:
            cutoff = self._hybrid_cutoff(datetime.now(UTC), override.hybrid_live_days)
            if cutoff.microsecond or override.hybrid_history_start > cutoff.date():
                raise ConfigurationError(
                    "Hybrid history start must be at or before the live production day"
                )
            hybrid = HybridScope(
                dumps(source),
                override.hybrid_history_start,
                cutoff,
                self.config.calendar.timezone,
                override.hybrid_summary_columns,
                0,
                override.hybrid_live_days,
            )
        seed: list[dict[str, Any]] = []

        def before(plan: StagedTable) -> None:
            nonlocal selection, complete_events_from
            capture, net = capture_for(plan, self.config.cdc, override)
            if (retained_from is not None or (cdc_only and not changes_only)) and not any(
                column.name == plan.source.event_timestamp_column
                and column.base_type.lower() in {"datetime", "datetime2", "smalldatetime"}
                and column.scale <= 6
                for column, _ in plan.columns
            ):
                raise StagingError(
                    "Bounded and append-only CDC loads require a staged local datetime event column"
                )
            if hybrid is not None and net:
                raise StagingError("Set cdc_mode: all for hybrid staging")
            anchor = plan.source.cdc.maximum_lsn
            if anchor is None or capture.minimum_lsn is None:
                raise ResyncRequired("CDC has no verified retention interval for initialization")
            window(connector, source[1], capture.name, anchor)
            selection = capture, net, capture_signature(connector, plan, capture, net=net)
            if cdc_only and not changes_only:
                complete_events_from = self._cdc_only_coverage_start(connector, plan)
            if hybrid is not None:
                seed.extend(self.history.seed_mssql(connector, plan, hybrid))

        def publish(plan: StagedTable, version: int) -> None:
            assert selection is not None
            capture, net, signature = selection
            anchor = plan.source.cdc.maximum_lsn
            assert anchor is not None
            self._require_enabled()
            current = self._fresh_plan(source, connector, override)
            final_capture, final_net = capture_for(current, self.config.cdc, override)
            if net != final_net or signature != capture_signature(
                connector,
                current,
                final_capture,
                net=final_net,
            ):
                raise ResyncRequired(
                    "The source or capture configuration changed during the snapshot"
                )
            catchup = window(connector, source[1], capture.name, anchor)
            checkpoint_lsn = anchor
            if catchup is not None and not cdc_only:
                reader = CDCReader(connector, current, final_capture)
                if reader.has_changes(catchup):
                    raise ResyncRequired(
                        "CDC changes crossed the snapshot fence; keep source writes paused"
                    )
                confirmed = window(connector, source[1], capture.name, anchor)
                if confirmed is None or confirmed.end < catchup.end:
                    raise ResyncRequired("Cannot verify the retained snapshot replay interval")
                checkpoint_lsn = catchup.end
            reset = self.lsn.get(plan.source_key) is not None or self.lsn.has_published_cycle()
            self.lsn.enroll(
                plan.source_key,
                capture.name,
                signature,
                checkpoint_lsn,
                version,
            )
            if cdc_only:
                self.staging.execute(
                    "INSERT OR REPLACE INTO _kpi_meta.cdc_only_baselines "
                    "(source_key, complete_events_from, changes_only) VALUES (?, ?, ?)",
                    (plan.source_key, complete_events_from, changes_only),
                )
            else:
                self.staging.execute(
                    "DELETE FROM _kpi_meta.cdc_only_baselines WHERE source_key = ?",
                    (plan.source_key,),
                )
            self.staging.execute("DELETE FROM _kpi_meta.poll_sources WHERE source_key = ?", (plan.source_key,))
            self.staging.execute("DELETE FROM _kpi_meta.poll_watermarks WHERE source_key = ?", (plan.source_key,))
            if hybrid is not None:
                self.history.save_seed(hybrid, version, seed)
            elif self.history.scope(plan.source_key) is not None:
                self.history.remove(plan.source_key)
            if retained_from is not None and override is not None:
                self.staging.execute(
                    "INSERT OR REPLACE INTO _kpi_meta.mirror_windows VALUES (?, ?, ?, ?)",
                    (
                        plan.source_key,
                        retained_from,
                        override.retention_days,
                        self.config.calendar.timezone,
                    ),
                )
            else:
                self.staging.execute(
                    "DELETE FROM _kpi_meta.mirror_windows WHERE source_key = ?", (plan.source_key,)
                )
            self.lsn.publish(
                version,
                baseline=True,
                reset_source=plan.source_key if reset else None,
            )

        with self.staging.write_lock:
            if not replace_existing and (
                self.get_checkpoint(source) is not None
                or self.staging.get_source_mapping(source) is not None
            ):
                raise StagingError(
                    "Existing staging requires explicit --replace for initialization"
                )
            if cdc_only:
                plan = self._fresh_plan(source, connector, override)
                before(plan)
                with self.staging.transaction():
                    started = datetime.now(UTC)
                    self.staging.metadata.start_snapshot(plan, started, None, None, controlled=True)
                    self.staging._prepare_shadow(plan)
                    self.staging._publish_shadow(plan, archive_existing=archive_existing)
                    version = self.staging.metadata.finish_snapshot(plan, datetime.now(UTC))
                    publish(plan, version)
                return SnapshotResult(plan.target, 0, 0, 0, version, "synchronized")

            metadata = self._discover(connector, source)
            full_with_retention = initial_load == "full" and retained_from is not None
            snapshot_from = hybrid.live_from if hybrid else retained_from
            return SnapshotLoader(connector, self.staging, self.config.ingestion).load(
                metadata,
                override,
                full=True,
                before_load=before,
                on_publish=publish,
                hybrid_from=None if full_with_retention else snapshot_from,
                prune_before=retained_from if full_with_retention else None,
                archive_existing=archive_existing,
                stopping=self._stop.is_set,
            )

    def _cdc_only_coverage_start(
        self, connector: MSSQLConnector, plan: StagedTable
    ) -> datetime | None:
        source = plan.source.table
        event = plan.source.event_timestamp_column
        assert event is not None
        table = f"{quote_identifier(source.schema_name)}.{quote_identifier(source.table_name)}"
        # Read after the LSN anchor so the maximum bounds every skipped append-only row.
        (row,) = connector.execute(
            f"SELECT MAX({quote_identifier(event)}) AS latest_event FROM {table}",
            database=source.database,
        )
        latest = row["latest_event"]
        if latest is None:
            return None
        try:
            start = latest + timedelta(microseconds=1)
        except OverflowError:
            raise StagingError(
                "CDC-only coverage cannot start after the maximum event timestamp"
            ) from None
        local = start.replace(tzinfo=ZoneInfo(self.config.calendar.timezone))
        if local.replace(fold=0).utcoffset() != local.replace(fold=1).utcoffset():
            raise StagingError("CDC-only event coverage has an ambiguous local cutoff")
        return start

    def _fresh_plan(
        self,
        source: TableKey,
        connector: MSSQLConnector,
        override: MSSQLTableOverride | None,
    ) -> StagedTable:
        return plan_table(
            self._discover(connector, source),
            override,
            required_only=self.config.ingestion.load_required_columns_only,
            include_capture_columns=False,
        )

    def get_checkpoint(self, source: TableKey) -> Checkpoint | None:
        return self.lsn.get(dumps(source))

    def get_sync_status(self, source: TableKey) -> str:
        checkpoint = self.get_checkpoint(source)
        return checkpoint.status if checkpoint else "pending_cdc_initialization"

    def get_staging_version(self, *, allow_partial: bool = False) -> int | None:
        with self.staging.write_lock:
            return self._published_version() if allow_partial else self._ready_version()

    def _has_unpublished_changes(self, version: int) -> bool:
        return bool(self.staging.execute("""
            SELECT 1 FROM _kpi_meta.source_tables WHERE version > ?
            UNION ALL
            SELECT 1 FROM _kpi_meta.poll_sources WHERE cycle_version > ?
            LIMIT 1
        """, (version, version)))

    def _published_version(self) -> int | None:
        version = self.lsn.latest_version()
        if version is None or self._has_unpublished_changes(version):
            return None
        return version

    def _ready_version(self) -> int | None:
        published = self._published_version()
        if published is None or self.lsn.publication_errors(published):
            return None
        scope = self._scope()
        for key in scope:
            checkpoint = self.lsn.get(key)
            if checkpoint is None or checkpoint.status != "synchronized" or checkpoint.lsn is None:
                return None
        polled = self._polled()
        ready = (
            set(
                self.staging.execute(
                    """
            SELECT p.source_key FROM _kpi_meta.poll_sources p
            JOIN _kpi_meta.source_tables s USING (source_key, version)
            JOIN _kpi_meta.snapshots sn USING (source_key, version)
                    WHERE sn.status = 'loaded' AND sn.sync_status = 'rolling_polled'
                      AND p.cycle_version <= ?
            """,
                    (published,),
                )
            )
            if polled
            else set()
        )
        if any((dumps(identity),) not in ready for identity in polled):
            return None
        if self._missing_snapshots():
            return None
        return published if scope or polled or self.snapshot_keys else None

    def _missing_snapshots(self) -> set[str]:
        pending = set(self.snapshot_keys)
        if pending:
            pending.difference_update(key for (key,) in self.staging.execute("""
                SELECT source_key FROM _kpi_meta.snapshots
                WHERE status = 'loaded' AND sync_status = 'snapshot_only'
            """))
        return pending

    def _polled(self) -> dict[TableKey, MSSQLTableOverride]:
        return {key: table for key, table in self._overrides.items() if table.is_polled}

    def _poll_due(self, key: str, table: MSSQLTableOverride, now: datetime) -> bool:
        if table.poll_interval_seconds is None:
            return True
        previous = self.staging.execute("""
            SELECT p.refreshed_at, s.schema_metadata, p.full_scan
            FROM _kpi_meta.poll_sources p JOIN _kpi_meta.source_tables s USING (source_key)
            WHERE source_key = ?
        """, (key,))
        if not previous:
            return True
        (at, schema, full_scan), = previous
        columns = {item["source"]["name"] for item in loads(schema)["columns"]}
        return (
            not set(table.required_columns) <= columns
            or table.poll_full != full_scan
            or (now - at).total_seconds() >= table.poll_interval_seconds
        )

    def _poll_table(
        self,
        identity: TableKey,
        override: MSSQLTableOverride,
        now: datetime,
        version: int,
    ) -> tuple[int, int, int]:
        days = override.poll_window_days
        source = self._sources[identity[0]]
        with MSSQLConnector(source.model_copy(update={"read_only": True})) as connector:
            (metadata,) = SourceRegistry((override,)).discover(
                connector, identity[1], only=(identity[2], identity[3]), include_cdc_metadata=False
            )
            plan = plan_table(
                metadata,
                override,
                required_only=self.config.ingestion.load_required_columns_only,
                include_capture_columns=False,
            )
            end = now.astimezone(ZoneInfo(self.config.calendar.timezone))
            if end.replace(fold=0).utcoffset() != end.replace(fold=1).utcoffset():
                raise StagingError("Rolling poll cutoff is ambiguous on the source clock")
            return reconcile_window(
                self.staging,
                plan,
                override,
                connector,
                start=self._hybrid_cutoff(now, days) if days is not None else None,
                end=end.replace(tzinfo=None),
                captured_at=now,
                version=version,
                batch_size=self.config.ingestion.batch_size,
                stopping=self._stop.is_set,
            )

    @contextmanager
    def read_version(self) -> Iterator[int]:
        """Pin version and staged reads to the same transaction."""
        with self.staging.transaction():
            version = self._ready_version()
            if version is None:
                raise StagingError("The registered CDC scope has no synchronized staging version")
            yield version

    @contextmanager
    def cycle_reader(self, version: int, *, allow_partial: bool = False) -> Iterator[int]:
        with self.staging.cycle_reader():
            current = self._published_version() if allow_partial else self._ready_version()
            if current != version:
                raise StagingError("KPI worker could not pin the committed cycle version")
            yield version

    def get_ready_mapping(self, source: TableKey) -> TableRef | None:
        with self.staging.write_lock:
            if self._ready_version() is None or self.get_sync_status(source) != "synchronized":
                return None
            return self.staging.get_source_mapping(source)

    def _prepare(
        self, key: str, fences: dict[tuple[str, str], CDCFence | KPIEngineError],
    ) -> _Work | None:
        identity: TableKey = tuple(loads(key))
        checkpoint = self.lsn.get(key)
        if checkpoint is None:
            raise StagingError(f"{'.'.join(identity)} requires a controlled snapshot baseline")
        if checkpoint.status != "synchronized" or checkpoint.lsn is None:
            raise StagingError(checkpoint.error or f"{'.'.join(identity)} requires CDC reinitialization")
        connector, override = self._lookup(identity)
        cdc_only_baseline = self.staging.execute(
            "SELECT coalesce(changes_only, false) FROM _kpi_meta.cdc_only_baselines WHERE source_key = ?",
            (key,),
        )
        if bool(cdc_only_baseline) != bool(override and override.initial_load == "cdc_only"):
            raise ResyncRequired("CDC-only initialization changed; initialize again with --replace")
        changes_only = bool(override and override.initial_load == "cdc_only" and override.sync_mode == "cdc_mirror")
        if cdc_only_baseline and cdc_only_baseline[0][0] != changes_only:
            raise ResyncRequired("CDC-only coverage mode changed; initialize again with --replace")
        database_key = (identity[0], identity[1])
        if database_key not in fences:
            try:
                fences[database_key] = capture_fence(connector, identity[1])
            except KPIEngineError as exc:
                fences[database_key] = exc
        fence = fences[database_key]
        if isinstance(fence, KPIEngineError):
            raise fence
        try:
            plan = self._fresh_plan(identity, connector, override)
        except (StagingError, ConfigurationError) as exc:
            raise ResyncRequired(str(exc)) from None
        except MSSQLError as exc:
            if "missing or not visible" in str(exc) or "no capture instances" in str(exc):
                raise ResyncRequired(str(exc)) from None
            raise
        capture, net = capture_for(plan, self.config.cdc, override)
        hybrid = self.history.scope(key)
        retained = self.staging.execute(
            "SELECT window_start, days, timezone "
            "FROM _kpi_meta.mirror_windows WHERE source_key = ?",
            (key,),
        )
        days = override.retention_days if override else None
        # The persisted start is the coverage floor. A day-start change can
        # move the intended cutoff earlier, but pruning only advances this floor.
        if bool(retained) != bool(days) or (
            retained and retained[0][1:] != (days, self.config.calendar.timezone)
        ):
            raise ResyncRequired("Replication retention changed; initialize again with --replace")
        history_start = override.hybrid_history_start if override else None
        if (history_start is not None or hybrid is not None) and (
            hybrid is None
            or override is None
            or hybrid.history_start != history_start
            or hybrid.measures != override.hybrid_summary_columns
            or hybrid.live_days != override.hybrid_live_days
            or hybrid.timezone != self.config.calendar.timezone
            or hybrid.live_from.time() != self.config.calendar.production_day_start
            or net
        ):
            raise ResyncRequired("Hybrid staging settings changed; initialize again with --replace")
        if (
            capture.name != checkpoint.capture_instance
            or capture_signature(
                connector,
                plan,
                capture,
                net=net,
            )
            != checkpoint.signature
        ):
            raise ResyncRequired(
                "Source schema, database identity or capture configuration changed. "
                "Review the capture and initialize again with --replace"
            )
        try:
            self.staging.validate_schema(plan.target, plan)
        except StagingError as exc:
            raise ResyncRequired(str(exc)) from None
        bounds = window(
            connector,
            identity[1],
            capture.name,
            checkpoint.lsn,
            through=fence.lsn,
            catchup_minutes=self.config.cdc.catchup_window_minutes,
        )
        size = (override.cdc_batch_size if override else None) or self.config.cdc.batch_size
        return (
            _Work(
                CDCReader(connector, plan, capture),
                bounds,
                checkpoint.lsn,
                net,
                size,
                checkpoint.signature,
                hybrid,
                retained[0][0] if retained else None,
                bool(override and override.sync_mode == "incremental_append"),
                changes_only,
            )
            if bounds
            else None
        )

    def synchronize_table(self, source: TableKey) -> CycleResult:
        with self.staging.write_lock:
            if self._scope() != (dumps(source),):
                raise StagingError("Use synchronize_all when the CDC scope contains other tables")
            return self.synchronize_all()

    def synchronize_all(
        self, *, poll_only: bool = False, force_poll: frozenset[TableKey] = frozenset(),
        on_poll_start: Callable[[TableKey], None] | None = None,
    ) -> CycleResult:
        with self.staging.write_lock:
            return self._synchronize_all(
                poll_only=poll_only, force_poll=force_poll, on_poll_start=on_poll_start,
            )

    def _synchronize_all(
        self, *, poll_only: bool, force_poll: frozenset[TableKey],
        on_poll_start: Callable[[TableKey], None] | None,
    ) -> CycleResult:
        registered_cdc = self._scope()
        scope = () if poll_only else registered_cdc
        polled = self._polled()
        if not force_poll.issubset(polled):
            raise ConfigurationError("The requested table is not registered for polling")
        if not scope and not polled and not self.snapshot_keys:
            raise StagingError("Initialize at least one source table before synchronizing")
        errors = {
            key: "Load a configured snapshot-only table with load-history --full"
            for key in sorted(self._missing_snapshots())
        }
        previous_errors = self.lsn.publication_errors()

        # Enroll before reading the common CDC fences, so new checkpoints cannot pass them.
        for key in scope:
            identity: TableKey = tuple(loads(key))
            override = self._overrides.get(identity)
            if override is None or override.initial_load != "cdc_only":
                continue
            try:
                self._require_enabled()
                if self.lsn.get(key) is None:
                    self.initialize_source(identity)
            except InterruptedError:
                raise
            except Exception as exc:
                errors[key] = self._record_failure(key, exc, previous_errors)

        fences: dict[tuple[str, str], CDCFence | KPIEngineError] = {}
        mirror_windows = {
            key: (prior, days)
            for key, prior, days in self.staging.execute(
                "SELECT source_key, window_start, days FROM _kpi_meta.mirror_windows"
            )
        } if scope else {}
        now = datetime.now(UTC)
        version = None
        counts = {operation: 0 for operation in OperationType}
        archived_days = rolled_over = polled_tables = 0
        poll_inserts = poll_updates = poll_deletes = 0
        catching_up: list[str] = []
        capture_lags: dict[str, int | None] = {}
        captured_through: dict[str, datetime] = {}
        for key in scope:
            if key in errors:
                continue
            try:
                self._require_enabled()
                work = self._prepare(key, fences)
                identity = loads(key)
                fence = fences[(identity[0], identity[1])]
                assert isinstance(fence, CDCFence)
                capture_lags[key] = fence.lag_seconds
                behind = work is not None and work.bounds.end < fence.lsn
                limit = self.config.cdc.max_capture_lag_seconds
                lag = fence.lag_seconds
                health_error = None
                if behind:
                    health_error = "CDC catch-up in progress"
                elif limit is not None and (lag is None or lag < 0 or lag > limit):
                    health_error = "SQL Server CDC capture is stale or its clock is unavailable"
                # Retain rows while there may still be unapplied changes against this window.
                history = self.history.scope(key) if health_error is None else None
                rollover = None
                if history is not None:
                    cutoff = self._hybrid_cutoff(now, history.live_days)
                    if history.live_from < cutoff:
                        rollover = cutoff
                mirror = None
                if health_error is None and key in mirror_windows:
                    prior, days = mirror_windows[key]
                    cutoff = self._hybrid_cutoff(now, days)
                    if prior < cutoff:
                        mirror = cutoff
                applied, corrected = {}, 0
                if work is not None or rollover is not None or mirror is not None:
                    if version is None:
                        version = self.lsn.next_version()
                    with self.staging.transaction():
                        if work is not None:
                            applied, corrected = self._apply_cdc(work, version)
                        if history is not None and rollover is not None:
                            self._rollover_history(history, rollover, version)
                        if mirror is not None:
                            self._prune_mirror(key, mirror, version)
            except InterruptedError:
                raise
            except Exception as exc:
                errors[key] = self._record_failure(key, exc, previous_errors)
                continue
            if health_error is not None:
                errors[key] = health_error
            elif fence.captured_through is not None:
                captured_through[key] = fence.captured_through
            if behind:
                catching_up.append(key)
            for operation, count in applied.items():
                counts[operation] += count
            archived_days += corrected
            rolled_over += int(rollover is not None) + int(mirror is not None)

        for identity, override in polled.items():
            if self._stop.is_set():
                raise InterruptedError("Staging shutdown requested")
            key = dumps(identity)
            try:
                if not (poll_only or identity in force_poll or key in previous_errors
                        or self._poll_due(key, override, now)):
                    continue
                if on_poll_start is not None:
                    on_poll_start(identity)
                if version is None:
                    version = self.lsn.next_version()
                with self.staging.transaction():
                    inserted, updated, deleted = self._poll_table(identity, override, now, version)
            except InterruptedError:
                raise
            except Exception as exc:
                errors[key] = self._record_failure(key, exc, previous_errors)
                continue
            poll_inserts += inserted
            poll_updates += updated
            poll_deletes += deleted
            polled_tables += 1

        latest = self.lsn.latest_version()
        if poll_only and registered_cdc:
            # The next full sync will validate the native CDC scope before publication.
            published = version if polled_tables else self._published_version()
        elif latest is None or errors != previous_errors or self._has_unpublished_changes(latest):
            # An interrupted cycle can leave table commits that still need publication.
            with self.staging.transaction():
                published = version if version is not None else self.lsn.next_version()
                self.lsn.publish(published, errors=errors)
        else:
            published = latest
        return CycleResult(
            published, sum(counts.values()), errors,
            counts[OperationType.INSERT] + poll_inserts,
            counts[OperationType.UPDATE] + poll_updates,
            counts[OperationType.DELETE] + poll_deletes,
            archived_days, rolled_over, polled_tables, tuple(catching_up), capture_lags,
            captured_through,
        )

    def _apply_cdc(self, item: _Work, version: int) -> tuple[dict[OperationType, int], int]:
        plan = item.reader.plan
        prior_version = self.staging.get_table_version(plan.target)
        if prior_version is None:
            raise ResyncRequired("CDC target has no previous staging version")
        change_apply = CDCApply(self.staging, self.journal, item.reader, version, item.signature)
        correction = None
        if item.hybrid is not None:
            event = plan.source.event_timestamp_column
            if event is None:
                raise ResyncRequired("Hybrid source lost its event timestamp mapping")
            correction = ArchiveChanges(self.history, item.hybrid, event)
        change_apply.apply(
            item.bounds,
            item.previous,
            net=item.net,
            batch_size=item.batch_size,
            stopping=self._stop.is_set,
            archive=correction,
            retained_from=item.retained_from,
            append_only=item.append_only,
            changes_only=item.changes_only,
        )
        self._version_source(plan.source_key, version, prior_version)
        self.lsn.save(plan.source_key, item.reader.capture.name, item.bounds.end, version)
        return change_apply.counts, len(correction.changed) if correction is not None else 0

    def _rollover_history(self, scope: HybridScope, cutoff: datetime, version: int) -> None:
        identity: TableKey = tuple(loads(scope.source_key))
        target = self.staging.get_source_mapping(identity)
        event = self._overrides[identity].event_timestamp_column
        if target is None or event is None or self.staging.get_table_version(target) is None:
            raise ResyncRequired("Hybrid rollover requires verified staging metadata")
        self.history.promote(scope, target, event, cutoff, version)
        self._version_pruned_source(scope.source_key, version)

    def _prune_mirror(self, key: str, cutoff: datetime, version: int) -> None:
        identity: TableKey = tuple(loads(key))
        target = self.staging.get_source_mapping(identity)
        event = self._overrides[identity].event_timestamp_column
        if target is None or event is None:
            raise ResyncRequired("Bounded mirror has no registered staging target")
        self.staging.execute(f"DELETE FROM {target.sql} WHERE {identifier(event)} < ?", (cutoff,))
        self.staging.execute(
            "UPDATE _kpi_meta.mirror_windows SET window_start = ? WHERE source_key = ?",
            (cutoff, key),
        )
        self._version_pruned_source(key, version)

    def _version_pruned_source(self, key: str, version: int) -> None:
        self.staging.execute(
            "UPDATE _kpi_meta.source_tables SET version = ? WHERE source_key = ?", (version, key)
        )
        # Pruning raw rows is not a source CDC event. Break cache reuse proofs.
        self.staging.execute(
            "DELETE FROM _kpi_meta.cdc_version_links WHERE source_key = ? AND next_version = ?",
            (key, version),
        )

    def _version_source(self, key: str, version: int, previous: int) -> None:
        self.staging.execute(
            "UPDATE _kpi_meta.source_tables SET version = ? WHERE source_key = ?", (version, key)
        )
        self.staging.execute(
            "INSERT INTO _kpi_meta.cdc_version_links VALUES (?, ?, ?)", (key, version, previous)
        )

    def _record_failure(
        self, key: str, error: Exception, previous_errors: dict[str, str],
    ) -> str:
        reason = str(error) if isinstance(error, KPIEngineError) else type(error).__name__
        if isinstance(error, ResyncRequired):
            self.lsn.fail(
                key, reason, resync=True, gap=error if isinstance(error, CDCRetentionGap) else None,
            )
        if previous_errors.get(key) != reason:
            get_logger("replication").warning("table_sync_failed", source=loads(key), detail=reason)
        return reason

    def poll(self, *, poll_only: bool = False) -> Iterator[CycleResult]:
        minutes = self.config.engine.run_interval_minutes
        interval = minutes * 60 if minutes is not None else self.config.cdc.poll_interval_seconds
        while not self._stop.is_set():
            try:
                yield self.synchronize_all(poll_only=poll_only)
            except InterruptedError:
                return
            self._stop.wait(interval)

    def stop(self) -> None:
        self._stop.set()

    def close(self) -> None:
        self.stop()
        self._stack.close()

    def __enter__(self) -> "SynchronizationManager":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
