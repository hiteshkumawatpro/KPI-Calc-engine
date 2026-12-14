"""The sole staging owner for the scheduled engines."""

from collections.abc import Callable
from contextlib import suppress
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from functools import partial
from json import dumps, loads
from multiprocessing.connection import Connection
from pathlib import Path
from secrets import token_hex
from threading import Condition, Event, Lock, get_ident
from time import monotonic
from typing import Any
from zoneinfo import ZoneInfo

from industrial_kpi_engine.cache_engine.cache_key import CacheContext
from industrial_kpi_engine.cache_engine.cache_manager import CacheManager
from industrial_kpi_engine.configuration.models import AppConfig
from industrial_kpi_engine.core.exceptions import KPIEngineError
from industrial_kpi_engine.core.logging import get_logger
from industrial_kpi_engine.ingestion.duckdb_manager import identifier
from industrial_kpi_engine.ingestion.source_registry import TableKey
from industrial_kpi_engine.ingestion.staging_manager import StagingManager
from industrial_kpi_engine.ingestion.synchronization_manager import SynchronizationManager
from industrial_kpi_engine.ingestion.table_view import table_page
from industrial_kpi_engine.runtime_ipc import LocalServer, receive, send
from industrial_kpi_engine.sql_engine.executor import SQLEngine


@dataclass(frozen=True, slots=True)
class BaselineRequest:
    source: TableKey
    expected: dict[str, Any]
    controlled: bool
    replace_existing: bool


class ReplicationService:
    def __init__(
        self,
        config: AppConfig,
        server: LocalServer,
        cdc: SynchronizationManager,
        reload_config: Callable[[], AppConfig],
    ) -> None:
        self.config, self.server, self.cdc = config, server, cdc
        self.reload_config = reload_config
        self.poll_interval_seconds = config.cdc.poll_interval_seconds
        self.gate, self.condition = Lock(), Condition()
        self.wake = Event()
        self.check_new_cdc_only = Event()
        self.poll_lock = Lock()
        self.pending_polls: set[TableKey] = set()
        self.poll_jobs: dict[TableKey, dict[str, Any]] = {}
        self.baseline_lock = Lock()
        self.pending_baseline: BaselineRequest | None = None
        self.baseline_job: dict[str, Any] | None = None
        self.table_progress: dict[str, dict[str, Any]] = {}
        self.duckdb_usage: dict[str, int] = {}
        self.context: dict[str, Any] | None = None
        self.cache: CacheManager | None = None
        self.active_queries: dict[int, tuple[float, Callable[[], bool]]] = {}
        self.last_lease_activity = 0.0
        self.lease_deadline = 0.0
        self.status: dict[str, Any] = {"service": "duckdb", "status": "running"}
        self.engine = SQLEngine(
            config.sql_engine.model_copy(update={"source_dialect": "duckdb"}),
            source_timezone=config.calendar.timezone,
        )

    def run(self, controlled: bool) -> None:
        self.server.start(self.handle)
        while not self.server.stop.is_set():
            with self.poll_lock:
                self.wake.clear()
                requested, self.pending_polls = self.pending_polls, set()
            started: set[TableKey] = set()

            def poll_started(source: TableKey) -> None:
                started.add(source)
                with self.poll_lock:
                    self.pending_polls.discard(source)
                    self.poll_jobs[source] = {"status": "polling", "started_at": datetime.now(UTC)}

            self.status = {**self.status, "phase": "syncing"}
            try:
                with self.gate:
                    if self.server.stop.is_set():
                        return
                    config_error = None
                    try:
                        saved = self.reload_config()
                    except (KPIEngineError, OSError) as exc:
                        config_error = str(exc)
                        self._finish_polls(requested, config_error)
                        requested.clear()
                    else:
                        if self.cdc.pending_deletions():
                            self._recover_deletions(saved)
                        if self.check_new_cdc_only.is_set():
                            self.cdc.add_new_cdc_only_tables(saved)
                            self.check_new_cdc_only.clear()
                        compatible_polls = self.cdc.register_polled_tables(saved)
                        incompatible = requested - compatible_polls
                        self._finish_polls(
                            incompatible, "Cannot poll with the saved settings. Check the replication mode "
                            "and restart DuckDB if its table or connection settings changed.",
                        )
                        requested.difference_update(incompatible)
                    self._run_pending_baseline()
                    if controlled:
                        baseline_failed = False
                        for key in self.cdc._scope():
                            identity = tuple(loads(key))
                            try:
                                if self.cdc.get_checkpoint(identity) is None:
                                    self.cdc.initialize_source(identity, controlled=True)
                            except InterruptedError:
                                raise
                            except Exception as exc:
                                baseline_failed = True
                                detail = str(exc) if isinstance(exc, KPIEngineError) else type(exc).__name__
                                get_logger("replication").error(
                                    "table_baseline_failed", source=identity, detail=detail,
                                )
                        if not baseline_failed:
                            get_logger("replication").info("controlled_baselines_completed")
                        controlled = False
                    result = self.cdc.synchronize_all(
                        force_poll=frozenset(requested), on_poll_start=poll_started,
                    )
                    self.status = {
                        "service": "duckdb",
                        "status": "running",
                        "phase": "idle",
                        "last_sync_at": datetime.now(UTC),
                        "config_error": config_error,
                        "ready": result.version is not None and not result.errors,
                        **asdict(result),
                    }
                    try:
                        self._refresh_tables()
                    except Exception:
                        get_logger("replication").warning("table_status_unavailable")
                    finally:
                        self.cdc.staging.close_worker()
                    self._finish_polls(requested | started, errors=result.errors)
            except Exception as exc:
                message = str(exc) if isinstance(exc, KPIEngineError) else type(exc).__name__
                self._finish_polls(requested | started, message)
                self.status = {
                    "service": "duckdb", "status": "running", "phase": "idle",
                    "ready": False, "error_detail": message,
                }
                get_logger("replication").error("replication_cycle_failed", detail=message)
                # A second attempt at a controlled cutover requires renewed operator confirmation.
                controlled = False
            self.wake.wait(self.poll_interval_seconds)

    def _resource_usage(self) -> dict[str, Any]:
        # Use the last sample if replication or a calculation has the staging gate.
        sampled = False
        if self.gate.acquire(blocking=False):
            try:
                ((memory, temporary),) = self.cdc.staging.execute("""
                    SELECT coalesce(sum(memory_usage_bytes), 0),
                           coalesce(sum(temporary_storage_bytes), 0)
                    FROM duckdb_memory()
                """)
                self.duckdb_usage = {
                    "memory_bytes": int(memory), "temporary_bytes": int(temporary),
                }
                sampled = True
            except Exception:
                get_logger("replication").debug("resource_sample_unavailable")
            finally:
                try:
                    self.cdc.staging.close_worker()
                finally:
                    self.gate.release()
        with self.condition:
            tracked = self.cache.get_stats() if self.cache is not None else {}
        return {
            "duckdb": {**self.duckdb_usage, "stale": not sampled},
            "cache": {
                "memory_bytes": int(tracked.get("memory_bytes", 0)),
                "disk_bytes": int(tracked.get("disk_bytes", 0)),
            },
        }

    def _refresh_tables(self) -> None:
        gaps = {key: (detected, replaced) for key, detected, replaced
                in self.cdc.lsn.latest_retention_gaps()}
        staged = {
            key: (version, stage_status, cdc_status, poll_at, snapshot_at, schema)
            for key, version, stage_status, cdc_status, poll_at, snapshot_at, schema
            in self.cdc.staging.execute("""
                SELECT s.source_key, s.version, n.sync_status, c.status,
                       p.refreshed_at, n.finished_at, s.schema_metadata
                FROM _kpi_meta.source_tables s
                LEFT JOIN _kpi_meta.snapshots n USING (source_key)
                LEFT JOIN _kpi_meta.cdc_sources c USING (source_key)
                LEFT JOIN _kpi_meta.poll_sources p USING (source_key)
            """)
        }
        tables: dict[str, dict[str, Any]] = {}
        for table in self.cdc.configured_tables:
            identity = table.source_id, table.database, table.schema_name, table.table
            key = dumps(identity)
            version, stage, cdc, polled_at, snapshot_at, schema = staged.get(
                key, (None, None, None, None, None, None)
            )
            previous = self.table_progress.get(key, {})
            event = previous.get("latest_row_event_at")
            change = previous.get("latest_change_applied_at")
            columns = previous.get("published_columns", [])
            sql_server_cdc = previous.get("sql_server_cdc")
            if version is not None and version != previous.get("version"):
                metadata = loads(schema)
                columns = [item["source"]["name"] for item in metadata["columns"]]
                sql_server_cdc = metadata["cdc"]["table_enabled"]
                target = self.cdc.staging.get_source_mapping(identity)
                if target is not None and table.event_timestamp_column:
                    col = identifier(table.event_timestamp_column)
                    (value,), = self.cdc.staging.execute(f"SELECT MAX({col}) FROM {target.sql}")
                    event = self._clock(value)
                (value,), = self.cdc.staging.execute(
                    """SELECT MAX(synchronized_at) FROM _kpi_meta.change_journal
                       WHERE source_key = ? AND version > ? AND operation IN ('insert', 'update')""",
                    (key, previous.get("version") or 0),
                )
                change = self._clock(value) or change
            table_error = self.status.get("errors", {}).get(key)
            capture_lag = self.status.get("capture_lag_seconds", {}).get(key)
            if cdc == "synchronized" and table.initial_load == "cdc_only" and table.sync_mode == "cdc_mirror":
                cdc = "capturing_changes"
            table_status = cdc or stage or (
                "awaiting_first_poll" if table.is_polled else
                "awaiting_snapshot" if table.initial_load == "snapshot_only" else "awaiting_baseline"
            )
            if key in self.status.get("catching_up", ()):
                table_status = "catching_up"
            elif table_error and table_status in {"synchronized", "capturing_changes", "rolling_polled"}:
                table_status = "retry_pending"
            gap = gaps.get(key)
            tables[key] = {
                "source": list(identity), "version": version,
                "status": table_status,
                "error": table_error,
                "capture_lag_seconds": capture_lag,
                "retention_gap": {"detected_at": gap[0], "replaced_at_version": gap[1]} if gap else None,
                "latest_row_event_at": event, "latest_change_applied_at": change,
                "published_columns": columns,
                "sql_server_cdc": sql_server_cdc,
                "last_poll_at": self._clock(polled_at), "snapshot_at": self._clock(snapshot_at),
                "retention_days": table.poll_window_days or table.retention_days or (
                    table.hybrid_live_days if table.hybrid_history_start is not None else None
                ),
            }
        self.table_progress = tables

    def _clock(self, value: datetime | date | None) -> datetime | None:
        if value is None:
            return None
        if not isinstance(value, datetime):
            value = datetime.combine(value, datetime.min.time())
        if value.tzinfo is None:
            value = value.replace(tzinfo=ZoneInfo(self.config.calendar.timezone))
        return value.astimezone(UTC)

    def _begin(self, connection: Connection) -> None:
        if not self.gate.acquire(timeout=self.server.timeout):
            raise KPIEngineError("Timed out waiting for a committed replication version")
        try:
            version = self.cdc.get_staging_version(allow_partial=True)
            if (
                version is None
                or self.server.stop.is_set()
                or self.status.get("version") != version
                or self.status.get("error_detail")
            ):
                raise KPIEngineError(
                    "Replication has no ready staging version. Check duckdb status"
                )
            errors = self.cdc.lsn.publication_errors(version)
            coverage = self.cdc.staging.execute("""
                SELECT s.source_key, s.version,
                       CASE WHEN NOT coalesce(p.full_scan, false)
                            THEN coalesce(p.window_start, greatest(m.window_start, h.live_from,
                                                                  b.complete_events_from)) END,
                       CASE WHEN NOT coalesce(p.full_scan, false) THEN p.data_before END,
                       CASE WHEN n.sync_status = 'snapshot_only' THEN n.started_at END,
                       coalesce(b.changes_only, false)
                FROM _kpi_meta.source_tables s
                JOIN _kpi_meta.snapshots n ON n.source_key = s.source_key
                LEFT JOIN _kpi_meta.cdc_sources c ON c.source_key = s.source_key
                LEFT JOIN _kpi_meta.poll_sources p ON p.source_key = s.source_key
                    AND p.version = s.version
                LEFT JOIN _kpi_meta.mirror_windows m ON m.source_key = s.source_key
                LEFT JOIN _kpi_meta.hybrid_scopes h ON h.source_key = s.source_key
                LEFT JOIN _kpi_meta.cdc_only_baselines b ON b.source_key = s.source_key
                WHERE s.version <= ? AND n.status = 'loaded'
                  AND (c.status = 'synchronized'
                       OR (p.source_key IS NOT NULL AND n.sync_status = 'rolling_polled')
                       OR (n.sync_status = 'snapshot_only'
                           AND s.source_key IN (SELECT unnest(?::VARCHAR[]))))
            """, (version, list(self.cdc.snapshot_keys)))
            self.cdc.staging.close_worker()
            now = datetime.now(UTC)
            captured = self.status.get("captured_through", {})
            tables = {dumps((table.source_id, table.database, table.schema_name, table.table)): table
                      for table in self.cdc.configured_tables}
            usable = {}
            for key, source_version, start, end, snapshot_at, changes_only in coverage:
                if key in errors:
                    continue
                table = tables.get(key)
                snapshot_time = self._clock(snapshot_at)
                end_time = snapshot_time or self._clock(end)
                capture_time = captured.get(key)
                if end_time is None and table and table.event_timestamp_column:
                    end_time = capture_time
                start_time = self._clock(start)
                if table and table.source_retention_hours:
                    guaranteed = (end_time or capture_time or now) - timedelta(
                        hours=table.source_retention_hours
                    )
                    start_time = max(start_time, guaranteed) if start_time is not None else guaranteed
                usable[key] = {
                    "version": source_version, "start": start_time, "end": end_time,
                    "changes_only": changes_only,
                }
            context = {
                "token": token_hex(24),
                "version": version,
                "replica_id": self.cdc.lsn.replica_id,
                "lease_validation": True,
                "now": now,
                "source_errors": errors,
                "coverage": usable,
            }
            with self.condition:
                self.context = context
                self.last_lease_activity = monotonic()
                self.lease_deadline = self.last_lease_activity + self.config.ipc.calculation_lease_seconds
                self.cache = CacheManager(
                    self.config.cache.model_copy(
                        update={
                            "cross_cycle_cache": False,
                            "automatic_subquery_cache": True,
                            "query_result_cache": False,
                            "disk_limit_mb": 0,
                            "shared_cache": True,
                            "single_flight_enabled": True,
                            "min_reuse_count": 1,
                            "min_compute_time_ms": 0,
                        }
                    )
                )
            send(connection, context)
            while not self.server.stop.is_set():
                if connection.poll(1):
                    if receive(connection, self.server.timeout).get("action") == "end":
                        send(connection, {"released": True})
                        return
                    raise KPIEngineError("Expected to end the calculation lease")
                with self.condition:
                    clock = monotonic()
                    if clock >= self.lease_deadline:
                        raise KPIEngineError("Calculation lease reached its maximum duration")
                    elapsed = clock - self.last_lease_activity
                    if not self.active_queries and elapsed >= self.server.timeout:
                        raise KPIEngineError("Calculation lease expired after inactivity")
                    for started, cancel in self.active_queries.values():
                        if clock - started >= self.server.timeout:
                            self._interrupt_query(cancel)
        finally:
            try:
                with self.condition:
                    self.context = None
                    while self.active_queries:
                        for _, cancel in self.active_queries.values():
                            self._interrupt_query(cancel)
                        self.condition.wait(timeout=1)
                    cache, self.cache = self.cache, None
                if cache is not None:
                    cache.close()
            finally:
                try:
                    self.cdc.staging.close_worker()
                finally:
                    self.gate.release()

    @staticmethod
    def _interrupt_query(cancel: Callable[[], bool]) -> None:
        with suppress(Exception):
            cancel()

    def _require_lease(self, token: Any) -> dict[str, Any]:
        """Validate an authenticated lease while holding the service condition."""
        context = self.context
        clock = monotonic()
        if (context is None or token != context["token"] or self.server.stop.is_set()
                or clock >= self.lease_deadline):
            raise KPIEngineError("A valid calculation version lease is required")
        if not self.active_queries and clock - self.last_lease_activity >= self.server.timeout:
            raise KPIEngineError("Calculation lease expired after inactivity")
        return context

    def _query(
        self, request: dict[str, Any], context: dict[str, Any], cache: CacheManager
    ) -> dict[str, Any]:
        sources = tuple(tuple(source) for source in request["sources"])
        for source in sources:
            coverage = context["coverage"].get(dumps(source))
            if coverage is None:
                raise KPIEngineError("SQL sources must have coverage in the pinned staging version")
            if coverage.get("changes_only"):
                raise KPIEngineError(f"{'.'.join(source)} contains CDC changes only. KPI totals require a baseline")
        if request.get("dialect", "duckdb") != "duckdb":
            raise KPIEngineError("Scheduled shift queries require DuckDB SQL")
        sql, params = request["sql"], request["params"]
        primary = sources[0] if len({source[:2] for source in sources}) == 1 else (None, None)
        with (
            self.cdc.cycle_reader(context["version"], allow_partial=True),
            self.engine.bind(
                self.cdc.staging,
                staging_version=context["version"],
                calculated_at=context["now"],
                source_id=primary[0],
                database=primary[1],
                sources=frozenset(sources),
                arrow_max_bytes=16 * 1024 * 1024,
            ) as session,
        ):
            with self.condition:
                if self.context is not context:
                    raise KPIEngineError("Calculation lease expired before the query started")
                thread = get_ident()
                started, _ = self.active_queries[thread]
                self.active_queries[thread] = (started, session.cancel)
            plan = session.compile(sql)
            if not set(plan.analysis.tables).issubset(sources):
                raise KPIEngineError("SQL reads a staged table missing from the KPI sources")
            names = set(plan.analysis.parameters)
            if plan.analysis.tables and not {"period_start", "period_end"}.issubset(names):
                raise KPIEngineError("Table queries require :period_start and :period_end")
            bindings = {name: value for name, value in params.items() if name in names}
            if request["boundary_type"] == "timestamp":
                for name in ("period_start", "period_end"):
                    if name in bindings:
                        bindings[name] = (
                            bindings[name].astimezone(self.engine.timezone).replace(tzinfo=None)
                        )
            cached = cache.bind(
                session,
                CacheContext(
                    kpi_id=params["kpi_id"],
                    shared_namespace="sql-cycle",
                    cycle_id=context["token"],
                    cycle_local=True,
                ),
            )
            table = cached.query_arrow(sql, bindings)
            if len(set(table.column_names)) != len(table.column_names):
                raise KPIEngineError("KPI SQL result columns must have unique names")
            return {"columns": table.column_names, "rows": _query_values(table.to_pylist())}

    def _recover_deletions(self, saved: AppConfig) -> set[str]:
        removed = self.cdc.recover_deletions(saved)
        if removed:
            self.table_progress = {key: value for key, value in self.table_progress.items() if key not in removed}
            with self.poll_lock:
                for key in removed:
                    source: TableKey = tuple(loads(key))
                    self.pending_polls.discard(source)
                    self.poll_jobs.pop(source, None)
            self.status = {**self.status, "ready": False}
        return removed

    def _queue_poll(self, request: dict[str, Any]) -> dict[str, Any]:
        source = request.get("source")
        if (not isinstance(source, list) or len(source) != 4
                or not all(isinstance(part, str) and part for part in source)):
            raise KPIEngineError("Select a configured polling table")
        identity: TableKey = (source[0], source[1], source[2], source[3])
        if not any(table.is_polled and identity == (table.source_id, table.database,
                   table.schema_name, table.table) for table in self.reload_config().mssql.tables):
            raise KPIEngineError("The table must be configured for periodic polling")
        with self.poll_lock:
            if self.server.stop.is_set():
                raise KPIEngineError("DuckDB is stopping")
            status = self.poll_jobs.get(identity, {}).get("status")
            if status not in {"queued", "polling"}:
                self.pending_polls.add(identity)
                self.poll_jobs[identity] = {"status": "queued"}
                self.wake.set()
                status = "queued"
        return {"status": status}

    def _finish_polls(
        self, sources: set[TableKey], error: str | None = None,
        *, errors: dict[str, str] | None = None,
    ) -> None:
        with self.poll_lock:
            now = datetime.now(UTC)
            for source in sources:
                detail = error or (errors or {}).get(dumps(source))
                self.poll_jobs[source] = {
                    **self.poll_jobs.get(source, {}), "status": "failed" if detail else "done",
                    "finished_at": now, "error": detail,
                }

    def _queue_baseline(self, request: dict[str, Any]) -> dict[str, Any]:
        source, expected = request.get("source"), request.get("table_config")
        if (not isinstance(source, list) or len(source) != 4
                or not all(isinstance(part, str) and part for part in source)
                or not isinstance(expected, dict)):
            raise KPIEngineError("Select a configured CDC table")
        controlled = request.get("controlled") is True
        if expected.get("initial_load") != "cdc_only" and not controlled:
            raise KPIEngineError("Confirm that source writes and DDL are paused and CDC has drained")
        with self.baseline_lock:
            if self.baseline_job and self.baseline_job["status"] in {"queued", "running"}:
                raise KPIEngineError("A table baseline is already in progress")
            self.pending_baseline = BaselineRequest(tuple(source), expected, controlled,
                                                    request.get("replace_existing") is True)
            self.baseline_job = {"source": source, "status": "queued"}
        self.wake.set()
        return {"queued": True}

    def _run_pending_baseline(self) -> None:
        with self.baseline_lock:
            request = self.pending_baseline
            if request is None:
                return
            self.pending_baseline = None
            self.baseline_job = {"source": list(request.source), "status": "running"}
        try:
            result = self.cdc.initialize_configured_table(
                self.reload_config(), request.source, request.expected,
                controlled=request.controlled, replace_existing=request.replace_existing,
            )
            job = {"status": "done", "version": result.staging_version,
                   "rows_loaded": result.inserted_rows}
        except Exception as exc:
            message = str(exc) if isinstance(exc, KPIEngineError) else type(exc).__name__
            job = {"status": "failed", "error": message}
            get_logger("replication").error("table_baseline_failed", source=request.source, detail=message)
        with self.baseline_lock:
            self.baseline_job = {"source": list(request.source), **job}

    def _delete_table(self, connection: Connection, request: dict[str, Any]) -> None:
        source, path = request.get("source"), request.get("path")
        if (not isinstance(source, list) or len(source) != 4
                or not all(isinstance(part, str) and part for part in source)
                or not isinstance(path, str)):
            raise KPIEngineError("Select a configured staging table")
        identity = tuple(source)
        if not self.gate.acquire(timeout=self.server.timeout):
            raise KPIEngineError("Timed out waiting for the current sync or calculation cycle")
        try:
            saved = self.reload_config()
            if self.server.stop.is_set():
                raise KPIEngineError("DuckDB is stopping")
            if not (Path(path).resolve() == saved.duckdb.path.resolve() == self.config.duckdb.path.resolve()):
                raise KPIEngineError("Restart DuckDB before deleting a replica after changing its file path")
            if not any(identity == (t.source_id, t.database, t.schema_name, t.table) for t in saved.mssql.tables):
                raise KPIEngineError("The table configuration changed. Review the deletion again")
            self.cdc.prepare_deletion(identity)
            send(connection, {"prepared": True})
            if receive(connection, self.server.timeout).get("action") != "finish_delete":
                raise KPIEngineError("Replica deletion was not confirmed by the dashboard")
            if dumps(identity) not in self._recover_deletions(self.reload_config()):
                raise KPIEngineError("The source still has an entry in the saved configuration")
            send(connection, {"deleted": True})
        finally:
            try:
                self.cdc.staging.close_worker()
            finally:
                self.wake.set()
                self.gate.release()

    def handle(self, connection: Connection, request: dict[str, Any]) -> None:
        action = request.get("action")
        if action == "status":
            with self.poll_lock:
                poll_jobs = [{"source": list(source), **job} for source, job in self.poll_jobs.items()]
            send(connection, {
                **self.status, "status": "stopping" if self.server.stop.is_set() else "running",
                "calculation_pinned": self.context is not None,
                "tables": list(self.table_progress.values()), "sync_queued": self.wake.is_set(),
                "baseline_job": self.baseline_job,
                "poll_jobs": poll_jobs,
                "capabilities": ["sync", "reload", "resources", "delete_table", "cdc_only_autostart",
                                 "start_baseline", "poll_table", "table_data"],
                "poll_interval_seconds": self.poll_interval_seconds,
            })
        elif action == "resources":
            send(connection, self._resource_usage())
        elif action == "reload":
            self.poll_interval_seconds = self.reload_config().cdc.poll_interval_seconds
            self.wake.set()
            send(connection, {"queued": True})
        elif action == "sync":
            self.check_new_cdc_only.set()
            self.wake.set()
            send(connection, {"queued": True})
        elif action == "stop":
            self.cdc.stop()
            self.server.stop.set()
            self.wake.set()
            send(connection, {"status": "stopping"})
        elif action == "begin":
            self._begin(connection)
        elif action == "delete_table":
            self._delete_table(connection, request)
        elif action == "start_baseline":
            send(connection, self._queue_baseline(request))
        elif action == "poll_table":
            send(connection, self._queue_poll(request))
        elif action == "table_data":
            try:
                page = table_page(self.cdc.staging, request)
            finally:
                self.cdc.staging.close_worker()
            send(connection, page)
        elif action == "validate_lease":
            with self.condition:
                self._require_lease(request.get("token"))
                self.last_lease_activity = monotonic()
            send(connection, {"valid": True})
        elif action == "query":
            thread = get_ident()
            started = monotonic()
            with self.condition:
                context = self._require_lease(request.get("token"))
                cache = self.cache
                assert cache is not None
                self.active_queries[thread] = (started, partial(self.cdc.staging.cancel, thread))
            try:
                result = self._query(request, context, cache)
            finally:
                try:
                    self.cdc.staging.close_worker()
                finally:
                    with self.condition:
                        self.active_queries.pop(thread)
                        self.last_lease_activity = monotonic()
                        self.condition.notify_all()
            if monotonic() - started >= self.server.timeout:
                raise KPIEngineError("KPI query exceeded the calculation IPC timeout")
            send(connection, result)
        else:
            raise KPIEngineError("Unknown replication IPC action")


def serve_replication(
    config: AppConfig, server: LocalServer, *, controlled: bool,
    reload_config: Callable[[], AppConfig],
) -> None:
    if config.calendar.production_day_start is None:
        raise KPIEngineError(
            "Configure calendar.production_day_start or calengine.production_day_start"
        )
    with StagingManager(config.duckdb) as staging, SynchronizationManager(config, staging) as cdc:
        try:
            ReplicationService(config, server, cdc, reload_config).run(controlled)
        finally:
            server.close()


def _query_values(value: Any) -> Any:
    """Normalize Arrow timezone implementations for the durable typed codec."""
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(UTC)
    if isinstance(value, dict):
        return {key: _query_values(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_query_values(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_query_values(item) for item in value)
    return value
