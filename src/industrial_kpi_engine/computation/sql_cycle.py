"""Calculate independently configured SQL KPIs over a replication IPC lease."""

from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from itertools import islice
from json import dumps
from multiprocessing.connection import Connection
from pathlib import Path
from threading import Event, Lock
from typing import Any

from industrial_kpi_engine.bucket_engine.calendar import Period, ProductionCalendar
from industrial_kpi_engine.configuration.kpi_sql import index_sql_files, read_kpi_sql
from industrial_kpi_engine.configuration.models import AppConfig, SQLKPIConfig
from industrial_kpi_engine.core.exceptions import KPIEngineError
from industrial_kpi_engine.core.logging import get_logger
from industrial_kpi_engine.models.common import TabularValue
from industrial_kpi_engine.models.state import KPIStateCommit, PeriodState
from industrial_kpi_engine.runtime_ipc import LocalClient, LocalServer, send
from industrial_kpi_engine.state_engine.period_store import VARIABLE_SHIFT
from industrial_kpi_engine.state_engine.result_browser import ResultsQuery, ResultsReader, browse
from industrial_kpi_engine.state_engine.rocksdb_manager import RocksDBManager
from industrial_kpi_engine.state_engine.state_store import StateStore

_CATEGORY = VARIABLE_SHIFT
_STATE_FIELDS = {
    "sum": {"sum"},
    "count": {"count"},
    "avg": {"sum", "count"},
    "weighted_avg": {"weighted_sum", "weight"},
    "ratio": {"numerator", "denominator"},
    "min": {"min"},
    "max": {"max"},
    "distinct": {"distinct_values"},
    "latest": {"timestamp", "value"},
    "custom": {"state"},
}


class BaselineRequired(KPIEngineError):
    """A source is capturing CDC without complete starting coverage."""


class SourceUnavailable(KPIEngineError):
    """A KPI dependency cannot supply verified data for this cycle."""


@dataclass(frozen=True, slots=True)
class Definition:
    id: str
    config: SQLKPIConfig
    sql: str


def _definition(
    config: AppConfig, id_: str, spec: SQLKPIConfig, files: dict[str, list[Path]]
) -> Definition:
    if not _STATE_FIELDS.get(spec.merge_strategy, set()).issubset(spec.state_columns):
        raise KPIEngineError(f"{id_} requires state_columns for {spec.merge_strategy}")
    return Definition(id_, spec, read_kpi_sql(config.engine.plugin_root, id_, spec.file, files))


class CalculationService:
    def __init__(
        self, config: AppConfig, server: LocalServer, client: LocalClient, state: StateStore,
        reload_config: Callable[[], AppConfig],
    ) -> None:
        self.config, self.server, self.client, self.state = config, server, client, state
        self.reload_config = reload_config
        self.worker_limit = config.calengine.workers
        self.status_lock, self.wake = Lock(), Event()
        self.force_all = False
        self.forced_ids: set[str] = set()
        self.calendar = ProductionCalendar(config.calendar, config.shifts, allow_gaps=True)
        self.results_reader = ResultsReader(state, self.calendar)
        self.shift_names = {shift.id: shift.name for shift in config.shifts.shifts}
        schedule = {
            "calendar": config.calendar.model_dump(mode="json"),
            "shifts": {
                shift.id: shift.model_dump(mode="json") for shift in config.shifts.shifts
            },
        }
        self.schedule_hash = sha256(dumps(schedule, sort_keys=True).encode("utf-8")).hexdigest()
        self.status: dict[str, Any] = {"service": "calengine", "status": "running"}

    def handle(self, connection: Connection, request: dict[str, Any]) -> None:
        if request.get("action") == "status":
            with self.status_lock:
                status = {
                    **self.status, "status": "stopping" if self.server.stop.is_set() else "running",
                    "force_queued": self.force_all or bool(self.forced_ids),
                    "capabilities": ["calculate", "results", "results_page", "reload", "resources"],
                    "cycle_interval_minutes": self.config.calengine.loop_interval_minutes,
                }
            send(connection, status)
        elif request.get("action") == "resources":
            memory = self.state.memory_usage()
            send(connection, {"rocksdb": {
                "memory_bytes": memory["block_cache_bytes"] + memory["write_buffer_bytes"],
            }})
        elif request.get("action") == "stop":
            self.server.stop.set()
            self.wake.set()
            send(connection, {"status": "stopping"})
        elif request.get("action") == "calculate":
            kpi_id = request.get("kpi_id")
            if kpi_id is not None:
                spec = self.reload_config().calengine.kpis.get(kpi_id) if isinstance(kpi_id, str) else None
                if spec is None or not spec.enabled:
                    raise KPIEngineError("Select an enabled KPI")
            with self.status_lock:
                if kpi_id is None:
                    self.force_all = True
                else:
                    self.forced_ids.add(kpi_id)
                self.wake.set()
            send(connection, {"queued": True})
        elif request.get("action") == "results":
            send(connection, browse(self.state, self.calendar, request))
        elif request.get("action") == "results_page":
            query = ResultsQuery.parse(request, self.calendar)
            send(connection, self.results_reader.read(query))
        elif request.get("action") == "reload":
            with self.status_lock:
                self.wake.set()
            send(connection, {"queued": True})
        else:
            raise KPIEngineError("Unknown calculation IPC action")

    def _coverage(self, definition: Definition, context: dict[str, Any]) -> list[dict[str, Any]]:
        resolved = []
        baselines = []
        missing = []
        unavailable = []
        source_errors = context.get("source_errors", {})
        for source in definition.config.sources:
            label = ".".join(source)
            key = dumps(source)
            if detail := source_errors.get(key):
                unavailable.append(f"{label} ({detail})")
                continue
            item = context["coverage"].get(key)
            if item is None:
                missing.append(label)
            elif item.get("changes_only"):
                baselines.append(label)
            else:
                resolved.append({**item, "label": label})
        if unavailable:
            raise SourceUnavailable(f"Replication unavailable for {', '.join(unavailable)}")
        if baselines:
            detail = f"Baseline required for {', '.join(baselines)}"
            if missing:
                detail += f". No committed raw coverage for {', '.join(missing)}"
            raise BaselineRequired(detail)
        if missing:
            raise SourceUnavailable(f"No committed raw coverage for {', '.join(missing)}")
        return resolved

    def _read(
        self,
        definition: Definition,
        shift: Period,
        context: dict[str, Any],
        start: datetime,
        end: datetime,
    ) -> TabularValue:
        day, shift_id = shift.id.split("/", 1)
        response = self.client.request(
            "query",
            token=context["token"],
            sources=definition.config.sources,
            boundary_type=definition.config.boundary_type,
            sql=definition.sql,
            params={
                "period_start": start,
                "period_end": end,
                "kpi_id": definition.id,
                "source_staging_version": context["version"],
                "period_label_date": date.fromisoformat(day),
                "period_shift": self.shift_names[shift_id],
            },
        )
        columns, rows = response["columns"], response["rows"]
        return TabularValue(
            columns=tuple(columns),
            rows=tuple(tuple(row[column] for column in columns) for row in rows),
        )

    @staticmethod
    def _aggregation(definition: Definition, data: TabularValue) -> dict[str, Any]:
        fields = {}
        for state_name, column in definition.config.state_columns.items():
            matches = [name for name in data.columns if name.casefold() == column.casefold()]
            if column in data.columns:
                fields[state_name] = column
            elif len(matches) == 1:
                fields[state_name] = matches[0]
            else:
                raise KPIEngineError(
                    f"{definition.id} SQL must return an unambiguous state column {column!r}"
                )
        return {
            "columns": fields,
            "rows": [dict(zip(data.columns, row, strict=True)) for row in data.rows]
            if fields
            else [],
        }

    def _result(
        self,
        definition: Definition,
        shift: Period,
        coverage: list[dict[str, Any]],
        revision: int,
        context: dict[str, Any],
        window_start: datetime,
        as_of: datetime,
    ) -> PeriodState:
        start, end = shift.interval.start, shift.interval.end
        day, shift_id = shift.id.split("/", 1)
        now = context["now"]
        effective_start = max(start, window_start)
        effective_end = min(end, as_of)
        for source in coverage:
            if source["start"] is not None and source["start"] > effective_start:
                raise SourceUnavailable(
                    f"{definition.id} needs {source['label']} coverage from "
                    f"{effective_start.isoformat()}"
                )
        if effective_end <= effective_start:
            raise SourceUnavailable(f"Wait for replication to cover {definition.id} {shift.id}")
        value = self._read(definition, shift, context, effective_start, effective_end)
        metadata: dict[str, Any] = {
            "category": _CATEGORY,
            "status": "variable",
            "production_date": day,
            "shift_name": self.shift_names[shift_id],
            "merge_strategy": definition.config.merge_strategy,
            "read_from": "duckdb",
            "data_from": effective_start.isoformat(),
            "data_before": effective_end.isoformat(),
        }
        return PeriodState(
            kpi_id=definition.id,
            formula_version=definition.config.formula_version,
            granularity=shift.level,
            period_id=f"variable/{shift.id}",
            period_start=start,
            period_end=end,
            dimension_key=_CATEGORY,
            displayed_value=value,
            aggregation_state={"value": self._aggregation(definition, value), "metadata": metadata},
            source_version=context["version"],
            state_version=revision,
            last_calculated_at=now,
        )

    def _progress(self, id_: str, status: str, **details: Any) -> None:
        with self.status_lock:
            jobs = self.status.get("jobs", {})
            last = jobs.get(id_, {}).get("last_calculated_at")
            self.status = {**self.status, "jobs": {
                **jobs, id_: {"last_calculated_at": last, "status": status, **details}
            }}

    def _calculate_one(self, definition: Definition, context: dict[str, Any]) -> None:
        id_ = definition.id
        self._progress(id_, "in_progress")
        now = context["now"].astimezone(UTC)
        coverage = self._coverage(definition, context)
        as_of = min((now, *(source["end"] for source in coverage if source["end"] is not None)))
        day = self.calendar.production_date(as_of)
        cutoff_days = definition.config.cutoff_days or self.config.calengine.cutoff_days
        window_start = as_of - timedelta(days=cutoff_days)
        first_day = self.calendar.production_date(window_start)
        checkpoint = self.state.get_checkpoint(id_)
        replica_id = context.get("replica_id")
        sql_hash = sha256(definition.sql.encode("utf-8")).hexdigest()
        same_calculation = False
        if checkpoint:
            metadata = self.state.get_kpi_metadata(id_, checkpoint.formula_version)
            if isinstance(metadata, dict):
                same_calculation = (
                    metadata.get("sql_hash") == sql_hash
                    and metadata.get("schedule_hash") == self.schedule_hash
                )
                if metadata.get("replica_id") not in (None, replica_id):
                    raise KPIEngineError("Saved KPI state belongs to a different DuckDB replica")
                prior_end = metadata.get("window_end")
                if (checkpoint.formula_version == definition.config.formula_version
                        and isinstance(prior_end, datetime) and as_of < prior_end):
                    raise SourceUnavailable(f"{id_} replication coverage is behind its last saved result")
        previous = checkpoint.result_version if checkpoint else 0
        revision = max(previous, self.state.pending_reset(id_) or 0) + 1
        periods = []
        for offset in range((day - first_day).days + 1):
            for shift in self.calendar.shifts_on(first_day + timedelta(days=offset)):
                if self.server.stop.is_set():
                    self._progress(id_, "stopped")
                    return
                if shift.interval.start < as_of and shift.interval.end > window_start:
                    if same_calculation and shift.interval.start < window_start:
                        existing = self.state.get_period(
                            id_, _CATEGORY, shift.level, shift.interval.start,
                            formula_version=definition.config.formula_version,
                            period_id=f"variable/{shift.id}",
                        )
                        if existing is not None:
                            saved = existing.aggregation_state.get("metadata", {})
                            if (saved.get("data_from") == shift.interval.start.isoformat()
                                    and saved.get("data_before") == shift.interval.end.isoformat()):
                                continue
                    self._progress(id_, "in_progress", shift=shift.id, completed_shifts=len(periods))
                    periods.append(self._result(
                        definition, shift, coverage, revision, context, window_start, as_of
                    ))
        if self.server.stop.is_set():
            self._progress(id_, "stopped")
            return
        if periods:
            if context.get("lease_validation"):
                self.client.request("validate_lease", token=context["token"])
            self.state.commit_kpi_state(
                KPIStateCommit(
                    kpi_id=id_,
                    formula_version=definition.config.formula_version,
                    expected_result_version=previous,
                    result_version=revision,
                    source_version=context["version"],
                    periods=tuple(periods),
                    metadata={
                        "window_start": window_start, "window_end": as_of,
                        "replica_id": replica_id, "sql_hash": sql_hash,
                        "schedule_hash": self.schedule_hash,
                    },
                    activate_formula=True,
                )
            )
        finished = datetime.now(UTC)
        details = {"last_calculated_at": finished} if periods else {}
        self._progress(id_, "done", completed_shifts=len(periods), finished_at=finished, **details)

    def _cycle(self, definitions: dict[str, Definition], context: dict[str, Any]) -> dict[str, str]:
        errors: dict[str, str] = {}
        with ThreadPoolExecutor(
            max_workers=self.config.calengine.workers, thread_name_prefix="sql-kpi"
        ) as pool:
            remaining = iter(definitions.items())
            jobs = {
                pool.submit(self._calculate_one, definition, context): id_
                for id_, definition in islice(remaining, self.config.calengine.workers)
            }
            while jobs:
                finished, _ = wait(jobs, return_when=FIRST_COMPLETED)
                for future in finished:
                    id_ = jobs.pop(future)
                    try:
                        future.result()
                    except BaselineRequired as exc:
                        self._progress(id_, "awaiting_baseline", detail=str(exc))
                    except SourceUnavailable as exc:
                        self._progress(id_, "blocked", error=str(exc))
                    except Exception as exc:
                        errors[id_] = self._error(exc)
                        self._progress(id_, "failed", error=errors[id_])
                if not self.server.stop.is_set():
                    jobs.update({
                        pool.submit(self._calculate_one, definition, context): id_
                        for id_, definition in islice(remaining, len(finished))
                    })
        return errors

    @staticmethod
    def _error(error: Exception) -> str:
        if isinstance(error, KPIEngineError | OSError):
            return str(error)
        return type(error).__name__

    def _definitions(self) -> tuple[dict[str, Definition], dict[str, str]]:
        enabled = {id_: spec for id_, spec in self.config.calengine.kpis.items() if spec.enabled}
        definitions, errors = {}, {}
        files = index_sql_files(self.config.engine.plugin_root)
        pending_deletions = set(self.state.pending_kpi_deletions())
        for id_, spec in enabled.items():
            if id_ in pending_deletions:
                errors[id_] = "KPI deletion is pending"
                continue
            try:
                definitions[id_] = _definition(self.config, id_, spec, files)
            except Exception as exc:
                errors[id_] = self._error(exc)
        return definitions, errors

    def run(self) -> None:
        if self.config.calendar.production_day_start is None:
            raise KPIEngineError("Configure calendar.production_day_start")
        self.server.start(self.handle)
        logger = get_logger("calengine")
        saved_times = {
            checkpoint.kpi_id: checkpoint.committed_at
            for checkpoint in self.state.get_checkpoints()
        }
        cycle = 0
        scheduled = 0
        last_regular_at: datetime | None = None
        retry_ids: set[str] = set()
        while not self.server.stop.is_set():
            with self.status_lock:
                forced = self.force_all
                forced_ids = self.forced_ids.copy()
                self.force_all = False
                self.forced_ids.clear()
                self.wake.clear()
            now = datetime.now(UTC)
            errors: dict[str, str] = {}
            restart_required = fresh_workers = None
            try:
                try:
                    fresh = self.reload_config()
                except (KPIEngineError, OSError) as exc:
                    errors["configuration"] = self._error(exc)
                else:
                    if fresh.calengine.state_path != self.config.calengine.state_path:
                        raise KPIEngineError("Restart calengine to change its state path")
                    if fresh.calendar != self.config.calendar or fresh.shifts != self.config.shifts:
                        raise KPIEngineError("Restart DuckDB and calengine to change the production calendar")
                    fresh_workers = fresh.calengine.workers
                    if fresh_workers > self.worker_limit:
                        restart_required = "Restart DuckDB and calengine to increase calculation workers"
                    settings = fresh.calengine.model_copy(update={
                        "workers": min(fresh_workers, self.worker_limit),
                    })
                    self.config = self.config.model_copy(update={"calengine": settings})
                definitions, definition_errors = self._definitions()
                errors.update(definition_errors)
            except Exception as exc:
                definitions = {}
                errors["configuration"] = self._error(exc)
            interval = timedelta(minutes=self.config.calengine.loop_interval_minutes)
            next_due = last_regular_at + interval if last_regular_at is not None else now
            regular = now >= next_due
            if regular:
                scheduled += 1
            due = {
                name: definition for name, definition in definitions.items()
                if forced or name in forced_ids
                or (regular and (name in retry_ids
                                 or (scheduled - 1) % definition.config.every_n_cycles == 0))
            }
            ran_cycle = regular or bool(due)
            if ran_cycle:
                cycle += 1
            with self.status_lock:
                previous_jobs = self.status.get("jobs", {})
                jobs = {}
                for name in definitions:
                    previous = previous_jobs.get(name, {})
                    if name in due:
                        job = {"status": "pending"}
                    elif previous.get("status") in {"awaiting_baseline", "blocked"}:
                        job = previous.copy()
                    else:
                        job = {"status": "skipped" if ran_cycle else previous.get("status", "waiting")}
                    job["last_calculated_at"] = previous.get("last_calculated_at") or saved_times.get(name)
                    jobs[name] = job
                self.status = {
                    **self.status, "phase": "running" if ran_cycle else "idle",
                    "cycle": cycle, "scheduled_cycle": scheduled,
                    "cycle_started_at": now if ran_cycle else self.status.get("cycle_started_at"),
                    "workers": self.config.calengine.workers,
                    "configured_workers": fresh_workers, "restart_required": restart_required,
                    "kpis": list(definitions), "jobs": jobs,
                }
            version = None
            if due:
                try:
                    with self.client.cycle() as context:
                        version = context["version"]
                        errors.update(self._cycle(due, context))
                except Exception as exc:
                    errors["replication"] = self._error(exc)
                    for name in due:
                        if self.status["jobs"][name]["status"] == "pending":
                            self._progress(name, "blocked", error=errors["replication"])
            finished_at = datetime.now(UTC)
            if regular:
                last_regular_at = finished_at
                next_due = finished_at + interval
            with self.status_lock:
                retry_ids = {
                    name for name, job in self.status["jobs"].items()
                    if job.get("status") in {"awaiting_baseline", "blocked"}
                }
                saved_times.update({
                    name: job["last_calculated_at"] for name, job in self.status["jobs"].items()
                    if job.get("last_calculated_at") is not None
                })
                self.status = {
                    **self.status, "phase": "idle", "errors": errors, "next_cycle_at": next_due,
                    "last_cycle_at": finished_at if ran_cycle else self.status.get("last_cycle_at"),
                    "staging_version": version if version is not None else self.status.get(
                        "staging_version"
                    ),
                }
            if errors:
                logger.error("calculation_cycle_failed", errors=errors)
            self.wake.wait(max(0, (next_due - finished_at).total_seconds()))


def serve_calculation(
    config: AppConfig, server: LocalServer, client: LocalClient,
    reload_config: Callable[[], AppConfig],
) -> None:
    rocks_config = config.rocksdb.model_copy(update={"database_path": config.calengine.state_path})
    with RocksDBManager(rocks_config) as rocks:
        try:
            CalculationService(config, server, client, StateStore(rocks), reload_config).run()
        finally:
            server.close()
