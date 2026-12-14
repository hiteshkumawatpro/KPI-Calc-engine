"""Pinned, independently committed KPI calculation cycles."""

from bisect import bisect_right
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from itertools import islice
from json import dumps
from math import isfinite
from threading import Lock
from time import monotonic
from typing import Any, cast
from zoneinfo import ZoneInfo

from sqlglot import exp
from sqlglot.optimizer.scope import Scope, traverse_scope

from industrial_kpi_engine.bucket_engine.calendar import Interval, Period, ProductionCalendar
from industrial_kpi_engine.cache_engine.cache_key import CacheContext, source_dependencies
from industrial_kpi_engine.cache_engine.cache_manager import CacheManager
from industrial_kpi_engine.computation.numerical import NumericalUtilities
from industrial_kpi_engine.configuration.models import AppConfig
from industrial_kpi_engine.core.exceptions import ComputationError, KPIEngineError
from industrial_kpi_engine.core.logging import get_logger
from industrial_kpi_engine.core.services import PersistentCustomCache, QueryExecutor
from industrial_kpi_engine.ingestion.change_journal import JournalReset
from industrial_kpi_engine.ingestion.hybrid import HybridScope
from industrial_kpi_engine.ingestion.synchronization_manager import SynchronizationManager
from industrial_kpi_engine.models.change import SourceChangeEvent
from industrial_kpi_engine.models.common import KPIValue, TabularValue
from industrial_kpi_engine.models.enums import (
    DataQualityStatus,
    DependencyType,
    Granularity,
    OperationType,
    ResultDataType,
    RollupKind,
    ValuePresence,
)
from industrial_kpi_engine.models.kpi import KPIDefinition, KPIResult, SourceDependency
from industrial_kpi_engine.models.state import (
    Dimensions,
    DirtyBucket,
    KPICheckpoint,
    KPIStateCommit,
    PeriodState,
    TimeBucketState,
)
from industrial_kpi_engine.rollup_engine.merge import merge
from industrial_kpi_engine.sdk.context import (
    BucketHistory,
    KPICalculationContext,
    KPIOutput,
    series_id,
)
from industrial_kpi_engine.sdk.plugin import KPIPlugin
from industrial_kpi_engine.sql_engine.analyzer import TableIdentity
from industrial_kpi_engine.sql_engine.executor import SQLEngine, SQLQuerySession
from industrial_kpi_engine.state_engine.serialization import MISSING, dimension_bytes, pack_value
from industrial_kpi_engine.state_engine.state_store import StateStore

_MAX_BUCKETS = 100_000
_MAX_RECORDS = 100_000
_PLANT = "_kpi_plant"
_SETTLED_LEVELS = {Granularity.MONTH, Granularity.YEAR}


class _DeclaredSQL:
    def __init__(
        self,
        session: SQLQuerySession,
        backend: QueryExecutor,
        sources: Mapping[TableIdentity, SourceDependency],
    ) -> None:
        self.session, self.backend, self.sources = session, backend, sources

    def execute(self, sql: str, parameters: Mapping[str, Any]) -> Sequence[Mapping[str, Any]]:
        plan = self.session.compile(sql)
        physical = {
            binding.identity
            for node in plan.optimized_ast.find_all(exp.Table)
            if (binding := self.session.catalog.physical(node)) is not None
        }
        if not (physical | set(plan.analysis.tables)) <= self.sources.keys() or any(
            source not in self.sources
            or column.lower()
            not in {name.lower() for name in self.sources[source].relevant_columns}
            for source, column in plan.analysis.columns
        ):
            raise ComputationError("Query reads a table or column outside the KPI's dependencies")
        # Check projected and filtered columns directly for physical sources too.
        for scope in traverse_scope(plan.optimized_ast):
            for column_node in scope.columns:
                owner: Scope | None = scope
                while owner is not None:
                    table = owner.sources.get(column_node.table)
                    if table is not None:
                        if (
                            isinstance(table, exp.Table)
                            and (bound := self.session.catalog.physical(table))
                            and column_node.name.lower()
                            not in {
                                name.lower()
                                for name in self.sources[bound.identity].relevant_columns
                            }
                        ):
                            raise ComputationError("Query reads an undeclared source column")
                        break
                    owner = owner.parent
        return self.backend.execute(sql, parameters)


class KPIEngine:
    def __init__(
        self,
        config: AppConfig,
        cdc: SynchronizationManager,
        cache: CacheManager,
        state: StateStore,
        plugins: Mapping[str, KPIPlugin],
    ) -> None:
        self.config, self.cdc, self.cache, self.state, self.plugins = (
            config,
            cdc,
            cache,
            state,
            plugins,
        )
        self.calendar = ProductionCalendar(config.calendar, config.shifts)
        self.sql = {
            name: SQLEngine(
                config.sql_engine.model_copy(update={"source_dialect": name}),
                source_timezone=config.calendar.timezone,
            )
            for name in ("tsql", "duckdb")
        }
        self._locks = {kpi: Lock() for kpi in plugins}
        self._due: dict[str, float] = {}
        self.numerical = NumericalUtilities(config.numba)
        self._cycle_lock = Lock()

    def cycle(
        self,
        *,
        only: str | None = None,
        as_of: datetime | None = None,
        scheduled: bool = False,
    ) -> dict[str, dict[str, Any]]:
        if only is not None and only not in self.plugins:
            raise ComputationError(f"Unknown KPI: {only}")
        stamp = as_of if as_of is not None else datetime.now(UTC)
        if stamp.utcoffset() is None:
            raise ComputationError("Calculation time must include a timezone")
        now = monotonic()
        with self._cycle_lock:
            due = [
                kpi
                for kpi in self.plugins
                if (only is None or kpi == only)
                and (not scheduled or now >= self._due.get(kpi, 0.0))
                and (only is not None or self.enabled(kpi))
            ]
            if not due:
                return {}
            workers = min(len(due), self.config.engine.max_parallel_kpis)
            with self.cdc.staging.write_lock:
                version = self.cdc.get_staging_version()
                if version is None:
                    raise ComputationError("The registered CDC scope has no synchronized version")
                if self.config.duckdb.max_worker_connections == 1:
                    return {
                        kpi: self._run_one(kpi, stamp.astimezone(UTC), now, version, True)
                        for kpi in due
                    }
                workers = min(workers, self.config.duckdb.max_worker_connections - 1)
                with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="kpi") as pool:
                    futures = {
                        kpi: pool.submit(self._run_one, kpi, stamp.astimezone(UTC), now, version)
                        for kpi in due
                    }
                    return {kpi: future.result() for kpi, future in futures.items()}

    def enabled(self, kpi: str) -> bool:
        definition = self.plugins[kpi].definition
        settings = {**definition.configuration_overrides, **self.config.kpi_overrides.get(kpi, {})}
        return bool(settings.get("enabled", definition.enabled))

    def has_due(self, only: str | None = None) -> bool:
        now = monotonic()
        return any(
            (only is None or kpi == only) and self.enabled(kpi) and now >= self._due.get(kpi, 0.0)
            for kpi in self.plugins
        )

    def _run_one(
        self, kpi: str, stamp: datetime, now: float, version: int, coordinator: bool = False
    ) -> dict[str, Any]:
        plugin = self.plugins[kpi]
        started = monotonic()
        if not self._locks[kpi].acquire(blocking=False):
            return {"status": "busy"}
        try:
            override = self.config.kpi_overrides.get(kpi, {})
            self._due[kpi] = now + self.config.engine.refresh_interval_seconds
            settings = {**plugin.definition.configuration_overrides, **override}
            if not settings.get("enabled", plugin.definition.enabled):
                return {"status": "disabled"}
            configure = getattr(plugin, "configure", None)
            definition = configure(settings) if callable(configure) else plugin.definition
            if not isinstance(definition, KPIDefinition) or definition.kpi_id != kpi:
                raise ComputationError("Plugin configuration changed the KPI identity")
            changes: dict[str, Any] = {"enabled": True}
            for field, default in (
                ("bucket_minutes", self.config.engine.default_bucket_minutes),
                ("refresh_interval_seconds", self.config.engine.refresh_interval_seconds),
            ):
                changes[field] = settings.get(
                    field,
                    getattr(definition, field) if field in definition.model_fields_set else default,
                )
            definition = KPIDefinition.model_validate({**definition.model_dump(), **changes})
            self._due[kpi] = now + definition.refresh_interval_seconds
            committed = self._run(plugin, definition, settings, stamp, version)
            return {
                "status": "committed",
                "staging_version": committed.source_version,
                "result_version": committed.result_version,
                "elapsed_seconds": round(monotonic() - started, 3),
            }
        except Exception as exc:
            detail = str(exc) if isinstance(exc, KPIEngineError) else type(exc).__name__
            get_logger("computation").error(
                "kpi_failed",
                kpi_id=kpi,
                reason=detail,
                elapsed_seconds=round(monotonic() - started, 3),
            )
            return {"status": "failed", "reason": detail}
        finally:
            self._locks[kpi].release()
            if not coordinator:
                self.cdc.staging.close_worker()

    def _run(
        self,
        plugin: KPIPlugin,
        definition: KPIDefinition,
        options: dict[str, Any],
        as_of: datetime,
        version: int,
    ) -> KPICheckpoint:
        dialect = options.get("sql_dialect", self.config.sql_engine.source_dialect)
        if dialect not in self.sql:
            raise ComputationError("sql_dialect must be tsql or duckdb")
        kpi, formula = definition.kpi_id, definition.formula_version
        checkpoint = self.state.get_checkpoint(kpi)
        same_formula = checkpoint is not None and checkpoint.formula_version == formula
        old = self.state.get_kpi_metadata(kpi, formula) if same_formula else MISSING
        if same_formula and not isinstance(old, dict):
            raise ComputationError("KPI checkpoint lacks calculation scope metadata")
        previous_time = old.get("as_of") if isinstance(old, dict) else None
        if previous_time is not None and as_of < previous_time:
            raise ComputationError("Calculation time is older than the committed KPI time")
        ids = {dep.source_id for dep in definition.source_dependencies}
        with (
            self.cdc.cycle_reader(version),
            self.sql[dialect].bind(
                self.cdc.staging,
                staging_version=version,
                calculated_at=as_of,
                source_id=next(iter(ids)) if len(ids) == 1 else None,
            ) as session,
        ):
            source_map = _sources(session, definition)
            if any(
                self.cdc.staging.execute(
                    "SELECT 1 FROM _kpi_meta.cdc_only_baselines WHERE source_key = ? AND changes_only",
                    (dumps(identity),),
                )
                for identity in source_map
            ):
                raise ComputationError("CDC changes-only sources require a baseline before computing KPI totals")
            if any(
                self.cdc.staging.execute(
                    "SELECT 1 FROM _kpi_meta.poll_sources WHERE source_key = ?", (dumps(identity),)
                )
                for identity in source_map
            ):
                raise ComputationError("Rolling-poll sources require a staged report plugin")
            histories = [
                scope
                for identity in source_map
                if (scope := self.cdc.history.scope(dumps(identity))) is not None
            ]
            history = self._hybrid_history(plugin, definition, options, source_map, histories)
            begin = (
                self.calendar.day_boundary(history.history_start)
                if history
                else self._origin(options, old, as_of)
            )
            live_begin = self.calendar.day_boundary(history.live_from.date()) if history else begin
            if live_begin > as_of:
                raise ComputationError("Calculation time precedes the beginning of live staging")
            hours = options.get("settlement_hours", 0)
            if type(hours) is not int or hours < 0:
                raise ComputationError("settlement_hours must be a nonnegative integer")
            settled_before = previous_settled_before = None
            if hours:
                if history is None:
                    raise ComputationError("settlement_hours requires hybrid staging")
                if hours > (as_of - live_begin).total_seconds() / 3600:
                    raise ComputationError(
                        "The settlement cutoff is outside raw staging; increase hybrid_live_days"
                    )
                delay = timedelta(hours=hours)
                settled_before = as_of - delay
                if previous_time is not None:
                    previous_settled_before = previous_time - delay
            signature = self._signature(definition, options, begin)
            if isinstance(old, dict) and old.get("signature") != signature:
                raise ComputationError(
                    "KPI calculation settings changed; use a new formula version"
                )
            spans = tuple(
                islice(
                    self.calendar.buckets(live_begin, as_of, definition.bucket_minutes),
                    _MAX_BUCKETS + 1,
                )
            )
            if len(spans) > _MAX_BUCKETS:
                raise ComputationError("KPI historical scope exceeds the V1 bucket limit")
            calculation_options = (
                {**options, "event_timezone": history.timezone} if history else options
            )
            corrected = self._affected(
                plugin,
                definition,
                source_map,
                spans,
                as_of,
                checkpoint.source_version if same_formula and checkpoint is not None else None,
                session.staging_version,
                ZoneInfo(calculation_options.get("event_timezone", self.sql[dialect].timezone.key)),
            )
            dirty = {
                (item.bucket_start.astimezone(UTC), dimension_bytes(item.dimensions)): item
                for item in self.state.get_dirty(kpi, formula)
                if item.source_version <= session.staging_version
                and live_begin <= item.bucket_start < as_of
            }
            if {start for start, _ in dirty} - {span.start for span in spans}:
                raise ComputationError("Stored dirty bucket is outside the configured bucket grid")
            requested = corrected | {start for start, _ in dirty}
            lookahead = (
                definition.lookahead
                if definition.dependency_type == DependencyType.FINITE_WINDOW
                else timedelta(0)
            )
            requested.update(
                span.start
                for span in spans
                if previous_time is None or span.end + lookahead > previous_time or span.end > as_of
            )
            execution = _Calculation(
                self, plugin, definition, calculation_options, session, source_map, as_of
            )
            request = execution.calculate(
                spans,
                begin,
                live_begin,
                requested,
                dirty,
                checkpoint,
                same_formula,
                signature,
                history,
                settled_before,
                previous_settled_before,
            )
        if request is None:
            return _existing(checkpoint)
        committed = self.state.commit_kpi_state(request)
        get_logger("computation").info(
            "kpi_state_committed",
            kpi_id=kpi,
            source_version=version,
            result_version=committed.result_version,
            dirty_buckets=len(corrected | {start for start, _ in dirty}),
            **(request.execution or {}),
        )
        return committed

    def _hybrid_history(
        self,
        plugin: KPIPlugin,
        definition: KPIDefinition,
        options: Mapping[str, Any],
        sources: Mapping[TableIdentity, SourceDependency],
        histories: list[HybridScope],
    ) -> HybridScope | None:
        if not options.get("historical_mssql") and not histories:
            return None
        if (
            options.get("historical_mssql") is not True
            or len(sources) != 1
            or len(histories) != 1
            or definition.output_dimensions
            or definition.dependency_type != DependencyType.INDEPENDENT
            or definition.rollup_strategy not in {RollupKind.COUNT, RollupKind.SUM, RollupKind.AVG}
            or not callable(getattr(plugin, "historical_day", None))
        ):
            raise ComputationError(
                "Hybrid KPIs require one hybrid source and a supported historical hook"
            )
        event = next(iter(sources.values())).event_time_column
        key = next(iter(sources))
        table = next(
            (
                item
                for item in self.config.mssql.tables
                if (item.source_id, item.database, item.schema_name, item.table) == key
            ),
            None,
        )
        history = histories[0]
        columns = getattr(plugin, "historical_columns", None)
        if callable(columns) and set(columns(options)) - set(history.measures):
            raise ComputationError("Configure the KPI measure in hybrid_summary_columns")
        if (
            table is None
            or event != table.event_timestamp_column
            or history.timezone != self.config.calendar.timezone
            or history.live_from.time() != self.calendar.day_start
            or options.get("event_is_zoned")
            or options.get("event_timezone", self.config.calendar.timezone) != history.timezone
        ):
            raise ComputationError(
                "Hybrid KPIs must use the configured production clock and event column"
            )
        return history

    def _origin(self, options: Mapping[str, Any], old: Any, as_of: datetime) -> datetime:
        supplied = options.get("history_start", self.config.ingestion.historical_start_date)
        if supplied is None and isinstance(old, dict):
            origin = old.get("origin")
            if not isinstance(origin, datetime) or origin.utcoffset() is None:
                raise ComputationError("KPI checkpoint lacks a valid history origin")
            return origin
        try:
            day = (
                self.calendar.production_date(as_of)
                if supplied is None
                else supplied
                if type(supplied) is date
                else date.fromisoformat(str(supplied))
            )
        except ValueError:
            raise ComputationError(
                "KPI history_start must be a production date (YYYY-MM-DD)"
            ) from None
        origin = self.calendar.day_boundary(day)
        if origin > as_of:
            raise ComputationError("KPI history begins after the requested calculation time")
        return origin

    def _signature(
        self, definition: KPIDefinition, options: Mapping[str, Any], origin: datetime
    ) -> str:
        stored = definition.model_dump(mode="json", exclude={"refresh_interval_seconds", "enabled"})
        # SourceDependency columns originate from frozensets. Canonicalize only those sets.
        for item in stored["source_dependencies"]:
            item["relevant_columns"].sort()
        return sha256(
            pack_value(
                (
                    stored,
                    {
                        key: val
                        for key, val in options.items()
                        if key
                        not in {
                            "refresh_interval_seconds",
                            "enabled",
                            "history_start",
                        }
                    },
                    origin,
                    self.config.calendar.model_dump(),
                    self.config.shifts.model_dump(),
                    self.config.sql_engine.model_dump(),
                )
            )
        ).hexdigest()

    def _affected(
        self,
        plugin: KPIPlugin,
        definition: KPIDefinition,
        sources: Mapping[TableIdentity, SourceDependency],
        spans: tuple[Interval, ...],
        as_of: datetime,
        previous: int | None,
        target: int,
        zone: ZoneInfo,
    ) -> set[datetime]:
        if previous is None:
            return {span.start for span in spans}
        if target < previous:
            raise ComputationError("Pinned staging version is behind the KPI checkpoint")
        if previous == target:
            return set()
        affected: set[datetime] = set()
        all_starts = {span.start for span in spans}
        starts = tuple(span.start for span in spans)
        ends = tuple(min(span.end, as_of) for span in spans)
        rolling = definition.dependency_type == DependencyType.FINITE_WINDOW
        back = definition.lookback if rolling else timedelta(0)
        ahead = definition.lookahead if rolling else timedelta(0)
        try:
            for change in self.cdc.journal.get_changes(previous, target, sources=tuple(sources)):
                identity = (
                    change.source_system_id,
                    change.source_database,
                    change.source_schema,
                    change.source_table,
                )
                dependency = sources[identity]
                if (
                    change.operation == OperationType.UPDATE
                    and change.changed_columns
                    and not (
                        {name.lower() for name in change.changed_columns}
                        & {name.lower() for name in dependency.relevant_columns}
                    )
                ):
                    continue
                if definition.dependency_type == DependencyType.GLOBAL_CUSTOM:
                    invalidate = getattr(plugin, "invalidate", None)
                    if not callable(invalidate):
                        return all_starts
                    selected = set(invalidate(change, spans))
                    if not selected <= all_starts:
                        raise ComputationError(
                            "Custom invalidation returned an unknown bucket start"
                        )
                    affected.update(selected)
                    continue
                events = _event_times(change, dependency.event_time_column, zone)
                if events is None:
                    return all_starts
                for event in events:
                    first = bisect_right(ends, event - ahead)
                    last = bisect_right(starts, event + back)
                    affected.update(starts[first:last])
                if affected == all_starts:
                    break
        except JournalReset:
            return all_starts
        return affected


class _Calculation:
    def __init__(
        self,
        engine: KPIEngine,
        plugin: KPIPlugin,
        definition: KPIDefinition,
        config: dict[str, Any],
        session: SQLQuerySession,
        sources: Mapping[TableIdentity, SourceDependency],
        as_of: datetime,
    ) -> None:
        self.engine, self.plugin, self.definition, self.session = (
            engine,
            plugin,
            definition,
            session,
        )
        dialect = config.get("sql_dialect", engine.config.sql_engine.source_dialect)
        self.config = {**config, "_calendar_timezone": engine.sql[dialect].timezone.key}
        self.kpi, self.formula = definition.kpi_id, definition.formula_version
        self.as_of, self.version = as_of, session.staging_version
        versions = {
            str(dep.identity): dep.version
            for dep in source_dependencies(session, tuple(sources), ())
        }
        self.custom: PersistentCustomCache = engine.state.custom_cache(
            self.kpi, self.formula, versions
        )
        self.raw = _DeclaredSQL(session, session, sources)
        self.cached = _DeclaredSQL(
            session,
            engine.cache.bind(session, CacheContext(self.kpi, cycle_id=as_of.isoformat())),
            sources,
        )
        self.history = engine.state.historical(self.kpi, self.formula)
        self.buckets: dict[datetime, dict[str, TimeBucketState]] = {}
        self.logger = get_logger(f"kpi.{self.kpi}")

    def calculate(
        self,
        spans: tuple[Interval, ...],
        begin: datetime,
        live_begin: datetime,
        requested: set[datetime],
        dirty: dict[tuple[datetime, bytes], DirtyBucket],
        checkpoint: KPICheckpoint | None,
        same_formula: bool,
        signature: str,
        history: HybridScope | None,
        settled_before: datetime | None,
        previous_settled_before: datetime | None,
    ) -> KPIStateCommit | None:
        prior_result = checkpoint.result_version if checkpoint else 0
        result_version = prior_result + 1
        old_periods: dict[tuple[Granularity, datetime], dict[str, PeriodState]] = {}
        if same_formula:
            with closing(self.engine.state.scan_buckets(self.kpi, self.formula)) as bucket_scan:
                for row in islice(bucket_scan, _MAX_RECORDS + 1):
                    if live_begin <= row.bucket_start < self.as_of:
                        self.buckets.setdefault(row.bucket_start.astimezone(UTC), {})[
                            _row_id(row)
                        ] = row
                if (
                    next(bucket_scan, None) is not None
                    or sum(map(len, self.buckets.values())) > _MAX_RECORDS
                ):
                    raise ComputationError("KPI stored bucket count exceeds the V1 limit")
            with closing(self.engine.state.scan_periods(self.kpi, self.formula)) as period_scan:
                for period_row in islice(period_scan, _MAX_RECORDS + 1):
                    if period_row.period_end > begin and period_row.period_start < self.as_of:
                        old_periods.setdefault(
                            (period_row.granularity, period_row.period_start.astimezone(UTC)), {}
                        )[_row_id(period_row)] = period_row
                if (
                    next(period_scan, None) is not None
                    or sum(map(len, old_periods.values())) > _MAX_RECORDS
                ):
                    raise ComputationError("KPI stored period count exceeds the V1 limit")
        bucket_updates = []
        period_updates = []
        outbox = []
        clears = []
        affected_periods: dict[tuple[Granularity, datetime], Period] = {}
        previous: dict[str, Any] = {}
        propagate = False
        sequential = self.definition.dependency_type == DependencyType.SEQUENTIAL
        historical = propagated = 0
        dirty_by_start: dict[datetime, dict[bytes, DirtyBucket]] = {}
        for (start, encoded_dimensions), item in dirty.items():
            dirty_by_start.setdefault(start, {})[encoded_dimensions] = item
        for span in spans:
            old_bucket = self.buckets.get(span.start, {})
            if span.start not in requested and not propagate:
                previous = _outgoing(old_bucket)
                continue
            historical += int(span.end <= self.as_of)
            propagated += int(propagate and span.start not in requested)
            fresh = self._invoke(span, previous, Granularity.BUCKET)
            states: dict[str, TimeBucketState] = {}
            updates = _with_disappeared(fresh, old_bucket)
            pending = dirty_by_start.get(span.start, {}).copy()
            for output in updates:
                pending.pop(dimension_bytes({**output.dimensions, _PLANT: output.plant_id}), None)
            for item in pending.values():
                dimensions = item.dimensions
                if not isinstance(dimensions, dict) or _PLANT not in dimensions:
                    raise ComputationError("A dirty marker lacks a resolvable result group")
                dims = dimensions.copy()
                updates.append(
                    KPIOutput(dims.pop(_PLANT), None, dims, presence=ValuePresence.MISSING)
                )
            for output in updates:
                key = series_id(output.plant_id, output.dimensions)
                prior = old_bucket.get(key)
                state = TimeBucketState(
                    **self._record(output, result_version),
                    bucket_start=span.start,
                    bucket_end=span.end,
                    incoming_state=previous.get(key),
                    outgoing_state=output.outgoing_state,
                )
                states[key] = state
                bucket_updates.append(state)
                if (
                    marker := dirty.get((span.start, dimension_bytes(state.dimensions)))
                ) is not None:
                    clears.append(marker.model_dump(include={"dimensions", "bucket_start"}))
                if history is None and _changed(state, prior):
                    outbox.append(
                        self._publication(
                            output, Granularity.BUCKET, span.start.isoformat(), span, result_version
                        )
                    )
            current = _outgoing(states)
            previous = current
            propagate = sequential and pack_value(current) != pack_value(_outgoing(old_bucket))
            self.buckets[span.start] = states
            for period in self.engine.calendar.periods_at(span.start):
                affected_periods[period.level, period.interval.start] = period

        inputs: dict[tuple[Granularity, datetime], dict[str, list[KPIOutput]]] = {}
        if history is not None:
            self._add_history(
                history,
                affected_periods,
                inputs,
                old_periods,
                checkpoint.source_version if checkpoint and same_formula else 0,
            )
            for shift_key, old_rows in old_periods.items():
                level, start = shift_key
                if (
                    level == Granularity.SHIFT
                    and start < live_begin
                    and any(_presence(row) != ValuePresence.MISSING for row in old_rows.values())
                ):
                    affected_periods[shift_key] = self.engine.calendar.periods_at(start)[0]
        if settled_before is not None:
            for span in spans:
                if span.start < settled_before and (
                    previous_settled_before is None or span.end > previous_settled_before
                ):
                    for period in self.engine.calendar.periods_at(span.start):
                        if period.level in _SETTLED_LEVELS:
                            affected_periods[period.level, period.interval.start] = period
        if self.definition.rollup_strategy != RollupKind.DIRECT and affected_periods:
            self._add_live_rollups(spans, affected_periods, inputs, settled_before)
        for identity, period in affected_periods.items():
            data_before = None
            if settled_before is not None and period.level in _SETTLED_LEVELS:
                if period.interval.start >= settled_before:
                    continue
                data_before = min(period.interval.end, settled_before)
            if self.definition.rollup_strategy == RollupKind.DIRECT:
                fresh = self._invoke(
                    Interval(max(begin, period.interval.start), period.interval.end),
                    {},
                    period.level,
                )
            else:
                fresh = [
                    merge(self.definition, self.plugin, period.level, values)
                    for values in inputs.get(identity, {}).values()
                ]
            old_group = old_periods.get(identity, {})
            if begin > period.interval.start:
                fresh = [
                    replace(item, quality=DataQualityStatus.DEGRADED)
                    if item.quality == DataQualityStatus.VALID
                    else item
                    for item in fresh
                ]
            for output in _with_disappeared(fresh, old_group):
                key = series_id(output.plant_id, output.dimensions)
                record = self._record(output, result_version)
                if data_before is not None:
                    record["aggregation_state"]["data_before"] = data_before.isoformat()
                period_state = PeriodState(
                    **record,
                    granularity=period.level,
                    period_id=period.id,
                    period_start=period.interval.start,
                    period_end=period.interval.end,
                )
                period_updates.append(period_state)
                if _changed(period_state, old_group.get(key)):
                    outbox.append(
                        self._publication(
                            output,
                            period.level,
                            period.id,
                            period.interval,
                            result_version,
                            data_before=data_before,
                        )
                    )
        if len(bucket_updates) + len(period_updates) + len(clears) + len(outbox) > 9_995:
            raise ComputationError("KPI calculation exceeds the atomic batch limit")
        changed = bool(bucket_updates or period_updates or clears or outbox)
        if (
            not changed
            and not requested
            and checkpoint is not None
            and same_formula
            and checkpoint.source_version == self.version
        ):
            return None
        return KPIStateCommit.model_validate(
            {
                "kpi_id": self.kpi,
                "formula_version": self.formula,
                "expected_result_version": prior_result,
                "source_version": self.version,
                "result_version": result_version,
                "buckets": bucket_updates,
                "periods": period_updates,
                "dirty_to_clear": clears,
                "outbox": outbox,
                "activate_formula": checkpoint is not None and not same_formula,
                "no_state_changes": not changed,
                "metadata": {
                    "origin": begin,
                    "as_of": self.as_of,
                    "signature": signature,
                    **({"live_begin": live_begin} if history else {}),
                },
                "execution": {
                    "status": "committed",
                    "bucket_updates": len(bucket_updates),
                    "period_updates": len(period_updates),
                    "historical_buckets": historical,
                    "forward_propagation_buckets": propagated,
                    "outbox_added": len(outbox),
                },
            }
        )

    def _add_live_rollups(
        self,
        spans: tuple[Interval, ...],
        affected: Mapping[tuple[Granularity, datetime], Period],
        inputs: dict[tuple[Granularity, datetime], dict[str, list[KPIOutput]]],
        settled_before: datetime | None,
    ) -> None:
        for span in spans:
            full = [
                _output(row)
                for row in self.buckets.get(span.start, {}).values()
                if _presence(row) != ValuePresence.MISSING
            ]
            if not full and not (
                settled_before is not None and span.start < settled_before < span.end
            ):
                continue
            partial = None
            for period in self.engine.calendar.periods_at(span.start):
                identity = period.level, period.interval.start
                if identity not in affected:
                    continue
                outputs = full
                if settled_before is not None and period.level in _SETTLED_LEVELS:
                    if span.start >= settled_before:
                        continue
                    if span.end > settled_before:
                        if partial is None:
                            partial = self._invoke(
                                Interval(span.start, settled_before), {}, Granularity.BUCKET
                            )
                        outputs = partial
                if outputs:
                    group = inputs.setdefault(identity, {})
                    for output in outputs:
                        if output.presence != ValuePresence.MISSING:
                            key = series_id(output.plant_id, output.dimensions)
                            group.setdefault(key, []).append(output)

    def _add_history(
        self,
        history: HybridScope,
        affected: dict[tuple[Granularity, datetime], Period],
        inputs: dict[tuple[Granularity, datetime], dict[str, list[KPIOutput]]],
        old_periods: Mapping[tuple[Granularity, datetime], dict[str, PeriodState]],
        previous_version: int,
    ) -> None:
        calendar = self.engine.calendar
        hook = getattr(self.plugin, "historical_day", None)
        if not callable(hook):
            raise ComputationError("KPI does not define historical daily aggregation")
        for day, state, version in self.engine.cdc.history.days(history):
            output = hook(self.config, state)
            if output is not None:
                self._validate(output)
            for period in calendar.periods_at(calendar.day_boundary(day)):
                if period.level == Granularity.SHIFT:
                    continue
                key = period.level, period.interval.start
                if history.seed_version > previous_version or version > previous_version:
                    affected[key] = period
                if output is not None:
                    series = series_id(output.plant_id, output.dimensions)
                    inputs.setdefault(key, {}).setdefault(series, []).append(output)
        if history.seed_version > previous_version:
            live_start = calendar.day_boundary(history.live_from.date())
            for level, start in old_periods:
                if level != Granularity.SHIFT and start < live_start:
                    for period in calendar.periods_at(start):
                        if period.level == level:
                            affected[level, start] = period

    def _lookup(self, at: datetime, dims: Dimensions, plant: str | None) -> TimeBucketState | None:
        rows = self.buckets.get(at.astimezone(UTC), {})
        match = []
        for row in rows.values():
            actual = dict(row.dimension_values or {})
            owner = actual.pop(_PLANT)
            if (plant is None or owner == plant) and (not dims or actual == dims):
                match.append(row)
        return deepcopy(match[0]) if len(match) == 1 else None

    def _invoke(
        self, span: Interval, previous: dict[str, Any], level: Granularity
    ) -> list[KPIOutput]:
        context = KPICalculationContext(
            definition=self.definition,
            bucket_start=span.start,
            bucket_end=min(span.end, self.as_of),
            calculated_at=self.as_of,
            staging_version=self.version,
            previous_state=deepcopy(previous),
            historical_states=self.history,
            query_executor=self.raw,
            cache=self.custom,
            change_journal=None,
            calendar=self.engine.calendar,
            numerical=self.engine.numerical,
            logger=self.logger,
            metrics=None,
            persistent_cache=self.custom,
            cached_query_executor=self.cached,
            bucket_history=BucketHistory(self._lookup),
            config=deepcopy(self.config),
            granularity=level,
        )
        period_hook = getattr(self.plugin, "calculate_period", None)
        value = (
            period_hook(context)
            if level != Granularity.BUCKET and callable(period_hook)
            else self.plugin.calculate(context)
        )
        if isinstance(value, KPIResult):
            if (value.kpi_id, value.formula_version) != (
                self.kpi,
                self.formula,
            ) or value.data_quality_status in {
                DataQualityStatus.INVALID,
                DataQualityStatus.FAILED,
            }:
                raise ComputationError("Plugin returned an invalid result or incorrect identity")
            value = KPIOutput(
                value.plant_id,
                value.result_value,
                value.dimension_values,
                value.computation_state,
                presence=value.value_presence,
                quality=value.data_quality_status,
            )
        result = [value] if isinstance(value, KPIOutput) else list(value)
        seen = set()
        for output in result:
            self._validate(output)
            if (
                level == Granularity.BUCKET
                and self.definition.dependency_type == DependencyType.SEQUENTIAL
                and output.presence != ValuePresence.MISSING
                and output.outgoing_state is None
            ):
                raise ComputationError("Sequential bucket results must include outgoing state")
            key = series_id(output.plant_id, output.dimensions)
            if key in seen:
                raise ComputationError("Plugin returned duplicate output dimensions")
            seen.add(key)
        return result

    def _validate(self, output: KPIOutput) -> None:
        if not isinstance(output, KPIOutput) or not output.plant_id or _PLANT in output.dimensions:
            raise ComputationError("Plugin output requires a plant ID and valid dimensions")
        if set(output.dimensions) != set(self.definition.output_dimensions):
            raise ComputationError("Plugin output dimensions differ from its definition")
        if not isinstance(output.quality, DataQualityStatus) or output.quality not in {
            DataQualityStatus.VALID,
            DataQualityStatus.DEGRADED,
        }:
            raise ComputationError("Plugin returned an invalid data-quality status")
        value = output.value
        kind = self.definition.result_type
        expected = {
            ResultDataType.INTEGER: int,
            ResultDataType.DECIMAL: Decimal,
            ResultDataType.FLOAT: float,
            ResultDataType.BOOLEAN: bool,
            ResultDataType.STRING: str,
            ResultDataType.DATETIME: datetime,
            ResultDataType.DURATION: timedelta,
            ResultDataType.ARRAY: list,
            ResultDataType.RECORD: dict,
            ResultDataType.TABLE: TabularValue,
        }.get(kind)
        if value is not None and expected is not None and type(value) is not expected:
            raise ComputationError(f"Plugin result must be {kind.value}")
        if (isinstance(value, float) and not isfinite(value)) or (
            isinstance(value, Decimal) and not value.is_finite()
        ):
            raise ComputationError("Plugin numeric result must be finite")
        if isinstance(value, datetime) and value.utcoffset() is None:
            raise ComputationError("Plugin datetime result must include a timezone")
        if (
            output.presence == ValuePresence.FAILED
            or (output.presence == ValuePresence.VALUE and value is None)
            or (
                output.presence in {ValuePresence.NULL, ValuePresence.MISSING} and value is not None
            )
        ):
            raise ComputationError("Plugin value and presence are inconsistent")

    def _record(self, output: KPIOutput, result_version: int) -> dict[str, Any]:
        self._validate(output)
        presence = output.presence or (
            ValuePresence.NULL if output.value is None else ValuePresence.VALUE
        )
        return {
            "kpi_id": self.kpi,
            "formula_version": self.formula,
            "dimension_values": {**output.dimensions, _PLANT: output.plant_id},
            "displayed_value": output.value,
            "source_version": self.version,
            "state_version": result_version,
            "last_calculated_at": self.as_of,
            "aggregation_state": {
                "presence": presence.value,
                "rollup": output.state,
                "value_type": self.definition.result_type.value,
                "quality": output.quality.value,
            },
        }

    def _publication(
        self,
        output: KPIOutput,
        level: Granularity,
        period_id: str,
        span: Interval,
        version: int,
        *,
        data_before: datetime | None = None,
    ) -> KPIResult:
        return KPIResult(
            kpi_id=self.kpi,
            formula_version=self.formula,
            plant_id=output.plant_id,
            dimension_values=output.dimensions,
            period_id=period_id,
            period_start=span.start,
            period_end=span.end,
            granularity=level,
            value_presence=output.presence
            or (ValuePresence.NULL if output.value is None else ValuePresence.VALUE),
            result_value=output.value,
            result_data_type=self.definition.result_type,
            computation_state=output.state,
            source_staging_version=self.version,
            calculated_at=self.as_of,
            result_version=version,
            data_quality_status=output.quality,
            execution_metadata={"data_before": data_before.isoformat()} if data_before else {},
        )


def _sources(
    session: SQLQuerySession, definition: KPIDefinition
) -> dict[TableIdentity, SourceDependency]:
    result = {}
    for dep in definition.source_dependencies:
        entries = [
            entry
            for entry in session.catalog.tables
            if entry.identity[0] == dep.source_id
            and (dep.database is None or entry.identity[1] == dep.database)
            and entry.identity[2:] == (dep.schema_name, dep.table_name)
        ]
        if len(entries) != 1 or not dep.relevant_columns <= {col[0] for col in entries[0].columns}:
            raise ComputationError(
                f"Declared source {dep.source_id}/{dep.schema_name}/{dep.table_name} "
                "is unavailable or ambiguous"
            )
        if entries[0].identity in result:
            raise ComputationError("KPI declares the same source more than once")
        result[entries[0].identity] = dep
    return result


def _event_times(
    change: SourceChangeEvent, column: str | None, zone: ZoneInfo
) -> list[datetime] | None:
    if column is None:
        return None
    if (change.operation != OperationType.INSERT and change.old_row is None) or (
        change.operation != OperationType.DELETE and change.new_row is None
    ):
        return None
    times = []
    for image in (change.old_row, change.new_row):
        if image is None:
            continue
        value = image.get(column)
        if isinstance(value, datetime):
            if value.utcoffset() is None:
                first, second = (
                    value.replace(tzinfo=zone, fold=0),
                    value.replace(tzinfo=zone, fold=1),
                )
                if first.utcoffset() != second.utcoffset():
                    return None
                value = first
        elif isinstance(value, date):
            value = datetime.combine(value, datetime.min.time(), tzinfo=zone)
        else:
            return None
        times.append(value.astimezone(UTC))
    return times


def _presence(state: TimeBucketState | PeriodState) -> ValuePresence:
    return ValuePresence(state.aggregation_state["presence"])


def _output(state: TimeBucketState | PeriodState) -> KPIOutput:
    dimensions = dict(state.dimension_values or {})
    value = state.displayed_value
    if (
        isinstance(value, dict)
        and state.aggregation_state.get("value_type") == ResultDataType.TABLE
    ):
        value = TabularValue.model_validate(value)
    return KPIOutput(
        dimensions.pop(_PLANT),
        cast(KPIValue, value),
        dimensions,
        state.aggregation_state["rollup"],
        state.outgoing_state,
        _presence(state),
        DataQualityStatus(state.aggregation_state.get("quality", DataQualityStatus.VALID)),
    )


def _row_id(state: TimeBucketState | PeriodState) -> str:
    output = _output(state)
    return series_id(output.plant_id, output.dimensions)


def _outgoing(rows: Mapping[str, TimeBucketState]) -> dict[str, Any]:
    return {
        key: row.outgoing_state
        for key, row in rows.items()
        if _presence(row) != ValuePresence.MISSING and row.outgoing_state is not None
    }


def _with_disappeared(
    fresh: list[KPIOutput],
    previous: Mapping[str, TimeBucketState | PeriodState],
) -> list[KPIOutput]:
    identifiers = {series_id(output.plant_id, output.dimensions) for output in fresh}
    gone = []
    for key, row in previous.items():
        if key not in identifiers and _presence(row) != ValuePresence.MISSING:
            gone.append(
                replace(
                    _output(row),
                    value=None,
                    state={},
                    outgoing_state=None,
                    presence=ValuePresence.MISSING,
                )
            )
    return fresh + gone


def _changed(
    current: TimeBucketState | PeriodState, old: TimeBucketState | PeriodState | None
) -> bool:
    fields = {"displayed_value", "aggregation_state"}
    return old is None or pack_value(current.model_dump(include=fields)) != pack_value(
        old.model_dump(include=fields)
    )


def _existing(checkpoint: KPICheckpoint | None) -> KPICheckpoint:
    if checkpoint is None:
        raise ComputationError("No checkpoint exists for the completed cycle")
    return checkpoint
