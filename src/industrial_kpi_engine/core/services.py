"""Integration boundaries for future infrastructure implementations."""

from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from datetime import date, datetime
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from industrial_kpi_engine.models.change import SourceChangeEvent
from industrial_kpi_engine.models.kpi import KPIDefinition, KPIResult
from industrial_kpi_engine.models.state import (
    Dimensions,
    KPICheckpoint,
    KPIStateCommit,
    TimeBucketState,
)

if TYPE_CHECKING:
    from industrial_kpi_engine.bucket_engine.calendar import Period

Record = Mapping[str, Any]


@runtime_checkable
class SourceConnector(Protocol):
    def snapshot(self, table: str, *, columns: Sequence[str]) -> Iterable[Record]: ...


@runtime_checkable
class CDCReader(Protocol):
    def read_changes(self, after_lsn: bytes, through_lsn: bytes) -> Iterable[SourceChangeEvent]: ...


@runtime_checkable
class StagingStore(Protocol):
    def apply_changes_atomically(
        self, changes: Sequence[SourceChangeEvent], *, expected_checkpoint: bytes
    ) -> int: ...


@runtime_checkable
class ChangeJournal(Protocol):
    def append(self, changes: Sequence[SourceChangeEvent]) -> None: ...

    def changes_for_window(self, start: datetime, end: datetime) -> Iterable[SourceChangeEvent]: ...


@runtime_checkable
class QueryExecutor(Protocol):
    def execute(self, sql: str, parameters: Mapping[str, Any]) -> Sequence[Record]: ...


@runtime_checkable
class QueryOptimizer(Protocol):
    def normalize(self, sql: str, *, source_dialect: str = "tsql") -> str: ...

    def dependencies(self, sql: str) -> Mapping[str, frozenset[str]]: ...


@runtime_checkable
class IntermediateCache(Protocol):
    def get(self, key: str, *, source_version: int) -> Any | None: ...

    def put(self, key: str, value: Any, *, source_version: int, size_bytes: int) -> None: ...


@runtime_checkable
class PersistentStateStore(Protocol):
    def get_bucket(
        self,
        kpi_id: str,
        dimensions: Dimensions,
        bucket_start: datetime,
        *,
        formula_version: str | None = None,
    ) -> TimeBucketState | None: ...

    def get_checkpoint(self, kpi_id: str) -> KPICheckpoint | None: ...
    def commit_kpi_state(self, request: KPIStateCommit) -> KPICheckpoint: ...


class PersistentCustomCache(Protocol):
    def get(self, name: str) -> Any: ...
    def put(self, name: str, value: Any) -> bool: ...
    def delete(self, name: str) -> None: ...


@runtime_checkable
class BucketCalculator(Protocol):
    def calculate(self, definition: KPIDefinition, start: datetime, end: datetime) -> KPIResult: ...


@runtime_checkable
class DependencyResolver(Protocol):
    def affected_buckets(
        self, change: SourceChangeEvent
    ) -> Iterable[tuple[str, datetime, datetime]]: ...


@runtime_checkable
class RollupStrategy(Protocol):
    def roll_up(self, states: Sequence[TimeBucketState]) -> KPIResult: ...


@runtime_checkable
class ResultPublisher(Protocol):
    async def publish_pending(self) -> int: ...


@runtime_checkable
class ResultSink(Protocol):
    def upsert(self, result: KPIResult) -> None: ...


class HistoricalStateReader(Protocol):
    def get(self, kpi_id: str, dimension_key: str, at: datetime) -> TimeBucketState | None: ...


class CalendarService(Protocol):
    def boundaries(self, start: datetime, end: datetime) -> Iterable[datetime]: ...

    def production_date(self, instant: datetime) -> date: ...

    def periods_at(self, instant: datetime) -> tuple["Period", ...]: ...


class NumericalService(Protocol):
    def weighted_sum(self, values: Sequence[float], weights: Sequence[float]) -> float: ...


class MetricsService(Protocol):
    def increment(self, name: str, *, labels: Mapping[str, str] | None = None) -> None: ...

    def observe(
        self, name: str, value: float, *, labels: Mapping[str, str] | None = None
    ) -> None: ...


class AsyncChangeStream(Protocol):
    def __aiter__(self) -> AsyncIterator[SourceChangeEvent]: ...
