"""Dependency-injected context exposed to trusted KPI plugins."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from json import dumps
from typing import TYPE_CHECKING, Any

from structlog.typing import FilteringBoundLogger

from industrial_kpi_engine.core.services import (
    CalendarService,
    ChangeJournal,
    HistoricalStateReader,
    MetricsService,
    PersistentCustomCache,
    QueryExecutor,
)
from industrial_kpi_engine.models.common import KPIValue
from industrial_kpi_engine.models.enums import DataQualityStatus, Granularity, ValuePresence
from industrial_kpi_engine.models.kpi import KPIDefinition
from industrial_kpi_engine.models.state import Dimensions, TimeBucketState

if TYPE_CHECKING:
    from industrial_kpi_engine.computation.numerical import NumericalUtilities


@dataclass(frozen=True, slots=True)
class KPIOutput:
    plant_id: str
    value: KPIValue = None
    dimensions: dict[str, str] = field(default_factory=dict)
    state: dict[str, Any] = field(default_factory=dict)
    outgoing_state: dict[str, Any] | None = None
    presence: ValuePresence | None = None
    quality: DataQualityStatus = DataQualityStatus.VALID


def series_id(plant_id: str, dimensions: Mapping[str, str]) -> str:
    return dumps((plant_id, dict(dimensions)), sort_keys=True, separators=(",", ":"))


@dataclass(frozen=True, slots=True)
class BucketHistory:
    _lookup: Callable[[datetime, Dimensions, str | None], TimeBucketState | None]

    def get(
        self, bucket: datetime, dimensions: Dimensions = "", *, plant_id: str | None = None
    ) -> TimeBucketState | None:
        return self._lookup(bucket, dimensions, plant_id)


@dataclass(frozen=True, slots=True)
class KPICalculationContext:
    definition: KPIDefinition
    bucket_start: datetime
    bucket_end: datetime
    calculated_at: datetime
    staging_version: int
    previous_state: dict[str, Any] | None
    historical_states: HistoricalStateReader
    query_executor: QueryExecutor
    cache: PersistentCustomCache
    change_journal: ChangeJournal | None
    calendar: CalendarService
    numerical: NumericalUtilities | None
    logger: FilteringBoundLogger
    metrics: MetricsService | None
    persistent_cache: PersistentCustomCache | None = None
    cached_query_executor: QueryExecutor | None = None
    bucket_history: BucketHistory | None = None
    config: Mapping[str, Any] = field(default_factory=dict)
    granularity: Granularity = Granularity.BUCKET

    def __post_init__(self) -> None:
        for value in (self.bucket_start, self.bucket_end, self.calculated_at):
            if value.utcoffset() is None:
                raise ValueError("calculation timestamps must be timezone-aware")
        if self.bucket_start.astimezone(UTC) >= self.bucket_end.astimezone(UTC):
            raise ValueError("bucket_start must precede bucket_end")
        if self.staging_version < 1:
            raise ValueError("staging_version must be positive")

    @property
    def start(self) -> datetime:
        return self.bucket_start

    @property
    def end(self) -> datetime:
        return self.bucket_end

    @property
    def as_of(self) -> datetime:
        return self.calculated_at

    @property
    def source_version(self) -> int:
        return self.staging_version

    @property
    def history(self) -> BucketHistory:
        if self.bucket_history is None:
            return BucketHistory(
                lambda at, dims, _plant: self.historical_states.get(
                    self.definition.kpi_id,
                    dims if isinstance(dims, str) else dumps(dims, sort_keys=True),
                    at,
                )
            )
        return self.bucket_history

    def sql(self, query: str, params: Mapping[str, Any] | None = None) -> list[Mapping[str, Any]]:
        return list(self.query_executor.execute(query, params or {}))

    def cached_sql(
        self, query: str, params: Mapping[str, Any] | None = None
    ) -> list[Mapping[str, Any]]:
        return list(
            (self.cached_query_executor or self.query_executor).execute(query, params or {})
        )

    def state_for(self, plant_id: str, dimensions: Mapping[str, str] | None = None) -> Any:
        return (self.previous_state or {}).get(series_id(plant_id, dimensions or {}))
