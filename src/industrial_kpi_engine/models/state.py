"""Persistent time-bucket state contract."""

from datetime import UTC, timedelta
from typing import Any, Literal, TypeAlias

from pydantic import AwareDatetime, Field, PositiveInt, model_validator

from industrial_kpi_engine.models.common import ContractModel, KPIValue, TabularValue
from industrial_kpi_engine.models.enums import Granularity
from industrial_kpi_engine.models.kpi import KPIResult

Dimensions: TypeAlias = dict[str, str] | str


class _SeriesState(ContractModel):
    kpi_id: str = Field(min_length=1)
    formula_version: str = Field(min_length=1)
    dimension_key: str = ""
    dimension_values: dict[str, str] | None = None
    displayed_value: KPIValue | timedelta | bytes = None
    aggregation_state: dict[str, Any]
    incoming_state: dict[str, Any] | None = None
    outgoing_state: dict[str, Any] | None = None
    source_version: PositiveInt
    state_version: PositiveInt
    dirty: bool = False
    last_calculated_at: AwareDatetime
    validity: Literal["valid", "stale", "invalid"] = "valid"

    @property
    def dimensions(self) -> Dimensions:
        if self.dimension_values is not None:
            return self.dimension_values
        return self.dimension_key or {}

    @model_validator(mode="after")
    def single_dimension_identity(self) -> "_SeriesState":
        if self.dimension_values is not None and self.dimension_key:
            raise ValueError("Use dimension_values or a legacy dimension_key")
        return self


class TimeBucketState(_SeriesState):
    bucket_start: AwareDatetime
    bucket_end: AwareDatetime

    @model_validator(mode="after")
    def ordered_bucket(self) -> "TimeBucketState":
        if self.bucket_start.astimezone(UTC) >= self.bucket_end.astimezone(UTC):
            raise ValueError("bucket_start must precede bucket_end")
        return self


class PeriodState(_SeriesState):
    granularity: Granularity
    period_id: str = Field(min_length=1)
    period_start: AwareDatetime
    period_end: AwareDatetime

    @model_validator(mode="before")
    @classmethod
    def restore_sql_table(cls, data: Any) -> Any:
        if isinstance(data, dict) and isinstance(data.get("displayed_value"), dict):
            aggregation = data.get("aggregation_state")
            if (
                isinstance(aggregation, dict)
                and isinstance(aggregation.get("metadata"), dict)
                and aggregation["metadata"].get("category") == data.get("dimension_key")
            ):
                return {
                    **data,
                    "displayed_value": TabularValue.model_validate(data["displayed_value"]),
                }
        return data

    @model_validator(mode="after")
    def reporting_period(self) -> "PeriodState":
        if self.granularity == Granularity.BUCKET:
            raise ValueError("Use a reporting granularity for period state")
        if self.period_start.astimezone(UTC) >= self.period_end.astimezone(UTC):
            raise ValueError("period_start must precede period_end")
        return self


class BucketReference(ContractModel):
    dimensions: Dimensions = ""
    bucket_start: AwareDatetime


class DirtyBucket(BucketReference):
    source_version: PositiveInt
    reason: str = Field(min_length=1)


class KPICheckpoint(ContractModel):
    kpi_id: str = Field(min_length=1)
    formula_version: str = Field(min_length=1)
    source_version: PositiveInt
    result_version: PositiveInt
    commit_id: str
    committed_at: AwareDatetime


class OutboxRecord(ContractModel):
    event_id: str
    commit_id: str
    created_at: AwareDatetime
    result: KPIResult


class KPIStateCommit(ContractModel):
    kpi_id: str = Field(min_length=1)
    formula_version: str = Field(min_length=1)
    expected_result_version: int = Field(ge=0)
    source_version: PositiveInt
    result_version: PositiveInt
    buckets: tuple[TimeBucketState, ...] = ()
    periods: tuple[PeriodState, ...] = ()
    dirty_to_clear: tuple[BucketReference, ...] = ()
    dirty_to_set: tuple[DirtyBucket, ...] = ()
    outbox: tuple[KPIResult, ...] = ()
    metadata: dict[str, Any] | None = None
    execution: dict[str, Any] | None = None
    activate_formula: bool = False
    no_state_changes: bool = False

    @model_validator(mode="after")
    def require_commit_intent(self) -> "KPIStateCommit":
        changes = any(
            (self.buckets, self.periods, self.dirty_to_clear, self.dirty_to_set, self.outbox)
        )
        if changes == self.no_state_changes:
            raise ValueError("Supply state changes or explicitly declare no_state_changes")
        if self.result_version <= self.expected_result_version:
            raise ValueError("result_version must advance the expected version")
        return self
