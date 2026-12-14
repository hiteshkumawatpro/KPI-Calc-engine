"""KPI definitions, source dependencies, results and state contracts."""

from datetime import UTC, datetime, timedelta
from typing import Any

from pydantic import AwareDatetime, Field, JsonValue, PositiveInt, field_validator, model_validator

from industrial_kpi_engine.models.common import ContractModel, KPIValue, TabularValue
from industrial_kpi_engine.models.enums import (
    AccuracyPolicy,
    DataQualityStatus,
    DependencyType,
    Granularity,
    ResultDataType,
    RollupKind,
    ValuePresence,
)


class SourceDependency(ContractModel):
    source_id: str = Field(min_length=1)
    schema_name: str = Field(min_length=1)
    table_name: str = Field(min_length=1)
    relevant_columns: frozenset[str] = Field(min_length=1)
    database: str | None = None
    event_time_column: str | None = Field(default=None, min_length=1)

    @model_validator(mode="after")
    def event_time_is_relevant(self) -> "SourceDependency":
        if (
            self.event_time_column is not None
            and self.event_time_column not in self.relevant_columns
        ):
            raise ValueError("event_time_column must be included in relevant_columns")
        return self


class CachePolicy(ContractModel):
    enabled: bool = True
    allow_shared_intermediates: bool = True
    maximum_age_seconds: PositiveInt | None = None


class KPIDefinition(ContractModel):
    kpi_id: str = Field(pattern=r"^[a-z][a-z0-9_.-]{2,127}$")
    name: str = Field(min_length=1, max_length=200)
    description: str = Field(min_length=1)
    category: str = Field(min_length=1)
    formula_version: str = Field(pattern=r"^[A-Za-z0-9_.-]+$")
    enabled: bool = True
    source_dependencies: tuple[SourceDependency, ...] = ()
    output_dimensions: tuple[str, ...] = ()
    result_type: ResultDataType
    bucket_minutes: PositiveInt = 15
    refresh_interval_seconds: PositiveInt = 60
    dependency_type: DependencyType = DependencyType.INDEPENDENT
    lookback: timedelta = timedelta(0)
    lookahead: timedelta = timedelta(0)
    rollup_strategy: RollupKind = RollupKind.DIRECT
    timeout_seconds: PositiveInt = 60
    accuracy_policy: AccuracyPolicy = AccuracyPolicy.EXACT
    cache_policy: CachePolicy = CachePolicy()
    configuration_overrides: dict[str, JsonValue] = Field(default_factory=dict)

    @field_validator("bucket_minutes")
    @classmethod
    def validate_bucket_minutes(cls, value: int) -> int:
        if value > 1440:
            raise ValueError("bucket_minutes cannot exceed one day")
        return value

    @model_validator(mode="after")
    def validate_dependency_window(self) -> "KPIDefinition":
        if self.enabled and not self.source_dependencies:
            raise ValueError("Enabled KPIs require source dependencies")
        if self.lookback < timedelta(0) or self.lookahead < timedelta(0):
            raise ValueError("lookback and lookahead cannot be negative")
        if self.dependency_type == DependencyType.FINITE_WINDOW and not (
            self.lookback or self.lookahead
        ):
            raise ValueError("finite_window KPIs require a lookback or lookahead")
        return self


class KPIResult(ContractModel):
    kpi_id: str
    formula_version: str
    plant_id: str
    dimension_values: dict[str, str] = Field(default_factory=dict)
    period_id: str
    period_start: AwareDatetime | None = None
    period_end: AwareDatetime | None = None
    granularity: Granularity
    value_presence: ValuePresence
    result_value: KPIValue = None
    result_data_type: ResultDataType
    computation_state: dict[str, Any] = Field(default_factory=dict)
    source_staging_version: PositiveInt
    calculated_at: datetime
    result_version: PositiveInt
    data_quality_status: DataQualityStatus
    execution_metadata: dict[str, JsonValue] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def restore_table(cls, data: Any) -> Any:
        if (
            isinstance(data, dict)
            and data.get("result_data_type") == ResultDataType.TABLE
            and isinstance(data.get("result_value"), dict)
        ):
            return {**data, "result_value": TabularValue.model_validate(data["result_value"])}
        return data

    @model_validator(mode="after")
    def validate_presence(self) -> "KPIResult":
        if (self.period_start is None) != (self.period_end is None) or (
            self.period_start is not None
            and self.period_end is not None
            and self.period_start.astimezone(UTC) >= self.period_end.astimezone(UTC)
        ):
            raise ValueError("Both ordered period boundaries are required when either is supplied")
        if self.value_presence == ValuePresence.VALUE and self.result_value is None:
            raise ValueError("value presence requires a non-null result_value")
        if (
            self.value_presence in {ValuePresence.MISSING, ValuePresence.NULL, ValuePresence.FAILED}
            and self.result_value is not None
        ):
            raise ValueError(f"{self.value_presence.value} result must not carry result_value")
        return self
