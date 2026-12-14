"""Versioned result format for Kafka and downstream sinks."""

from base64 import b64decode, b64encode
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from json import dumps
from typing import Literal, Self

from pydantic import AwareDatetime, Field, PositiveInt, field_validator, model_validator

from industrial_kpi_engine.bucket_engine.calendar import ProductionCalendar
from industrial_kpi_engine.core.exceptions import KPIEngineError
from industrial_kpi_engine.models.common import ContractModel, TabularValue
from industrial_kpi_engine.models.enums import (
    DataQualityStatus,
    Granularity,
    ResultDataType,
    ValuePresence,
)
from industrial_kpi_engine.models.state import OutboxRecord
from industrial_kpi_engine.state_engine.serialization import pack_value
from industrial_kpi_engine.state_engine.state_store import StateStore


class OutputError(KPIEngineError):
    """A durable output could not be delivered or decoded."""


class PublishedResult(ContractModel):
    schema_version: Literal[1] = 1
    event_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    kpi_id: str
    formula_version: str
    plant_id: str
    dimensions: dict[str, str]
    granularity: Granularity
    period_id: str
    period_start: AwareDatetime
    period_end: AwareDatetime
    result_type: ResultDataType
    result_value: str  # Base64 of the versioned typed state codec, including explicit null.
    result_status: ValuePresence
    quality: DataQualityStatus
    staging_version: PositiveInt
    result_version: PositiveInt = Field(lt=1 << 64)
    calculated_at: AwareDatetime
    data_before: AwareDatetime | None = None
    category: str | None = None
    status: str | None = None
    production_date: date | None = None
    shift_name: str | None = None
    merge_strategy: str | None = None
    attribution: str | None = None
    calendar_month: str | None = None
    calendar_year: str | None = None
    stable_before: AwareDatetime | None = None
    aggregation_state: str | None = None  # Same typed codec as result_value.
    commit_id: str | None = None

    @field_validator("result_value")
    @classmethod
    def validate_value_encoding(cls, value: str) -> str:
        b64decode(value, validate=True)
        return value

    @model_validator(mode="after")
    def ordered(self) -> Self:
        start, end = self.period_start.astimezone(UTC), self.period_end.astimezone(UTC)
        if end <= start:
            raise ValueError("Invalid result period")
        if self.data_before is not None and not start < self.data_before.astimezone(UTC) <= end:
            raise ValueError("Result data cutoff must be within its period")
        return self

    @property
    def key(self) -> bytes:
        series = (self.kpi_id, self.plant_id, self.dimensions, self.granularity, self.period_id)
        return (
            sha256(dumps(series, sort_keys=True, separators=(",", ":")).encode())
            .hexdigest()
            .encode()
        )

    @classmethod
    def from_outbox(
        cls, record: OutboxRecord, state: StateStore, calendar: ProductionCalendar
    ) -> Self:
        result = record.result
        start, end = result.period_start, result.period_end
        if start is None or end is None:
            start, end = _legacy_period(record, state, calendar)
        value = result.result_value
        if isinstance(value, TabularValue):
            value = value.model_dump(mode="python", round_trip=True)
        metadata = result.execution_metadata
        fields = {name: item for name, item in metadata.items() if isinstance(item, str)}
        data_before = fields.get("data_before")
        return cls(
            event_id=record.event_id,
            kpi_id=result.kpi_id,
            formula_version=result.formula_version,
            plant_id=result.plant_id,
            dimensions=result.dimension_values,
            granularity=result.granularity,
            period_id=result.period_id,
            period_start=start,
            period_end=end,
            result_type=result.result_data_type,
            result_value=b64encode(pack_value(value)).decode(),
            result_status=result.value_presence,
            quality=result.data_quality_status,
            staging_version=result.source_staging_version,
            result_version=result.result_version,
            calculated_at=result.calculated_at,
            data_before=datetime.fromisoformat(data_before)
            if isinstance(data_before, str)
            else None,
            category=fields.get("category"),
            status=fields.get("status"),
            production_date=date.fromisoformat(fields["production_date"])
            if "production_date" in fields
            else None,
            shift_name=fields.get("shift_name"),
            merge_strategy=fields.get("merge_strategy"),
            attribution=fields.get("attribution"),
            calendar_month=fields.get("calendar_month"),
            calendar_year=fields.get("calendar_year"),
            stable_before=datetime.fromisoformat(fields["stable_before"])
            if "stable_before" in fields
            else None,
            aggregation_state=b64encode(pack_value(result.computation_state)).decode()
            if metadata.get("category")
            else None,
            commit_id=record.commit_id if metadata.get("category") else None,
        )


def _legacy_period(
    record: OutboxRecord, state: StateStore, calendar: ProductionCalendar
) -> tuple[datetime, datetime]:
    result = record.result
    dims = {**result.dimension_values, "_kpi_plant": result.plant_id}
    if result.granularity == Granularity.BUCKET:
        row = state.get_bucket(
            result.kpi_id,
            dims,
            datetime.fromisoformat(result.period_id),
            formula_version=result.formula_version,
            include_invalid=True,
        )
        if row is not None:
            return row.bucket_start, row.bucket_end
    else:
        day = date.fromisoformat(
            {
                Granularity.MONTH: f"{result.period_id}-01",
                Granularity.YEAR: f"{result.period_id}-01-01",
            }.get(result.granularity, result.period_id[:10])
        )
        start = calendar.day_boundary(day)
        if result.granularity == Granularity.SHIFT:
            for shift_start in calendar.boundaries(
                start, calendar.day_boundary(day + timedelta(days=1))
            ):
                if calendar.periods_at(shift_start)[0].id == result.period_id:
                    start = shift_start
                    break
        period = state.get_period(
            result.kpi_id,
            dims,
            result.granularity,
            start,
            formula_version=result.formula_version,
            include_invalid=True,
        )
        if period is not None and period.period_id == result.period_id:
            return period.period_start, period.period_end
    raise OutputError(f"Cannot recover period bounds for legacy outbox event {record.event_id}")
