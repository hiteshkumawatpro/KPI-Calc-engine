from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from industrial_kpi_engine.models.change import SourceChangeEvent
from industrial_kpi_engine.models.enums import DependencyType, OperationType, ResultDataType
from industrial_kpi_engine.models.kpi import KPIDefinition, SourceDependency
from industrial_kpi_engine.models.state import TimeBucketState


def source() -> SourceDependency:
    return SourceDependency(
        source_id="source",
        schema_name="dbo",
        table_name="events",
        relevant_columns=frozenset({"occurred_at", "value"}),
        event_time_column="occurred_at",
    )


def test_event_time_must_be_relevant() -> None:
    with pytest.raises(ValidationError, match="event_time_column"):
        SourceDependency(
            source_id="source",
            schema_name="dbo",
            table_name="events",
            relevant_columns=frozenset({"value"}),
            event_time_column="occurred_at",
        )


def test_finite_window_requires_declared_window() -> None:
    with pytest.raises(ValidationError, match="lookback or lookahead"):
        KPIDefinition(
            kpi_id="quality.rolling",
            name="Rolling quality",
            description="test",
            category="quality",
            formula_version="1",
            source_dependencies=(source(),),
            result_type=ResultDataType.FLOAT,
            dependency_type=DependencyType.FINITE_WINDOW,
        )


def test_timezone_aware_ordered_bucket_is_required() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    state = TimeBucketState(
        kpi_id="production.total",
        formula_version="1",
        dimension_key="plant=1",
        bucket_start=start,
        bucket_end=start + timedelta(minutes=15),
        aggregation_state={"sum": 10},
        source_version=1,
        state_version=1,
        last_calculated_at=start + timedelta(minutes=16),
    )
    assert state.bucket_end > state.bucket_start

    with pytest.raises(ValidationError, match="timezone-aware"):
        TimeBucketState(
            kpi_id="production.total",
            formula_version="1",
            dimension_key="plant=1",
            bucket_start=datetime(2026, 1, 1),
            bucket_end=datetime(2026, 1, 2),
            aggregation_state={"sum": 10},
            source_version=1,
            state_version=1,
            last_calculated_at=datetime(2026, 1, 2),
        )


def test_cdc_update_requires_both_row_images() -> None:
    with pytest.raises(ValidationError, match="old_row and new_row"):
        SourceChangeEvent(
            source_system_id="source",
            source_database="production",
            source_schema="dbo",
            source_table="events",
            capture_instance="dbo_events",
            key={"id": 10},
            operation=OperationType.UPDATE,
            new_row={"id": 10, "value": 80},
            cdc_lsn=b"\x00\x01",
            change_identity="source:0001:10",
            staging_version=2,
        )
