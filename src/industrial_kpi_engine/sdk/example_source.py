"""Configuration helpers shared by the standalone example KPIs."""

from collections.abc import Mapping
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from industrial_kpi_engine.core.exceptions import ComputationError, ConfigurationError
from industrial_kpi_engine.ingestion.duckdb_manager import identifier
from industrial_kpi_engine.models.kpi import KPIDefinition, SourceDependency
from industrial_kpi_engine.sdk.context import KPICalculationContext


def configured(
    definition: KPIDefinition,
    settings: Mapping[str, Any],
    *columns: str,
) -> KPIDefinition:
    required = ("source_id", "database", "schema", "table", "event_time", "plant_id", *columns)
    for item in required:
        if not isinstance(settings.get(item), str) or not settings[item].strip():
            raise ConfigurationError(f"{definition.kpi_id} requires kpi_overrides.{item}")
    dependency = SourceDependency(
        source_id=settings["source_id"],
        database=settings["database"],
        schema_name=settings["schema"],
        table_name=settings["table"],
        event_time_column=settings["event_time"],
        relevant_columns=frozenset(settings[name] for name in ("event_time", *columns)),
    )
    return definition.model_copy(update={"source_dependencies": (dependency,)})


def query_scope(ctx: KPICalculationContext) -> tuple[str, str, dict[str, Any]]:
    dependency = ctx.definition.source_dependencies[0]
    if dependency.database is None or dependency.event_time_column is None:
        raise ConfigurationError("Example requires a database and event-time mapping")
    table = ".".join(
        map(identifier, (dependency.database, dependency.schema_name, dependency.table_name))
    )
    event = identifier(dependency.event_time_column)
    zone = ZoneInfo(ctx.config.get("event_timezone", ctx.config["_calendar_timezone"]))
    start = ctx.start.astimezone(zone)
    end = ctx.end.astimezone(zone)
    if not ctx.config.get("event_is_zoned", False):
        if start.utcoffset() != end.utcoffset() or any(
            value.replace(fold=0).utcoffset() != value.replace(fold=1).utcoffset()
            for value in (start, end)
        ):
            raise ComputationError("Example requires zoned event data for this clock transition")
        start, end = start.replace(tzinfo=None), end.replace(tzinfo=None)
    return table, event, {"start": start, "end": end}


def exact_decimal(value: Any) -> Decimal:
    if isinstance(value, Decimal) and value.is_finite():
        return value
    if type(value) is int:
        return Decimal(value)
    raise ComputationError("Example measure requires an exact finite integer or decimal")
