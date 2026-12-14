"""V1 rollups over explicit mergeable state."""

from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal, localcontext
from math import fsum, isfinite
from typing import Any

from industrial_kpi_engine.core.exceptions import ComputationError
from industrial_kpi_engine.models.enums import (
    AccuracyPolicy,
    DataQualityStatus,
    Granularity,
    ResultDataType,
    RollupKind,
)
from industrial_kpi_engine.models.kpi import KPIDefinition
from industrial_kpi_engine.sdk.context import KPIOutput
from industrial_kpi_engine.sdk.plugin import KPIPlugin
from industrial_kpi_engine.state_engine.serialization import pack_value


def merge(
    definition: KPIDefinition,
    plugin: KPIPlugin,
    level: Granularity,
    outputs: Sequence[KPIOutput],
) -> KPIOutput:
    result = _merge(definition, plugin, level, outputs)
    if result.quality == DataQualityStatus.VALID and any(
        output.quality == DataQualityStatus.DEGRADED for output in outputs
    ):
        return replace(result, quality=DataQualityStatus.DEGRADED)
    return result


def _merge(
    definition: KPIDefinition,
    plugin: KPIPlugin,
    level: Granularity,
    outputs: Sequence[KPIOutput],
) -> KPIOutput:
    first = outputs[0]
    kind = definition.rollup_strategy
    states = [output.state for output in outputs]
    if kind in {RollupKind.CUSTOM, RollupKind.MERGE_STATE}:
        custom = getattr(plugin, "rollup", None)
        if not callable(custom):
            raise ComputationError("The selected rollup requires plugin.rollup(level, outputs)")
        result = custom(level, outputs)
        if not isinstance(result, KPIOutput) or (result.plant_id, result.dimensions) != (
            first.plant_id,
            first.dimensions,
        ):
            raise ComputationError("Custom rollup must return the same series as a KPIOutput")
        return result
    if kind in {RollupKind.FIRST, RollupKind.LAST}:

        def order(state: dict[str, Any]) -> tuple[datetime, bytes]:
            stamp = state["timestamp"]
            if not isinstance(stamp, datetime):
                raise ComputationError("First/last rollup requires a datetime timestamp")
            normalized = (
                stamp.astimezone(UTC).replace(tzinfo=None)
                if stamp.utcoffset() is not None
                else stamp
            )
            return normalized, pack_value(state.get("tie"))

        selected = (min if kind == RollupKind.FIRST else max)(states, key=order)
        return KPIOutput(first.plant_id, selected["value"], first.dimensions, selected)
    if kind == RollupKind.CLOSING:
        selected = states[-1]
        return KPIOutput(first.plant_id, selected["closing"], first.dimensions, selected)
    if kind in {RollupKind.MIN, RollupKind.MAX}:
        field = kind.value
        top = (min if kind == RollupKind.MIN else max)(state[field] for state in states)
        return KPIOutput(first.plant_id, top, first.dimensions, {field: top})
    fields = {
        RollupKind.SUM: ("sum",),
        RollupKind.COUNT: ("count",),
        RollupKind.AVG: ("sum", "count"),
        RollupKind.RATIO: ("numerator", "denominator"),
    }.get(kind)
    if fields is None:
        raise ComputationError("A direct rollup must execute the period query")
    totals = {}
    for field in fields:
        numbers = [state[field] for state in states]
        if field == "count" and any(type(value) is not int or value < 0 for value in numbers):
            raise ComputationError("Rollup counts must be nonnegative integers")
        totals[field] = _total(numbers, definition.accuracy_policy)
    numerator = totals[fields[0]]
    value: int | Decimal | float | None = numerator
    if len(fields) == 2:
        denominator = totals[fields[1]]
        if denominator == 0:
            value = None
        elif isinstance(numerator, float) or isinstance(denominator, float):
            value = float(numerator) / float(denominator)
        else:
            with localcontext() as context:
                context.prec = 38
                value = Decimal(numerator) / Decimal(denominator)
    if value is not None and definition.result_type == ResultDataType.DECIMAL:
        if isinstance(value, float) and definition.accuracy_policy == AccuracyPolicy.EXACT:
            raise ComputationError("An exact decimal rollup cannot use floating-point values")
        value = Decimal(str(value))
    elif value is not None and definition.result_type == ResultDataType.FLOAT:
        value = float(value)
    return KPIOutput(first.plant_id, value, first.dimensions, totals)


def _total(values: list[Any], policy: AccuracyPolicy) -> int | Decimal | float:
    if all(type(value) is int for value in values):
        return sum(int(value) for value in values)
    if any(type(value) is float for value in values):
        if policy != AccuracyPolicy.APPROXIMATE or any(
            type(value) not in {int, float} or not isfinite(value) for value in values
        ):
            raise ComputationError("Floating-point rollups require an explicit approximate policy")
        return fsum(values)
    if any(
        not (type(value) is int or (isinstance(value, Decimal) and value.is_finite()))
        for value in values
    ):
        raise ComputationError("Mergeable totals must be exact finite decimal or integer values")
    decimals = [Decimal(value) for value in values]
    with localcontext() as context:
        scale = min(int(value.as_tuple().exponent) for value in decimals)
        context.prec = max(
            38, max(value.adjusted() for value in decimals) - scale + len(str(len(values))) + 2
        )
        return sum(decimals, Decimal(0))
