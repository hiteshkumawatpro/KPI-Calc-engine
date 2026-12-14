"""Small exact and approximate numerical operations for KPI plugins."""

from collections.abc import Callable, Sequence
from decimal import Decimal, localcontext
from typing import Any, TypeVar

import numpy as np

from industrial_kpi_engine.configuration.models import NumbaConfig
from industrial_kpi_engine.core.exceptions import ComputationError

Number = int | Decimal | float
Scalar = Number | np.integer[Any] | np.floating[Any]
Function = TypeVar("Function", bound=Callable[..., object])


class NumericalUtilities:
    def __init__(self, config: NumbaConfig) -> None:
        self.config = config

    def sum(self, values: Sequence[Scalar]) -> Number:
        if any(isinstance(value, float | np.floating) for value in values):
            if any(isinstance(value, Decimal) for value in values):
                raise ComputationError("Use one numeric representation for decimal calculations")
            return float(np.sum([float(value) for value in values], dtype=np.float64))
        if any(isinstance(value, Decimal) for value in values):
            decimals = [_decimal(value) for value in values]
            if any(not value.is_finite() for value in decimals):
                raise ComputationError("Decimal values must be finite")
            with localcontext() as context:
                context.prec = max(
                    38,
                    max(value.adjusted() for value in decimals)
                    - min(int(value.as_tuple().exponent) for value in decimals)
                    + len(str(len(decimals)))
                    + 2,
                )
                return sum(decimals, Decimal(0))
        return sum(int(value) for value in values)

    def weighted_sum(self, values: Sequence[Scalar], weights: Sequence[Scalar]) -> Number:
        if len(values) != len(weights):
            raise ComputationError("Weighted values and weights must have equal length")
        decimal = any(isinstance(value, Decimal) for items in (values, weights) for value in items)
        approximate = any(
            isinstance(value, float | np.floating) for items in (values, weights) for value in items
        )
        if approximate:
            if decimal:
                raise ComputationError(
                    "Decimal weighted calculations require exact weights and values"
                )
            return float(
                np.dot([float(value) for value in values], [float(weight) for weight in weights])
            )
        if not decimal:
            return sum(
                int(value) * int(weight) for value, weight in zip(values, weights, strict=True)
            )
        pairs = [
            (_decimal(value), _decimal(weight))
            for value, weight in zip(values, weights, strict=True)
        ]
        if any(not value.is_finite() or not weight.is_finite() for value, weight in pairs):
            raise ComputationError("Weighted decimal values and weights must be finite")
        with localcontext() as context:
            context.prec = max(
                len(value.as_tuple().digits) + len(weight.as_tuple().digits)
                for value, weight in pairs
            )
            return self.sum([value * weight for value, weight in pairs])

    def weighted_average(
        self, values: Sequence[Scalar], weights: Sequence[Scalar]
    ) -> Number | None:
        total = self.weighted_sum(values, weights)
        weight = self.sum(weights)
        if weight == 0:
            return None
        if isinstance(total, float) or isinstance(weight, float):
            return float(total) / float(weight)
        with localcontext() as context:
            context.prec = 38
            return Decimal(total) / Decimal(weight)

    def rolling_sum(self, values: Sequence[Scalar], window: int) -> list[Number]:
        if window < 1:
            raise ValueError("Window must be positive")
        return [self.sum(values[end - window : end]) for end in range(window, len(values) + 1)]

    def njit(self, function: Function) -> Function:
        if not self.config.enabled:
            return function
        from numba import njit  # type: ignore[import-untyped]

        compiled: Function = njit(cache=True, fastmath=self.config.fastmath)(function)
        return compiled


def _decimal(value: Scalar) -> Decimal:
    return value if isinstance(value, Decimal) else Decimal(int(value))
