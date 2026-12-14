"""Common model primitives with deterministic serialization."""

from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any, TypeAlias

from pydantic import BaseModel, ConfigDict, JsonValue, model_validator

Cell: TypeAlias = (
    None
    | bool
    | int
    | float
    | str
    | Decimal
    | datetime
    | date
    | time
    | timedelta
    | bytes
    | list[Any]
    | dict[str, Any]
)


class ContractModel(BaseModel):
    """Strict base for persisted and transported contracts."""

    model_config = ConfigDict(extra="forbid", frozen=True, use_enum_values=False)


class TabularValue(ContractModel):
    columns: tuple[str, ...]
    rows: tuple[tuple[Cell, ...], ...]

    @model_validator(mode="after")
    def rectangular(self) -> "TabularValue":
        if len(set(self.columns)) != len(self.columns) or any(
            len(row) != len(self.columns) for row in self.rows
        ):
            raise ValueError("Tabular values require unique columns and rectangular rows")
        return self


KPIValue: TypeAlias = JsonValue | Decimal | datetime | timedelta | TabularValue


def deterministic_json(model: BaseModel | dict[str, Any]) -> str:
    """Return a stable representation suitable for identities and comparisons."""
    import json

    value = model.model_dump(mode="json") if isinstance(model, BaseModel) else model
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
