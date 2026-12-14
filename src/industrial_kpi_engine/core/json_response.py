"""Encode typed values for JSON clients without losing integer or decimal precision."""

from datetime import date, datetime, time, timedelta
from decimal import Decimal
from json import dumps
from math import isfinite
from pathlib import Path
from typing import Any
from uuid import UUID


def _typed(value: Any) -> str:
    if isinstance(value, datetime | date | time):
        return value.isoformat()
    if isinstance(value, Decimal | timedelta | UUID | Path):
        return str(value)
    if isinstance(value, bytes):
        return value.hex()
    raise TypeError("Unsupported JSON value")


def _portable(value: Any) -> Any:
    if type(value) is int and abs(value) > 2**53 - 1:
        return str(value)
    if type(value) is float and not isfinite(value):
        return str(value)
    if isinstance(value, dict):
        return {key: _portable(part) for key, part in value.items()}
    if isinstance(value, tuple | list):
        return [_portable(part) for part in value]
    return value


def json_response(value: Any) -> bytes:
    return dumps(_portable(value), default=_typed, ensure_ascii=False, allow_nan=False).encode("utf-8")
