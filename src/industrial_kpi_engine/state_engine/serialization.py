"""Versioned, deterministic state encoding without executable payloads."""

import base64
import json
import math
import struct
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum, StrEnum
from typing import Any, TypeVar
from zoneinfo import ZoneInfo

import numpy as np
from pydantic import BaseModel, ValidationError

from industrial_kpi_engine.core.exceptions import KPIEngineError

_HEADER = b"KPIS\x01"
_MAX_BYTES = 64 * 1024 * 1024
_MAX_DEPTH = 64
_ARRAY_KINDS = frozenset("biufcmMSU")
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_KEYSPACE = b"kpi\x01/"
_NAMESPACES = frozenset(
    {
        "bucket_state",
        "period_state",
        "custom_cache",
        "kpi_checkpoint",
        "kpi_deletion",
        "kpi_reset",
        "dirty_bucket",
        "kpi_metadata",
        "outbox",
        "execution_state",
        "application",
    }
)


class StateError(KPIEngineError):
    """Persistent state could not be read or changed safely."""


class MissingValue(Enum):
    MISSING = 0


MISSING = MissingValue.MISSING
Model = TypeVar("Model", bound=BaseModel)


def _json(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode()


def pack_value(value: Any) -> bytes:
    try:
        result = _HEADER + _json(_encode(value, 0))
    except (TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise StateError("Value cannot be encoded as persistent state") from exc
    if len(result) > _MAX_BYTES:
        raise StateError("Persistent state value exceeds 64 MiB")
    return result


def unpack_value(payload: bytes) -> Any:
    if len(payload) > _MAX_BYTES or not payload.startswith(_HEADER):
        raise StateError("Unknown or oversized persistent state encoding")
    try:
        return _decode(json.loads(payload[len(_HEADER) :]), 0)
    except (
        TypeError,
        ValueError,
        KeyError,
        IndexError,
        ArithmeticError,
        RecursionError,
        struct.error,
    ):
        raise StateError("Invalid persistent state payload") from None


def _encode(value: Any, depth: int) -> Any:
    if depth > _MAX_DEPTH:
        raise StateError("Persistent state exceeds the nesting limit")
    if value is None:
        return ["null"]
    if type(value) is bool:
        return ["bool", value]
    if type(value) is int:
        return ["int", str(value)]
    if type(value) is float:
        return ["float", struct.pack(">d", value).hex()]
    if type(value) is str or isinstance(value, StrEnum):
        return ["str", str(value)]
    if isinstance(value, Decimal):
        return ["decimal", str(value)]
    if isinstance(value, datetime | time):
        zone = value.tzinfo
        if zone is not None and not isinstance(zone, ZoneInfo | timezone):
            raise StateError("Use an IANA ZoneInfo or fixed-offset timezone for persistent state")
        return [
            "datetime" if isinstance(value, datetime) else "time",
            value.isoformat(),
            zone.key if isinstance(zone, ZoneInfo) else None,
            value.fold,
            value.tzname() if isinstance(zone, timezone) else None,
        ]
    if isinstance(value, date):
        return ["date", value.isoformat()]
    if isinstance(value, timedelta):
        return ["duration", value.days, value.seconds, value.microseconds]
    if isinstance(value, bytes | bytearray | memoryview):
        if len(value) > _MAX_BYTES * 3 // 4:
            raise StateError("Binary state exceeds the encoding limit")
        tag = "bytearray" if isinstance(value, bytearray) else "bytes"
        return [tag, base64.b64encode(value).decode("ascii")]
    if isinstance(value, np.ndarray | np.generic):
        array = np.asarray(value)
        _check_array(array.dtype, array.shape, array.nbytes)
        return [
            "array" if isinstance(value, np.ndarray) else "np_scalar",
            array.dtype.str,
            list(array.shape),
            base64.b64encode(array.tobytes(order="C")).decode("ascii"),
        ]
    if isinstance(value, dict):
        pairs = [[_encode(k, depth + 1), _encode(v, depth + 1)] for k, v in value.items()]
        return ["dict", sorted(pairs, key=_json)]
    if type(value) in {list, tuple, set, frozenset}:
        items = [_encode(item, depth + 1) for item in value]
        if isinstance(value, set | frozenset):
            items.sort(key=_json)
        return [type(value).__name__, items]
    raise StateError(f"Unsupported persistent state type: {type(value).__name__}")


def _decode(node: Any, depth: int) -> Any:
    if depth > _MAX_DEPTH or not isinstance(node, list) or not node:
        raise StateError("Invalid typed value in persistent state")
    tag, *parts = node
    if tag == "null" and not parts:
        return None
    if tag == "bool" and len(parts) == 1 and type(parts[0]) is bool:
        return parts[0]
    if tag == "str" and len(parts) == 1 and isinstance(parts[0], str):
        return parts[0]
    if tag == "int" and len(parts) == 1:
        return int(parts[0])
    if tag == "float" and len(parts) == 1:
        return struct.unpack(">d", bytes.fromhex(parts[0]))[0]
    if tag == "decimal" and len(parts) == 1:
        return Decimal(parts[0])
    if tag == "date" and len(parts) == 1:
        return date.fromisoformat(parts[0])
    if tag == "duration" and len(parts) == 3:
        return timedelta(days=parts[0], seconds=parts[1], microseconds=parts[2])
    if tag in {"datetime", "time"} and len(parts) == 4:
        return _decode_temporal(tag, *parts)
    if tag in {"bytes", "bytearray"} and len(parts) == 1:
        binary = base64.b64decode(parts[0], validate=True)
        return bytearray(binary) if tag == "bytearray" else binary
    if tag in {"array", "np_scalar"} and len(parts) == 3:
        if not isinstance(parts[0], str) or len(parts[0]) > 32:
            raise StateError("Invalid persistent NumPy dtype")
        dtype = np.dtype(parts[0])
        shape = tuple(parts[1])
        buffer = base64.b64decode(parts[2], validate=True)
        _check_array(dtype, shape, len(buffer))
        array = np.frombuffer(buffer, dtype=dtype).reshape(shape).copy()
        if tag == "np_scalar" and shape:
            raise StateError("Persistent NumPy scalar has a non-scalar shape")
        return array[()] if tag == "np_scalar" else array
    if tag == "dict" and len(parts) == 1:
        result = {_decode(k, depth + 1): _decode(v, depth + 1) for k, v in parts[0]}
        if len(result) != len(parts[0]):
            raise StateError("Duplicate dictionary keys in persistent state")
        return result
    if tag in {"list", "tuple", "set", "frozenset"} and len(parts) == 1:
        items = [_decode(item, depth + 1) for item in parts[0]]
        return {"list": list, "tuple": tuple, "set": set, "frozenset": frozenset}[tag](items)
    raise StateError("Unknown typed value in persistent state")


def _decode_temporal(tag: str, iso: str, zone: str | None, fold: int, name: str | None) -> Any:
    value = datetime.fromisoformat(iso) if tag == "datetime" else time.fromisoformat(iso)
    if fold not in {0, 1}:
        raise StateError("Invalid temporal fold in persistent state")
    offset = value.utcoffset()
    if zone is not None:
        value = value.replace(tzinfo=ZoneInfo(zone), fold=fold)
        if value.utcoffset() != offset:
            raise StateError("Stored timezone offset disagrees with current IANA data")
    elif name is not None and offset is not None:
        value = value.replace(tzinfo=timezone(offset, name), fold=fold)
    else:
        value = value.replace(fold=fold)
    return value


def _check_array(dtype: np.dtype[Any], shape: tuple[int, ...], size: int) -> None:
    if (
        dtype.kind not in _ARRAY_KINDS
        or dtype.hasobject
        or dtype.fields is not None
        or dtype.metadata
        or dtype.itemsize < 1
        or len(shape) > 32
        or any(type(n) is not int or n < 0 or n > _MAX_BYTES for n in shape)
        or size > _MAX_BYTES * 3 // 4
        or math.prod(shape) * dtype.itemsize != size
    ):
        raise StateError("Unsupported or invalid NumPy state array")


def prefix(namespace: str, *parts: str | bytes) -> bytes:
    if namespace not in _NAMESPACES:
        raise StateError("Unknown RocksDB namespace")
    output = bytearray(_KEYSPACE + namespace.encode("ascii") + b"/")
    for part in parts:
        data = part.encode("utf-8") if isinstance(part, str) else part
        if not data or len(data) > 16_384:
            raise StateError("Invalid RocksDB key component")
        output.extend(b"s" if isinstance(part, str) else b"b")
        output.extend(len(data).to_bytes(4, "big"))
        output.extend(data)
    return bytes(output)


def dimension_bytes(dimensions: dict[str, str] | str) -> bytes:
    if isinstance(dimensions, str):
        return b"s" + dimensions.encode("utf-8") if dimensions else b"{}"
    if any(not isinstance(k, str) or not isinstance(v, str) for k, v in dimensions.items()):
        raise StateError("Dimension names and values must be strings")
    return json.dumps(dimensions, sort_keys=True, separators=(",", ":")).encode("ascii")


def time_key(value: datetime) -> bytes:
    if value.utcoffset() is None:
        raise StateError("State range boundaries must be timezone-aware")
    delta = value.astimezone(UTC) - _EPOCH
    micros = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    return (micros + (1 << 63)).to_bytes(8, "big")


def pack_model(value: BaseModel) -> bytes:
    return pack_value(value.model_dump(mode="python", round_trip=True))


def unpack_model(payload: bytes, model: type[Model]) -> Model:
    try:
        return model.model_validate(unpack_value(payload))
    except ValidationError:
        raise StateError(f"Stored value does not match {model.__name__}") from None
