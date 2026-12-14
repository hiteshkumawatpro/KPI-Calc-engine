"""Shared constrained values used by data contracts."""

from enum import StrEnum


class DependencyType(StrEnum):
    INDEPENDENT = "independent"
    FINITE_WINDOW = "finite_window"
    SEQUENTIAL = "sequential"
    GLOBAL_CUSTOM = "global_custom"


class ResultDataType(StrEnum):
    INTEGER = "integer"
    DECIMAL = "decimal"
    FLOAT = "float"
    BOOLEAN = "boolean"
    STRING = "string"
    DATETIME = "datetime"
    DURATION = "duration"
    JSON = "json"
    ARRAY = "array"
    RECORD = "record"
    TABLE = "table"


class Granularity(StrEnum):
    BUCKET = "bucket"
    SHIFT = "shift"
    DAY = "day"
    MONTH = "month"
    YEAR = "year"


class RollupKind(StrEnum):
    DIRECT = "direct"
    SUM = "sum"
    MERGE_STATE = "merge_state"
    CUSTOM = "custom"
    COUNT = "count"
    AVG = "avg"
    MIN = "min"
    MAX = "max"
    RATIO = "ratio"
    FIRST = "first"
    LAST = "last"
    CLOSING = "closing_balance"


class AccuracyPolicy(StrEnum):
    EXACT = "exact"
    APPROXIMATE = "approximate"


class OperationType(StrEnum):
    INSERT = "insert"
    UPDATE = "update"
    DELETE = "delete"


class DataQualityStatus(StrEnum):
    VALID = "valid"
    DEGRADED = "degraded"
    INVALID = "invalid"
    FAILED = "failed"


class ValuePresence(StrEnum):
    VALUE = "value"
    NULL = "null"
    MISSING = "missing"
    EMPTY = "empty"
    FAILED = "failed"
