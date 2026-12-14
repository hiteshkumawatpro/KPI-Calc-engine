"""Sparse historical bucket records and ordered range reads."""

from collections.abc import Generator
from contextlib import closing
from datetime import datetime

from industrial_kpi_engine.models.state import Dimensions, TimeBucketState
from industrial_kpi_engine.state_engine.rocksdb_manager import RocksDBManager
from industrial_kpi_engine.state_engine.serialization import (
    StateError,
    dimension_bytes,
    pack_model,
    prefix,
    time_key,
    unpack_model,
)


def series_prefix(namespace: str, kpi: str, formula: str, dimensions: Dimensions) -> bytes:
    return prefix(namespace, kpi, formula, dimension_bytes(dimensions))


def bucket_key(kpi: str, formula: str, dimensions: Dimensions, start: datetime) -> bytes:
    return series_prefix("bucket_state", kpi, formula, dimensions) + time_key(start)


def dirty_key(kpi: str, formula: str, dimensions: Dimensions, start: datetime) -> bytes:
    return series_prefix("dirty_bucket", kpi, formula, dimensions) + time_key(start)


class BucketStore:
    def __init__(self, db: RocksDBManager) -> None:
        self._db = db

    def get(
        self,
        kpi: str,
        formula: str,
        dimensions: Dimensions,
        start: datetime,
    ) -> TimeBucketState | None:
        raw = self._db.get_raw(bucket_key(kpi, formula, dimensions, start))
        return unpack_model(raw, TimeBucketState) if raw is not None else None

    def scan(
        self,
        kpi: str,
        formula: str,
        dimensions: Dimensions,
        start: datetime,
        end: datetime,
    ) -> Generator[TimeBucketState, None, None]:
        root = series_prefix("bucket_state", kpi, formula, dimensions)
        with closing(self._db.scan_raw(root + time_key(start), root + time_key(end))) as rows:
            for _, raw in rows:
                yield unpack_model(raw, TimeBucketState)

    def prepare(self, state: TimeBucketState) -> tuple[bytes, bytes]:
        key = bucket_key(state.kpi_id, state.formula_version, state.dimensions, state.bucket_start)
        payload = pack_model(state)
        if (previous := self._db.get_raw(key)) is not None and previous != payload:
            existing = unpack_model(previous, TimeBucketState)
            if (
                state.source_version < existing.source_version
                or state.state_version <= existing.state_version
            ):
                raise StateError("Obsolete or conflicting bucket state version")
        return key, payload
