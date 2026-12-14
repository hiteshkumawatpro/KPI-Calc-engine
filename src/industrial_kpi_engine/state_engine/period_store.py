"""Sparse reporting-period records and historical reads."""

from collections.abc import Generator
from contextlib import closing
from datetime import datetime

from industrial_kpi_engine.models.enums import Granularity
from industrial_kpi_engine.models.state import Dimensions, PeriodState
from industrial_kpi_engine.state_engine.rocksdb_manager import RocksDBManager
from industrial_kpi_engine.state_engine.serialization import (
    StateError,
    dimension_bytes,
    pack_model,
    prefix,
    time_key,
    unpack_model,
)


def _period_prefix(kpi: str, formula: str, dimensions: Dimensions, level: Granularity) -> bytes:
    if level == Granularity.BUCKET:
        raise StateError("Bucket is not a reporting granularity")
    return prefix("period_state", kpi, formula, dimension_bytes(dimensions), level.value)


class PeriodStore:
    def __init__(self, db: RocksDBManager) -> None:
        self._db = db

    def get(
        self,
        kpi: str,
        formula: str,
        dimensions: Dimensions,
        level: Granularity,
        start: datetime,
    ) -> PeriodState | None:
        raw = self._db.get_raw(_period_prefix(kpi, formula, dimensions, level) + time_key(start))
        return unpack_model(raw, PeriodState) if raw is not None else None

    def scan(
        self,
        kpi: str,
        formula: str,
        dimensions: Dimensions,
        level: Granularity,
        start: datetime,
        end: datetime,
    ) -> Generator[PeriodState, None, None]:
        root = _period_prefix(kpi, formula, dimensions, level)
        with closing(self._db.scan_raw(root + time_key(start), root + time_key(end))) as rows:
            for _, raw in rows:
                yield unpack_model(raw, PeriodState)

    def prepare(self, state: PeriodState) -> tuple[bytes, bytes]:
        key = _period_prefix(
            state.kpi_id,
            state.formula_version,
            state.dimensions,
            state.granularity,
        ) + time_key(state.period_start)
        payload = pack_model(state)
        if (previous := self._db.get_raw(key)) is not None and previous != payload:
            existing = unpack_model(previous, PeriodState)
            if (
                state.source_version < existing.source_version
                or state.state_version <= existing.state_version
            ):
                raise StateError("Obsolete or conflicting period state version")
        return key, payload
