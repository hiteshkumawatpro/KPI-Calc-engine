"""Sparse reporting-period records and historical reads."""

from collections.abc import Generator, Sequence
from contextlib import closing
from datetime import UTC, date, datetime, time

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

VARIABLE_SHIFT = "variable_shift"


def scheduled_shift_date(period_id: str) -> date | None:
    category, _, identity = period_id.partition("/")
    day, _, shift_id = identity.partition("/")
    if category != "variable" or not shift_id:
        return None
    try:
        return date.fromisoformat(day)
    except ValueError:
        return None


def saved_shift_bounds(first: date, last: date) -> tuple[datetime, datetime]:
    """Cover the selected production dates under any previous local calendar."""
    # A shift can start on its production date or the following local calendar day.
    lower = date.fromordinal(max(date.min.toordinal(), first.toordinal() - 1))
    upper = date.fromordinal(min(date.max.toordinal(), last.toordinal() + 3))
    return datetime.combine(lower, time.min, UTC), datetime.combine(upper, time.min, UTC)


def _period_prefix(kpi: str, formula: str, dimensions: Dimensions, level: Granularity) -> bytes:
    if level == Granularity.BUCKET:
        raise StateError("Bucket is not a reporting granularity")
    return prefix("period_state", kpi, formula, dimension_bytes(dimensions), level.value)


def period_series(state: PeriodState) -> bytes:
    return _period_prefix(state.kpi_id, state.formula_version, state.dimensions, state.granularity)


def _shift_date(state: PeriodState) -> date | None:
    if state.dimensions == VARIABLE_SHIFT and state.granularity == Granularity.SHIFT:
        return scheduled_shift_date(state.period_id)
    return None


def _period_key(state: PeriodState) -> bytes:
    key = period_series(state) + time_key(state.period_start)
    if _shift_date(state) is not None:
        # Keep time-ordered reads while allowing distinct shifts at the same start.
        key += state.period_id.encode("utf-8")
    return key


def _check_version(state: PeriodState, existing: PeriodState) -> None:
    if (
        state.source_version < existing.source_version
        or state.state_version <= existing.state_version
    ):
        raise StateError("Obsolete or conflicting period state version")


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
        *,
        period_id: str | None = None,
    ) -> PeriodState | None:
        key = _period_prefix(kpi, formula, dimensions, level) + time_key(start)
        if dimensions == VARIABLE_SHIFT and level == Granularity.SHIFT:
            if period_id is None:
                with closing(self._db.scan_raw(key, key_prefix=key)) as rows:
                    row = next(rows, None)
                return unpack_model(row[1], PeriodState) if row is not None else None
            if raw := self._db.get_raw(key + period_id.encode("utf-8")):
                return unpack_model(raw, PeriodState)
        raw = self._db.get_raw(key)
        if raw is None:
            return None
        state = unpack_model(raw, PeriodState)
        return state if period_id in (None, state.period_id) else None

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
        key = _period_key(state)
        payload = pack_model(state)
        if (previous := self._db.get_raw(key)) is not None and previous != payload:
            _check_version(state, unpack_model(previous, PeriodState))
        return key, payload

    def superseded_shifts(self, periods: Sequence[PeriodState]) -> Generator[bytes, None, None]:
        """Find prior keys only for the logical shifts being written in this commit."""
        replacements: dict[str, tuple[PeriodState, bytes]] = {}
        days: list[date] = []
        for state in periods:
            day = _shift_date(state)
            if day is None:
                continue
            if state.period_id in replacements:
                raise StateError("A KPI commit contains two results for the same production shift")
            replacements[state.period_id] = state, _period_key(state)
            days.append(day)
        if not days:
            return
        root = period_series(next(iter(replacements.values()))[0])
        lower, upper = saved_shift_bounds(min(days), max(days))
        with closing(self._db.scan_raw(root + time_key(lower), root + time_key(upper))) as rows:
            for key, raw in rows:
                suffix = key[len(root) + 8:]
                existing = None if suffix else unpack_model(raw, PeriodState)
                period_id = existing.period_id if existing is not None else suffix.decode("utf-8")
                replacement = replacements.get(period_id)
                if replacement is None or replacement[1] == key:
                    continue
                existing = existing or unpack_model(raw, PeriodState)
                if replacement[0] != existing:
                    _check_version(replacement[0], existing)
                yield key
