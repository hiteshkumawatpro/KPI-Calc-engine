"""Bounded read-only views of saved shift results."""

from collections.abc import Iterable, Mapping
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from functools import lru_cache, partial
from typing import Any

from industrial_kpi_engine.bucket_engine.calendar import ProductionCalendar
from industrial_kpi_engine.core.exceptions import KPIEngineError
from industrial_kpi_engine.models.common import TabularValue
from industrial_kpi_engine.models.enums import Granularity
from industrial_kpi_engine.models.state import PeriodState
from industrial_kpi_engine.state_engine.period_store import (
    VARIABLE_SHIFT,
    saved_shift_bounds,
    scheduled_shift_date,
)
from industrial_kpi_engine.state_engine.serialization import pack_value
from industrial_kpi_engine.state_engine.state_store import StateStore


_MAX_RESULT_ROWS = 1000
_MAX_ROW_BYTES = 4 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class ResultsQuery:
    kpi: str
    first: date
    last: date
    shift: str
    offset: int
    limit: int
    result_version: int | None = None

    @classmethod
    def parse(cls, query: Mapping[str, Any], calendar: ProductionCalendar) -> "ResultsQuery":
        kpi = query.get("kpi")
        if not isinstance(kpi, str) or not 1 <= len(kpi) <= 256 or not kpi.strip():
            raise KPIEngineError("Provide a KPI ID")
        shift = query.get("shift", "all")
        if not isinstance(shift, str) or not shift.strip() or len(shift) > 120:
            raise KPIEngineError("Provide a shift ID, shift name, or all")
        shift = _shift_key(shift)
        if shift == "call":
            shift = "all"
        try:
            if "date" in query:
                if "from" in query or "to" in query:
                    raise ValueError
                first = last = date.fromisoformat(query["date"])
            elif "from" in query or "to" in query:
                first, last = date.fromisoformat(query["from"]), date.fromisoformat(query["to"])
            else:
                first = last = calendar.production_date(datetime.now(calendar.zone))
            offset, limit = int(query.get("offset", 0)), int(query.get("limit", 100))
            if first <= date.min or last >= date.max or not 0 <= (last - first).days < 31:
                raise ValueError
            if not 0 <= offset < 2**63 or not 1 <= limit <= _MAX_RESULT_ROWS:
                raise ValueError
        except (KeyError, ValueError, TypeError, OverflowError):
            raise KPIEngineError("Use up to 31 production dates, a nonnegative 64-bit offset, "
                                 f"and a limit from 1 to {_MAX_RESULT_ROWS}") from None
        version = None
        if "result_version" in query:
            try:
                version = int(query["result_version"])
                if not 0 < version < 2**64:
                    raise ValueError
            except (ValueError, TypeError, OverflowError):
                raise KPIEngineError("Provide a positive saved result_version") from None
        return cls(kpi, first, last, shift, offset, limit, version)


def _shift_key(label: str) -> str:
    return " ".join(label.casefold().replace("_", " ").replace("-", " ").split()).removeprefix("shift ")


def _shift_info(record: PeriodState, calendar: ProductionCalendar) -> dict[str, Any]:
    metadata = record.aggregation_state.get("metadata", {})
    production_date = scheduled_shift_date(record.period_id)
    return {
        "start": record.period_start.isoformat(), "end": record.period_end.isoformat(),
        "period_id": record.period_id, "shift": metadata.get("shift_name"),
        "production_date": production_date.isoformat() if production_date is not None else (
            str(metadata.get("production_date") or calendar.production_date(record.period_start))
        ),
        "data_from": metadata.get("data_from"), "data_before": metadata.get("data_before"),
        "status": metadata.get("status"), "calculated_at": record.last_calculated_at.isoformat(),
        "source_version": record.source_version,
    }


@dataclass(frozen=True, slots=True)
class _SavedShift:
    info: dict[str, Any]
    start: datetime
    rank: tuple[bool, timedelta, int]
    row_count: int


def _shift_rank(record: PeriodState, info: dict[str, Any]) -> tuple[bool, timedelta, int]:
    try:
        start = max(record.period_start, datetime.fromisoformat(info["data_from"]))
        end = min(record.period_end, datetime.fromisoformat(info["data_before"]))
    except (TypeError, ValueError):
        return False, timedelta(), record.state_version
    complete = start == record.period_start and end == record.period_end
    coverage = timedelta() if complete else max(timedelta(), end - start)
    return complete, coverage, record.state_version


def _preferred_shifts(
    records: Iterable[PeriodState], calendar: ProductionCalendar, first: str, last: str,
) -> dict[tuple[str, str], _SavedShift]:
    """Prefer a complete saved shift over partial versions of the same shift."""
    preferred: dict[tuple[str, str], _SavedShift] = {}
    for record in records:
        info = _shift_info(record, calendar)
        day = info["production_date"]
        if not first <= day <= last:
            continue
        key = day, record.period_id
        rank = _shift_rank(record, info)
        previous = preferred.get(key)
        if previous is None or rank > previous.rank:
            value = record.displayed_value
            row_count = len(value.rows) if isinstance(value, TabularValue) else int(value is not None)
            preferred[key] = _SavedShift(info, record.period_start, rank, row_count)
    return preferred


def _empty_page(query: ResultsQuery) -> dict[str, Any]:
    return {
        "kpi": query.kpi, "from": query.first.isoformat(), "to": query.last.isoformat(),
        "shift": query.shift, "formula_version": None, "result_version": None,
        "offset": query.offset, "limit": query.limit, "next_offset": None,
        "total_rows": 0, "returned_rows": 0, "page_count": 0, "shifts": [],
    }


def _saved_shift_index(
    state: StateStore, calendar: ProductionCalendar, kpi: str, formula: str,
    first: date, last: date, _commit_id: str,
) -> tuple[_SavedShift, ...]:
    """Index shift metadata and row counts under one saved commit identity."""
    lower, upper = saved_shift_bounds(first, last)
    with closing(state.get_period_range(
        kpi, VARIABLE_SHIFT, Granularity.SHIFT, lower, upper, formula_version=formula,
    )) as records:
        preferred = _preferred_shifts(records, calendar, first.isoformat(), last.isoformat())
    return tuple(sorted(preferred.values(), key=lambda shift: (shift.start, shift.info["period_id"])))


def _matches_shift(shift: _SavedShift, filter_: str) -> bool:
    shift_id = shift.info["period_id"].rsplit("/", 1)[-1]
    return filter_ in {"all", _shift_key(shift_id), _shift_key(shift.info["shift"] or "")}


class ResultsReader:
    def __init__(self, state: StateStore, calendar: ProductionCalendar) -> None:
        self.state = state
        # Keep only shift metadata. Each new committed result gets a new cache key.
        self._shift_index = lru_cache(maxsize=32)(partial(_saved_shift_index, state, calendar))

    def read(self, query: ResultsQuery) -> dict[str, Any]:
        """Return a page in shift and saved row order under one KPI checkpoint."""
        result = _empty_page(query)
        with self.state.consistent_read():
            checkpoint = self.state.get_checkpoint(query.kpi)
            if checkpoint is None:
                return result
            result.update(formula_version=checkpoint.formula_version,
                          result_version=checkpoint.result_version)
            if query.result_version not in (None, checkpoint.result_version):
                return result
            saved = self._shift_index(
                query.kpi, checkpoint.formula_version, query.first, query.last, checkpoint.commit_id,
            )
            selected = [shift for shift in saved if _matches_shift(shift, query.shift)]
            total = sum(shift.row_count for shift in selected)
            result.update(total_rows=total, page_count=(total + query.limit - 1) // query.limit)
            self._read_rows(query, checkpoint.formula_version, selected, result)
        return result

    def _read_rows(
        self, query: ResultsQuery, formula: str, shifts: list[_SavedShift], result: dict[str, Any],
    ) -> None:
        skipped, emitted, row_bytes = query.offset, 0, 0
        for shift in shifts:
            start = min(skipped, shift.row_count)
            skipped -= start
            if shift.row_count == start and (shift.row_count or query.offset):
                continue
            info = dict(shift.info)
            info["shift"] = info["shift"] or info["period_id"].rsplit("/", 1)[-1]
            page: list[dict[str, Any]] = []
            info.update(row_count=shift.row_count, row_offset=start, rows=page)
            if not shift.row_count:
                result["shifts"].append(info)
                continue
            record = self.state.get_period(
                query.kpi, VARIABLE_SHIFT, Granularity.SHIFT, shift.start,
                formula_version=formula, period_id=info["period_id"],
            )
            if record is None or record.state_version != shift.rank[2]:
                raise KPIEngineError("The saved shift does not match the results index")
            value = record.displayed_value
            if isinstance(value, TabularValue):
                columns, rows = value.columns, value.rows
            else:
                columns, rows = ("value",), ((value,),)
            for index in range(start, min(len(rows), start + query.limit - emitted)):
                row = dict(zip(columns, rows[index], strict=True))
                row_bytes += len(pack_value(row))
                if row_bytes > _MAX_ROW_BYTES:
                    if not emitted:
                        raise KPIEngineError("One saved row exceeds the results API page size")
                    break
                if not page:
                    result["shifts"].append(info)
                page.append(row)
                emitted += 1
            if emitted == query.limit or row_bytes > _MAX_ROW_BYTES:
                break
        result["returned_rows"] = emitted
        next_offset = query.offset + emitted
        if emitted and next_offset < result["total_rows"]:
            result["next_offset"] = next_offset


def read_results_page(
    state: StateStore | None, calendar: ProductionCalendar, query: ResultsQuery,
) -> dict[str, Any]:
    if state is None:
        return _empty_page(query)
    return ResultsReader(state, calendar).read(query)


def browse(
    state: StateStore, calendar: ProductionCalendar, request: dict[str, Any]
) -> dict[str, Any]:
    kpi_id = request.get("kpi")
    if not isinstance(kpi_id, str) or not kpi_id or len(kpi_id) > 256:
        raise KPIEngineError("Select a KPI")
    checkpoint = state.get_checkpoint(kpi_id)
    if checkpoint is None:
        return {"checkpoint": None, "shifts": [], "columns": [], "rows": []}
    version = checkpoint.formula_version
    summary = checkpoint.model_dump(mode="json")
    detail = request.get("start")
    today = calendar.production_date(datetime.now(calendar.zone))
    try:
        first = date.fromisoformat(request["from"]) if request.get("from") else (
            today - timedelta(days=6)
        )
        last = date.fromisoformat(request["to"]) if request.get("to") else today
        start = datetime.fromisoformat(detail) if detail else None
        offset = int(request.get("offset", 0))
    except (ValueError, TypeError, OverflowError):
        raise KPIEngineError("Provide valid shift dates and page offset") from None
    if not 0 <= (last - first).days < 31 or last == date.max or not 0 <= offset <= 1_000_000:
        raise KPIEngineError("Choose a valid range of up to 31 production dates")
    lower, upper = saved_shift_bounds(first, last)
    first_date, last_date = first.isoformat(), last.isoformat()
    if start is not None:
        if start.tzinfo is None or not lower <= start < upper:
            raise KPIEngineError("Select a shift within the date filter")
        period_id = request.get("period_id")
        if period_id is not None and not isinstance(period_id, str):
            raise KPIEngineError("Provide a valid saved shift ID")
        record = state.get_period(
            kpi_id, VARIABLE_SHIFT, Granularity.SHIFT, start, formula_version=version,
            period_id=period_id,
        )
        if record is None or not isinstance(record.displayed_value, TabularValue):
            return {"checkpoint": summary, "columns": [], "rows": [], "matched": 0}
        if not first_date <= _shift_info(record, calendar)["production_date"] <= last_date:
            raise KPIEngineError("Select a shift within the date filter")
        value = record.displayed_value
        term = str(request.get("search", ""))[:120].casefold()
        rows = []
        matched = 0
        for row in value.rows:
            if term and not any(term in str(cell).casefold() for cell in row):
                continue
            if offset <= matched < offset + 50:
                rows.append([cell[:2000] if isinstance(cell, str) else cell for cell in row])
            matched += 1
        return {"checkpoint": summary, "columns": list(value.columns), "rows": rows,
                "matched": matched, "offset": offset}

    with closing(state.get_period_range(
        kpi_id, VARIABLE_SHIFT, Granularity.SHIFT, lower, upper, formula_version=version
    )) as records:
        preferred = _preferred_shifts(records, calendar, first_date, last_date)
    shifts = [
        {**shift.info, "rows": shift.row_count}
        for shift in sorted(preferred.values(), key=lambda shift: shift.start, reverse=True)
        if not request.get("shift") or request["shift"] == shift.info["shift"]
    ]
    return {"checkpoint": summary, "shifts": shifts}
