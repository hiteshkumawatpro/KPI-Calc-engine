"""Bounded read-only views of saved shift results."""

from collections.abc import Mapping
from contextlib import ExitStack, closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from itertools import chain
from typing import Any

from industrial_kpi_engine.bucket_engine.calendar import ProductionCalendar
from industrial_kpi_engine.core.exceptions import KPIEngineError
from industrial_kpi_engine.models.common import TabularValue
from industrial_kpi_engine.models.enums import Granularity
from industrial_kpi_engine.models.state import PeriodState
from industrial_kpi_engine.state_engine.serialization import pack_value
from industrial_kpi_engine.state_engine.state_store import StateStore


@dataclass(frozen=True, slots=True)
class ResultsQuery:
    kpi: str
    first: date
    last: date
    shift: str
    offset: int
    limit: int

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
            if not 0 <= offset < 2**63 or not 1 <= limit <= 500:
                raise ValueError
            calendar.day_boundary(first)
            calendar.day_boundary(last + timedelta(days=1))
        except (KeyError, ValueError, TypeError, OverflowError):
            raise KPIEngineError("Use up to 31 production dates, a nonnegative 64-bit offset, "
                                 "and a limit from 1 to 500") from None
        return cls(kpi, first, last, shift, offset, limit)


def _shift_key(label: str) -> str:
    return " ".join(label.casefold().replace("_", " ").replace("-", " ").split()).removeprefix("shift ")


def _shift_info(record: PeriodState) -> dict[str, Any]:
    metadata = record.aggregation_state.get("metadata", {})
    return {
        "start": record.period_start.isoformat(), "end": record.period_end.isoformat(),
        "shift": metadata.get("shift_name"), "production_date": metadata.get("production_date"),
        "data_from": metadata.get("data_from"), "data_before": metadata.get("data_before"),
        "status": metadata.get("status"), "calculated_at": record.last_calculated_at.isoformat(),
        "source_version": record.source_version,
    }


def read_results_page(
    state: StateStore | None, calendar: ProductionCalendar, query: ResultsQuery,
) -> dict[str, Any]:
    """Return saved rows in chronological shift order from one read snapshot."""
    shifts: list[dict[str, Any]] = []
    result = {
        "kpi": query.kpi, "from": query.first.isoformat(), "to": query.last.isoformat(),
        "shift": query.shift, "formula_version": None, "result_version": None,
        "offset": query.offset, "limit": query.limit, "next_offset": None, "shifts": shifts,
    }
    if state is None:
        return result
    lower = calendar.day_boundary(query.first)
    upper = calendar.day_boundary(query.last + timedelta(days=1))
    skipped, emitted, row_bytes = query.offset, 0, 0
    with ExitStack() as stack:
        with state.consistent_read():
            checkpoint = state.get_checkpoint(query.kpi)
            if checkpoint is None:
                return result
            records = stack.enter_context(closing(state.get_period_range(
                query.kpi, "variable_shift", Granularity.SHIFT, lower, upper,
                formula_version=checkpoint.formula_version,
            )))
            first = next(records, None)
        result.update(formula_version=checkpoint.formula_version,
                      result_version=checkpoint.result_version)
        if first is None:
            return result
        for record in chain((first,), records):
            info = _shift_info(record)
            shift_id = record.period_id.rsplit("/", 1)[-1]
            if query.shift not in {"all", _shift_key(shift_id), _shift_key(info["shift"] or "")}:
                continue
            value = record.displayed_value
            if isinstance(value, TabularValue):
                columns, rows = value.columns, value.rows
            else:
                columns, rows = ("value",), ((value,),) if value is not None else ()
            start = min(skipped, len(rows))
            skipped -= start
            if start == len(rows) and (rows or query.offset):
                continue
            page: list[dict[str, Any]] = []
            info.update(row_count=len(rows), row_offset=start, rows=page)
            info["shift"] = info["shift"] or shift_id
            info["production_date"] = info["production_date"] or calendar.production_date(
                record.period_start
            ).isoformat()
            for index in range(start, len(rows)):
                if emitted == query.limit:
                    result["next_offset"] = query.offset + emitted
                    return result
                row = dict(zip(columns, rows[index], strict=True))
                row_bytes += len(pack_value(row))
                if row_bytes > 4 * 1024 * 1024:
                    if not emitted:
                        raise KPIEngineError("One saved row exceeds the results API page size")
                    result["next_offset"] = query.offset + emitted
                    return result
                if not page:
                    shifts.append(info)
                page.append(row)
                emitted += 1
            if not rows:
                shifts.append(info)
    return result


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
    lower = calendar.day_boundary(first)
    upper = calendar.day_boundary(last + timedelta(days=1))
    if start is not None:
        if start.tzinfo is None or not lower <= start < upper:
            raise KPIEngineError("Select a shift within the date filter")
        record = state.get_period(
            kpi_id, "variable_shift", Granularity.SHIFT, start, formula_version=version
        )
        if record is None or not isinstance(record.displayed_value, TabularValue):
            return {"checkpoint": summary, "columns": [], "rows": [], "matched": 0}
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

    shifts = []
    with closing(state.get_period_range(
        kpi_id, "variable_shift", Granularity.SHIFT, lower, upper, formula_version=version
    )) as records:
        for record in records:
            info = _shift_info(record)
            if request.get("shift") and request["shift"] != info["shift"]:
                continue
            value = record.displayed_value
            shifts.append({**info, "rows": len(value.rows) if isinstance(value, TabularValue) else 0})
    return {"checkpoint": summary, "shifts": list(reversed(shifts))}
