"""Production-day, shift and bucket boundaries."""

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from industrial_kpi_engine.configuration.models import CalendarConfig, ShiftsConfig
from industrial_kpi_engine.core.exceptions import ConfigurationError
from industrial_kpi_engine.models.enums import Granularity


@dataclass(frozen=True, order=True, slots=True)
class Interval:
    start: datetime
    end: datetime


@dataclass(frozen=True, slots=True)
class Period:
    level: Granularity
    id: str
    interval: Interval


class ProductionCalendar:
    def __init__(
        self, calendar: CalendarConfig, shifts: ShiftsConfig, *, allow_gaps: bool = False
    ) -> None:
        self.zone = ZoneInfo(calendar.timezone)
        self.day_start = calendar.production_day_start or shifts.shifts[0].start
        self._shifts = tuple(sorted(shifts.shifts, key=lambda shift: self._offset(shift.start)))
        if allow_gaps:
            prior_end = timedelta(0)
            for index, shift in enumerate(self._shifts):
                start, end = self._offset(shift.start), self._offset(shift.end)
                if end <= start:
                    end += timedelta(days=1)
                if end > timedelta(days=1):
                    raise ConfigurationError(
                        f"{shift.name} ({shift.start}–{shift.end}) extends past "
                        f"calendar.production_day_start ({self.day_start})"
                    )
                if start < prior_end:
                    previous = self._shifts[index - 1]
                    raise ConfigurationError(f"{previous.name} overlaps {shift.name}")
                prior_end = end
            return
        if self._shifts[0].start != self.day_start or any(
            shift.end != self._shifts[(index + 1) % len(self._shifts)].start
            or (
                self._offset(shift.end) < self._offset(shift.start)
                and index != len(self._shifts) - 1
            )
            or (shift.start == shift.end and len(self._shifts) > 1)
            for index, shift in enumerate(self._shifts)
        ):
            raise ConfigurationError(
                "Shifts must cover the production day without gaps or overlaps"
            )

    def _offset(self, value: time) -> timedelta:
        if value.tzinfo is not None or self.day_start.tzinfo is not None:
            raise ConfigurationError("Shift boundaries must be local wall-clock times")
        anchor = date(2000, 1, 1)
        return (
            datetime.combine(anchor, value) - datetime.combine(anchor, self.day_start)
        ) % timedelta(days=1)

    def _wall(self, day: date, at: time) -> datetime:
        local = datetime.combine(day, at, tzinfo=self.zone)
        instant = local.astimezone(UTC)
        if instant.astimezone(self.zone).replace(tzinfo=None) != local.replace(tzinfo=None):
            raise ConfigurationError("A configured production boundary falls in a clock gap")
        return instant

    def day_boundary(self, day: date) -> datetime:
        return self._wall(day, self.day_start)

    def civil_day_boundary(self, day: date) -> datetime:
        return self._wall(day, time.min)

    def production_date(self, instant: datetime) -> date:
        day = instant.astimezone(self.zone).date()
        return day - timedelta(days=1) if instant < self.day_boundary(day) else day

    def _shifts_on(self, day: date) -> Iterator[Period]:
        for shift in self._shifts:
            start_day = day + timedelta(days=shift.start < self.day_start)
            end_day = start_day + timedelta(days=shift.end <= shift.start)
            yield Period(
                Granularity.SHIFT,
                f"{day.isoformat()}/{shift.id}",
                Interval(self._wall(start_day, shift.start), self._wall(end_day, shift.end)),
            )

    def shifts_on(self, day: date) -> tuple[Period, ...]:
        return tuple(self._shifts_on(day))

    def buckets(self, start: datetime, end: datetime, minutes: int) -> Iterator[Interval]:
        day = self.production_date(start)
        step = timedelta(minutes=minutes)
        while self.day_boundary(day) < end:
            for shift in self._shifts_on(day):
                cursor = shift.interval.start
                while cursor < shift.interval.end and cursor < end:
                    following = min(cursor + step, shift.interval.end)
                    if cursor >= start:
                        yield Interval(cursor, following)
                    cursor = following
            day += timedelta(days=1)

    def periods_at(self, instant: datetime) -> tuple[Period, ...]:
        day = self.production_date(instant)
        shift = next(
            item
            for item in self._shifts_on(day)
            if item.interval.start <= instant < item.interval.end
        )
        month = day.replace(day=1)
        next_month = (month.replace(day=28) + timedelta(days=4)).replace(day=1)
        year = day.replace(month=1, day=1)
        return (
            shift,
            Period(
                Granularity.DAY,
                day.isoformat(),
                Interval(self.day_boundary(day), self.day_boundary(day + timedelta(days=1))),
            ),
            Period(
                Granularity.MONTH,
                day.strftime("%Y-%m"),
                Interval(self.day_boundary(month), self.day_boundary(next_month)),
            ),
            Period(
                Granularity.YEAR,
                str(day.year),
                Interval(
                    self.day_boundary(year), self.day_boundary(year.replace(year=year.year + 1))
                ),
            ),
        )

    def boundaries(self, start: datetime, end: datetime) -> Iterable[datetime]:
        day = self.production_date(start)
        while self.day_boundary(day) < end:
            for shift in self._shifts_on(day):
                if start <= shift.interval.start < end:
                    yield shift.interval.start
            day += timedelta(days=1)
