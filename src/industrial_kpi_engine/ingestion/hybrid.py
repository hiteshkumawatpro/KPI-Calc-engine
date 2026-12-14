"""Versioned daily state for the part of a source outside live staging."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, localcontext
from typing import TYPE_CHECKING, Any

from industrial_kpi_engine.ingestion.duckdb_manager import DuckDBManager, StagingError, identifier
from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector, quote_identifier
from industrial_kpi_engine.state_engine.serialization import pack_value, unpack_value

if TYPE_CHECKING:
    from industrial_kpi_engine.ingestion.staging_manager import StagedTable, TableRef


@dataclass(frozen=True, slots=True)
class HybridScope:
    source_key: str
    history_start: date
    live_from: datetime
    timezone: str
    measures: tuple[str, ...]
    seed_version: int
    live_days: int

    @property
    def day_offset(self) -> int:
        midnight = datetime.combine(self.live_from.date(), datetime.min.time())
        return int((self.live_from - midnight).total_seconds())


class HybridArchive:
    def __init__(self, db: DuckDBManager) -> None:
        self.db = db

    def scope(self, key: str) -> HybridScope | None:
        rows = self.db.execute(
            """
            SELECT history_start, live_from, timezone, measures, seed_version, live_days
            FROM _kpi_meta.hybrid_scopes WHERE source_key = ?
            """,
            (key,),
        )
        if not rows:
            return None
        start, cutoff, zone, measures, version, days = rows[0]
        return HybridScope(key, start, cutoff, zone, tuple(measures), version, days)

    def seed_mssql(
        self, connector: MSSQLConnector, plan: "StagedTable", scope: HybridScope
    ) -> list[dict[str, Any]]:
        source = plan.source.table
        event = plan.source.event_timestamp_column
        columns = {column.name: column for column, _ in plan.columns}
        if (
            event is None
            or event not in columns
            or columns[event].base_type.lower()
            not in {
                "datetime",
                "datetime2",
                "smalldatetime",
            }
            or columns[event].scale > 6
        ):
            raise StagingError(
                "Hybrid staging requires a local datetime with microsecond precision"
            )
        measures = []
        for i, name in enumerate(scope.measures):
            column = columns.get(name)
            if column is None or column.base_type.lower() not in {
                "tinyint",
                "smallint",
                "int",
                "bigint",
                "numeric",
                "decimal",
            }:
                raise StagingError(f"Hybrid measure {name!r} must be a staged exact numeric column")
            field = quote_identifier(name)
            measures.append(f", CAST({field} AS DECIMAL(38,{column.scale})) AS m{i}")
        start = datetime.combine(scope.history_start, scope.live_from.time())
        table = f"{quote_identifier(source.schema_name)}.{quote_identifier(source.table_name)}"
        field = quote_identifier(event)
        return connector.execute(
            f"""
            WITH historical AS (
                SELECT CAST(DATEADD(second, ?, CAST({field} AS datetime2(6))) AS date) AS day
                       {"".join(measures)}
                FROM {table} WHERE {field} >= ? AND {field} < ?
            )
            SELECT day, COUNT_BIG(*) AS row_count {self._aggregates(scope, "COUNT_BIG")}
            FROM historical GROUP BY day ORDER BY day
            """,
            (-scope.day_offset, start, scope.live_from),
            database=source.database,
        )

    def save_seed(self, scope: HybridScope, version: int, rows: list[dict[str, Any]]) -> None:
        self.db.execute(
            "DELETE FROM _kpi_meta.hybrid_days WHERE source_key = ?", (scope.source_key,)
        )
        self.db.execute(
            """
            INSERT OR REPLACE INTO _kpi_meta.hybrid_scopes VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                scope.source_key,
                scope.history_start,
                scope.live_from,
                scope.timezone,
                list(scope.measures),
                version,
                scope.live_days,
            ),
        )
        observed = {row["day"]: row for row in rows}
        day = scope.history_start
        while day < scope.live_from.date():
            row = observed.get(day)
            if row is None:
                self.save_day(scope.source_key, day, empty_day(scope), version)
            else:
                self._save_aggregate(scope, version, row)
            day += timedelta(days=1)

    def remove(self, key: str) -> None:
        self.db.execute("DELETE FROM _kpi_meta.hybrid_days WHERE source_key = ?", (key,))
        self.db.execute("DELETE FROM _kpi_meta.hybrid_scopes WHERE source_key = ?", (key,))

    def days(self, scope: HybridScope) -> list[tuple[date, dict[str, Any], int]]:
        return [
            (day, unpack_value(payload), version)
            for day, payload, version in self.db.execute(
                "SELECT day, payload, version FROM _kpi_meta.hybrid_days "
                "WHERE source_key = ? ORDER BY day",
                (scope.source_key,),
            )
        ]

    def promote(
        self, scope: HybridScope, target: "TableRef", event: str, cutoff: datetime, version: int
    ) -> None:
        field = identifier(event)
        values = "".join(f", {identifier(name)} AS m{i}" for i, name in enumerate(scope.measures))
        columns = [
            "day",
            "row_count",
            *(f"{prefix}{i}" for i in range(len(scope.measures)) for prefix in ("n", "s")),
        ]
        promoted = set()
        for row in self.db.execute(
            f"""
            WITH historical AS (
                SELECT CAST({field} - INTERVAL '{scope.day_offset} SECOND' AS DATE) AS day {values}
                FROM {target.sql} WHERE {field} >= ? AND {field} < ?
            )
            SELECT day, COUNT(*) AS row_count {self._aggregates(scope, "COUNT")}
            FROM historical GROUP BY day
            """,
            (scope.live_from, cutoff),
        ):
            self._save_aggregate(scope, version, dict(zip(columns, row, strict=True)))
            promoted.add(row[0])
        empty = empty_day(scope)
        day = scope.live_from.date()
        while day < cutoff.date():
            if day not in promoted:
                self.save_day(scope.source_key, day, empty, version)
            day += timedelta(days=1)
        self.db.execute(f"DELETE FROM {target.sql} WHERE {field} < ?", (cutoff,))
        self.db.execute(
            "UPDATE _kpi_meta.hybrid_scopes SET live_from = ? WHERE source_key = ?",
            (cutoff, scope.source_key),
        )

    @staticmethod
    def _aggregates(scope: HybridScope, count: str) -> str:
        return "".join(
            f", {count}(m{i}) AS n{i}, SUM(m{i}) AS s{i}" for i in range(len(scope.measures))
        )

    def _save_aggregate(self, scope: HybridScope, version: int, row: Mapping[str, Any]) -> None:
        measures = {
            name: (row[f"n{i}"], Decimal(row[f"s{i}"] or 0))
            for i, name in enumerate(scope.measures)
        }
        self.save_day(
            scope.source_key, row["day"], {"rows": row["row_count"], "measures": measures}, version
        )

    def save_day(self, key: str, day: date, value: dict[str, Any], version: int) -> None:
        self.db.execute(
            "INSERT OR REPLACE INTO _kpi_meta.hybrid_days VALUES (?, ?, ?, ?)",
            (key, day, pack_value(value), version),
        )


def empty_day(scope: HybridScope) -> dict[str, Any]:
    return {"rows": 0, "measures": {name: (0, Decimal(0)) for name in scope.measures}}


class ArchiveChanges:
    """Apply old/new CDC images to daily state without storing the historical rows."""

    def __init__(self, archive: HybridArchive, scope: HybridScope, event: str) -> None:
        self.archive, self.scope, self.event = archive, scope, event
        self.changed: dict[date, dict[str, Any]] = {}

    def is_live(self, row: Mapping[str, Any], sign: int) -> bool:
        stamp = row[self.event]
        if stamp is None:
            return False
        if not isinstance(stamp, datetime) or stamp.tzinfo is not None:
            raise StagingError("CDC hybrid event timestamps must be local datetime values")
        if stamp >= self.scope.live_from:
            return True
        day = (stamp - timedelta(seconds=self.scope.day_offset)).date()
        if day < self.scope.history_start:
            return False
        if day not in self.changed:
            rows = self.archive.db.execute(
                "SELECT payload FROM _kpi_meta.hybrid_days WHERE source_key = ? AND day = ?",
                (self.scope.source_key, day),
            )
            self.changed[day] = unpack_value(rows[0][0]) if rows else empty_day(self.scope)
        state = self.changed[day]
        state["rows"] += sign
        with localcontext() as ctx:
            ctx.prec = 80
            for name in self.scope.measures:
                value = row[name]
                if value is not None:
                    count, total = state["measures"][name]
                    state["measures"][name] = (count + sign, total + sign * Decimal(value))
        return False

    def commit(self, version: int) -> None:
        for day, state in self.changed.items():
            if state["rows"] < 0 or any(
                not 0 <= count <= state["rows"] or (count == 0 and total != 0)
                for count, total in state["measures"].values()
            ):
                raise StagingError("Historical CDC conflicts with the cached daily state")
            self.archive.save_day(self.scope.source_key, day, state, version)
