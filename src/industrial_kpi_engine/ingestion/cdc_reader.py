"""Stream native CDC rows with stable ranges and explicit command ordering."""

from collections.abc import Generator
from contextlib import closing
from dataclasses import dataclass

from industrial_kpi_engine.ingestion.cdc_discovery import CaptureInstance, _lsn
from industrial_kpi_engine.ingestion.lsn_manager import LSNWindow, ResyncRequired
from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector, Row, quote_identifier
from industrial_kpi_engine.ingestion.snapshot_loader import source_projection
from industrial_kpi_engine.ingestion.staging_manager import StagedTable


@dataclass(frozen=True, slots=True)
class Change:
    lsn: bytes
    command: int | None
    sequence: bytes | None
    operation: int
    row: Row
    before: Row | None = None


def _function(instance: str, *, net: bool) -> str:
    prefix = "fn_cdc_get_net_changes_" if net else "fn_cdc_get_all_changes_"
    return f"[cdc].{quote_identifier(prefix + instance)}"


def _call(instance: str, *, net: bool, before: bool = False) -> str:
    option = "all with merge" if net else "all update old" if before else "all"
    return (
        f"{_function(instance, net=net)}(CAST(? AS binary(10)), CAST(? AS binary(10)), N'{option}')"
    )


class CDCReader:
    def __init__(self, connector: MSSQLConnector, plan: StagedTable, capture: CaptureInstance):
        self.connector = connector
        self.plan = plan
        self.capture = capture
        self.database = plan.source.table.database

    def has_changes(self, bounds: LSNWindow) -> bool:
        return bool(
            self.connector.execute(
                f"SELECT TOP (1) 1 AS changed FROM {_call(self.capture.name, net=False)}",
                (bounds.start, bounds.end),
                database=self.database,
            )
        )

    def _query(self, *, net: bool) -> str:
        keys = self.plan.source.unique_key
        columns = ", ".join(
            source_projection(column.name, mapping.duckdb_type, "c.")
            for column, mapping in self.plan.columns
        )
        head = "SELECT c.[__$start_lsn], c.[__$operation], "
        source = f"FROM {_call(self.capture.name, net=net, before=True)} AS c"
        if net:
            order = ", ".join(f"c.{quote_identifier(name)}" for name in keys)
            return f"{head}{columns} {source} ORDER BY c.[__$start_lsn], {order}"
        # The all-changes TVF exposes seqval for pairing images. The underlying change
        # table supplies command_id for ordering multiple commands in one transaction.
        capture_table = quote_identifier(self.capture.name + "_CT")
        match = " AND ".join(
            f"ct.{quote_identifier(name)} = c.{quote_identifier(name)}" for name in keys
        )
        return f"""
            {head}c.[__$seqval], m.[__$command_id], m.[__$matches], {columns}
            {source}
            OUTER APPLY (
                SELECT MIN(ct.[__$command_id]) AS [__$command_id], COUNT_BIG(*) AS [__$matches]
                FROM [cdc].{capture_table} AS ct
                WHERE ct.[__$start_lsn] = c.[__$start_lsn]
                  AND ct.[__$seqval] = c.[__$seqval]
                  AND ct.[__$operation] = c.[__$operation]
                  AND {match}
            ) AS m
            ORDER BY c.[__$start_lsn], m.[__$command_id], c.[__$seqval], c.[__$operation]
        """

    def changes(
        self, bounds: LSNWindow, *, net: bool, batch_size: int
    ) -> Generator[Change, None, None]:
        pending: Change | None = None
        with closing(
            self.connector.fetch_batches(
                self._query(net=net),
                (bounds.start, bounds.end),
                batch_size,
                database=self.database,
            )
        ) as batches:
            for batch in batches:
                for row in batch:
                    lsn = _lsn(row.pop("__$start_lsn"))
                    operation = row.pop("__$operation")
                    if lsn is None or not bounds.start <= lsn <= bounds.end:
                        raise ResyncRequired("CDC returned an invalid row LSN")
                    if net:
                        if operation not in {1, 5}:
                            raise ResyncRequired("Unexpected CDC net-change operation")
                        yield Change(lsn, None, None, operation, row)
                        continue
                    sequence = _lsn(row.pop("__$seqval"))
                    command = row.pop("__$command_id")
                    if row.pop("__$matches") != 1 or sequence is None or command is None:
                        raise ResyncRequired(
                            "CDC change could not be matched to one ordered command"
                        )
                    current = Change(lsn, int(command), sequence, operation, row)
                    if pending is not None:
                        if operation != 4 or (lsn, command, sequence) != (
                            pending.lsn,
                            pending.command,
                            pending.sequence,
                        ):
                            raise ResyncRequired("CDC update images cannot be paired unambiguously")
                        yield Change(lsn, int(command), sequence, operation, row, pending.row)
                        pending = None
                    elif operation == 3:
                        pending = current
                    elif operation in {1, 2}:
                        yield current
                    else:
                        raise ResyncRequired("CDC update is missing its before-image")
        if pending is not None:
            raise ResyncRequired("CDC update is missing its after-image")
