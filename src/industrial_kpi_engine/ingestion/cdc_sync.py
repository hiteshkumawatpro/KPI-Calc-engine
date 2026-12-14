"""Atomic CDC application with verified keys and journaled row images."""

from collections.abc import Callable, Sequence
from contextlib import closing
from dataclasses import asdict
from datetime import UTC, datetime
from hashlib import sha256
from json import dumps
from typing import Any

from industrial_kpi_engine.configuration.models import CDCConfig, MSSQLTableOverride
from industrial_kpi_engine.ingestion.arrow_converter import normalize_value, to_arrow
from industrial_kpi_engine.ingestion.cdc_discovery import CaptureInstance
from industrial_kpi_engine.ingestion.cdc_reader import CDCReader, Change
from industrial_kpi_engine.ingestion.change_journal import ChangeJournal, encode_row
from industrial_kpi_engine.ingestion.duckdb_manager import StagingError, identifier
from industrial_kpi_engine.ingestion.hybrid import ArchiveChanges
from industrial_kpi_engine.ingestion.lsn_manager import LSNWindow, ResyncRequired, window
from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector, MSSQLError, Row
from industrial_kpi_engine.ingestion.staging_manager import StagedTable, StagingManager
from industrial_kpi_engine.models.change import SourceChangeEvent
from industrial_kpi_engine.models.enums import OperationType

Key = tuple[Any, ...]


def capture_for(
    plan: StagedTable,
    config: CDCConfig,
    override: MSSQLTableOverride | None,
) -> tuple[CaptureInstance, bool]:
    source = plan.source
    if not source.cdc.database_enabled or not source.cdc.table_enabled:
        raise ResyncRequired("Native CDC must be enabled for the database and source table")
    keys = set(source.unique_key)
    if not keys:
        raise ResyncRequired("CDC replication requires a verified nonnullable unique key")
    if any(
        mapping.warning and mapping.duckdb_type != "VARCHAR"
        for column, mapping in plan.columns
        if column.name in keys
    ):
        raise ResyncRequired("CDC cannot use a key with lossy value conversion")
    if any(column.is_computed for column, _ in plan.columns):
        raise ResyncRequired("CDC does not expose computed column values; exclude these columns")
    selected = override.cdc_capture_instance if override else None
    required = {column.name for column, _ in plan.columns}
    candidates = [
        capture
        for capture in source.cdc.instances
        if (selected is None or capture.name == selected)
        and required <= set(capture.captured_columns)
    ]
    if len(candidates) != 1:
        raise ResyncRequired("Select one capture instance covering every staged column")
    capture = candidates[0]
    mode = (override.cdc_mode if override else None) or config.mode
    if override and (override.retention_days or override.sync_mode == "incremental_append"
                     or override.initial_load == "cdc_only"):
        if mode == "net":
            raise ResyncRequired("Bounded and CDC-only replication require all-changes CDC")
        mode = "all"
    text_keys = any(
        mapping.duckdb_type == "VARCHAR" for column, mapping in plan.columns if column.name in keys
    )
    net_allowed = (
        capture.supports_net_changes and set(capture.key_columns) == keys and not text_keys
    )
    if mode == "net" and not net_allowed:
        raise ResyncRequired(
            "Net CDC requires matching capture keys without text collation ambiguity"
        )
    return capture, net_allowed and mode != "all"


def capture_signature(
    connector: MSSQLConnector,
    plan: StagedTable,
    capture: CaptureInstance,
    *,
    net: bool,
) -> str:
    # Database restore/fork and recreated capture instances invalidate a previous checkpoint.
    database = plan.source.table.database
    identity = connector.execute(
        "SELECT CONVERT(varchar(36), database_guid) AS db_guid, "
        "CONVERT(varchar(36), recovery_fork_guid) AS fork_guid "
        "FROM sys.database_recovery_status WHERE database_id = DB_ID()",
        database=database,
    )
    if len(identity) != 1 or not all(identity[0].values()):
        raise ResyncRequired("Cannot verify the source database recovery identity")
    payload = (
        identity[0],
        plan.source_key,
        plan.source.table.object_id,
        capture.name,
        capture.object_id,
        capture.created_at,
        capture.key_columns,
        capture.captured_columns,
        plan.source.unique_key,
        net,
        plan.source.event_timestamp_column,
        plan.target.schema,
        plan.target.name,
        [(asdict(column), asdict(mapping)) for column, mapping in plan.columns],
    )
    return sha256(dumps(payload, default=str, sort_keys=True).encode("utf-8")).hexdigest()


class CDCApply:
    def __init__(
        self,
        staging: StagingManager,
        journal: ChangeJournal,
        reader: CDCReader,
        version: int,
        signature: str,
    ) -> None:
        self.staging = staging
        self.journal = journal
        self.reader = reader
        self.plan = reader.plan
        self.version = version
        self.signature = signature
        self.stamp = datetime.now(UTC)
        self.keys = self.plan.source.unique_key
        self.types = {column.name: mapping.duckdb_type for column, mapping in self.plan.columns}
        self.key_columns = tuple(pair for pair in self.plan.columns if pair[0].name in self.keys)
        self.ordinal = 0
        self.counts = {operation: 0 for operation in OperationType}

    def apply(
        self,
        bounds: LSNWindow,
        previous: bytes,
        *,
        net: bool,
        batch_size: int,
        stopping: Callable[[], bool],
        archive: ArchiveChanges | None = None,
        retained_from: datetime | None = None,
        append_only: bool = False,
        changes_only: bool = False,
    ) -> int:
        if (archive is not None or retained_from is not None or append_only or changes_only) and net:
            raise ResyncRequired("This replication mode requires CDC before-images")
        pending: list[tuple[Change, Key, Key | None]] = []
        occupied: set[Key] = set()
        try:
            with closing(self.reader.changes(bounds, net=net, batch_size=batch_size)) as changes:
                for change in changes:
                    if stopping():
                        raise InterruptedError("CDC shutdown requested")
                    if append_only and change.operation != 2:
                        raise ResyncRequired("Append-only source received a CDC update or delete")
                    if archive is not None or retained_from is not None:
                        old = change.row if change.operation == 1 else change.before
                        new = None if change.operation == 1 else change.row
                        if archive is not None:
                            old_live = old is not None and archive.is_live(old, -1)
                            new_live = new is not None and archive.is_live(new, 1)
                        else:
                            assert retained_from is not None
                            event = self.plan.source.event_timestamp_column
                            assert event is not None
                            old_live = (
                                old is not None
                                and old[event] is not None
                                and old[event] >= retained_from
                            )
                            new_live = (
                                new is not None
                                and new[event] is not None
                                and new[event] >= retained_from
                            )
                        if not old_live and not new_live:
                            continue
                        if old_live and not new_live:
                            assert old is not None
                            change = Change(change.lsn, change.command, change.sequence, 1, old)
                        elif new_live and not old_live:
                            assert new is not None
                            change = Change(change.lsn, change.command, change.sequence, 2, new)
                    old_key = self._key(change.before if change.before is not None else change.row)
                    new_key = None if change.operation == 1 else self._key(change.row)
                    touched = {old_key} if new_key is None else {old_key, new_key}
                    if occupied & touched or len(pending) >= batch_size:
                        self._flush(pending, occupied, changes_only=changes_only)
                        pending.clear()
                        occupied.clear()
                    pending.append((change, old_key, new_key))
                    occupied.update(touched)
        except MSSQLError as exc:
            if not exc.retryable:
                self._verify_retention(bounds, previous)
            raise
        self._flush(pending, occupied, changes_only=changes_only)
        self._verify_retention(bounds, previous)
        if archive is not None:
            archive.commit(self.version)
        return self.ordinal

    def _verify_retention(self, bounds: LSNWindow, previous: bytes) -> None:
        current = window(
            self.reader.connector,
            self.reader.database,
            self.reader.capture.name,
            previous,
        )
        if current is None or current.end < bounds.end:
            raise ResyncRequired("CDC bounds moved behind the in-flight interval")

    def _key(self, row: Row) -> Key:
        key = tuple(normalize_value(row[name], self.types[name]) for name in self.keys)
        if any(value is None for value in key):
            raise ResyncRequired("CDC returned a missing unique key")
        return key

    def _normalized(self, row: Row) -> Row:
        return {name: normalize_value(row[name], target) for name, target in self.types.items()}

    def _stored(self, keys: set[Key]) -> dict[Key, Row]:
        arrow = to_arrow([dict(zip(self.keys, key, strict=True)) for key in keys], self.key_columns)
        predicate = " AND ".join(
            f"t.{identifier(name)} = CAST(k.{identifier(name)} AS {self.types[name]})"
            for name in self.keys
        )
        with self.staging.register_arrow(arrow) as relation:
            rows = self.staging.execute(
                f"SELECT t.* FROM {self.plan.target.sql} AS t JOIN {relation} AS k ON {predicate}"
            )
        result = [self._normalized(dict(zip(self.types, row, strict=True))) for row in rows]
        return {self._key(row): row for row in result}

    def _flush(
        self, pending: Sequence[tuple[Change, Key, Key | None]], keys: set[Key], *, changes_only: bool,
    ) -> None:
        if not pending:
            return
        previous = self._stored(keys)
        incoming = iter(
            to_arrow(
                [change.row for change, _, new_key in pending if new_key is not None],
                self.plan.columns,
            ).to_pylist()
        )
        deletes = []
        upserts = []
        events = []
        for change, old_key, new_key in pending:
            old = previous.get(old_key)
            new = self._normalized(next(incoming)) if new_key is not None else None
            if (
                (change.operation in {1, 4} and old is None and not changes_only)
                or (change.operation == 2 and old is not None)
                or (new_key is not None and new_key != old_key and new_key in previous)
            ):
                raise ResyncRequired("CDC operation conflicts with the staged unique-key state")
            if old is not None and (new_key is None or old_key != new_key):
                deletes.append(dict(zip(self.keys, old_key, strict=True)))
            if new is not None:
                if self._key(new) != new_key:
                    raise ResyncRequired("CDC unique key changed during Arrow conversion")
                upserts.append(new)
            journal_old = old
            if changes_only and journal_old is None:
                before = change.row if change.operation == 1 else change.before
                if before is not None:
                    journal_old = self._normalized(before)
            events.append(self._event(change, old_key, journal_old, new))
        if deletes:
            deleted = self.staging.bulk_delete(
                self.plan.target,
                to_arrow(deletes, self.key_columns),
                self.keys,
                track_version=False,
            )
            if deleted != len(deletes):
                raise StagingError("CDC delete did not affect every verified row")
        if upserts:
            written = self.staging.bulk_upsert(
                self.plan.target,
                to_arrow(upserts, self.plan.columns),
                self.keys,
                track_version=False,
            )
            if written != len(upserts):
                raise StagingError("CDC merge did not affect every verified row")
        self.journal.append(self.plan.source_key, self.ordinal, events)
        for event in events:
            self.counts[event.operation] += 1
        self.ordinal += len(events)

    def _event(
        self, change: Change, key: Key, old: Row | None, new: Row | None
    ) -> SourceChangeEvent:
        source = self.plan.source.table
        columns = self.types.keys()
        changed = frozenset(
            columns
            if old is None or new is None
            else (name for name in columns if old[name] != new[name])
        )
        event_at = self.plan.source.event_timestamp_column
        row_key = dict(zip(self.keys, key, strict=True))
        capture = self.reader.capture
        identity = sha256(
            dumps(
                (
                    self.plan.source_key,
                    self.signature,
                    capture.name,
                    capture.created_at,
                    capture.object_id,
                    change.lsn.hex(),
                    change.command,
                    change.sequence.hex() if change.sequence else None,
                    change.operation,
                    encode_row(row_key),
                ),
                default=str,
            ).encode("utf-8")
        ).hexdigest()
        operation = (
            OperationType.INSERT
            if old is None
            else (OperationType.DELETE if new is None else OperationType.UPDATE)
        )
        return SourceChangeEvent(
            source_system_id=source.source_id,
            source_database=source.database,
            source_schema=source.schema_name,
            source_table=source.table_name,
            capture_instance=capture.name,
            key=row_key,
            operation=operation,
            old_row=old,
            new_row=new,
            changed_columns=changed,
            old_event_timestamp=old[event_at] if event_at and old else None,
            new_event_timestamp=new[event_at] if event_at and new else None,
            cdc_lsn=change.lsn,
            change_identity=identity,
            staging_version=self.version,
            synchronized_at=self.stamp,
        )
