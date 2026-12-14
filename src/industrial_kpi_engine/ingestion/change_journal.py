"""Append-only, typed CDC row images and version-range reads."""

from collections.abc import Callable, Iterator, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from json import dumps, loads
from typing import Any
from uuid import UUID

import pyarrow as pa  # type: ignore[import-untyped]

from industrial_kpi_engine.ingestion.duckdb_manager import DuckDBManager, StagingError
from industrial_kpi_engine.models.change import SourceChangeEvent

_TABLE = "_kpi_meta.change_journal"
_SCHEMA = pa.schema(
    [
        ("identity", pa.string()),
        ("version", pa.int64()),
        ("source_key", pa.string()),
        ("ordinal", pa.int64()),
        ("capture_instance", pa.string()),
        ("operation", pa.string()),
        ("row_key", pa.string()),
        ("old_row", pa.string()),
        ("new_row", pa.string()),
        ("changed_columns", pa.list_(pa.string())),
        ("old_event", pa.string()),
        ("new_event", pa.string()),
        ("lsn", pa.binary()),
        ("synchronized_at", pa.timestamp("us", tz="UTC")),
    ]
)
_DECODERS: dict[str, Callable[[str], object]] = {
    "decimal": Decimal,
    "datetime": datetime.fromisoformat,
    "date": date.fromisoformat,
    "time": time.fromisoformat,
    "bytes": bytes.fromhex,
    "float": float.fromhex,
    "uuid": UUID,
}


def _scalar(value: Any) -> Any:
    if value is None or isinstance(value, str | int | bool):
        return value
    if isinstance(value, Decimal | UUID):
        return [type(value).__name__.lower(), str(value)]
    if isinstance(value, date | time):
        return [type(value).__name__, value.isoformat()]
    if isinstance(value, bytes | bytearray | memoryview):
        return ["bytes", bytes(value).hex()]
    if isinstance(value, float):
        return ["float", value.hex()]
    raise StagingError(f"No durable journal encoding for {type(value).__name__}")


def encode_row(row: dict[str, Any] | None) -> str | None:
    return (
        None
        if row is None
        else dumps(
            {key: _scalar(value) for key, value in row.items()},
            sort_keys=True,
            separators=(",", ":"),
        )
    )


def _decode(value: Any) -> Any:
    return _DECODERS[value[0]](value[1]) if isinstance(value, list) else value


def _row(text: str | None) -> dict[str, Any] | None:
    return None if text is None else {key: _decode(value) for key, value in loads(text).items()}


class JournalReset(StagingError):
    """A source was replaced and consumers must rebuild its historical scope."""


class ChangeJournal:
    def __init__(self, db: DuckDBManager) -> None:
        self.db = db
        with db.transaction():
            db.execute(f"""
                CREATE TABLE IF NOT EXISTS {_TABLE} (
                    identity VARCHAR PRIMARY KEY, version BIGINT NOT NULL,
                    source_key VARCHAR NOT NULL, ordinal BIGINT NOT NULL,
                    capture_instance VARCHAR NOT NULL, operation VARCHAR NOT NULL,
                    row_key JSON NOT NULL, old_row JSON, new_row JSON,
                    changed_columns VARCHAR[] NOT NULL, old_event JSON, new_event JSON,
                    lsn BLOB NOT NULL, synchronized_at TIMESTAMPTZ NOT NULL
                )
            """)

    def append(self, key: str, offset: int, changes: Sequence[SourceChangeEvent]) -> None:
        if not self.db.in_transaction:
            raise StagingError("CDC journal writes require the synchronization transaction")
        if not changes:
            return
        batch = pa.Table.from_pylist(
            [
                dict(
                    identity=event.change_identity,
                    version=event.staging_version,
                    source_key=key,
                    ordinal=offset + index,
                    capture_instance=event.capture_instance,
                    operation=event.operation.value,
                    row_key=encode_row(event.key),
                    old_row=encode_row(event.old_row),
                    new_row=encode_row(event.new_row),
                    changed_columns=sorted(event.changed_columns),
                    old_event=dumps(_scalar(event.old_event_timestamp)),
                    new_event=dumps(_scalar(event.new_event_timestamp)),
                    lsn=event.cdc_lsn,
                    synchronized_at=event.synchronized_at,
                )
                for index, event in enumerate(changes)
            ],
            schema=_SCHEMA,
        )
        with self.db.register_arrow(batch) as relation:
            self.db.execute(f"INSERT INTO {_TABLE} SELECT * FROM {relation}")

    def get_changes(
        self,
        from_version: int,
        to_version: int,
        *,
        sources: Sequence[tuple[str, str, str, str]] = (),
        columns: Sequence[str] = (),
        batch_size: int = 10_000,
        read: Callable[[str, Sequence[Any]], list[tuple[Any, ...]]] | None = None,
    ) -> Iterator[SourceChangeEvent]:
        """Read (from_version, to_version] in order. A reset requires a consumer rebuild."""
        if not 0 <= from_version <= to_version or batch_size <= 0:
            raise ValueError("Invalid journal version range or batch size")
        execute = read or self.db.execute
        if to_version and not execute(
            "SELECT 1 FROM _kpi_meta.cdc_publications WHERE version = ? AND NOT is_baseline",
            (to_version,),
        ):
            raise StagingError("Journal upper bound must be a published CDC cycle version")
        filters = ""
        params: list[Any] = [from_version, to_version]
        source_keys = [dumps(source) for source in sources]
        if source_keys:
            filters += " AND source_key IN (SELECT unnest(?::VARCHAR[]))"
            params.append(source_keys)
        reset_filter = filters.replace("source_key", "reset_source")
        if execute(
            "SELECT 1 FROM _kpi_meta.cdc_publications "
            "WHERE version > ? AND version <= ? AND reset_source IS NOT NULL"
            f"{reset_filter} LIMIT 1",
            params,
        ):
            raise JournalReset(
                "Journal range crosses a controlled resnapshot; rebuild consumer state"
            )
        if columns:
            filters += " AND list_has_any(changed_columns, ?::VARCHAR[])"
            params.append(list(columns))
        cursor: tuple[int, str, int] = (from_version, "", -1)
        while True:
            rows = execute(
                f"SELECT * FROM {_TABLE} WHERE version > ? AND version <= ?{filters} "
                "AND (version, source_key, ordinal) > (?, ?, ?) "
                "ORDER BY version, source_key, ordinal LIMIT ?",
                (*params, *cursor, batch_size),
            )
            if not rows:
                return
            for row in rows:
                yield _event(row)
            cursor = (rows[-1][1], rows[-1][2], rows[-1][3])


def _event(row: tuple[Any, ...]) -> SourceChangeEvent:
    identity, version, key, _, capture, op, pk, old, new, cols, old_at, new_at, lsn, stamp = row
    source, database, schema, table = loads(key)
    return SourceChangeEvent(
        source_system_id=source,
        source_database=database,
        source_schema=schema,
        source_table=table,
        capture_instance=capture,
        operation=op,
        key=_row(pk) or {},
        old_row=_row(old),
        new_row=_row(new),
        changed_columns=frozenset(cols),
        old_event_timestamp=_decode(loads(old_at)),
        new_event_timestamp=_decode(loads(new_at)),
        cdc_lsn=bytes(lsn),
        staging_version=version,
        change_identity=identity,
        synchronized_at=stamp,
    )
