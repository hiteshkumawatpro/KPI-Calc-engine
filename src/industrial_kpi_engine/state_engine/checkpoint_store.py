"""KPI checkpoints, formula status and durable outbox addressing."""

from datetime import datetime
from hashlib import sha256

from industrial_kpi_engine.models.kpi import KPIResult
from industrial_kpi_engine.models.state import KPICheckpoint, OutboxRecord
from industrial_kpi_engine.state_engine.rocksdb_manager import RocksDBManager
from industrial_kpi_engine.state_engine.serialization import (
    StateError,
    pack_model,
    pack_value,
    prefix,
    unpack_model,
)


def checkpoint_key(kpi: str) -> bytes:
    return prefix("kpi_checkpoint", kpi)


def invalid_formula_key(kpi: str, formula: str) -> bytes:
    return prefix("kpi_metadata", kpi, formula, "invalid")


class CheckpointStore:
    def __init__(self, db: RocksDBManager) -> None:
        self._db = db

    def get(self, kpi: str) -> KPICheckpoint | None:
        raw = self._db.get_raw(checkpoint_key(kpi))
        return unpack_model(raw, KPICheckpoint) if raw is not None else None

    def invalidated(self, kpi: str, formula: str) -> bool:
        return self._db.get_raw(invalid_formula_key(kpi, formula)) is not None


def prepare_outbox(
    result: KPIResult,
    commit_id: str,
    stamp: datetime,
) -> tuple[bytes, bytes]:
    if result.calculated_at.utcoffset() is None:
        raise StateError("Outbox results require an aware calculation timestamp")
    if result.result_version >= (1 << 64):
        raise StateError("Result version exceeds the outbox key range")
    identity = pack_value(
        (
            result.kpi_id,
            result.formula_version,
            result.plant_id,
            result.dimension_values,
            result.period_id,
            result.granularity,
            result.result_version,
        )
    )
    event_id = sha256(identity).hexdigest()
    record = OutboxRecord(event_id=event_id, created_at=stamp, result=result, commit_id=commit_id)
    return outbox_key(record), pack_model(record)


def outbox_key(record: OutboxRecord) -> bytes:
    return (
        prefix("outbox", record.result.kpi_id)
        + record.result.result_version.to_bytes(8, "big")
        + bytes.fromhex(record.event_id)
    )
