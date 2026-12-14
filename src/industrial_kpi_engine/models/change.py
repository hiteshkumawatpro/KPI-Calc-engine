"""CDC source-change contract."""

from datetime import date, datetime
from typing import Any

from pydantic import Field, PositiveInt, field_validator, model_validator

from industrial_kpi_engine.models.common import ContractModel
from industrial_kpi_engine.models.enums import OperationType


class SourceChangeEvent(ContractModel):
    source_system_id: str
    source_database: str
    source_schema: str
    source_table: str
    capture_instance: str
    key: dict[str, Any] = Field(min_length=1)
    operation: OperationType
    old_row: dict[str, Any] | None = None
    new_row: dict[str, Any] | None = None
    changed_columns: frozenset[str] = frozenset()
    old_event_timestamp: date | datetime | None = None
    new_event_timestamp: date | datetime | None = None
    synchronized_at: datetime | None = None
    cdc_lsn: bytes = Field(min_length=1)
    change_identity: str = Field(min_length=1)
    staging_version: PositiveInt

    @field_validator("cdc_lsn")
    @classmethod
    def retain_binary_lsn(cls, value: bytes) -> bytes:
        return bytes(value)

    @model_validator(mode="after")
    def operation_has_required_images(self) -> "SourceChangeEvent":
        if self.operation == OperationType.INSERT and self.new_row is None:
            raise ValueError("insert events require new_row")
        if self.operation == OperationType.DELETE and self.old_row is None:
            raise ValueError("delete events require old_row")
        if self.operation == OperationType.UPDATE and (
            self.old_row is None or self.new_row is None
        ):
            raise ValueError("update events require old_row and new_row")
        return self
