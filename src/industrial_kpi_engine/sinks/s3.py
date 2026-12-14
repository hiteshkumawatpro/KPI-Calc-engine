"""Append-only partitioned Parquet history with event-addressed replay."""

from base64 import b64decode
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date
from os import getenv

import boto3  # type: ignore[import-untyped]
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]
from botocore.config import Config  # type: ignore[import-untyped]
from botocore.exceptions import BotoCoreError, ClientError  # type: ignore[import-untyped]

from industrial_kpi_engine.configuration.models import AppConfig
from industrial_kpi_engine.core.exceptions import ConfigurationError
from industrial_kpi_engine.messaging.results import OutputError, PublishedResult
from industrial_kpi_engine.models.enums import Granularity

_SCHEMA = pa.schema(
    [
        ("schema_version", pa.uint8()),
        ("event_id", pa.string()),
        ("kpi_id", pa.string()),
        ("formula_version", pa.string()),
        ("plant_id", pa.string()),
        ("dimensions", pa.map_(pa.string(), pa.string())),
        ("granularity", pa.string()),
        ("period_id", pa.string()),
        ("period_start", pa.timestamp("us", tz="UTC")),
        ("period_end", pa.timestamp("us", tz="UTC")),
        ("result_type", pa.string()),
        ("result_value", pa.binary()),
        ("result_status", pa.string()),
        ("quality", pa.string()),
        ("staging_version", pa.uint64()),
        ("result_version", pa.uint64()),
        ("calculated_at", pa.timestamp("us", tz="UTC")),
        ("data_before", pa.timestamp("us", tz="UTC")),
    ],
    metadata={b"result_value_codec": b"industrial-kpi-state-v1"},
)


class S3Sink:
    def __init__(self, config: AppConfig) -> None:
        bucket = getenv(config.s3.bucket_env)
        if not bucket:
            raise ConfigurationError(f"Set {config.s3.bucket_env} for S3 output")
        self.bucket = bucket
        self.prefix = config.s3.prefix.strip("/")
        self.client = boto3.client(
            "s3",
            region_name=config.s3.region,
            config=Config(
                connect_timeout=config.output.timeout_seconds,
                read_timeout=config.output.timeout_seconds,
                retries={"total_max_attempts": 1},
            ),
        )

    def write(self, records: Sequence[PublishedResult]) -> None:
        events = {event.event_id: event for event in records}
        with ThreadPoolExecutor(max_workers=8, thread_name_prefix="s3-output") as pool:
            for _ in pool.map(self._upload, events.values()):
                pass

    def _upload(self, event: PublishedResult) -> None:
        if event.granularity == Granularity.BUCKET:
            day = event.period_start.astimezone(UTC).date()
        else:
            suffix = {Granularity.MONTH: "-01", Granularity.YEAR: "-01-01"}.get(
                event.granularity, ""
            )
            day = date.fromisoformat(event.period_id.split("/")[0] + suffix)
        parts = [self.prefix] if self.prefix else []
        parts.extend((f"granularity={event.granularity.value}", f"year={day.year:04}"))
        if event.granularity != Granularity.YEAR:
            parts.append(f"month={day.month:02}")
        if event.granularity in {Granularity.BUCKET, Granularity.SHIFT, Granularity.DAY}:
            parts.append(f"date={day.isoformat()}")
        parts.append(f"{event.event_id}.parquet")
        row = event.model_dump()
        row["dimensions"] = list(event.dimensions.items())
        row["result_value"] = b64decode(event.result_value, validate=True)
        buffer = pa.BufferOutputStream()
        pq.write_table(pa.Table.from_pylist([row], schema=_SCHEMA), buffer, compression="zstd")
        try:
            self.client.put_object(
                Bucket=self.bucket,
                Key="/".join(parts),
                Body=buffer.getvalue().to_pybytes(),
                IfNoneMatch="*",
            )
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                raise OutputError(f"S3 upload failed for event {event.event_id}") from exc
        except BotoCoreError as exc:
            raise OutputError(f"S3 upload failed for event {event.event_id}") from exc

    def close(self) -> None:
        self.client.close()
