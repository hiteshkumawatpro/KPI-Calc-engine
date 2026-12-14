"""MSSQL projection of the latest reporting-period revisions."""

from collections.abc import Sequence
from decimal import Decimal

from industrial_kpi_engine.configuration.models import DestinationConfig
from industrial_kpi_engine.core.exceptions import ConfigurationError
from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector, quote_identifier
from industrial_kpi_engine.messaging.results import PublishedResult
from industrial_kpi_engine.models.enums import Granularity, ValuePresence


class MSSQLSink:
    def __init__(self, config: DestinationConfig) -> None:
        if config.connection is None or config.connection.read_only:
            raise ConfigurationError(
                "Set destination.connection with read_only: false for MSSQL output"
            )
        self.connector = MSSQLConnector(config.connection)
        schema = quote_identifier(config.schema_name)
        self.tables = {
            level: f"{schema}.[kpi_{level.value}]"
            for level in (Granularity.SHIFT, Granularity.DAY, Granularity.MONTH, Granularity.YEAR)
        }

    def initialize(self) -> None:
        with self.connector.connect() as connection:
            cursor = connection.cursor()
            try:
                for table in self.tables.values():
                    cursor.execute(
                        f"""
                        IF OBJECT_ID(?, 'U') IS NULL
                        CREATE TABLE {table} (
                            series_key CHAR(64) PRIMARY KEY,
                            kpi_id NVARCHAR(128) NOT NULL,
                            period_id NVARCHAR(400) NOT NULL,
                            period_start DATETIMEOFFSET(6) NOT NULL,
                            period_end DATETIMEOFFSET(6) NOT NULL,
                            result_version DECIMAL(20,0) NOT NULL,
                            is_deleted BIT NOT NULL,
                            payload NVARCHAR(MAX) NOT NULL
                        )
                        """,
                        table,
                    )
                connection.commit()
            finally:
                cursor.close()

    def write(self, records: Sequence[PublishedResult]) -> None:
        grouped: dict[Granularity, dict[bytes, PublishedResult]] = {}
        for event in records:
            if event.granularity in self.tables:
                rows = grouped.setdefault(event.granularity, {})
                previous = rows.get(event.key)
                if previous is None or previous.result_version < event.result_version:
                    rows[event.key] = event
        if not grouped:
            return
        with self.connector.connect() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute("SET XACT_ABORT ON")
                for level in sorted(grouped):
                    rows = grouped[level]
                    cursor.executemany(
                        f"""
                        MERGE {self.tables[level]} WITH (HOLDLOCK) AS target
                        USING (SELECT CAST(? AS CHAR(64)) AS series_key,
                            CAST(? AS NVARCHAR(128)) AS kpi_id,
                            CAST(? AS NVARCHAR(400)) AS period_id,
                            CAST(? AS DATETIMEOFFSET(6)) AS period_start,
                            CAST(? AS DATETIMEOFFSET(6)) AS period_end,
                            CAST(? AS DECIMAL(20,0)) AS result_version,
                            CAST(? AS BIT) AS is_deleted,
                            CAST(? AS NVARCHAR(MAX)) AS payload) AS incoming
                        ON target.series_key = incoming.series_key
                        WHEN MATCHED AND incoming.result_version > target.result_version THEN
                            UPDATE SET period_start = incoming.period_start,
                                period_end = incoming.period_end,
                                result_version = incoming.result_version,
                                is_deleted = incoming.is_deleted, payload = incoming.payload
                        WHEN NOT MATCHED THEN
                            INSERT (series_key,kpi_id,period_id,period_start,period_end,
                                    result_version,is_deleted,payload)
                            VALUES (incoming.series_key,incoming.kpi_id,incoming.period_id,
                                    incoming.period_start,incoming.period_end,
                                    incoming.result_version,incoming.is_deleted,incoming.payload);
                        """,
                        [
                            (
                                key.decode(),
                                event.kpi_id,
                                event.period_id,
                                event.period_start.isoformat(),
                                event.period_end.isoformat(),
                                Decimal(event.result_version),
                                event.result_status == ValuePresence.MISSING,
                                event.model_dump_json(),
                            )
                            for key, event in sorted(rows.items())
                        ],
                    )
                connection.commit()
            finally:
                cursor.close()

    def close(self) -> None:
        self.connector.close()
