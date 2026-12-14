"""Mocked pyodbc and SQL Server catalog tests. No server is contacted."""

from dataclasses import replace
from unittest.mock import Mock

import pyodbc
import pytest
from pydantic import ValidationError

from industrial_kpi_engine.configuration.models import (
    MSSQLConfig,
    MSSQLSourceConfig,
    MSSQLTableOverride,
)
from industrial_kpi_engine.ingestion.cdc_discovery import CDCDiscovery
from industrial_kpi_engine.ingestion.mssql_connector import (
    MSSQLConnector,
    MSSQLError,
    quote_identifier,
)
from industrial_kpi_engine.ingestion.schema_discovery import ColumnMetadata, SchemaDiscovery
from industrial_kpi_engine.ingestion.source_registry import SourceRegistry
from industrial_kpi_engine.ingestion.type_mapper import map_type


def source(**overrides):
    return MSSQLSourceConfig(source_id="plant", database="Production", **overrides)


def test_config_and_identifier_validation():
    with pytest.raises(ValidationError, match="query_timeout_seconds"):
        source(query_timeout_seconds=0)
    with pytest.raises(ValidationError, match="source IDs"):
        MSSQLConfig(sources=(source(), source()))
    assert quote_identifier("weird].name") == "[weird]].name]"


def test_pool_batch_parameters_and_cleanup(monkeypatch):
    cursor = Mock(description=(("value",),))
    cursor.fetchmany.side_effect = [[(1,), (None,)], [(3,)], []]
    connection = Mock()
    connection.cursor.return_value = cursor
    open_odbc = Mock(return_value=connection)
    monkeypatch.setattr(pyodbc, "connect", open_odbc)
    with MSSQLConnector(
        source(),
        environment={
            "KPI_MSSQL_SERVER": "host",
            "KPI_MSSQL_USERNAME": "reader",
            "KPI_MSSQL_PASSWORD": "value};ignored=x",
        },
    ) as connector:
        assert list(connector.fetch_batches("SELECT ? AS value", (1,), 2)) == [
            [{"value": 1}, {"value": None}],
            [{"value": 3}],
        ]
        cursor.execute.assert_called_once_with("SELECT ? AS value", (1,))
        cursor.close.assert_called_once()
        connection.rollback.assert_called_once()
        with connector.connect():
            assert open_odbc.call_count == 1
        with connector.connect("Other"):
            assert open_odbc.call_count == 2
        assert "Database={Other}" in open_odbc.call_args.args[0]
        assert "PWD={value}};ignored=x}" in open_odbc.call_args.args[0]
        assert connection.timeout == 30
        assert open_odbc.call_args.kwargs == {"timeout": 5, "autocommit": False}
    assert connection.close.call_count == 2
    with pytest.raises(MSSQLError, match="closed"):
        connector.health_check()


def test_transient_connection_retry_and_safe_error(monkeypatch):
    conn = Mock()
    conn.cursor.return_value = Mock(description=None)
    open_odbc = Mock(
        side_effect=[
            pyodbc.Error("08S01", "temporary"),
            conn,
            pyodbc.Error("28000", "sensitive diagnostic"),
        ]
    )
    monkeypatch.setattr(pyodbc, "connect", open_odbc)
    monkeypatch.setattr("industrial_kpi_engine.ingestion.mssql_connector.sleep", Mock())
    with MSSQLConnector(
        source(authentication="windows"), environment={"KPI_MSSQL_DSN": "reader"}
    ) as connector:
        with connector.connect():
            assert open_odbc.call_count == 2
        with pytest.raises(MSSQLError, match="28000") as error:
            connector.health_check("Other")
        assert "sensitive diagnostic" not in str(error.value)
        assert open_odbc.call_count == 3
        assert "Trusted_Connection={yes}" in open_odbc.call_args.args[0]


@pytest.mark.parametrize(
    "sql", ["DELETE FROM dbo.t", "SELECT * INTO dbo.t FROM dbo.s", "SELECT 1; UPDATE t SET x = 2"]
)
def test_read_only_rejects_writes_before_checkout(sql):
    with (
        MSSQLConnector(source(), environment={}) as connector,
        pytest.raises(MSSQLError, match="single SELECT"),
    ):
        connector.execute(sql)


def test_does_not_retry_query_errors_and_closes_cursor(monkeypatch):
    cursor = Mock()
    cursor.execute.side_effect = pyodbc.Error("08S01", "write outcome unknown")
    conn = Mock()
    conn.cursor.return_value = cursor
    open_odbc = Mock(return_value=conn)
    monkeypatch.setattr(pyodbc, "connect", open_odbc)
    with (
        MSSQLConnector(
            source(read_only=False, authentication="windows"),
            environment={"KPI_MSSQL_DSN": "reader"},
        ) as connector,
        pytest.raises(MSSQLError, match="08S01"),
    ):
        connector.execute("UPDATE t SET x = 1")
    cursor.close.assert_called_once()
    cursor.execute.assert_called_once()
    open_odbc.assert_called_once()


def col(name, ordinal=1, base_type="int"):
    return ColumnMetadata(
        name,
        ordinal,
        base_type,
        base_type,
        4,
        10,
        0,
        False,
        False,
        False,
        None,
    )


def test_type_mapping():
    assert (
        map_type(
            replace(col("qty", base_type="decimal"), precision=38, scale=12, is_nullable=True)
        ).duckdb_type
        == "DECIMAL(38,12)"
    )
    assert map_type(col("legacy", base_type="datetime")).duckdb_type == "TIMESTAMP"
    assert map_type(replace(col("seen", base_type="datetime2"), scale=7)).warning
    assert map_type(col("offset", base_type="datetimeoffset")).duckdb_type == "TIMESTAMPTZ"
    assert map_type(col("sequence", base_type="binary")).duckdb_type == "BLOB"
    assert map_type(col("shape", base_type="geography")).duckdb_type is None


def test_mock_catalog_and_registry(monkeypatch):
    from dataclasses import asdict

    from industrial_kpi_engine.ingestion.mssql_connector import _require_read_query

    lsn = b"\x00\xff\x01\x02\x03\x04\x05\x06\x07\x08"
    tables = [
        dict(schema_name="dbo", table_name="events", object_id=1, is_tracked_by_cdc=True),
        dict(schema_name="other", table_name="events", object_id=2, is_tracked_by_cdc=False),
    ]

    def execute(sql, params=(), *, database=None):
        _require_read_query(sql)
        if "HAS_DBACCESS" in sql:
            assert database == "master"
            return [dict(name="Production", is_cdc_enabled=True)]
        if "DB_ID()" in sql:
            return [dict(is_cdc_enabled=database == "Production")]
        if "FROM sys.schemas" in sql:
            return [dict(name="dbo"), dict(name="empty"), dict(name="other")]
        if "FROM sys.tables" in sql:
            return [
                t for t in tables if not params or (t["schema_name"], t["table_name"]) == params
            ]
        if "FROM sys.columns" in sql:
            return [
                asdict(c)
                for c in (col("plant"), col("sequence", 2), col("observed", 3, "datetime2"))
            ]
        if "FROM sys.indexes" in sql:
            if params == (2,):
                return []
            index = dict(
                index_id=1,
                name="PK",
                type_desc="CLUSTERED",
                is_unique=True,
                is_primary_key=True,
                is_disabled=False,
                has_filter=False,
                is_hypothetical=False,
            )
            return [
                dict(index, column_name="sequence", key_ordinal=1, is_included_column=False),
                dict(index, column_name="plant", key_ordinal=2, is_included_column=False),
            ]
        if "get_max_lsn" in sql:
            return [dict(lsn=memoryview(lsn))]
        if "cdc.change_tables" in sql:
            return [
                dict(
                    object_id=10,
                    capture_instance="v1",
                    supports_net_changes=True,
                    index_name="PK",
                    minimum_lsn=bytearray(lsn),
                ),
                dict(
                    object_id=11,
                    capture_instance="v2",
                    supports_net_changes=False,
                    index_name=None,
                    minimum_lsn=bytes(10),
                ),
            ]
        if "cdc.captured_columns" in sql:
            return [dict(column_name="plant"), dict(column_name="sequence")]
        assert "cdc.index_columns" in sql
        return [dict(column_name="sequence"), dict(column_name="plant")] if params == (10,) else []

    with MSSQLConnector(source()) as connector:
        monkeypatch.setattr(connector, "execute", execute)
        schema = SchemaDiscovery(connector)
        assert schema.list_databases()[0].cdc_enabled
        assert schema.list_schemas("Production") == ("dbo", "empty", "other")
        assert schema.get_primary_key("Production", "dbo", "events") == ("sequence", "plant")
        assert schema.get_primary_key("Production", "other", "events") == ()
        assert (
            not CDCDiscovery(schema).get_cdc_metadata("Archive", "other", "events").database_enabled
        )
        registry = SourceRegistry(
            [
                MSSQLTableOverride(
                    source_id="plant",
                    database="Production",
                    table="events",
                    event_timestamp_column="observed",
                    target_table="production_events",
                    key_index="PK",
                )
            ]
        )
        tracked, untracked = registry.discover(connector)
        assert registry.get("plant", "Production", "dbo", "events") == tracked
        assert tracked.has_reliable_key and not untracked.has_reliable_key
        assert tracked.target_table == "production_events" != untracked.target_table
        assert tracked.event_timestamp_column == "observed"
        assert tracked.cdc.maximum_lsn == lsn
        first, second = tracked.cdc.instances
        assert first.minimum_lsn == lsn
        assert first.supports_net_changes and first.key_columns == tracked.unique_key
        assert second.minimum_lsn is None and not second.supports_net_changes
        assert not untracked.cdc.table_enabled
