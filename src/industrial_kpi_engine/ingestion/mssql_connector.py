"""Bounded pyodbc connections and parameterized SQL Server queries."""

import os
from collections.abc import Generator, Iterator, Mapping, Sequence
from contextlib import contextmanager
from threading import Lock
from time import sleep
from typing import Any, Literal

import pyodbc  # type: ignore[import-not-found]
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.pool import QueuePool
from sqlglot import exp, parse
from sqlglot.errors import SqlglotError

from industrial_kpi_engine.configuration.models import MSSQLSourceConfig
from industrial_kpi_engine.core.exceptions import ConfigurationError, KPIEngineError

Row = dict[str, Any]
PollIsolation = Literal["read_committed", "snapshot"]
_TRANSIENT = {"08001", "08003", "08006", "08S01", "HYT00", "HYT01"}


class MSSQLError(KPIEngineError):
    """MSSQL connection or query failure."""

    def __init__(self, message: str, *, sqlstate: str | None = None) -> None:
        super().__init__(message)
        self.retryable = sqlstate in _TRANSIENT


def _state(error: pyodbc.Error) -> str:
    value = str(error.args[0]) if error.args else ""
    return value if len(value) == 5 and value.isascii() and value.isalnum() else "unknown"


def _connection_hint(error: pyodbc.Error, state: str) -> str:
    # Match driver diagnostics without printing connection details or credentials.
    detail = " ".join(str(part) for part in error.args[1:]).casefold()
    if "target principal name is incorrect" in detail or "does not match host name" in detail:
        return "TLS certificate name mismatch. Use the SQL Server hostname on its certificate."
    if (
        "certificate chain was issued by an authority that is not trusted" in detail
        or "unable to get local issuer certificate" in detail
        or "self-signed certificate" in detail
    ):
        return "TLS certificate issuer is untrusted. Ask your DBA for the trusted CA certificate."
    if "ssl provider" in detail or "tls handshake" in detail:
        return "TLS negotiation failed. Ask your DBA to check the certificate and TLS settings."
    if state == "28000" or "login failed" in detail:
        return "SQL Server rejected the login. Check authentication and database access."
    return "Check the driver, network, TLS and authentication."


def quote_identifier(name: str) -> str:
    if not name.strip() or len(name.encode("utf-16-le")) > 256 or any(ord(c) < 32 for c in name):
        raise ConfigurationError("Invalid SQL Server identifier")
    return "[" + name.replace("]", "]]") + "]"


def _odbc_value(value: str) -> str:
    if "\x00" in value:
        raise ConfigurationError("ODBC settings cannot contain NUL characters")
    return "{" + value.replace("}", "}}") + "}"


def _require_read_query(sql: str) -> None:
    try:
        statements = [statement for statement in parse(sql, read="tsql") if statement is not None]
    except SqlglotError:
        raise MSSQLError("Unsupported SQL syntax in read-only MSSQL connection") from None
    if (
        len(statements) != 1
        or not isinstance(statements[0], exp.Select | exp.SetOperation)
        or statements[0].find(exp.Into, exp.DML, exp.DDL, exp.Command, exp.Lock) is not None
    ):
        raise MSSQLError("Read-only MSSQL queries require a single SELECT without INTO or locks")


class MSSQLConnector:
    """One configured source server with database-specific connection pools."""

    def __init__(
        self, config: MSSQLSourceConfig, *, environment: Mapping[str, str] | None = None
    ) -> None:
        self.config = config
        self._environment = os.environ if environment is None else environment
        self._pools: dict[tuple[str, PollIsolation | None], QueuePool] = {}
        self._lock = Lock()
        self._closed = False

    def _connection_string(self, database: str) -> str:
        def required(field: str, name: str) -> str:
            value = self._environment.get(name)
            if not value:
                raise ConfigurationError(
                    f"MSSQL source {self.config.source_id}: set {field} in YAML or set {name}"
                )
            return value

        config = self.config
        server, dsn = config.server, config.dsn
        if server is None and dsn is None:
            server = self._environment.get(config.server_env)
            dsn = self._environment.get(config.dsn_env)
        options = {
            "Database": database,
            "Encrypt": "yes",
            "TrustServerCertificate": "yes" if config.trust_server_certificate else "no",
            "ApplicationIntent": "ReadOnly" if config.read_only else "ReadWrite",
            "ConnectRetryCount": "0",
        }
        if server:
            options.update(Driver=config.driver, Server=server)
        elif dsn:
            options["DSN"] = dsn
        else:
            raise ConfigurationError(
                f"MSSQL source {config.source_id}: set server or dsn in YAML, "
                f"or set {config.server_env} or {config.dsn_env}"
            )
        if config.authentication == "windows":
            options["Trusted_Connection"] = "yes"
        elif config.username is not None or config.password is not None:
            if config.username is None or config.password is None:
                raise ConfigurationError(
                    f"MSSQL source {config.source_id}: supply both username and password in YAML"
                )
            options.update(
                Trusted_Connection="no",
                UID=config.username.get_secret_value(),
                PWD=config.password.get_secret_value(),
            )
        else:
            options.update(
                Trusted_Connection="no",
                UID=required("username", config.username_env),
                PWD=required("password", config.password_env),
            )
        return ";".join(f"{key}={_odbc_value(value)}" for key, value in options.items())

    def _open(self, database: str, poll_isolation: PollIsolation | None) -> pyodbc.Connection:
        connection_string = self._connection_string(database)
        for attempt in range(self.config.connection_retries + 1):
            try:
                conn = pyodbc.connect(
                    connection_string,
                    timeout=self.config.connection_timeout_seconds,
                    autocommit=False,
                )
            except pyodbc.Error as exc:
                state = _state(exc)
                if state not in _TRANSIENT or attempt == self.config.connection_retries:
                    raise MSSQLError(
                        f"Cannot connect to MSSQL source {self.config.source_id}/{database} "
                        f"(SQLSTATE {state}). {_connection_hint(exc, state)}",
                        sqlstate=state,
                    ) from None
                sleep(min(0.25 * 2**attempt, 2))
            else:
                try:
                    conn.timeout = self.config.query_timeout_seconds
                    if poll_isolation is not None:
                        cursor = conn.cursor()
                        try:
                            cursor.execute(
                                "SET TRANSACTION ISOLATION LEVEL SNAPSHOT"
                                if poll_isolation == "snapshot"
                                else "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
                            )
                            cursor.execute("SET LOCK_TIMEOUT 1000")
                            cursor.execute("SET DEADLOCK_PRIORITY LOW")
                        finally:
                            cursor.close()
                        conn.commit()
                except pyodbc.Error as exc:
                    conn.close()
                    raise MSSQLError(
                        f"Cannot configure MSSQL session for {self.config.source_id}/{database} "
                        f"(SQLSTATE {_state(exc)})"
                    ) from None
                return conn
        raise AssertionError("Unreachable connection retry state")

    @contextmanager
    def connect(
        self, database: str | None = None, *, poll_isolation: PollIsolation | None = None
    ) -> Iterator[Any]:
        """Lease a connection. Returning it to the pool rolls back open transactions."""
        name = self.config.database if database is None else database
        quote_identifier(name)
        key = name, poll_isolation
        with self._lock:
            if self._closed:
                raise MSSQLError("MSSQL connector is closed")
            pool = self._pools.get(key)
            if pool is None:
                if len(self._pools) >= self.config.max_database_pools:
                    raise MSSQLError("MSSQL database pool limit reached")
                pool = self._pools[key] = QueuePool(
                    lambda: self._open(name, poll_isolation),
                    pool_size=self.config.pool_size,
                    max_overflow=0,
                    timeout=self.config.connection_timeout_seconds,
                )
        try:
            connection = pool.connect()
        except PoolTimeout:
            raise MSSQLError(f"MSSQL pool checkout timed out for {name}") from None
        try:
            yield connection
        except pyodbc.Error as exc:
            state = _state(exc)
            if state.startswith("08"):
                connection.invalidate()
            raise MSSQLError(
                f"MSSQL query failed for {self.config.source_id}/{name} (SQLSTATE {state})",
                sqlstate=state,
            ) from None
        finally:
            with self._lock:
                if self._closed:
                    connection.invalidate()
                connection.close()

    def fetch_batches(
        self,
        sql: str,
        params: Sequence[Any] = (),
        batch_size: int = 1000,
        *,
        database: str | None = None,
        poll_isolation: PollIsolation | None = None,
    ) -> Generator[list[Row], None, None]:
        """Fetch bounded batches. Close the iterator when abandoning iteration early."""
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        with self.query_cursor(sql, params, database=database, poll_isolation=poll_isolation) as cursor:
            if cursor.description is None:
                return
            names = tuple(column[0] for column in cursor.description)
            if len(set(names)) != len(names):
                raise MSSQLError("Query result has duplicate column names. Alias each column.")
            while rows := cursor.fetchmany(batch_size):
                yield [dict(zip(names, row, strict=True)) for row in rows]

    @contextmanager
    def query_cursor(
        self, sql: str, params: Sequence[Any], *, database: str | None = None,
        poll_isolation: PollIsolation | None = None,
    ) -> Iterator[Any]:
        if self.config.read_only:
            _require_read_query(sql)
        with self.connect(database, poll_isolation=poll_isolation) as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(sql, tuple(params))
                yield cursor
            finally:
                cursor.close()

    def execute(
        self, sql: str, params: Sequence[Any] = (), *, database: str | None = None
    ) -> list[Row]:
        return [
            row for batch in self.fetch_batches(sql, params, database=database) for row in batch
        ]

    def health_check(self, database: str | None = None) -> bool:
        return self.execute("SELECT 1 AS healthy", database=database) == [{"healthy": 1}]

    def close(self) -> None:
        with self._lock:
            self._closed = True
            for pool in self._pools.values():
                pool.dispose()
            self._pools.clear()

    def __enter__(self) -> "MSSQLConnector":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
