"""Bounded, read-only SQL Server previews for the operator dashboard."""

from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from industrial_kpi_engine.bucket_engine.calendar import ProductionCalendar
from industrial_kpi_engine.configuration.models import AppConfig, MSSQLSourceConfig
from industrial_kpi_engine.core.exceptions import ConfigurationError
from industrial_kpi_engine.core.json_response import json_response

_ROW_LIMIT = 200
_BYTE_LIMIT = 2 * 1024 * 1024
_PERIOD_PARAMETERS = {"period_start", "period_end", "period_shift", "period_label_date"}


@dataclass(frozen=True, slots=True)
class PreviewStatement:
    source: MSSQLSourceConfig
    database: str
    databases: tuple[str, ...]
    sql: str
    params: tuple[Any, ...]
    period: dict[str, Any]


def source_databases(config: AppConfig) -> dict[str, list[str]]:
    databases = {source.source_id: {source.database} for source in config.mssql.sources}
    for table in config.mssql.tables:
        if table.source_id in databases:
            databases[table.source_id].add(table.database)
    for kpi in config.calengine.kpis.values():
        for source_id, database, _, _ in kpi.sources:
            if source_id in databases:
                databases[source_id].add(database)
    by_server: dict[str, set[str]] = {}
    for source in config.mssql.sources:
        by_server.setdefault(source.server.casefold(), set()).update(databases[source.source_id])
    return {
        source.source_id: sorted(by_server[source.server.casefold()], key=str.casefold)
        for source in config.mssql.sources
    }


def _route_query(
    config: AppConfig, request: dict[str, Any], catalogs: tuple[str, ...], unqualified: bool,
) -> tuple[MSSQLSourceConfig, str, tuple[str, ...]]:
    available = source_databases(config)
    source_id = request.get("source") or ""
    default_db = request.get("database") or ""
    if not isinstance(source_id, str) or (source_id and source_id not in available):
        raise ConfigurationError("Select a configured SQL Server source")
    if not isinstance(default_db, str):
        raise ConfigurationError("Select a configured default database")
    required = set(catalogs)
    if default_db:
        required.add(default_db.casefold())
    known = {name.casefold() for names in available.values() for name in names}
    if unknown := required - known:
        raise ConfigurationError(f"Configure the SQL Server databases {', '.join(sorted(unknown))}")
    candidates = [
        source for source in config.mssql.sources
        if (not source_id or source.source_id == source_id)
        and required.issubset(name.casefold() for name in available[source.source_id])
    ]
    if not candidates:
        raise ConfigurationError(
            "Select a SQL Server source that can reach every referenced database on one instance"
        )
    if len({source.server.casefold() for source in candidates}) > 1:
        raise ConfigurationError("More than one SQL Server fits this query. Select a source.")
    if unqualified and len(catalogs) > 1 and not (default_db or source_id):
        raise ConfigurationError(
            "Choose a default database or qualify every physical table as database.schema.table"
        )
    preferred = default_db.casefold() or (catalogs[0] if catalogs and not source_id else "")
    source = next((item for item in candidates if item.database.casefold() == preferred),
                  candidates[0])
    names = {name.casefold(): name for name in available[source.source_id]}
    database = names[preferred] if preferred else source.database
    scope = list(catalogs)
    if unqualified or not scope:
        scope.append(database.casefold())
    return source, database, tuple(names[name] for name in dict.fromkeys(scope))


def _period(config: AppConfig, request: dict[str, Any]) -> dict[str, Any]:
    calendar = ProductionCalendar(config.calendar, config.shifts, allow_gaps=True)
    try:
        start = datetime.fromisoformat(request["period_start"])
        end = datetime.fromisoformat(request["period_end"])
        if start.tzinfo is not None or end.tzinfo is not None or start >= end:
            raise ValueError
        instants = [value.replace(tzinfo=calendar.zone) for value in (start, end)]
        if any(value.utcoffset() != value.replace(fold=1).utcoffset() for value in instants):
            raise ValueError
        lower, upper = (value.astimezone(UTC) for value in instants)
        day = calendar.production_date(lower)
        shift_id = next(
            (shift.id.rsplit("/", 1)[-1] for shift in calendar.shifts_on(day)
             if shift.interval.start <= lower and upper <= shift.interval.end),
            None,
        )
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ConfigurationError(
            "Choose valid local period datetimes with the end after the start"
        ) from None
    shift_name = next((shift.name for shift in config.shifts.shifts if shift.id == shift_id), "All")
    return {"period_start": start, "period_end": end,
            "period_label_date": day, "period_shift": shift_name}


def _sort_aliases_for_sql_server(tree: Any) -> None:
    from sqlglot import exp

    for select in tree.find_all(exp.Select):
        order = select.args.get("order")
        if not isinstance(order, exp.Order):
            continue
        aliases = {item.alias.casefold(): item.this for item in select.expressions
                   if isinstance(item, exp.Alias)}
        items = []
        for item in order.expressions:
            column = item.this
            if isinstance(item, exp.Ordered) and isinstance(column, exp.Column) and not column.table:
                expression = aliases.get(column.name.casefold())
                nulls_first = bool(item.args.get("nulls_first"))
                native_nulls_first = not item.args.get("desc")
                if expression is not None and nulls_first != native_nulls_first:
                    # SQL Server accepts an ORDER BY alias on its own, but not inside CASE.
                    rank = exp.Case(
                        ifs=[exp.If(
                            this=exp.Is(this=expression.copy(), expression=exp.Null()),
                            true=exp.Literal.number(0 if nulls_first else 1),
                        )],
                        default=exp.Literal.number(1 if nulls_first else 0),
                    )
                    items.append(exp.Ordered(this=rank, nulls_first=True))
                    item.set("nulls_first", native_nulls_first)
            items.append(item)
        order.set("expressions", items)


def compile_preview(config: AppConfig, request: dict[str, Any]) -> PreviewStatement:
    from sqlglot import Dialect, exp
    from sqlglot.errors import ErrorLevel, SqlglotError
    from sqlglot.optimizer.scope import traverse_scope
    from sqlglot.tokens import TokenType

    from industrial_kpi_engine.sql_engine.analyzer import table_sources
    from industrial_kpi_engine.sql_engine.parser import parse_query

    sql = request.get("sql")
    if not isinstance(sql, str) or not sql.strip():
        raise ConfigurationError("Enter a read-only SELECT query")
    dialect = request.get("dialect", "tsql")
    if dialect not in ("duckdb", "tsql"):
        raise ConfigurationError("Choose DuckDB KPI SQL or SQL Server syntax")
    tree = parse_query(sql, dialect)
    tables = [table for scope in traverse_scope(tree) for _, table in table_sources(scope)]
    catalogs = tuple(dict.fromkeys(
        table.catalog.casefold() for table in tree.find_all(exp.Table) if table.catalog
    ))
    source, database, databases = _route_query(
        config, request, catalogs, any(not table.catalog for table in tables),
    )
    names = Counter(parameter.name for parameter in tree.find_all(exp.Placeholder))
    unknown = names.keys() - _PERIOD_PARAMETERS
    if unknown:
        raise ConfigurationError(f"Unsupported preview parameters {', '.join(sorted(unknown))}")
    period = _period(config, request) if names else {}
    try:
        generator = Dialect.get_or_raise("tsql")
        if dialect == "duckdb":
            _sort_aliases_for_sql_server(tree)
            statement = tree.sql(dialect="tsql", unsupported_level=ErrorLevel.IMMEDIATE)
            parse_query(statement, "tsql")
            if len(databases) > 1:
                # DuckDB compares normalized text independently of the source databases' collations.
                for key in list(tree.find_all(exp.Lower)):
                    key.replace(exp.Collate(
                        this=key.copy(), expression=exp.Var(this="Latin1_General_100_BIN2"),
                    ))
                statement = tree.sql(dialect="tsql", unsupported_level=ErrorLevel.IMMEDIATE)
        else:
            statement = sql
        tokens = generator.tokenize(statement)
    except (SqlglotError, RecursionError):
        raise ConfigurationError("This query could not be rendered safely for SQL Server") from None

    parts = []
    ordered_names = []
    last = 0
    for marker, name in zip(tokens, tokens[1:], strict=False):
        if marker.token_type not in {TokenType.COLON, TokenType.PARAMETER} or name.text not in period:
            continue
        parts.extend((statement[last:marker.start], "?"))
        last = name.end + 1
        ordered_names.append(name.text)
    if Counter(ordered_names) != Counter(parameter.name for parameter in tree.find_all(exp.Placeholder)):
        raise ConfigurationError("Could not bind the SQL Server period parameters safely")
    parts.append(statement[last:])
    return PreviewStatement(
        source, database, databases, "".join(parts), tuple(period[name] for name in ordered_names), period,
    )


def preview(config: AppConfig, request: dict[str, Any]) -> dict[str, Any]:
    try:
        from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector
    except ImportError:
        raise ConfigurationError("Install the MSSQL dependencies to run source queries") from None

    compiled = compile_preview(config, request)
    source = compiled.source

    read_only = source.model_copy(update={
        "read_only": True,
        "connection_timeout_seconds": min(10, source.connection_timeout_seconds),
        "query_timeout_seconds": min(15, source.query_timeout_seconds),
        "connection_retries": 0,
    })
    rows = []
    size = 0
    truncated = False
    with MSSQLConnector(read_only) as connector:
        with connector.query_cursor(compiled.sql, compiled.params, database=compiled.database,
                                    poll_isolation="read_committed") as cursor:
            columns = [column[0] or f"Column {index}" for index, column in enumerate(
                cursor.description or (), 1
            )]
            for _ in range(_ROW_LIMIT + 1):
                raw = cursor.fetchone()
                if raw is None:
                    break
                row = tuple(raw)
                size += len(json_response(row))
                if len(rows) == _ROW_LIMIT or size > _BYTE_LIMIT:
                    truncated = True
                    break
                rows.append(row)
    return {"source": source.source_id, "database": compiled.database, "databases": compiled.databases,
            "columns": columns, "rows": rows, "truncated": truncated, "period": compiled.period}
