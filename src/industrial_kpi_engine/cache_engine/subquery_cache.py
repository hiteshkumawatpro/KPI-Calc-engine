"""Replace proven independent derived queries and CTEs with leased Arrow scans."""

from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, ExitStack, contextmanager, suppress
from typing import Any
from uuid import uuid4

import duckdb
import pyarrow as pa  # type: ignore[import-untyped]
from sqlglot import exp
from sqlglot.optimizer.scope import traverse_scope

from industrial_kpi_engine.cache_engine.cache_key import CacheError
from industrial_kpi_engine.sql_engine.analyzer import SQLCatalog, dependencies, parameters
from industrial_kpi_engine.sql_engine.executor import CompiledPlan
from industrial_kpi_engine.sql_engine.subquery_analyzer import Subquery
from industrial_kpi_engine.sql_engine.translator import render


def _schema(
    connection: duckdb.DuckDBPyConnection, sql: str, params: dict[str, Any]
) -> tuple[tuple[str, str], ...]:
    return tuple(
        (name, dtype)
        for name, dtype, *_ in connection.execute(
            "DESCRIBE " + sql,
            params,
        ).fetchall()
    )


def _unregister(connection: duckdb.DuckDBPyConnection, name: str) -> None:
    with suppress(duckdb.Error):
        connection.unregister(name)


@contextmanager
def rewrite(
    connection: duckdb.DuckDBPyConnection,
    plan: CompiledPlan,
    catalog: SQLCatalog,
    values: Mapping[str, Any],
    load: Callable[[Subquery, str, dict[str, Any]], AbstractContextManager[pa.Table | None]],
) -> Iterator[tuple[str, dict[str, Any], int]]:
    tree = plan.optimized_ast
    allow = {
        query.scope_id: query
        for query in plan.subqueries
        if query.cache_eligible and not query.correlation_keys
    }
    registered: set[str] = set()
    # Inner candidates can be used when an enclosing candidate is not admitted.
    replaced_scopes: set[int] = set()
    with ExitStack() as stack:
        for scope in reversed(traverse_scope(tree)[:-1]):
            node: exp.Expression = scope.expression
            scope_id = node.meta.get("scope_id")
            candidate = allow.get(scope_id) if isinstance(scope_id, int) else None
            wrapper = node.parent
            ancestor = node.parent
            blocked = False
            while ancestor is not None:
                if id(ancestor) in replaced_scopes:
                    blocked = True
                    break
                ancestor = ancestor.parent
            if blocked or candidate is None or not isinstance(node, exp.Select):
                continue
            if not (
                isinstance(wrapper, exp.CTE)
                or (
                    isinstance(wrapper, exp.Subquery)
                    and isinstance(wrapper.parent, exp.From | exp.Join)
                    and wrapper.alias
                    and not wrapper.args.get("pivots")
                )
            ):
                continue
            isolated = traverse_scope(node.copy())
            if not isolated or any(scope.external_columns for scope in isolated):
                continue
            tables, _ = dependencies(isolated[-1], catalog)
            if tables != candidate.tables:
                continue
            child_sql = render(node, catalog, strict=True)
            bound = {name: values[name] for name in parameters(node)}
            data = stack.enter_context(load(candidate, child_sql, bound))
            if data is None or len({name.lower() for name in data.column_names}) != len(
                data.column_names
            ):
                continue
            name = "_kpi_cache_" + uuid4().hex
            connection.register(name, data)
            stack.callback(_unregister, connection, name)
            declared = _schema(connection, child_sql, bound)
            cached = _schema(connection, f'SELECT * FROM "{name}"', {})
            if declared != cached:
                continue
            registered.add(name)
            replaced_scopes.update(id(descendant) for descendant in node.walk())
            # Keep the original wrapper and its output alias list.
            node.replace(
                exp.select(*(exp.column(name, quoted=True) for name in data.column_names)).from_(
                    exp.Table(this=exp.to_identifier(name, quoted=True))
                )
            )
        if registered:
            sql = render(tree, catalog, strict=True, internal_tables=frozenset(registered))
            binds = {name: values[name] for name in parameters(tree)}
            if _schema(connection, sql, binds) != _schema(
                connection,
                plan.optimized_sql,
                dict(values),
            ):
                raise CacheError("Cached substitution would change the parent query schema")
            yield sql, binds, len(registered)
        else:
            yield plan.optimized_sql, dict(values), 0
