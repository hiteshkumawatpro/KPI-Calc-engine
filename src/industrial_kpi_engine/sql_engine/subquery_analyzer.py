"""Metadata for nested CTEs, derived tables, lateral and scalar subqueries."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from typing import Any

from sqlglot import exp
from sqlglot.optimizer.scope import Scope, traverse_scope

from industrial_kpi_engine.sql_engine.analyzer import (
    ColumnRef,
    SQLCatalog,
    TableIdentity,
    dependencies,
    nondeterminism,
    parameters,
    table_sources,
)
from industrial_kpi_engine.sql_engine.fingerprint import fingerprint, normalized


@dataclass(frozen=True, slots=True)
class Subquery:
    scope_id: int
    parent_scope_id: int | None
    fingerprint: str
    original_sql: str
    normalized_sql: str
    tables: tuple[TableIdentity, ...]
    columns: tuple[ColumnRef, ...]
    parameter_names: tuple[str, ...]
    correlation_keys: tuple[str, ...]
    deterministic: bool
    cache_eligible: bool
    reason: str
    bound_parameters: tuple[tuple[str, Any], ...] = ()

    def with_bindings(self, values: Mapping[str, Any]) -> "Subquery":
        return replace(
            self,
            bound_parameters=tuple(
                (name, values[name]) for name in self.parameter_names if name in values
            ),
        )


def _canonical(scope: Scope, independent: bool) -> exp.Expression:
    tree: exp.Expression = scope.expression.copy()
    if not independent or len(traverse_scope(tree)) != 1:
        return tree
    sources = table_sources(traverse_scope(tree)[0])
    aliases = {alias: f"_kpi_t{index}" for index, (alias, _) in enumerate(sources)}
    for alias, table in sources:
        table.set("alias", exp.TableAlias(this=exp.to_identifier(aliases[alias])))
    for column in tree.find_all(exp.Column):
        if column.table in aliases:
            column.set("table", exp.to_identifier(aliases[column.table]))
    return tree


def extract(
    original: exp.Expression,
    mapped: exp.Expression,
    catalog: SQLCatalog,
    *,
    context: Callable[[tuple[TableIdentity, ...]], str],
    source_dialect: str,
) -> tuple[Subquery, ...]:
    original_scopes = traverse_scope(original)
    scopes = traverse_scope(mapped)
    output = []
    for index, scope in enumerate(scopes[:-1]):
        if not isinstance(scope.expression, exp.Query):
            continue
        sid = int(scope.expression.meta.get("scope_id", index))
        parent = scope.parent
        parent_id = int(parent.expression.meta.get("scope_id", len(scopes) - 1)) if parent else None
        raw = original_scopes[sid].expression if sid < len(original_scopes) else scope.expression
        scope_sql = scope.expression
        reasons = nondeterminism(scope_sql)
        keys = tuple(sorted({column.sql(dialect="duckdb") for column in scope.external_columns}))
        descendants = {id(child.expression) for child in traverse_scope(scope_sql)}
        external_cte = any(
            isinstance(source, Scope) and source.is_cte and id(source.expression) not in descendants
            for child in scopes
            if id(child.expression) in descendants
            for source in child.sources.values()
        )
        independent = not keys and not external_cte
        canonical = _canonical(scope, independent)
        tables, columns = dependencies(scope, catalog)
        reason = (
            "correlated outer bindings are required"
            if keys
            else "depends on a CTE defined outside this scope"
            if external_cte
            else "; ".join(reasons)
            if reasons
            else "independent deterministic candidate; validate bindings and source versions"
        )
        output.append(
            Subquery(
                sid,
                parent_id,
                fingerprint(canonical, context(tables), stage="subquery"),
                raw.sql(dialect=source_dialect, comments=False),
                normalized(canonical),
                tables,
                columns,
                parameters(scope_sql),
                keys,
                not reasons,
                independent and not reasons,
                reason,
            )
        )
    return tuple(output)
