"""Optional journal proofs for flat, single-table query projections."""

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from json import dumps
from typing import Any

import duckdb
from sqlglot import exp
from sqlglot.optimizer.scope import traverse_scope

from industrial_kpi_engine.cache_engine.cache_key import CacheKey
from industrial_kpi_engine.ingestion.change_journal import ChangeJournal
from industrial_kpi_engine.models.enums import OperationType
from industrial_kpi_engine.sql_engine.analyzer import SQLCatalog, TableIdentity, table_sources


@dataclass(frozen=True, slots=True)
class _Predicate:
    column: str
    op: str
    value: Any

    def excludes(self, row: Mapping[str, Any]) -> bool:
        if self.column not in row:
            return False
        value = row[self.column]
        if value is None:
            # These comparisons are UNKNOWN, so a WHERE clause excludes the row.
            return True
        other = self.value
        if type(value) is not type(other):
            return False
        if isinstance(value, datetime) and (value.utcoffset() is None) != (
            other.utcoffset() is None
        ):
            return False
        if isinstance(value, datetime) and value.utcoffset() is not None:
            value, other = value.astimezone(UTC), other.astimezone(UTC)
        if self.op == "gte":
            return bool(value < other)
        if self.op == "lt":
            return bool(value >= other)
        return bool(value != other)


@dataclass(frozen=True, slots=True)
class InvalidationProof:
    identity: TableIdentity
    columns: frozenset[str]
    filters: tuple[_Predicate, ...]

    def excludes(self, row: Mapping[str, Any] | None) -> bool:
        return row is None or any(predicate.excludes(row) for predicate in self.filters)


def _conjuncts(node: exp.Expression) -> Iterator[exp.Expression]:
    if isinstance(node, exp.And):
        yield from _conjuncts(node.this)
        yield from _conjuncts(node.expression)
    else:
        yield node


def prove(
    tree: exp.Expression, catalog: SQLCatalog, bindings: Mapping[str, Any], key: CacheKey
) -> InvalidationProof | None:
    scopes = traverse_scope(tree)
    if len(scopes) != 1 or not isinstance(tree, exp.Select) or len(key.dependencies) != 1:
        return None
    if tree.args.get("joins") or tree.find(exp.Window, exp.Limit, exp.Fetch, exp.Offset):
        return None
    sources = table_sources(scopes[0])
    if len(sources) != 1:
        return None
    alias, node = sources[0]
    table = catalog.physical(node)
    if table is None or table.identity != key.dependencies[0].identity:
        return None
    names = {column[0].lower(): column[0] for column in table.columns}
    columns = set()
    for column in tree.find_all(exp.Column):
        if column.table != alias or column.name.lower() not in names:
            return None
        columns.add(names[column.name.lower()])
    if any(
        column[0] in columns and column[1] in {"FLOAT", "DOUBLE", "REAL"}
        for column in table.columns
    ):
        return None
    if any(not isinstance(star.parent, exp.Count) for star in tree.find_all(exp.Star)):
        return None
    conditions = []
    where = tree.args.get("where")
    if where:
        for predicate in _conjuncts(where.this):
            if not isinstance(predicate, exp.EQ | exp.GTE | exp.LT):
                continue
            left, right = predicate.this, predicate.expression
            if not isinstance(left, exp.Column) or left.table != alias:
                continue
            value = (
                bindings.get(right.name)
                if isinstance(right, exp.Placeholder)
                else int(right.name)
                if isinstance(right, exp.Literal) and right.is_int
                else None
            )
            if type(value) not in {bool, int, datetime, date}:
                continue
            # Use actual bound WHERE predicates, never a caller-supplied window label.
            conditions.append(_Predicate(names[left.name.lower()], predicate.key, value))
    return InvalidationProof(table.identity, frozenset(columns), tuple(conditions))


def still_valid(
    journal: ChangeJournal,
    connection: duckdb.DuckDBPyConnection,
    old: CacheKey,
    current: CacheKey,
    proof: InvalidationProof,
) -> bool:
    if old.logical != current.logical or old.staging_version >= current.staging_version:
        return False
    previous, latest = old.dependencies[0], current.dependencies[0]
    if latest.identity != proof.identity or previous.version >= latest.version:
        return False
    links = connection.execute(
        "SELECT previous_version, next_version FROM _kpi_meta.cdc_version_links "
        "WHERE source_key = ? AND next_version > ? AND next_version <= ? "
        "ORDER BY next_version LIMIT 10001",
        [dumps(proof.identity), previous.version, latest.version],
    ).fetchall()
    if len(links) > 10_000:
        return False
    cursor = previous.version
    for before, after in links:
        if before != cursor:
            return False
        cursor = after
    if cursor != latest.version:
        return False
    changes = journal.get_changes(
        old.staging_version,
        current.staging_version,
        sources=(proof.identity,),
        read=lambda sql, params: connection.execute(sql, list(params)).fetchall(),
    )
    for index, change in enumerate(changes):
        if index >= 10_000:
            return False
        if change.operation is OperationType.UPDATE and not (
            change.changed_columns & proof.columns
        ):
            continue
        if not (proof.excludes(change.old_row) and proof.excludes(change.new_row)):
            return False
    return True
