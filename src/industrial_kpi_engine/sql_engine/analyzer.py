"""Resolve SQL scopes and report dependencies using the staged source registry."""

from dataclasses import dataclass
from json import loads
from typing import TYPE_CHECKING, cast

from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.lineage import lineage
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, traverse_scope

from industrial_kpi_engine.core.exceptions import UnsupportedSQLError
from industrial_kpi_engine.sql_engine.parser import _VOLATILE_FUNCTIONS, function_name

if TYPE_CHECKING:
    from industrial_kpi_engine.ingestion.staging_manager import StagingManager

TableIdentity = tuple[str, str, str, str]
ColumnRef = tuple[TableIdentity, str]


@dataclass(frozen=True, slots=True)
class SQLTable:
    identity: TableIdentity
    target_schema: str
    target_name: str
    columns: tuple[tuple[str, str, str | None, bool, str, int], ...]
    unique_key: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class SQLCatalog:
    tables: tuple[SQLTable, ...] = ()
    source_id: str | None = None
    database: str | None = None

    @classmethod
    def from_staging(
        cls,
        db: "StagingManager",
        *,
        source_id: str | None = None,
        database: str | None = None,
        sources: frozenset[TableIdentity] | None = None,
    ) -> "SQLCatalog":
        if not db.in_transaction:
            raise UnsupportedSQLError("Read SQL metadata from the caller's pinned snapshot")
        rows = db.execute("""
            SELECT s.source_key, s.target_schema, s.target_table, s.schema_metadata
            FROM _kpi_meta.source_tables AS s
            LEFT JOIN _kpi_meta.cdc_sources AS c USING (source_key)
            JOIN _kpi_meta.snapshots AS p USING (source_key)
            LEFT JOIN _kpi_meta.cdc_checkpoints AS k ON k.source_key = c.source_key
                AND k.capture_instance = c.capture_instance
            LEFT JOIN _kpi_meta.poll_sources AS r ON r.source_key = s.source_key
                AND r.version = s.version
            WHERE s.version IS NOT NULL AND p.status = 'loaded' AND (
                (c.status = 'synchronized' AND k.checkpoint_lsn IS NOT NULL)
                OR (r.source_key IS NOT NULL AND p.sync_status = 'rolling_polled'
                    AND r.cycle_version <= (
                        SELECT MAX(version) FROM _kpi_meta.cdc_publications WHERE NOT is_baseline
                    ))
                OR (p.sync_status = 'snapshot_only' AND p.version = s.version
                    AND s.version <= (
                        SELECT MAX(version) FROM _kpi_meta.cdc_publications WHERE NOT is_baseline
                    ))
            )
                AND EXISTS (
                    SELECT 1 FROM information_schema.tables AS t
                    WHERE t.table_catalog = current_database() AND t.table_type = 'BASE TABLE'
                        AND t.table_schema = s.target_schema AND t.table_name = s.target_table
                )
            ORDER BY s.source_key
        """)
        tables = []
        for key, schema, table, raw in rows:
            identity: TableIdentity = tuple(loads(key))
            if sources is not None and identity not in sources:
                continue
            metadata = loads(raw)
            columns = tuple(
                (
                    item["source"]["name"],
                    item["target"]["duckdb_type"],
                    item["source"]["collation_name"],
                    item["source"]["is_nullable"],
                    item["source"]["data_type"],
                    item["source"]["scale"],
                )
                for item in metadata["columns"]
            )
            tables.append(SQLTable(identity, schema, table, columns, tuple(metadata["key"])))
        return cls(tuple(tables), source_id, database)

    def resolve(self, node: exp.Table, dialect: str) -> SQLTable:
        catalog, schema, name = node.catalog.lower(), node.db.lower(), node.name.lower()
        matches = []
        for entry in self.tables:
            source, database, logical_schema, logical_name = entry.identity
            if self.source_id is not None and source != self.source_id:
                continue
            if catalog and catalog != database.lower():
                continue
            if not catalog and self.database is not None and database != self.database:
                continue
            logical = name == logical_name.lower() and (
                not schema or schema == logical_schema.lower()
            )
            physical = (
                dialect == "duckdb"
                and not catalog
                and (name == entry.target_name.lower() and schema == entry.target_schema.lower())
            )
            if logical or physical:
                matches.append(entry)
        if len(matches) != 1:
            raise UnsupportedSQLError(f"Source table {node.name!r} is unavailable or ambiguous")
        return matches[0]

    def physical(self, node: exp.Table) -> SQLTable | None:
        if node.catalog:
            return None
        return next(
            (
                table
                for table in self.tables
                if (table.target_schema.lower(), table.target_name.lower())
                == (
                    node.db.lower(),
                    node.name.lower(),
                )
            ),
            None,
        )

    def schema(self) -> dict[str, dict[str, dict[str, str]]]:
        result: dict[str, dict[str, dict[str, str]]] = {}
        for table in self.tables:
            result.setdefault(table.target_schema, {})[table.target_name] = {
                column[0]: column[1] for column in table.columns
            }
        return result


@dataclass(frozen=True, slots=True)
class QueryAnalysis:
    tables: tuple[TableIdentity, ...]
    columns: tuple[ColumnRef, ...]
    aliases: tuple[tuple[int, str, TableIdentity], ...]
    lineage: tuple[tuple[str, tuple[ColumnRef, ...]], ...]
    joins: tuple[str, ...]
    filters: tuple[str, ...]
    having: tuple[str, ...]
    groups: tuple[str, ...]
    aggregates: tuple[str, ...]
    ctes: tuple[str, ...]
    unions: tuple[str, ...]
    windows: tuple[str, ...]
    date_filters: tuple[str, ...]
    parameters: tuple[str, ...]
    nondeterminism: tuple[str, ...]


def table_sources(scope: Scope) -> list[tuple[str, exp.Table]]:
    return [
        (table.alias_or_name, table)
        for table in scope.tables
        if isinstance(scope.sources.get(table.alias_or_name), exp.Table)
    ]


def bind_tree(tree: exp.Expression, catalog: SQLCatalog, dialect: str) -> exp.Expression:
    mapped = tree.copy()
    scopes = traverse_scope(mapped)
    if not scopes:
        raise UnsupportedSQLError("Cannot resolve query scopes")
    physical: dict[int, SQLTable] = {}
    for index, scope in enumerate(scopes):
        scope.expression.meta["scope_id"] = index
        for _, node in table_sources(scope):
            physical[id(node)] = catalog.resolve(node, dialect)
    for scope in scopes:
        for column in scope.columns:
            if not (column.db or column.catalog):
                continue
            owner: Scope | None = scope
            entry = None
            while owner is not None:
                source = owner.sources.get(column.table)
                if source is not None:
                    entry = physical.get(id(source))
                    break
                owner = owner.parent
            if entry is None or (
                column.db.lower() not in {entry.identity[2].lower(), entry.target_schema.lower()}
                or (column.catalog and column.catalog.lower() != entry.identity[1].lower())
            ):
                raise UnsupportedSQLError("Qualified column does not match its source table")
            column.set("db", None)
            column.set("catalog", None)

    for node in mapped.find_all(exp.Table):
        entry = physical.get(id(node))
        if entry is None:
            if node.catalog or node.db:
                raise UnsupportedSQLError("Unresolved qualified table")
            continue
        if not node.alias:
            node.set("alias", exp.TableAlias(this=exp.to_identifier(node.name, quoted=True)))
        node.set("this", exp.to_identifier(entry.target_name, quoted=True))
        node.set("db", exp.to_identifier(entry.target_schema, quoted=True))
        node.set("catalog", None)

    try:
        schema = catalog.schema()
        qualified = qualify(mapped, dialect="duckdb", schema=schema, expand_alias_refs=False)
        return annotate_types(qualified, schema=schema, dialect="duckdb")
    except (SqlglotError, RecursionError):
        raise UnsupportedSQLError("Unresolved column or unsupported query scope") from None


def parameters(tree: exp.Expression) -> tuple[str, ...]:
    return tuple(sorted({node.name for node in tree.find_all(exp.Placeholder)}))


def nondeterminism(tree: exp.Expression) -> tuple[str, ...]:
    reasons = set()
    if tree.find(exp.CurrentTimestamp, exp.CurrentDate):
        reasons.add("clock-dependent expression")
    if tree.find(exp.Limit, exp.Fetch):
        reasons.add("row limit depends on ordering")
    if tree.find(exp.Window):
        reasons.add("window ordering requires proof before independent reuse")
    for function in tree.find_all(exp.Func):
        if function_name(function) in _VOLATILE_FUNCTIONS:
            reasons.add("nondeterministic function")
    return tuple(sorted(reasons))


def dependencies(
    scope: Scope, catalog: SQLCatalog
) -> tuple[tuple[TableIdentity, ...], tuple[ColumnRef, ...]]:
    tables: set[TableIdentity] = set()
    columns: set[ColumnRef] = set()
    visited: set[int] = set()

    def visit(current: Scope) -> None:
        if id(current) in visited:
            return
        visited.add(id(current))
        for _, table in table_sources(current):
            if entry := catalog.physical(table):
                tables.add(entry.identity)
        for column in current.columns:
            owner: Scope | None = current
            while owner is not None:
                origin = owner.sources.get(column.table)
                if origin is not None:
                    if isinstance(origin, exp.Table) and (entry := catalog.physical(origin)):
                        name = next(
                            (c[0] for c in entry.columns if c[0].lower() == column.name.lower()),
                            column.name,
                        )
                        tables.add(entry.identity)
                        columns.add((entry.identity, name))
                    break
                owner = owner.parent
        for child in (*current.subquery_scopes, *current.union_scopes, *current.sources.values()):
            if isinstance(child, Scope):
                visit(child)

    visit(scope)
    return tuple(sorted(tables)), tuple(sorted(columns))


def inspect(tree: exp.Expression, catalog: SQLCatalog) -> QueryAnalysis:
    scopes = traverse_scope(tree)
    root = scopes[-1]
    tables, columns = dependencies(root, catalog)
    aliases = tuple(
        (index, alias, entry.identity)
        for index, scope in enumerate(scopes)
        for alias, table in table_sources(scope)
        if (entry := catalog.physical(table)) is not None
    )
    outputs = []
    for select in cast(exp.Query, tree).selects:
        name = select.alias_or_name
        if not name:
            continue
        refs = set()
        try:
            graph = lineage(name, tree, dialect="duckdb", scope=root, trim_selects=False)
            for leaf in graph.walk():
                if isinstance(leaf.expression, exp.Table) and (
                    entry := catalog.physical(leaf.expression)
                ):
                    column = leaf.name.rsplit(".", 1)[-1].strip('"')
                    refs.add((entry.identity, column))
        except (SqlglotError, RecursionError):
            # Some lateral and correlated outputs lack per-output lineage in SQLGlot.
            refs.update(columns)
        outputs.append((name, tuple(sorted(refs))))

    def sql_nodes(kind: type[exp.Expression]) -> tuple[str, ...]:
        return tuple(node.sql(dialect="duckdb") for node in tree.find_all(kind))

    date_filters = tuple(
        node.sql(dialect="duckdb")
        for node in tree.find_all(exp.Between, exp.Predicate)
        if (node.find_ancestor(exp.Where, exp.Having, exp.Join))
        and any(
            isinstance(part, exp.DateAdd | exp.DateDiff)
            or (part.type is not None and part.type.this in exp.DataType.TEMPORAL_TYPES)
            for part in node.walk()
        )
    )
    return QueryAnalysis(
        tables,
        columns,
        aliases,
        tuple(outputs),
        sql_nodes(exp.Join),
        sql_nodes(exp.Where),
        sql_nodes(exp.Having),
        sql_nodes(exp.Group),
        sql_nodes(exp.AggFunc),
        sql_nodes(exp.CTE),
        sql_nodes(exp.Union),
        sql_nodes(exp.Window),
        date_filters,
        parameters(tree),
        nondeterminism(tree),
    )
