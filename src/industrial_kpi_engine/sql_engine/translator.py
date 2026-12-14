"""Guard known dialect differences before emitting DuckDB SQL."""

from datetime import date, datetime
from typing import cast

from sqlglot import exp
from sqlglot.errors import ErrorLevel, SqlglotError
from sqlglot.optimizer.scope import traverse_scope

from industrial_kpi_engine.core.exceptions import UnsupportedSQLError
from industrial_kpi_engine.sql_engine.analyzer import SQLCatalog, nondeterminism, table_sources
from industrial_kpi_engine.sql_engine.parser import FROZEN_DATE, FROZEN_PARAM, parse_query

_T = exp.DataType.Type
_SIGNED = {_T.SMALLINT, _T.INT, _T.BIGINT}
_INTEGERS = _SIGNED | {_T.TINYINT, _T.UTINYINT}
_DATES = {_T.DATE, _T.TIMESTAMP, _T.TIMESTAMPNTZ, _T.DATETIME, _T.DATETIME2}
_DATE_UNITS = {
    "YEAR",
    "QUARTER",
    "MONTH",
    "DAY",
    "HOUR",
    "MINUTE",
    "SECOND",
    "MILLISECOND",
    "MICROSECOND",
}
_TEXT = exp.DataType.TEXT_TYPES
_UNKNOWN = {_T.UNKNOWN, _T.NULL}


def _kind(node: exp.Expression) -> exp.DataType.Type:
    if isinstance(node, exp.Cast):
        return cast(exp.DataType.Type, node.to.this)
    if isinstance(node, exp.CurrentTimestamp):
        return _T.TIMESTAMP
    dtype = node.type
    return dtype.this if isinstance(dtype, exp.DataType) else _T.UNKNOWN


def parameter_types(tree: exp.Expression) -> tuple[tuple[str, str], ...]:
    expected: dict[str, str] = {}
    for parameter in tree.find_all(exp.Placeholder):
        parent = parameter.parent
        if isinstance(parent, exp.Cast) and parent.this is parameter:
            kind = parent.to.this
        elif isinstance(parent, exp.Convert) and parent.expression is parameter:
            kind = parent.this.this
        elif isinstance(
            parent, exp.EQ | exp.NEQ | exp.GT | exp.GTE | exp.LT | exp.LTE | exp.Nullif
        ):
            kind = _kind(parent.expression if parent.this is parameter else parent.this)
        elif isinstance(parent, exp.Between | exp.In) and parent.this is not parameter:
            kind = _kind(parent.this)
        else:
            continue
        family = (
            "integer"
            if kind in _INTEGERS
            else "decimal"
            if kind == _T.DECIMAL
            else "date"
            if kind == _T.DATE
            else "timestamp"
            if kind in _DATES
            else "zoned"
            if kind == _T.TIMESTAMPTZ
            else "float"
            if kind in {_T.FLOAT, _T.DOUBLE}
            else "text"
            if kind in _TEXT
            else "boolean"
            if kind == _T.BOOLEAN
            else None
        )
        if family is None:
            raise UnsupportedSQLError("Bind parameters with a supported explicit type")
        if parameter.name in expected and expected[parameter.name] != family:
            raise UnsupportedSQLError("A named parameter is used with incompatible types")
        expected[parameter.name] = family
    return tuple(sorted(expected.items()))


def _unalias(node: exp.Expression) -> exp.Expression:
    return node.this if isinstance(node, exp.Alias) else node


def _ordered_value(node: exp.Expression) -> exp.Expression:
    return node.this if isinstance(node, exp.Ordered) else node


def _guard_limits(tree: exp.Expression, catalog: SQLCatalog) -> None:
    for scope in traverse_scope(tree):
        query = scope.expression
        limit = query.args.get("limit")
        offset = query.args.get("offset")
        if limit is None and offset is None:
            continue
        if isinstance(limit, exp.Fetch):
            count = limit.args.get("count")
        else:
            count = limit.expression if limit is not None else None
        option = limit.args.get("limit_options") if limit is not None else None
        if option and any(option.args.get(key) for key in ("percent", "with_ties")):
            raise UnsupportedSQLError("TOP PERCENT and WITH TIES are unsupported")
        if count is not None and not (
            isinstance(count, exp.Literal)
            and count.is_int
            and 0 <= int(count.name) <= 2_147_483_647
        ):
            raise UnsupportedSQLError("Row limit must be a nonnegative integer literal")
        if offset is not None and not (
            isinstance(offset.expression, exp.Literal)
            and offset.expression.is_int
            and 0 <= int(offset.expression.name) <= 2_147_483_647
        ):
            raise UnsupportedSQLError("OFFSET must be a nonnegative integer literal")
        if not isinstance(query, exp.Select):
            raise UnsupportedSQLError("A limited set query has no proven unique ordering")
        order = query.args.get("order")
        if _unique_order(scope, catalog, order):
            continue
        raise UnsupportedSQLError("TOP/LIMIT/OFFSET requires a provably unique ORDER BY")


def _unique_order(scope: object, catalog: SQLCatalog, order: exp.Expression | None) -> bool:
    from sqlglot.optimizer.scope import Scope

    if not isinstance(scope, Scope) or not isinstance(scope.expression, exp.Select) or not order:
        return False
    query = scope.expression
    aliases = {item.alias: item.this for item in query.expressions if isinstance(item, exp.Alias)}
    ordered = []
    for item in order.expressions:
        column = _ordered_value(item)
        if isinstance(column, exp.Column) and not column.table:
            column = aliases.get(column.name, column)
        ordered.append(column)
    if group := query.args.get("group"):
        if any(group.args.get(key) for key in ("rollup", "cube", "grouping_sets")):
            return False
        return bool(group.expressions) and all(expr in ordered for expr in group.expressions)
    if query.args.get("distinct"):
        return all(_unalias(item) in ordered for item in query.expressions)
    if query.args.get("joins") or len(scope.sources) != 1:
        return False
    sources = table_sources(scope)
    if len(sources) != 1:
        return False
    alias, table = sources[0]
    entry = catalog.physical(table)
    columns = {
        item.name.lower()
        for item in ordered
        if isinstance(item, exp.Column) and item.table == alias
    }
    return bool(entry and entry.unique_key and {key.lower() for key in entry.unique_key} <= columns)


def _comparison_types(tree: exp.Expression) -> None:
    for node in tree.walk():
        operands: list[exp.Expression] = []
        if isinstance(node, exp.Group | exp.Order | exp.Distinct):
            operands = [_ordered_value(item) for item in node.expressions]
        elif isinstance(node, exp.Between | exp.In | exp.Like | exp.ILike):
            operands = [
                item
                for item in (
                    node.this,
                    node.args.get("low"),
                    node.args.get("high"),
                    node.args.get("expression"),
                    *node.expressions,
                )
                if isinstance(item, exp.Expression)
            ]
            if isinstance(node, exp.Like | exp.ILike):
                raise UnsupportedSQLError("T-SQL LIKE requires source collation semantics")
            if isinstance(node, exp.In) and (query := node.args.get("query")):
                operands.extend(_unalias(item) for item in query.selects)
        elif isinstance(node, exp.EQ | exp.NEQ | exp.GT | exp.GTE | exp.LT | exp.LTE | exp.Nullif):
            operands = [node.this, node.expression]
        elif isinstance(
            node, exp.Min | exp.Max | exp.Lower | exp.Upper | exp.Trim | exp.Length | exp.Substring
        ):
            operands = [node.this]
        elif isinstance(node, exp.Select) and node.args.get("distinct"):
            operands = [_unalias(item) for item in node.expressions]
        elif isinstance(node, exp.SetOperation):
            if not isinstance(node, exp.Union) and node.args.get("distinct") is False:
                raise UnsupportedSQLError("T-SQL INTERSECT and EXCEPT do not support ALL")
            left = [_unalias(item) for item in node.this.selects]
            right = [_unalias(item) for item in node.expression.selects]
            if len(left) != len(right) or any(
                _kind(a) != _kind(b) for a, b in zip(left, right, strict=True)
            ):
                raise UnsupportedSQLError("T-SQL set operands need matching explicit types")
            if node.args.get("distinct") is not False:
                operands = [*left, *right]
        elif isinstance(node, exp.Window):
            operands = list(node.args.get("partition_by") or ())
        if not operands:
            continue
        for item in operands:
            if isinstance(item, exp.Column) and not item.table:
                select = node.find_ancestor(exp.Select)
                if select:
                    item = next(
                        (
                            out.this
                            for out in select.expressions
                            if isinstance(out, exp.Alias) and out.alias == item.name
                        ),
                        item,
                    )
            kind = _kind(item)
            if kind in _TEXT or (isinstance(item, exp.Literal) and item.is_string):
                raise UnsupportedSQLError(
                    "T-SQL text comparison, grouping or ordering needs source collation"
                )
            if kind in _UNKNOWN and not isinstance(item, exp.Placeholder | exp.Null):
                if isinstance(item, exp.Literal) and item.is_number:
                    continue
                if isinstance(item, exp.CurrentTimestamp):
                    continue
                raise UnsupportedSQLError("Could not establish T-SQL comparison types")


def _iso(node: exp.Expression, dtype: exp.DataType.Type) -> bool:
    if not isinstance(node, exp.Literal) or not node.is_string:
        return False
    value = node.name
    try:
        if dtype == _T.DATE:
            return value == date.fromisoformat(value).isoformat()
        stamp = datetime.fromisoformat(value)
        if stamp.tzinfo is not None or not (
            len(value) >= 19 and value[:10] == stamp.date().isoformat() and value[10] in {"T", " "}
        ):
            return False
        return len(value) <= 26
    except ValueError:
        return False


def _cast_tree(value: exp.Expression, target: exp.DataType, *, safe: bool) -> exp.Expression:
    dtype = target.this
    source = _kind(value)
    if dtype in _INTEGERS and (
        source in _INTEGERS or isinstance(value, exp.Placeholder | exp.Null)
    ):
        pass
    elif dtype == _T.DECIMAL and (
        source in _INTEGERS | {_T.DECIMAL} or isinstance(value, exp.Placeholder | exp.Null)
    ):
        if not target.expressions:
            target = exp.DataType.build("DECIMAL(18,0)")
    elif dtype in {_T.DATE, _T.DATETIME2, _T.TIMESTAMP} and (
        source in _DATES
        or _iso(value, dtype)
        or isinstance(value, exp.Placeholder | exp.Null | exp.CurrentTimestamp)
    ):
        if dtype != _T.DATE:
            if target.expressions and str(target.expressions[0].this) != "6":
                raise UnsupportedSQLError(
                    "T-SQL timestamp precision must be explicitly compatible with microseconds"
                )
            if dtype == _T.DATETIME2 and not target.expressions:
                raise UnsupportedSQLError("Specify datetime2(6); default precision is seven places")
            target = exp.DataType.build("TIMESTAMP")
    else:
        raise UnsupportedSQLError("T-SQL CAST/CONVERT may change rounding, precision or collation")
    constructor = exp.TryCast if safe else exp.Cast
    return constructor(this=value.copy(), to=target.copy())


def translate_tree(tree: exp.Expression, catalog: SQLCatalog, dialect: str) -> exp.Expression:
    if "nondeterministic function" in nondeterminism(tree):
        raise UnsupportedSQLError("Volatile functions cannot execute as reproducible KPIs")
    _guard_limits(tree, catalog)
    result = tree.copy()
    if dialect == "tsql":
        _comparison_types(tree)
    # Work from the bottom so aliases, aggregate windows and date expressions stay nested.
    for node in reversed(list(result.walk())):
        if isinstance(node, exp.Lateral) and node.args.get("cross_apply") is not None:
            join = node.parent
            if not isinstance(join, exp.Join) or join.this is not node:
                raise UnsupportedSQLError("APPLY requires an aliased lateral subquery")
            cross_apply = node.args.pop("cross_apply")
            if cross_apply:
                join.set("kind", "CROSS")
            else:
                join.set("side", "LEFT")
                join.set("on", exp.Boolean(this=True))
        elif isinstance(node, exp.CurrentTimestamp):
            cast_type = "TIMESTAMP" if dialect == "tsql" else "TIMESTAMPTZ"
            node.replace(exp.cast(exp.Placeholder(this=FROZEN_PARAM), cast_type))
        elif isinstance(node, exp.CurrentDate):
            node.replace(exp.cast(exp.Placeholder(this=FROZEN_DATE), "DATE"))
        elif dialect == "tsql":
            _rewrite_tsql(node)
    return result


def _rewrite_tsql(node: exp.Expression) -> None:
    if isinstance(node, exp.Chr | exp.Concat | exp.Replace):
        raise UnsupportedSQLError(
            "T-SQL text normalization and concatenation require an explicit DuckDB query"
        )
    if isinstance(node, exp.Convert):
        if node.this.this == _T.TIMESTAMP:
            raise UnsupportedSQLError("SQL Server TIMESTAMP is rowversion")
        style = node.args.get("style")
        if style is not None and (
            not isinstance(style, exp.Literal)
            or style.name not in {"23", "120", "121", "126"}
            or not _iso(node.expression, node.this.this)
        ):
            raise UnsupportedSQLError("Unsupported CONVERT style or non-ISO input")
        node.replace(_cast_tree(node.expression, node.this, safe=bool(node.args.get("safe"))))
    elif isinstance(node, exp.Cast):
        if node.to.this == _T.TIMESTAMP:
            raise UnsupportedSQLError(
                "SQL Server TIMESTAMP is rowversion; use DATETIME2(6) for time"
            )
        node.replace(_cast_tree(node.this, node.to, safe=isinstance(node, exp.TryCast)))
    elif isinstance(node, exp.DateAdd | exp.DateDiff):
        unit = node.args.get("unit")
        if unit is None or unit.name.upper() not in _DATE_UNITS:
            raise UnsupportedSQLError("DATEADD/DATEDIFF date part is outside the verified subset")
        dates = [node.this] if isinstance(node, exp.DateAdd) else [node.this, node.expression]
        for value in dates:
            if _kind(value) not in _DATES and not (
                _iso(value, _T.DATE)
                or _iso(value, _T.TIMESTAMP)
                or (isinstance(value, exp.Cast) and value.to.this in _DATES)
            ):
                raise UnsupportedSQLError(
                    "Use explicit date or timestamp operands for date arithmetic"
                )
        if isinstance(node, exp.DateAdd):
            if _kind(node.this) == _T.DATE and unit.name.upper() not in {
                "YEAR",
                "QUARTER",
                "MONTH",
                "DAY",
            }:
                raise UnsupportedSQLError("Sub-day DATEADD needs a timestamp operand")
            if _kind(node.expression) not in _SIGNED and not (
                isinstance(node.expression, exp.Literal) and node.expression.is_int
            ):
                raise UnsupportedSQLError("DATEADD requires a typed integer offset")
            if isinstance(node.this, exp.Literal) and node.this.is_string:
                if len(node.this.name) > 23 or (
                    len(node.this.name) > 19 and int(node.this.name[-1]) not in {0, 3, 7}
                ):
                    raise UnsupportedSQLError(
                        "DATEADD string timestamps need SQL Server datetime ticks"
                    )
                node.set("this", exp.cast(node.this.copy(), "TIMESTAMP"))
            node.set("expression", exp.cast(node.expression.copy(), "INT"))
            if _kind(node.this) == _T.DATE:
                node.replace(exp.cast(node.copy(), "DATE"))
        elif not node.args.get("big_int"):
            node.replace(exp.cast(node.copy(), "INT"))
    elif isinstance(node, exp.Coalesce):
        values = [node.this, *node.expressions]
        if node.args.get("is_null"):
            first = node.this.type
            if (
                not isinstance(first, exp.DataType)
                or len(values) != 2
                or first.this not in (_INTEGERS | _DATES | {_T.DECIMAL})
            ):
                raise UnsupportedSQLError("ISNULL needs an eligible known first-operand type")
            node.set("expressions", [_cast_tree(values[1], first, safe=False)])
            node.set("is_null", None)
        elif (
            len(
                {
                    value.type.sql()
                    for value in values
                    if value.type and not isinstance(value, exp.Null)
                }
            )
            != 1
        ):
            raise UnsupportedSQLError("COALESCE operands need matching explicit types")
    elif isinstance(node, exp.Avg):
        raise UnsupportedSQLError("T-SQL AVG return types need an explicit equivalent DuckDB query")
    elif isinstance(node, exp.Div):
        right = node.expression
        safe_divisor = isinstance(right, exp.Literal) and right.is_int and int(right.name) != 0
        safe_divisor |= (
            isinstance(right, exp.Nullif)
            and right.expression.is_int
            and int(right.expression.name) == 0
        )
        if _kind(node.this) not in _SIGNED or _kind(right) not in _SIGNED or not safe_divisor:
            raise UnsupportedSQLError(
                "T-SQL division needs signed integers and a nonzero or NULLIF divisor"
            )
        node.replace(exp.IntDiv(this=node.this.copy(), expression=right.copy()))
    elif isinstance(node, exp.Add | exp.Sub | exp.Mul | exp.Mod):
        if (
            _kind(node.this) not in _SIGNED
            or _kind(node.expression) not in _SIGNED
            or isinstance(node, exp.Mod)
        ):
            raise UnsupportedSQLError("T-SQL arithmetic is restricted to signed integer +, - and *")
    elif isinstance(node, exp.Count | exp.Sum):
        operand = _kind(node.this)
        if isinstance(node, exp.Sum) and operand not in (
            _INTEGERS | {_T.DECIMAL, _T.FLOAT, _T.DOUBLE}
        ):
            raise UnsupportedSQLError("T-SQL SUM requires a known supported numeric type")
        target = None
        if isinstance(node, exp.Count):
            target = "BIGINT" if node.args.get("big_int") else "INT"
            node.set("big_int", None)
        elif operand in _INTEGERS:
            target = "BIGINT" if operand == _T.BIGINT else "INT"
        if target:
            output = node.parent if isinstance(node.parent, exp.Window) else node
            output.replace(exp.cast(output.copy(), target))


def render(
    tree: exp.Expression,
    catalog: SQLCatalog,
    *,
    strict: bool,
    internal_tables: frozenset[str] = frozenset(),
) -> str:
    try:
        sql = tree.sql(
            dialect="duckdb",
            identify=True,
            comments=False,
            unsupported_level=ErrorLevel.IMMEDIATE if strict else ErrorLevel.RAISE,
        )
        emitted = parse_query(sql, "duckdb", generated=True)
        recognized = set()
        for scope in traverse_scope(emitted):
            for table in scope.tables:
                if isinstance(scope.sources.get(table.alias_or_name), exp.Table):
                    registered_temp = (
                        not table.catalog and not table.db and table.name in internal_tables
                    )
                    if catalog.physical(table) is None and not registered_temp:
                        raise UnsupportedSQLError(
                            "Execution is restricted to registered staging tables"
                        )
                elif table.db or table.catalog or table.name not in scope.cte_sources:
                    raise UnsupportedSQLError("Unresolved table in emitted SQL")
                recognized.add(id(table))
        if any(id(table) not in recognized for table in emitted.find_all(exp.Table)):
            raise UnsupportedSQLError("Unbound table in emitted SQL")
        return sql
    except (SqlglotError, RecursionError):
        raise UnsupportedSQLError("SQLGlot cannot emit an eligible DuckDB translation") from None
