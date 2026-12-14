"""Single-query SQL parsing and a closed set of analytical built-ins."""

import re
from itertools import pairwise

from sqlglot import Dialect, exp, parse
from sqlglot.errors import SqlglotError

from industrial_kpi_engine.core.exceptions import UnsupportedSQLError

FROZEN_PARAM = "_kpi_frozen_time"
FROZEN_DATE = "_kpi_frozen_date"
NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_FUNCTIONS = {
    "ABS",
    "AND",
    "ARRAY_AGG",
    "AVG",
    "BETWEEN",
    "CASE",
    "CAST",
    "CEIL",
    "CHR",
    "COALESCE",
    "CONCAT",
    "CONVERT",
    "COUNT",
    "CURRENT_DATE",
    "CURRENT_TIMESTAMP",
    "DATE_ADD",
    "DATE_DIFF",
    "DATEDIFF",
    "DATE_PART",
    "DENSE_RANK",
    "EXISTS",
    "EXTRACT",
    "FLOOR",
    "GROUPING",
    "IF",
    "IN",
    "LAG",
    "LEAD",
    "LENGTH",
    "LOWER",
    "MAX",
    "MIN",
    "MONTH",
    "NOT",
    "NULLIF",
    "OR",
    "RANK",
    "REGEXP_FULL_MATCH",
    "REPLACE",
    "ROUND",
    "ROW_NUMBER",
    "SUBSTRING",
    "SUM",
    "TRIM",
    "TRY_CAST",
    "UPPER",
    "YEAR",
}
_FORBIDDEN = {
    "alter",
    "analyze",
    "attach",
    "command",
    "copy",
    "ddl",
    "delete",
    "dot",
    "execute",
    "hint",
    "index",
    "insert",
    "into",
    "lateralview",
    "lock",
    "merge",
    "pivot",
    "pragma",
    "set",
    "tablefromrows",
    "tablesample",
    "transaction",
    "unpivot",
    "update",
    "use",
}
_VOLATILE_FUNCTIONS = {"RAND", "RANDOM", "UUID", "NEWID", "GEN_RANDOM_UUID"}


def function_name(node: exp.Func) -> str:
    if isinstance(node, exp.Anonymous):
        return node.name.upper()
    return str(node.sql_name()).upper()  # type: ignore[no-untyped-call]


def parse_query(sql: str, dialect: str = "tsql", *, generated: bool = False) -> exp.Expression:
    if dialect not in {"tsql", "duckdb"} or len(sql) > 100_000:
        raise UnsupportedSQLError("Unsupported SQL dialect or query length")
    try:
        if dialect == "tsql":
            tokens = Dialect.get_or_raise(dialect).tokenize(sql)
            if any(
                token.text.upper()
                in {"SYSDATETIME", "SYSUTCDATETIME", "GETUTCDATE", "SYSDATETIMEOFFSET"}
                and following.text == "("
                for token, following in pairwise(tokens)
            ):
                raise UnsupportedSQLError(
                    "Only GETDATE/CURRENT_TIMESTAMP use the frozen T-SQL clock"
                )
        statements = [statement for statement in parse(sql, read=dialect) if statement is not None]
        if len(statements) != 1 or not isinstance(statements[0], exp.Select | exp.SetOperation):
            raise UnsupportedSQLError("A single SELECT or set query is required")
        tree = statements[0]
        validate_read_only(tree)
        for node in list(tree.find_all(exp.Parameter, exp.Placeholder)):
            name = node.name
            if not NAME.fullmatch(name) or (not generated and name.lower().startswith("_kpi_")):
                raise UnsupportedSQLError("Use named parameters and reserve the _kpi_ prefix")
            if isinstance(node, exp.Parameter):
                node.replace(exp.Placeholder(this=name))
        return tree
    except (SqlglotError, RecursionError):
        raise UnsupportedSQLError("SQL could not be parsed safely") from None


def validate_read_only(tree: exp.Expression) -> None:
    for index, node in enumerate(tree.walk()):
        if index >= 8_000:
            raise UnsupportedSQLError("SQL AST exceeds the complexity limit")
        if (
            node.key in _FORBIDDEN
            or isinstance(node, exp.DDL | exp.DML | exp.Command | exp.Collate)
            or (isinstance(node, exp.With) and node.args.get("recursive"))
            or (
                isinstance(node, exp.Table)
                and (
                    not isinstance(node.this, exp.Identifier)
                    or any(node.args.get(key) for key in ("hints", "sample", "version", "pivots"))
                )
            )
            or (isinstance(node, exp.Lateral) and not isinstance(node.this, exp.Subquery))
        ):
            raise UnsupportedSQLError(f"Unsupported or non-read-only SQL expression: {node.key}")
        if isinstance(node, exp.Func):
            name = function_name(node)
            if name in _VOLATILE_FUNCTIONS:
                continue
            if isinstance(node, exp.Anonymous) or name not in _FUNCTIONS:
                raise UnsupportedSQLError(
                    f"Function is outside the supported analytical set: {node.key}"
                )
