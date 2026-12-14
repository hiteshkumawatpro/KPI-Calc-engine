"""Conservative pre-optimization; DuckDB plans physical and relational rewrites."""

from collections import Counter

from sqlglot import exp

from industrial_kpi_engine.sql_engine.fingerprint import normalized


def optimize_tree(tree: exp.Expression, *, enabled: bool) -> exp.Expression:
    result = tree.copy()
    if not enabled:
        return result
    # Keep casts, nullable predicates, join placement and subquery structure intact.
    # DuckDB handles pushdown, date comparison ranges and decorrelation at execution.
    for eq in list(result.find_all(exp.EQ, exp.NEQ)):
        left, right = eq.this, eq.expression
        if all(
            isinstance(part, exp.Literal) and part.is_int and len(part.name) <= 9
            for part in (left, right)
        ):
            equal = int(left.name) == int(right.name)
            eq.replace(exp.Boolean(this=equal if isinstance(eq, exp.EQ) else not equal))
    for conjunction in reversed(list(result.find_all(exp.And))):
        left, right = conjunction.this, conjunction.expression
        if isinstance(left, exp.Boolean) and left.this is True:
            conjunction.replace(right.copy())
        elif isinstance(right, exp.Boolean) and right.this is True:
            conjunction.replace(left.copy())
    for where in list(result.find_all(exp.Where)):
        if isinstance(where.this, exp.Boolean) and where.this.this is True and where.parent:
            where.parent.set("where", None)
    return result


def repeated_expressions(tree: exp.Expression) -> tuple[tuple[str, int], ...]:
    counts = Counter(
        normalized(node)
        for node in tree.find_all(
            exp.Join,
            exp.Subquery,
            exp.AggFunc,
            exp.Binary,
            exp.Window,
        )
    )
    return tuple(sorted((sql, count) for sql, count in counts.items() if count > 1))
