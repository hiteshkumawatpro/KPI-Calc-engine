"""Stable query identities. Runtime bindings and data versions remain separate."""

from dataclasses import asdict
from hashlib import sha256
from importlib.metadata import version
from json import dumps

from sqlglot import exp

from industrial_kpi_engine.configuration.models import SQLEngineConfig
from industrial_kpi_engine.sql_engine.analyzer import SQLCatalog, TableIdentity

_BACKEND_VERSIONS = (version("sqlglot"), version("duckdb"))


def normalized(tree: exp.Expression, dialect: str = "duckdb") -> str:
    return tree.sql(dialect=dialect, comments=False, normalize=True, identify=True)


def digest(value: object) -> str:
    return sha256(
        dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    ).hexdigest()


def semantics(
    catalog: SQLCatalog,
    config: SQLEngineConfig,
    timezone: str,
    dependencies: tuple[TableIdentity, ...] | None = None,
) -> str:
    selected = set(dependencies) if dependencies is not None else None
    return digest(
        (
            "kpi-sql-v1",
            _BACKEND_VERSIONS,
            timezone,
            config.model_dump(mode="json"),
            catalog.source_id,
            catalog.database,
            [
                asdict(table)
                for table in sorted(catalog.tables, key=lambda item: item.identity)
                if selected is None or table.identity in selected
            ],
        )
    )


def fingerprint(tree: exp.Expression, context: str, *, stage: str, dialect: str = "duckdb") -> str:
    return digest((stage, context, normalized(tree, dialect)))
