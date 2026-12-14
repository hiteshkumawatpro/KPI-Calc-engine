"""Generate staging configuration from enabled KPI SQL and SQL Server catalogs."""

import os
import re
import sys
from collections import defaultdict
from collections.abc import Mapping
from contextlib import ExitStack
from dataclasses import asdict, dataclass, field
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any, Literal

import yaml
from pydantic import ValidationError
from sqlglot import exp
from sqlglot.optimizer.scope import traverse_scope

from industrial_kpi_engine.configuration.kpi_sql import index_sql_files, read_kpi_sql
from industrial_kpi_engine.configuration.loader import load_config, validate_config_mapping
from industrial_kpi_engine.configuration.models import AppConfig, MSSQLTableOverride
from industrial_kpi_engine.core.exceptions import ConfigurationError, KPIEngineError
from industrial_kpi_engine.core.logging import configure_logging
from industrial_kpi_engine.ingestion.cdc_sync import capture_for
from industrial_kpi_engine.ingestion.duckdb_manager import StagingError
from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector
from industrial_kpi_engine.ingestion.source_registry import (
    SourceRegistry,
    SourceTable,
    TableKey,
    target_schema,
)
from industrial_kpi_engine.ingestion.staging_manager import plan_table
from industrial_kpi_engine.sql_engine.analyzer import (
    SQLCatalog,
    SQLTable,
    bind_tree,
    dependencies,
    table_sources,
)
from industrial_kpi_engine.sql_engine.parser import parse_query

_LOCAL_DATETIME = {"datetime", "datetime2", "smalldatetime"}
CDCStart = Literal["full", "snapshot_only", "cdc_only", "cdc_append", "poll"]


@dataclass(slots=True)
class DiscoveryPlan:
    tables: dict[str, dict[str, Any]] = field(default_factory=dict)
    legacy_tables: list[dict[str, Any]] | None = None
    table_targets: dict[TableKey, str | int] = field(default_factory=dict)
    kpis: dict[str, dict[str, Any]] = field(default_factory=dict)
    issues: list[str] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)
    kpi_checks: dict[str, dict[str, Any]] = field(default_factory=dict)

    def overlay(self) -> dict[str, Any]:
        result: dict[str, Any] = {}
        if self.tables:
            result["duckdb"] = {"tables": self.tables}
        if self.legacy_tables is not None:
            result["mssql"] = {"tables": self.legacy_tables}
        if self.kpis:
            result["calengine"] = {"kpis": self.kpis}
        return result

    def for_table(self, source: TableKey, original: bytes) -> "DiscoveryPlan":
        """Limit a reviewed plan to one table, keeping the other YAML entries intact."""
        target = self.table_targets.get(source)
        if isinstance(target, str):
            return DiscoveryPlan(tables={target: self.tables[target]})
        if isinstance(target, int) and self.legacy_tables is not None:
            legacy = yaml.safe_load(original)["mssql"]["tables"]
            legacy[target] = self.legacy_tables[target]
            return DiscoveryPlan(legacy_tables=legacy)
        raise ConfigurationError("This table has no reviewed configuration changes to save")


def _override_key(item: MSSQLTableOverride) -> TableKey:
    return item.source_id, item.database, item.schema_name, item.table


def _identity(item: SourceTable) -> TableKey:
    table = item.table
    return table.source_id, table.database, table.schema_name, table.table_name


def _route(
    node: exp.Table, declared: tuple[TableKey, ...], config: AppConfig,
    registered: dict[TableKey, MSSQLTableOverride],
) -> TableKey:
    database, schema, name = (value.casefold() for value in (node.catalog, node.db, node.name))
    if not name or not isinstance(node.this, exp.Identifier):
        raise ConfigurationError("KPI discovery requires named source tables")
    for possible in (declared, tuple(registered)):
        matches = {
            key for key in possible
            if key[3].casefold() == name
            and (not database or key[1].casefold() == database)
            and (not schema or key[2].casefold() == schema)
        }
        if len(matches) == 1:
            return next(iter(matches))
        if len(matches) > 1:
            raise ConfigurationError(f"Ambiguous source for table {node.name!r}")
    if not node.catalog or not node.db:
        raise ConfigurationError(f"Qualify {node.name!r} as database.schema.table or declare it")
    sources = config.mssql.sources
    known_sources = {key[0] for key in declared if key[1].casefold() == database}
    if not known_sources:
        known_sources = {key[0] for key in registered if key[1].casefold() == database}
    matches = (
        [source for source in sources if source.source_id in known_sources]
        if known_sources
        else [source for source in sources if source.database.casefold() == database]
    )
    if not matches and not known_sources and len(sources) == 1:
        matches = list(sources)
    if len(matches) != 1:
        raise ConfigurationError(f"Declare a source_id for database {node.catalog!r}")
    source = matches[0]
    actual_database = source.database if source.database.casefold() == database else node.catalog
    return source.source_id, actual_database, node.db, node.name


def _catalog_table(item: SourceTable, override: MSSQLTableOverride | None) -> SQLTable:
    return SQLTable(
        _identity(item),
        target_schema(item.table.database, override),
        item.target_table,
        tuple(
            (
                column.name, mapping.duckdb_type or "VARCHAR", column.collation_name,
                column.is_nullable, column.data_type, column.scale,
            )
            for column, mapping in zip(item.columns, item.type_mappings, strict=True)
        ),
        item.unique_key,
    )


def _event_columns(tree: exp.Expression, catalog: SQLCatalog) -> dict[TableKey, set[str]]:
    """Recognize direct half-open predicates in each SELECT's WHERE clause."""
    bounds: dict[tuple[TableKey, str], set[str]] = defaultdict(set)
    for scope in traverse_scope(tree):
        where = scope.expression.args.get("where")
        if not isinstance(where, exp.Where):
            continue
        aliases = dict(table_sources(scope))
        pending = [where.this]
        while pending:
            predicate = pending.pop()
            if isinstance(predicate, exp.And):
                pending.extend((predicate.this, predicate.expression))
                continue
            if isinstance(predicate, exp.Paren):
                pending.append(predicate.this)
                continue
            if not isinstance(predicate, exp.GTE | exp.LT | exp.LTE | exp.GT):
                continue
            left, right = predicate.this, predicate.expression
            if isinstance(predicate, exp.LTE | exp.GT):
                left, right = right, left
            bound = "period_start" if isinstance(predicate, exp.GTE | exp.LTE) else "period_end"
            if isinstance(right, exp.Cast):
                right = right.this
            if (
                isinstance(left, exp.Column)
                and isinstance(right, exp.Placeholder) and right.name == bound
                and (physical := aliases.get(left.table)) is not None
                and (source := catalog.physical(physical)) is not None
            ):
                bounds[source.identity, left.name.casefold()].add(bound)
    result: dict[TableKey, set[str]] = defaultdict(set)
    for (key, name), seen in bounds.items():
        if seen == {"period_start", "period_end"}:
            result[key].add(name)
    return result


def _new_table(
    config: AppConfig, item: SourceTable, fields: set[str], event_candidates: set[str],
    retention: int, allow_lossy: bool, name: str, cdc_start: CDCStart | None, persistent: bool,
) -> dict[str, Any]:
    key = _identity(item)
    if not item.unique_key:
        raise ConfigurationError("No verified nonnullable unique key")
    event = next(
        (column for column in item.columns if column.name.casefold() in event_candidates), None
    ) if len(event_candidates) == 1 else None
    if event is None and not persistent:
        raise ConfigurationError("Set an event timestamp, or select Keep table persistent for a master table")
    if event is not None and (event.base_type.lower() not in _LOCAL_DATETIME or event.scale > 6):
        if not persistent:
            raise ConfigurationError("The inferred event timestamp is not a supported local datetime")
        event = None
    if cdc_start == "cdc_append" and event is None:
        raise ConfigurationError("Continuous CDC only requires an event timestamp. Choose a snapshot baseline or periodic polling")
    required = fields | set(item.unique_key)
    if event is not None:
        required.add(event.name)
    selected = [
        (column, mapping)
        for column, mapping in zip(item.columns, item.type_mappings, strict=True)
        if not config.ingestion.load_required_columns_only or column.name in required
    ]
    lossy = [column.name for column, mapping in selected if mapping.warning and mapping.duckdb_type]
    if lossy and not allow_lossy:
        raise ConfigurationError(f"Review lossy column mappings before accepting them: {lossy}")
    definition: dict[str, Any] = {
        "source_id": key[0], "database": key[1], "schema_name": key[2], "source_table": key[3],
        "primary_key": list(item.unique_key),
        "required_columns": [column.name for column in item.columns if column.name in required],
    }
    if event is not None:
        definition["event_timestamp"] = event.name
    if persistent:
        definition["persistent"] = True
    if lossy:
        definition["allow_lossy_columns"] = lossy
    indexes = [
        index for index in item.indexes
        if index.key_columns == item.unique_key and index.is_unique
        and not (index.has_filter or index.is_disabled or index.is_hypothetical)
    ]
    if indexes:
        index = min(indexes, key=lambda index: (not index.is_primary_key, index.name))
        definition["key_index"] = index.name
    use_cdc = item.cdc.table_enabled and cdc_start not in ("snapshot_only", "poll")
    if cdc_start == "snapshot_only":
        definition.update(cdc_enabled=False, initial_load="snapshot_only")
    elif use_cdc:
        source = next(source for source in config.mssql.sources if source.source_id == key[0])
        if not config.cdc.enabled or not source.cdc_enabled:
            raise ConfigurationError("Native CDC is disabled in the replication config")
        definition.update(
            cdc_enabled=True, cdc_mode="all", sync_mode="cdc_mirror"
        )
        if not persistent:
            definition["retention_days"] = retention
        if cdc_start is not None:
            definition["initial_load"] = "cdc_only" if cdc_start == "cdc_append" else cdc_start
        if cdc_start == "cdc_append":
            definition["sync_mode"] = "incremental_append"
    elif persistent:
        definition.update(cdc_enabled=False, poll_full=True, poll_interval_seconds=600)
    else:
        definition.update(cdc_enabled=False, poll_window_days=retention)
    override = _staging_override(definition, name)
    plan = plan_table(
        item, override, required_only=config.ingestion.load_required_columns_only,
        include_capture_columns=False,
    )
    if use_cdc:
        capture, _ = capture_for(plan, config.cdc, override)
        definition["cdc_capture_instance"] = capture.name
    return definition


def _staging_override(fields: dict[str, Any], name: str) -> MSSQLTableOverride:
    definition = fields.copy()
    definition["table"] = definition.pop("source_table")
    definition["event_timestamp_column"] = definition.pop("event_timestamp", None)
    return MSSQLTableOverride.model_validate({**definition, "target_table": name})


def _expand_projection(
    item: SourceTable, override: MSSQLTableOverride, missing: set[str], allow_lossy: bool,
) -> tuple[MSSQLTableOverride, dict[str, Any]]:
    new_columns = [column.name for column in item.columns if column.name in missing]
    lossy = [
        column.name for column, mapping in zip(item.columns, item.type_mappings, strict=True)
        if column.name in missing and mapping.warning and mapping.duckdb_type
        and column.name not in override.allow_lossy_columns
    ]
    if lossy and not allow_lossy:
        raise ConfigurationError(f"Review lossy column mappings before accepting them: {lossy}")
    fields = {"required_columns": [*override.required_columns, *new_columns]}
    if lossy:
        fields["allow_lossy_columns"] = [*override.allow_lossy_columns, *lossy]
    expanded = override.model_copy(update={name: tuple(values) for name, values in fields.items()})
    return expanded, fields


def _retention_update(override: MSSQLTableOverride, persistent: bool, days: int) -> dict[str, Any]:
    if persistent == override.without_age_limit:
        return {}
    if persistent:
        if override.hybrid_history_start is not None:
            raise ConfigurationError("Replace the legacy hybrid baseline before removing its retention window")
        fields: dict[str, Any] = {"persistent": True, "retention_days": None, "poll_window_days": None}
        if override.poll_window_days is not None:
            fields["poll_full"] = True
        return fields
    if override.initial_load == "snapshot_only" or not override.event_timestamp_column:
        raise ConfigurationError("Age-based retention requires a continuously synced table with an event timestamp")
    if override.cdc_enabled:
        return {"persistent": False, "retention_days": days}
    if override.poll_full:
        return {"persistent": False, "poll_full": False, "poll_window_days": days}
    raise ConfigurationError("Configure replication and an event timestamp before choosing retention")


def discover(
    config: AppConfig, *, retention: int, allow_lossy: bool, include_metadata: bool,
    include_disabled: bool = False, kpi_ids: tuple[str, ...] = (),
    cdc_starts: Mapping[TableKey, CDCStart] | None = None,
    persistent_tables: Mapping[TableKey, bool] | None = None,
) -> DiscoveryPlan:
    plan = DiscoveryPlan()
    registered = {_override_key(item): item for item in config.mssql.tables}
    # AppConfig appends normalized duckdb.tables entries after legacy mssql.tables entries.
    legacy_count = len(config.mssql.tables) - len(config.duckdb.tables)
    legacy = config.mssql.tables[:legacy_count]
    legacy_indices = {_override_key(table): i for i, table in enumerate(legacy)}
    table_names = {
        _override_key(table): name for name, table in
        zip(config.duckdb.tables, config.mssql.tables[legacy_count:], strict=True)
    }
    configs = {source.source_id: source for source in config.mssql.sources}
    root = config.engine.plugin_root
    files = index_sql_files(root)
    selected = set(kpi_ids)
    if unknown := selected - config.calengine.kpis.keys():
        raise ConfigurationError(f"Unknown KPI ID(s): {', '.join(sorted(unknown))}")
    enabled = {
        name: kpi for name, kpi in config.calengine.kpis.items()
        if (name in selected if selected else include_disabled or kpi.enabled)
    }
    if not enabled:
        raise ConfigurationError("Enable at least one KPI before discovering its tables")
    by_route: dict[TableKey, SourceTable] = {}
    by_identity: dict[TableKey, SourceTable] = {}
    required: dict[TableKey, set[str]] = defaultdict(set)
    events: dict[TableKey, set[str]] = defaultdict(set)
    used_by: dict[TableKey, set[str]] = defaultdict(set)
    windows: dict[TableKey, int] = {}
    with ExitStack() as stack:
        connectors: dict[str, MSSQLConnector] = {}
        for kpi_id, kpi in sorted(enabled.items()):
            try:
                tree = parse_query(read_kpi_sql(root, kpi_id, kpi.file, files), "duckdb")
                routes = {
                    _route(node, kpi.sources, config, registered)
                    for scope in traverse_scope(tree)
                    for _, node in table_sources(scope)
                }
                catalog_tables = {}
                for route in sorted(routes):
                    source_id, database, schema, table = route
                    if source_id not in configs:
                        raise ConfigurationError(f"Unknown SQL Server source {source_id!r}")
                    if route not in by_route:
                        if source_id not in connectors:
                            connectors[source_id] = stack.enter_context(MSSQLConnector(
                                configs[source_id].model_copy(update={"read_only": True})
                            ))
                        (by_route[route],) = SourceRegistry(registered.values()).discover(
                            connectors[source_id], database, only=(schema, table)
                        )
                    item = by_route[route]
                    key = _identity(item)
                    by_identity[key] = item
                    catalog_tables[key] = _catalog_table(item, registered.get(key))
                catalog = SQLCatalog(tuple(catalog_tables.values()))
                bound = bind_tree(tree, catalog, "duckdb")
                tables, columns = dependencies(traverse_scope(bound)[-1], catalog)
                if tables != tuple(sorted(catalog_tables)):
                    raise ConfigurationError("Could not resolve every physical SQL table")
                if tables != tuple(sorted(kpi.sources)):
                    plan.kpis[kpi_id] = {"sources": [list(key) for key in tables]}
                plan.kpi_checks[kpi_id] = {"table_count": len(tables)}
                for key in tables:
                    used_by[key].add(kpi_id)
                    days = kpi.cutoff_days or config.calengine.cutoff_days
                    windows[key] = max(windows.get(key, 0), days)
                for key, column in columns:
                    required[key].add(column)
                for key, candidates in _event_columns(bound, catalog).items():
                    events[key].update(candidates)
            except KPIEngineError as exc:
                plan.issues.append(f"{kpi_id}: {exc}")
                plan.kpi_checks[kpi_id] = {"issue": str(exc)}
    used_names = set(config.duckdb.tables) | {
        item.target_table for item in registered.values() if item.target_table is not None
    }
    declared_windows: dict[tuple[str, ...], int] = {}
    if selected:
        for kpi in config.calengine.kpis.values():
            if kpi.enabled:
                days = kpi.cutoff_days or config.calengine.cutoff_days
                for source in kpi.sources:
                    identity = tuple(part.casefold() for part in source)
                    declared_windows[identity] = max(days, declared_windows.get(identity, 0))
    for key, item in sorted(by_identity.items()):
        label = ".".join(key)
        override = registered.get(key)
        choose_start = item.cdc.table_enabled and override is None and key in windows
        cdc_start = cdc_starts.get(key) if choose_start and cdc_starts is not None else None
        configured_persistent = override.without_age_limit if override is not None else False
        persistent = (persistent_tables or {}).get(key, configured_persistent) or cdc_start == "snapshot_only"
        if include_metadata:
            plan.metadata[label] = {
                "identity": key, "kpis": sorted(used_by[key]),
                "choose_cdc_start": choose_start, "cdc_start": cdc_start,
                "can_choose_persistence": key in windows, "persistent": persistent,
                "configured_persistent": configured_persistent,
                "required_columns": sorted(required[key]),
                "event_candidates": [column.name for column in item.columns
                                     if column.name.casefold() in events[key]],
                "columns": [asdict(column) for column in item.columns],
                "indexes": [asdict(index) for index in item.indexes],
                "verified_key": list(item.unique_key),
                "cdc_enabled": item.cdc.table_enabled,
                "captures": [
                    {"name": capture.name, "key_columns": list(capture.key_columns),
                     "captured_columns": list(capture.captured_columns),
                     "supports_net_changes": capture.supports_net_changes}
                    for capture in item.cdc.instances
                ],
            }
        if key not in windows:
            continue
        cutoff = max(windows[key], declared_windows.get(tuple(part.casefold() for part in key), 0))
        try:
            if override is not None:
                existing = plan_table(
                    item, override, required_only=config.ingestion.load_required_columns_only,
                    include_capture_columns=False,
                )
                configured = [column.name for column, _ in existing.columns]
                missing = required[key] - set(configured)
                if include_metadata:
                    plan.metadata[label].update(
                        configured_columns=configured, missing_columns=sorted(missing),
                    )
                fields = _retention_update(override, persistent, retention)
                retention_changed = bool(fields)
                expanded = (MSSQLTableOverride.model_validate({**override.model_dump(), **fields})
                            if retention_changed else override)
                limit = expanded.poll_window_days or expanded.retention_days
                if expanded.hybrid_history_start is not None:
                    limit = expanded.hybrid_live_days
                if limit is not None and limit <= cutoff:
                    raise ConfigurationError(f"Increase existing retention to at least {cutoff + 1} days")
                native_cdc = expanded.cdc_enabled and configs[key[0]].cdc_enabled
                if missing:
                    expanded, column_fields = _expand_projection(item, expanded, missing, allow_lossy)
                    fields.update(column_fields)
                if not fields:
                    if native_cdc:
                        capture_for(existing, config.cdc, override)
                    continue
                projection = plan_table(
                    item, expanded, required_only=config.ingestion.load_required_columns_only,
                    include_capture_columns=False,
                )
                if native_cdc:
                    try:
                        capture_for(projection, config.cdc, expanded)
                    except StagingError as exc:
                        if not missing:
                            raise
                        raise ConfigurationError(
                            f"Expanded CDC projection needs {sorted(missing)}. {exc}"
                        ) from None
                if key in table_names:
                    plan.tables[table_names[key]] = fields
                    plan.table_targets[key] = table_names[key]
                else:
                    if plan.legacy_tables is None:
                        plan.legacy_tables = [table.model_dump(mode="json", exclude_unset=True)
                                              for table in legacy]
                    plan.legacy_tables[legacy_indices[key]].update(fields)
                    plan.table_targets[key] = legacy_indices[key]
                if include_metadata:
                    if missing:
                        plan.metadata[label].update(
                            proposed_columns=[column.name for column, _ in projection.columns],
                            proposed_lossy_columns=expanded.allow_lossy_columns,
                        )
                    if retention_changed:
                        plan.metadata[label].update(
                            retention_changed=True, proposed_poll_full=expanded.poll_full,
                            proposed_retention_days=limit,
                        )
                continue
            if not persistent and retention <= cutoff:
                raise ConfigurationError(f"Set default retention to at least {cutoff + 1} days")
            base = re.sub(r"[^a-z0-9_]", "_", "_".join(key[2:]).lower())
            base = base if base[0].isalpha() else "table_" + base
            name = base
            if name in used_names:
                name += "_" + sha256(repr(key).encode()).hexdigest()[:12]
            if name in used_names:
                raise ConfigurationError("Generated table name conflicts with existing config")
            definition = _new_table(
                config, item, required[key], events[key], retention, allow_lossy, name, cdc_start, persistent
            )
            if choose_start and cdc_starts is not None and cdc_start is None:
                raise ConfigurationError("Choose a CDC startup mode for this table")
            plan.tables[name] = definition
            plan.table_targets[key] = name
            used_names.add(name)
        except (KPIEngineError, ValidationError) as exc:
            plan.issues.append(f"{label}: {exc}")
            if include_metadata:
                plan.metadata[label]["issue"] = str(exc)
    return plan


def apply_plan(path: Path, original: bytes, plan: DiscoveryPlan) -> None:
    """Merge only generated fields into a reviewed single-file config."""
    if plan.issues:
        raise ConfigurationError("Resolve discovery issues before applying")
    if not plan.overlay():
        return
    raw = yaml.safe_load(original)
    if plan.tables:
        tables = raw.setdefault("duckdb", {}).setdefault("tables", {})
        for name, fields in plan.tables.items():
            tables.setdefault(name, {}).update(fields)
    if plan.legacy_tables is not None:
        raw.setdefault("mssql", {})["tables"] = plan.legacy_tables
    if plan.kpis:
        kpis = raw.setdefault("calengine", {}).setdefault("kpis", {})
        for name, fields in plan.kpis.items():
            kpis.setdefault(name, {}).update(fields)
    validate_config_mapping(raw)
    temporary: Path | None = None
    try:
        if path.read_bytes() != original:
            raise ConfigurationError(f"{path} changed during discovery; rerun the preview")
        with NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False) as stream:
            temporary = Path(stream.name)
            payload = yaml.safe_dump(raw, sort_keys=False, allow_unicode=True).encode("utf-8")
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        if path.read_bytes() != original:
            raise ConfigurationError(f"{path} changed during discovery; rerun the preview")
        os.replace(temporary, path)
    except OSError:
        raise ConfigurationError(f"Could not update {path}") from None
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def command(
    config_dir: Path, *, retention: int, allow_lossy: bool, include_metadata: bool, apply: bool,
    full_metadata: bool = False, kpi_ids: tuple[str, ...] = (),
) -> int:
    if retention < 1:
        raise ConfigurationError("--retention-days must be positive")
    config_path = config_dir / "config.yaml"
    original = b""
    if apply:
        fragments = sorted((*config_dir.glob("*.yaml"), *config_dir.glob("*.yml")))
        if fragments != [config_path] or config_path.is_symlink():
            raise ConfigurationError("--apply requires a single regular config.yaml file")
        try:
            original = config_path.read_bytes()
        except OSError:
            raise ConfigurationError(f"Cannot read {config_path}") from None
    config = load_config(config_dir)
    configure_logging(level=config.logging.level, json_output=config.logging.json_output)
    plan = discover(
        config, retention=retention, allow_lossy=allow_lossy,
        include_metadata=include_metadata or full_metadata, kpi_ids=kpi_ids,
    )
    print(yaml.safe_dump(plan.overlay(), sort_keys=False, allow_unicode=True), end="")
    if full_metadata:
        print(yaml.safe_dump({"catalog": plan.metadata}, sort_keys=False), file=sys.stderr, end="")
    elif include_metadata:
        for label, item in plan.metadata.items():
            key = ", ".join(item["verified_key"]) or "none"
            captures = ", ".join(capture["name"] for capture in item["captures"])
            cdc = (captures or "enabled; no captures") if item["cdc_enabled"] else "off"
            print(
                f"{label} | {len(item['columns'])} cols | {len(item['indexes'])} indexes "
                f"| key: {key} | CDC: {cdc}", file=sys.stderr,
            )
            if item.get("missing_columns"):
                missing = ", ".join(item["missing_columns"])
                print(f"  {len(item['configured_columns'])} configured | additional columns: {missing}",
                      file=sys.stderr)
    for issue in plan.issues:
        print(f"REVIEW: {issue}", file=sys.stderr)
    if apply and not plan.issues:
        apply_plan(config_path, original, plan)
    return 2 if plan.issues else 0
