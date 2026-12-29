"""Local operator console over the native service IPC and repository configuration."""

import argparse
import json
import os
import re
import socket
from collections.abc import Callable
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import IPv4Address
from pathlib import Path
from secrets import compare_digest, token_urlsafe
from tempfile import NamedTemporaryFile
from threading import BoundedSemaphore, Lock
from typing import Any
from urllib.parse import parse_qs, urlsplit

import yaml

from industrial_kpi_engine.configuration.kpi_sql import index_sql_files
from industrial_kpi_engine.configuration.loader import load_config
from industrial_kpi_engine.configuration.models import AppConfig, MSSQLTableOverride, SQLKPIConfig
from industrial_kpi_engine.core.exceptions import ConfigurationError, KPIEngineError
from industrial_kpi_engine.core.json_response import json_response

_ASSETS = Path(__file__).with_name("dashboard_assets")
_LIMIT = 2 * 1024 * 1024
_REDACTED = "<stored locally>"
_PRIVATE = {"username", "password", "secret", "token", "api_key", "access_key", "connection_string"}
_KPI_NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,119}")


def _atomic_write(path: Path, payload: bytes, original: bytes) -> None:
    if path.is_symlink() or path.read_bytes() != original:
        raise ConfigurationError(f"{path.name} changed on disk. Reload it before saving.")
    temporary = None
    try:
        with NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        if path.is_symlink() or path.read_bytes() != original:
            raise ConfigurationError(f"{path.name} changed on disk. Reload it before saving.")
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _redact(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: _REDACTED if str(key).lower() in _PRIVATE and part is not None else _redact(part)
            for key, part in value.items()
        }
    if isinstance(value, list):
        return [_redact(part) for part in value]
    return value


def _restore(value: Any, old: Any) -> Any:
    if isinstance(value, dict):
        previous = old if isinstance(old, dict) else {}
        if value.get("source_id") != previous.get("source_id"):
            previous = {}
        return {key: _restore(part, previous.get(key)) for key, part in value.items()}
    if isinstance(value, list):
        previous = old if isinstance(old, list) else []
        return [_restore(part, previous[i] if i < len(previous) else None)
                for i, part in enumerate(value)]
    if value == _REDACTED:
        if old is None:
            raise ConfigurationError("A hidden credential was moved. Supply its new value locally.")
        return old
    return value


def _yaml(raw: bytes | str) -> dict[str, Any]:
    try:
        value = yaml.safe_load(raw) or {}
    except yaml.YAMLError as exc:
        mark = getattr(exc, "problem_mark", None)
        line = f" at line {mark.line + 1}" if mark else ""
        raise ConfigurationError(f"Invalid YAML{line}") from None
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise ConfigurationError("YAML must contain a mapping")
    return value


def _dump(value: Any) -> str:
    return yaml.safe_dump(value, sort_keys=False, allow_unicode=True)


def _discovery_tables(
    config: AppConfig, metadata: dict[str, Any], proposed: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    existing = {
        (table.source_id, table.database, table.schema_name, table.table): table.model_dump()
        for table in config.mssql.tables
    }
    additions = {
        (table["source_id"], table["database"], table["schema_name"], table["source_table"]): table
        for table in proposed.values() if "source_table" in table
    }
    cdc_sources = {source.source_id for source in config.mssql.sources if source.cdc_enabled}
    reviews = []
    for info in metadata.values():
        identity = tuple(info["identity"])
        settings = existing.get(identity, additions.get(identity, {}))
        issue = info.get("issue")
        if not info["kpis"]:
            issue = "Resolve the KPI SQL issues to verify this table's dependencies."
        current_retention = settings.get("poll_window_days") or settings.get("retention_days")
        retention = info.get("proposed_retention_days", current_retention)
        if settings.get("initial_load") == "snapshot_only":
            mode = "Snapshot only"
        elif info.get("proposed_poll_full", settings.get("poll_full")):
            mode = "Reference poll"
        elif settings.get("cdc_enabled") is False and retention is not None:
            mode = "Rolling poll"
        elif settings.get("cdc_enabled") and identity[0] in cdc_sources and config.cdc.enabled:
            mode = "Native CDC"
        else:
            mode = None
        status = "configured"
        if issue:
            status = "review"
        elif "proposed_columns" in info:
            status = "expand"
        elif info.get("retention_changed"):
            status = "retention"
        elif identity in additions:
            status = "new"
        reviews.append({
            "identity": identity, "kpis": info["kpis"],
            "status": status,
            "issue": issue, "mode": mode,
            "choose_cdc_start": info["choose_cdc_start"],
            "can_choose_persistence": info["can_choose_persistence"],
            "persistent": info["persistent"], "configured_persistent": info["configured_persistent"],
            "retention_changed": info.get("retention_changed", False),
            "cdc_start": info["cdc_start"] or (
                "cdc_append" if settings.get("initial_load") == "cdc_only"
                and settings.get("sync_mode") == "incremental_append" else settings.get("initial_load")
            ),
            "retention_days": retention, "current_retention_days": current_retention,
            "poll_interval_seconds": settings.get("poll_interval_seconds"),
            "event_timestamp": settings.get("event_timestamp", settings.get("event_timestamp_column")),
            "event_candidates": info["event_candidates"], "verified_key": info["verified_key"],
            "key_index": settings.get("key_index"), "native_cdc": info["cdc_enabled"],
            "captures": [capture["name"] for capture in info["captures"]],
            "selected_capture": settings.get("cdc_capture_instance"),
            "column_count": len(info["columns"]), "required_columns": info["required_columns"],
            "lossy_columns": settings.get("allow_lossy_columns", ()),
            "configured_columns": info.get("configured_columns"),
            "missing_columns": info.get("missing_columns", ()),
            "proposed_columns": info.get("proposed_columns"),
            "proposed_lossy_columns": info.get("proposed_lossy_columns", ()),
        })
    return reviews


def _table_choices(
    requested: Any, options: tuple[str, ...] | tuple[bool, ...], label: str,
) -> dict[tuple[str, ...], Any]:
    if not isinstance(requested, list):
        raise ConfigurationError(f"Send {label} choices by source table")
    selectors = {}
    for selection in requested:
        if not isinstance(selection, list) or len(selection) != 2:
            raise ConfigurationError(f"Send the source table and its {label} choice")
        identity, value = selection
        if (
            not isinstance(identity, list) or len(identity) != 4
            or not all(isinstance(part, str) and part for part in identity)
            or type(value) is not type(options[0]) or value not in options
        ):
            raise ConfigurationError(f"Select a valid {label} for the source table")
        key = tuple(identity)
        if key in selectors:
            raise ConfigurationError(f"Choose one {label} per source table")
        selectors[key] = value
    return selectors


def _file_bytes(path: Path) -> int | None:
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return 0
    except OSError:
        return None


def _rocksdb_bytes(path: Path) -> int | None:
    try:
        total = 0
        with os.scandir(path) as files:
            for entry in files:
                if entry.is_file(follow_symlinks=False):
                    try:
                        total += entry.stat(follow_symlinks=False).st_size
                    except FileNotFoundError:
                        continue
        return total
    except FileNotFoundError:
        return 0
    except OSError:
        return None


class Dashboard:
    def __init__(self, directory: Path) -> None:
        self.directory = directory.resolve()
        self.lock = Lock()
        self.discovery_slot = BoundedSemaphore(1)
        self.lifecycle_slot = BoundedSemaphore(1)
        self.query_slot = BoundedSemaphore(1)
        self.table_view_slot = BoundedSemaphore(1)

    def config(self) -> AppConfig:
        return load_config(self.directory)

    def files(self) -> list[Path]:
        return sorted((*self.directory.glob("*.yaml"), *self.directory.glob("*.yml")))

    def target(self, name: str) -> Path:
        for path in self.files():
            if path.name == name and not path.is_symlink():
                return path
        raise ConfigurationError("Select a configuration file in this directory")

    def patch_config(self, edit: Callable[[dict[str, Any]], None]) -> None:
        with self.lock:
            path = self.target("config.yaml")
            if self.files() != [path]:
                raise ConfigurationError("Edit the owning YAML fragment in Settings.")
            raw = path.read_bytes()
            value = _yaml(raw)
            edit(value)
            load_config(self.directory, replacements={path: value})
            rendered = _dump(value).encode("utf-8")
            _atomic_write(path, rendered, raw)

    def table_document(
        self, name: str,
    ) -> tuple[Path, bytes, dict[str, Any], AppConfig, MSSQLTableOverride]:
        if not isinstance(name, str) or not re.fullmatch(r"[a-z_][a-z0-9_]*", name):
            raise ConfigurationError("Select a configured table")
        path = self.target("config.yaml")
        if self.files() != [path]:
            raise ConfigurationError("Edit table settings in the owning YAML fragment")
        original = path.read_bytes()
        raw = _yaml(original)
        config = load_config(self.directory, replacements={path: raw})
        names = list(config.duckdb.tables)
        if name not in names:
            raise ConfigurationError("The staging table is no longer configured")
        # Named DuckDB entries are the final normalized MSSQL overrides in AppConfig.
        table = config.mssql.tables[names.index(name) - len(names)]
        return path, original, raw, config, table

    def table_deletion(self, name: str) -> tuple[Path, bytes, dict[str, Any], AppConfig, dict[str, Any]]:
        path, original, raw, config, table = self.table_document(name)
        identity = (table.source_id, table.database, table.schema_name, table.table)
        disabled = sorted(kpi for kpi, spec in config.calengine.kpis.items()
                          if spec.enabled and identity in spec.sources)
        preview = {"name": name, "source": identity, "disabled_kpis": disabled,
                   "revision": sha256(original).hexdigest()}
        return path, original, raw, config, preview

    def table_cdc_preview(self, name: str) -> dict[str, Any]:
        _, original, _, config, table = self.table_document(name)
        identity = (table.source_id, table.database, table.schema_name, table.table)
        status = self.request(config, "duckdb", "status")
        live = next((item for item in status.get("tables", ()) if tuple(item["source"]) == identity), {})
        mode = "snapshot"
        if table.initial_load == "cdc_only" and table.event_timestamp_column:
            mode = "append" if table.sync_mode == "incremental_append" else "changes"
        return {
            "name": name, "source": identity, "revision": sha256(original).hexdigest(),
            "mode": mode, "has_staging": live.get("version") is not None,
            "has_event_timestamp": bool(table.event_timestamp_column),
            "can_start_changes": bool(table.event_timestamp_column) or table.without_age_limit,
            "retention_days": table.retention_days or table.poll_window_days,
        }

    def start_table_cdc(self, data: dict[str, Any]) -> dict[str, Any]:
        name, mode = data.get("name", ""), data.get("mode")
        if mode not in ("snapshot", "changes", "append"):
            raise ConfigurationError("Choose how this table should start CDC")
        controlled = mode == "snapshot" and data.get("controlled") is True
        if mode == "snapshot" and not controlled:
            raise ConfigurationError("Confirm that source writes and DDL are paused and CDC has drained")
        replace = data.get("replace_existing") is True
        with self.lock:
            path, original, raw, config, table = self.table_document(name)
            if data.get("revision") != sha256(original).hexdigest():
                raise ConfigurationError("Configuration changed. Review the CDC action again")
            identity = (table.source_id, table.database, table.schema_name, table.table)
            source = next(item for item in config.mssql.sources if item.source_id == table.source_id)
            if not source.cdc_enabled or not config.cdc.enabled:
                raise ConfigurationError("Enable CDC for this source in the replication configuration")
            status = self.request(config, "duckdb", "status")
            if status["status"] != "running":
                raise ConfigurationError("Start DuckDB to run the table baseline")
            if "start_baseline" not in status.get("capabilities", ()):
                raise ConfigurationError("Restart DuckDB to load the table baseline action")
            if (status.get("baseline_job") or {}).get("status") in ("queued", "running"):
                raise ConfigurationError("A table baseline is already in progress")
            live = next((item for item in status.get("tables", ()) if tuple(item["source"]) == identity), {})
            if live.get("sql_server_cdc") is False:
                raise ConfigurationError("SQL Server CDC is disabled for this table")
            if live.get("version") is not None and not replace:
                raise ConfigurationError("Confirm archiving the existing DuckDB copy before replacing it")
            if table.poll_group_by:
                raise ConfigurationError("Configure the replica without polling-specific group IDs before switching to CDC")
            fields = raw["duckdb"]["tables"][name]
            for field in ("poll_full", "poll_window_days", "poll_interval_seconds",
                          "poll_isolation", "initial_load"):
                fields.pop(field, None)
            fields.update(cdc_enabled=True, cdc_mode="all",
                          sync_mode="incremental_append" if mode == "append" else "cdc_mirror")
            retention = table.retention_days or table.poll_window_days
            if retention is not None:
                fields["retention_days"] = retention
            if mode != "snapshot":
                fields["initial_load"] = "cdc_only"
                if mode == "changes" and not table.event_timestamp_column and table.without_age_limit:
                    fields["persistent"] = True
            elif retention is None:
                fields["initial_load"] = "full"
            updated = load_config(self.directory, replacements={path: raw})
            normalized = next(item for item in updated.mssql.tables
                              if (item.source_id, item.database, item.schema_name, item.table) == identity)
            _atomic_write(path, _dump(raw).encode("utf-8"), original)
            try:
                return self.request(config, "duckdb", "start_baseline", source=list(identity),
                                    table_config=normalized.model_dump(mode="json"),
                                    controlled=controlled, replace_existing=replace)
            except KPIEngineError as exc:
                raise ConfigurationError(f"CDC settings were saved. The baseline was not queued: {exc}") from exc

    def delete_table(self, data: dict[str, Any]) -> dict[str, Any]:
        from industrial_kpi_engine.runtime_ipc import LocalClient

        with self.lifecycle_slot, self.lock:
            path, original, raw, config, preview = self.table_deletion(data.get("name", ""))
            if data.get("revision") != preview["revision"]:
                raise ConfigurationError("Configuration changed. Review the table deletion again")
            del raw["duckdb"]["tables"][preview["name"]]
            for kpi in preview["disabled_kpis"]:
                raw["calengine"]["kpis"][kpi]["enabled"] = False
            load_config(self.directory, replacements={path: raw})
            payload = _dump(raw).encode("utf-8")
            status = self.request(config, "duckdb", "status")
            if status["status"] == "running":
                if "delete_table" not in status.get("capabilities", ()):
                    raise ConfigurationError("Stop and start DuckDB to enable online table deletion")
                client = LocalClient(config.ipc.duckdb_port,
                                     (config.ipc.run_directory / "ipc.key").read_bytes(),
                                     config.ipc.timeout_seconds + 10)
                with client.connect() as connection:
                    client.exchange(connection, {"action": "delete_table", "source": list(preview["source"]),
                                                 "path": str(config.duckdb.path.resolve())})
                    _atomic_write(path, payload, original)
                    try:
                        client.exchange(connection, {"action": "finish_delete"})
                    except KPIEngineError as exc:
                        raise ConfigurationError(
                            "The configuration was saved. DuckDB cleanup is pending and replication will retry it."
                        ) from exc
            elif config.duckdb.path.exists():
                from industrial_kpi_engine.ingestion.staging_manager import StagingManager
                from industrial_kpi_engine.ingestion.synchronization_manager import SynchronizationManager

                with StagingManager(config.duckdb) as staging, SynchronizationManager(config, staging) as cdc:
                    cdc.prepare_deletion(preview["source"])
                    _atomic_write(path, payload, original)
                    try:
                        if json.dumps(preview["source"]) not in cdc.recover_deletions(self.config()):
                            raise ConfigurationError("The source still has an entry in the saved configuration")
                    except Exception as exc:
                        raise ConfigurationError(
                            "The configuration was saved. Start DuckDB to resume the pending cleanup."
                        ) from exc
            else:
                _atomic_write(path, payload, original)
        return {"deleted": True, "disabled_kpis": preview["disabled_kpis"]}

    def source_document(self) -> tuple[Path, bytes, dict[str, Any]]:
        # The last fragment defining the list owns it, just as in the config loader.
        for path in reversed(self.files()):
            raw = path.read_bytes()
            document = _yaml(raw)
            if "sources" in (document.get("mssql") or {}):
                if path.is_symlink():
                    raise ConfigurationError("Edit the source fragment directly on disk")
                return path, raw, document
        path = self.target("config.yaml")
        raw = path.read_bytes()
        return path, raw, _yaml(raw)

    def source_editor(self, source_id: str | None) -> dict[str, Any]:
        path, raw, document = self.source_document()
        if source_id:
            source = next((item for item in document["mssql"]["sources"]
                           if item["source_id"] == source_id), None)
            if source is None:
                raise ConfigurationError("Select an existing SQL Server source")
        else:
            source = {
                "source_id": "", "database": "", "server": "", "authentication": "sql",
                "read_only": True, "cdc_enabled": True,
            }
        return {"yaml": _dump(_redact(source)), "file": path.name,
                "revision": sha256(raw).hexdigest()}

    def save_source(self, data: dict[str, Any]) -> dict[str, Any]:
        source_id = data.get("source_id")
        proposed = _yaml(data["yaml"])
        name = proposed.get("source_id")
        if not isinstance(name, str) or not name.strip() or name != name.strip():
            raise ConfigurationError("Enter a source_id without leading or trailing spaces")
        if source_id is not None and source_id != name:
            raise ConfigurationError("Keep the existing source_id so table references stay valid")
        with self.lock:
            path, raw, document = self.source_document()
            if data.get("file") != path.name or data.get("revision") != sha256(raw).hexdigest():
                raise ConfigurationError("Source configuration changed on disk. Reopen the editor.")
            sources = document.setdefault("mssql", {}).setdefault("sources", [])
            index = next((i for i, item in enumerate(sources) if item["source_id"] == name), None)
            if source_id is None and index is not None:
                raise ConfigurationError("That source_id already exists")
            if index is None:
                if source_id is not None:
                    raise ConfigurationError("Source was removed. Reopen the editor.")
                sources.append(_restore(proposed, {}))
            else:
                sources[index] = _restore(proposed, sources[index])
            load_config(self.directory, replacements={path: document})
            _atomic_write(path, _dump(document).encode("utf-8"), raw)
        return {"saved": True, "file": path.name, "source_id": name}

    @staticmethod
    def request(config: AppConfig, role: str, action: str, **fields: Any) -> dict[str, Any]:
        from industrial_kpi_engine.runtime_ipc import LocalClient, LocalEngineStopped

        key_path = config.ipc.run_directory / "ipc.key"
        port = config.ipc.service_port(role)
        if not key_path.is_file():
            if action == "status":
                return {"service": role, "status": "stopped"}
            raise ConfigurationError(f"Start {role} first")
        try:
            return LocalClient(port, key_path.read_bytes(), 10).request(action, **fields)
        except LocalEngineStopped:
            if action == "status":
                return {"service": role, "status": "stopped"}
            raise

    def catalog(self, config: AppConfig) -> list[dict[str, Any]]:
        root = config.engine.plugin_root.resolve()
        files = index_sql_files(root)
        entries = []
        for name in sorted(files.keys() | config.calengine.kpis.keys()):
            spec = config.calengine.kpis.get(name)
            paths = [root / spec.file] if spec is not None and spec.file else files.get(name, [])
            choices = [
                path.resolve().relative_to(root).as_posix()
                for path in paths if path.resolve().is_relative_to(root)
            ]
            entries.append({
                "id": name, "files": sorted(choices), "registered": spec is not None,
                "discoverable": len(choices) == 1 and (spec is not None or not name.endswith("_history")),
                "enabled": spec.enabled if spec else False,
                "cutoff_days": spec.cutoff_days if spec else None,
                "every_n_cycles": spec.every_n_cycles if spec else 1,
                "sources": spec.sources if spec else (),
            })
        return entries

    def sql(self, config: AppConfig, name: str, file: str | None) -> Path:
        root = config.engine.plugin_root.resolve()
        entry = next((item for item in self.catalog(config) if item["id"] == name), None)
        if entry is None or (file is None and len(entry["files"]) != 1):
            raise ConfigurationError("Select an unambiguous KPI SQL file")
        file = file or entry["files"][0]
        if file not in entry["files"]:
            raise ConfigurationError("Select a SQL file associated with this KPI")
        path = root / file
        if path.is_symlink() or not path.resolve().is_relative_to(root):
            raise ConfigurationError("Select a regular SQL file inside the KPI folder")
        return path

    def get(self, route: str, query: dict[str, str]) -> Any:
        if route == "/api/table-delete":
            return self.table_deletion(query.get("name", ""))[-1]
        if route == "/api/table-cdc":
            return self.table_cdc_preview(query.get("name", ""))
        config = self.config()
        if route in ("/api/status", "/api/resources"):
            results: dict[str, Any] = {}
            roles = ("duckdb", "calengine", "api") if route == "/api/status" else ("duckdb", "calengine")
            for role in roles:
                try:
                    results[role] = self.request(config, role, "status")
                except KPIEngineError as exc:
                    results[role] = {"status": "unavailable", "error": str(exc)}
            if route == "/api/status":
                for role in ("duckdb", "calengine"):
                    results[role].pop("resources", None)
                return results
            for role, service in results.items():
                if "resources" in service.get("capabilities", ()):
                    try:
                        service["resources"] = self.request(config, role, "resources")
                    except KPIEngineError:
                        service["resources"] = {}
            duck, engine = results["duckdb"], results["calengine"]
            staging = config.duckdb.path
            files = (_file_bytes(staging), _file_bytes(staging.with_name(staging.name + ".wal")))
            duck_usage = duck.get("resources", {}).get("duckdb", {})
            cache_usage = duck.get("resources", {}).get("cache", {})
            rocks_usage = engine.get("resources", {}).get("rocksdb", {})
            return {
                "duckdb": {
                    "memory_bytes": 0 if duck["status"] == "stopped" else None,
                    **duck_usage, "disk_bytes": (
                        None if None in files else sum(size for size in files if size is not None)
                    ),
                },
                "rocksdb": {
                    "memory_bytes": 0 if engine["status"] == "stopped" else None,
                    **rocks_usage, "disk_bytes": _rocksdb_bytes(config.calengine.state_path),
                },
                "cache": {
                    "memory_bytes": 0 if duck["status"] == "stopped" else None,
                    "disk_bytes": 0 if duck["status"] == "stopped" else None, **cache_usage,
                },
            }
        if route == "/api/catalog":
            from industrial_kpi_engine.query_preview import source_databases

            return {
                "kpis": self.catalog(config), "tables": _redact(config.duckdb.tables),
                "sources": [
                    {"id": source.source_id, "database": source.database,
                     "authentication": source.authentication, "cdc_enabled": source.cdc_enabled}
                    for source in config.mssql.sources
                ],
                "workers": config.calengine.workers,
                "cutoff_days": config.calengine.cutoff_days,
                "interval": config.calengine.loop_interval_minutes,
                "sync_interval": config.cdc.poll_interval_seconds,
                "duckdb_path": str(config.duckdb.path), "duckdb_threads": config.duckdb.threads,
                "duckdb_memory_limit": config.duckdb.memory_limit,
                "max_worker_connections": config.duckdb.max_worker_connections,
                "timezone": config.calendar.timezone,
                "files": [file.name for file in self.files() if not file.is_symlink()],
                "shifts": [shift.name for shift in config.shifts.shifts],
                "query_databases": source_databases(config),
                "results_api_url": f"http://{config.results_api.host}:{config.results_api.port}",
            }
        if route == "/api/source":
            return self.source_editor(query.get("source_id"))
        if route == "/api/config":
            path = self.target(query.get("file", "config.yaml"))
            raw = path.read_bytes()
            return {"yaml": _dump(_redact(_yaml(raw))), "revision": sha256(raw).hexdigest()}
        if route == "/api/sql":
            path = self.sql(config, query.get("kpi", ""), query.get("file"))
            original = path.read_bytes()
            return {"sql": original.decode("utf-8-sig"), "revision": sha256(original).hexdigest()}
        if route == "/api/results-page":
            from industrial_kpi_engine.results_api import read_saved_results
            from industrial_kpi_engine.state_engine.result_browser import ResultsQuery
            from industrial_kpi_engine.bucket_engine.calendar import ProductionCalendar

            calendar = ProductionCalendar(config.calendar, config.shifts, allow_gaps=True)
            return read_saved_results(config, calendar, ResultsQuery.parse(query, calendar))
        if route == "/api/results":
            query = {key: value for key, value in query.items()
                     if key in {"kpi", "from", "to", "shift", "start", "period_id", "search", "offset"}}
            from industrial_kpi_engine.runtime_ipc import LocalEngineStopped

            try:
                engine_status = self.request(config, "calengine", "status")
                if (
                    engine_status["status"] == "running"
                    and "results" in engine_status.get("capabilities", ())
                ):
                    return self.request(config, "calengine", "results", **query)
            except LocalEngineStopped:
                engine_status = {"status": "stopped"}
            from industrial_kpi_engine.bucket_engine.calendar import ProductionCalendar
            from industrial_kpi_engine.state_engine.result_browser import browse
            from industrial_kpi_engine.state_engine.rocksdb_manager import RocksDBManager
            from industrial_kpi_engine.state_engine.state_store import StateStore

            if not config.calengine.state_path.is_dir():
                return {"checkpoint": None, "shifts": [], "columns": [], "rows": []}
            options = config.rocksdb.model_copy(update={"database_path": config.calengine.state_path})
            calendar = ProductionCalendar(config.calendar, config.shifts, allow_gaps=True)
            try:
                store = RocksDBManager(options, read_only=True, create=False)
            except KPIEngineError:
                if engine_status["status"] == "running" and not engine_status.get("capabilities"):
                    raise ConfigurationError(
                        "This calculation engine predates the dashboard. Stop and start it from "
                        "Calculation engine to open saved results."
                    ) from None
                raise
            with store:
                return browse(StateStore(store), calendar, query)
        if route == "/api/results-page":
            from industrial_kpi_engine.bucket_engine.calendar import ProductionCalendar
            from industrial_kpi_engine.results_api import read_saved_results
            from industrial_kpi_engine.state_engine.result_browser import ResultsQuery

            calendar = ProductionCalendar(config.calendar, config.shifts, allow_gaps=True)
            return read_saved_results(config, calendar, ResultsQuery.parse(query, calendar))
        raise ConfigurationError("Unknown dashboard page")

    def post(self, route: str, data: dict[str, Any]) -> Any:
        if route == "/api/table-data":
            config = self.config()
            source = data.get("source")
            configured = any(
                source == [table.source_id, table.database, table.schema_name, table.table]
                for table in config.mssql.tables
            )
            if not configured:
                raise ConfigurationError("Select a configured staging table")
            status = self.request(config, "duckdb", "status")
            if status["status"] != "running":
                raise ConfigurationError("Start DuckDB to view staged rows")
            if "table_data" not in status.get("capabilities", ()):
                raise ConfigurationError("Restart DuckDB to enable the staged data viewer")
            if not self.table_view_slot.acquire(blocking=False):
                raise ConfigurationError("A staged data preview is already running")
            try:
                fields = {key: data[key] for key in ("direction", "filters", "offset", "version")
                          if key in data}
                return self.request(config, "duckdb", "table_data", source=source, **fields)
            finally:
                self.table_view_slot.release()
        if route == "/api/mssql-preview":
            from industrial_kpi_engine.query_preview import preview

            if not self.query_slot.acquire(blocking=False):
                raise ConfigurationError("A SQL Server preview is already running")
            try:
                return preview(self.config(), data)
            finally:
                self.query_slot.release()
        if route == "/api/table-delete":
            return self.delete_table(data)
        if route == "/api/table-cdc":
            return self.start_table_cdc(data)
        if route == "/api/table-poll":
            config = self.config()
            names = list(config.duckdb.tables)
            name = data.get("name")
            if name not in names:
                raise ConfigurationError("Select a configured staging table")
            table = config.mssql.tables[names.index(name) - len(names)]
            if not table.is_polled:
                raise ConfigurationError("The table must be configured for periodic polling")
            status = self.request(config, "duckdb", "status")
            if status.get("status") != "running":
                raise ConfigurationError("Start DuckDB to poll this table")
            if "poll_table" not in status.get("capabilities", ()):
                raise ConfigurationError("Stop and start DuckDB to enable per-table polling")
            return self.request(config, "duckdb", "poll_table",
                                source=[table.source_id, table.database, table.schema_name, table.table])
        if route == "/api/source":
            return self.save_source(data)
        if route == "/api/control":
            role, action = data.get("role"), data.get("action")
            if role not in ("duckdb", "calengine", "api"):
                raise ConfigurationError("Select a service")
            if role == "api" and action not in ("start", "stop"):
                raise ConfigurationError("Choose Start or Stop for the results API")
            if action == "reload" or (role, action) in (
                ("duckdb", "sync"), ("calengine", "calculate")
            ):
                config = self.config()
                status = self.request(config, role, "status")
                if status["status"] != "running":
                    raise ConfigurationError(f"Start {role} to apply the saved settings")
                if action not in status.get("capabilities", ()):
                    raise ConfigurationError(
                        f"Stop and start {role} to enable the new dashboard controls"
                    )
                fields = {"kpi_id": data.get("kpi")} if role == "calengine" else {}
                return self.request(config, role, action, **fields)
            if action not in ("start", "stop"):
                raise ConfigurationError("Unknown service action")
            if not self.lifecycle_slot.acquire(blocking=False):
                raise ConfigurationError("Another start or stop is in progress")
            try:
                from industrial_kpi_engine.runtime_services import command

                command(argparse.Namespace(
                    command=role, action=action, controlled=False, config_dir=self.directory,
                ))
                return self.request(self.config(), role, "status")
            finally:
                self.lifecycle_slot.release()
        if route == "/api/config":
            path = self.target(data.get("file", ""))
            with self.lock:
                original = path.read_bytes()
                if data.get("revision") != sha256(original).hexdigest():
                    raise ConfigurationError("Configuration changed on disk. Reload before saving.")
                value = _restore(_yaml(data["yaml"]), _yaml(original))
                load_config(self.directory, replacements={path: value})
                _atomic_write(path, _dump(value).encode("utf-8"), original)
            return {"saved": True}
        if route == "/api/engine":
            values = {key: data[key] for key in ("loop_interval_minutes", "workers", "cutoff_days")
                      if key in data}
            if "workers" in values and int(values["workers"]) >= self.config().duckdb.max_worker_connections:
                raise ConfigurationError("Workers must be fewer than DuckDB max worker connections")
            self.patch_config(lambda raw: raw.setdefault("calengine", {}).update(values))
            return {"saved": True}
        if route == "/api/replication":
            values = {key: data[key] for key in (
                "path", "threads", "memory_limit", "max_worker_connections"
            )}
            if int(values["max_worker_connections"]) <= self.config().calengine.workers:
                raise ConfigurationError("Max connections must exceed calculation workers")
            def update_replica(raw: dict[str, Any]) -> None:
                raw.setdefault("duckdb", {}).update(values)
                raw.setdefault("cdc", {})["poll_interval_seconds"] = data["poll_interval_seconds"]
            self.patch_config(update_replica)
            return {"saved": True}
        if route == "/api/table":
            name = data["name"]
            if not isinstance(name, str) or not re.fullmatch(r"[a-z_][a-z0-9_]*", name):
                raise ConfigurationError("Use a lowercase table ID with underscores")
            value = _yaml(data["yaml"])
            self.patch_config(lambda raw: raw.setdefault("duckdb", {}).setdefault("tables", {})
                              .update({name: value}))
            return {"saved": True}
        if route == "/api/refresh":
            entries = self.catalog(self.config())
            new = {
                item["id"]: {"enabled": False, "file": item["files"][0]}
                for item in entries if not item["registered"] and len(item["files"]) == 1
                and not item["id"].endswith("_history")
            }
            if new:
                def add(raw: dict[str, Any]) -> None:
                    kpis = raw.setdefault("calengine", {}).setdefault("kpis", {})
                    for name, spec in new.items():
                        kpis.setdefault(name, spec)
                self.patch_config(add)
            return {"added": sorted(new)}
        if route == "/api/kpi":
            name = data["kpi"]
            if name not in self.config().calengine.kpis:
                raise ConfigurationError("Refresh the engine KPI list first")
            values = {key: data[key] for key in ("enabled", "cutoff_days", "every_n_cycles")
                      if key in data}
            def update(raw: dict[str, Any]) -> None:
                raw.setdefault("calengine", {}).setdefault("kpis", {}).setdefault(name, {})
                raw["calengine"]["kpis"][name].update(values)
            self.patch_config(update)
            return {"saved": True}
        if route == "/api/sql":
            from industrial_kpi_engine.sql_engine.parser import parse_query

            with self.lock:
                path = self.sql(self.config(), data["kpi"], data.get("file"))
                original = path.read_bytes()
                if data.get("revision") != sha256(original).hexdigest():
                    raise ConfigurationError("SQL changed on disk. Reload before saving.")
                parse_query(data["sql"], "duckdb")
                _atomic_write(path, data["sql"].encode("utf-8"), original)
            return {"saved": True}
        if route == "/api/import":
            return self.import_files(data["files"])
        if route == "/api/discovery":
            return self.discovery(data)
        raise ConfigurationError("Unknown dashboard action")

    def import_files(self, files: list[dict[str, str]]) -> dict[str, Any]:
        from industrial_kpi_engine.sql_engine.parser import parse_query

        if not 1 <= len(files) <= 50:
            raise ConfigurationError("Select between 1 and 50 SQL files")
        with self.lock:
            root = self.config().engine.plugin_root.resolve()
            folder = (root / "imported").resolve()
            if not folder.is_relative_to(root):
                raise ConfigurationError("The import folder must be inside the KPI folder")
            names = {name.casefold() for name in index_sql_files(root)}
            prepared = []
            for item in files:
                name, sql = item["name"], item["sql"]
                if not name.lower().endswith(".sql") or not _KPI_NAME.fullmatch(name[:-4]):
                    raise ConfigurationError("Use .sql names with letters, digits, dashes or underscores")
                stem = name[:-4].casefold()
                if stem in names:
                    raise ConfigurationError(f"A KPI SQL file named {name} already exists")
                names.add(stem)
                parse_query(sql, "duckdb")
                prepared.append((folder / (name[:-4] + ".sql"), sql))
            folder.mkdir(parents=True, exist_ok=True)
            for path, sql in prepared:
                with path.open("x", encoding="utf-8", newline="\n") as stream:
                    stream.write(sql)
        return {"imported": [path.name for path, _ in prepared]}

    def discovery(self, data: dict[str, Any]) -> dict[str, Any]:
        from industrial_kpi_engine.ingestion.kpi_discovery import apply_plan, discover

        if not self.discovery_slot.acquire(blocking=False):
            raise ConfigurationError("A discovery run is already in progress")
        try:
            retention = int(data.get("retention_days", 7))
            if not 1 <= retention <= 3660:
                raise ConfigurationError("Enter between 1 and 3660 retention days")
            cdc_starts = _table_choices(data.get("cdc_starts", []),
                                       ("full", "snapshot_only", "cdc_only", "cdc_append", "poll"), "startup mode")
            persistent_tables = _table_choices(data.get("persistent_tables", []), (True, False), "persistence")
            path = self.target("config.yaml")
            original = path.read_bytes()
            config = load_config(self.directory, replacements={path: _yaml(original)})
            selected = data.get("kpi")
            if selected is not None and (not isinstance(selected, str) or not selected):
                raise ConfigurationError("Select a KPI for discovery")
            entries = self.catalog(config)
            if selected is not None:
                entries = [item for item in entries if item["id"] == selected]
                if not entries or not entries[0]["discoverable"]:
                    raise ConfigurationError("Select a KPI with one unambiguous SQL file")
            new_kpis = {
                item["id"]: {"enabled": False, "file": item["files"][0]}
                for item in entries
                if not item["registered"] and item["discoverable"]
            }
            kpis = {**config.calengine.kpis, **{
                name: SQLKPIConfig.model_validate(fields) for name, fields in new_kpis.items()
            }}
            config = config.model_copy(update={
                "calengine": config.calengine.model_copy(update={"kpis": kpis})
            })
            allow_lossy = data.get("allow_lossy") is True
            plan = discover(
                config, retention=retention, allow_lossy=allow_lossy,
                include_metadata=True, include_disabled=True,
                kpi_ids=(selected,) if selected is not None else (),
                cdc_starts=cdc_starts, persistent_tables=persistent_tables,
            )
            for name, fields in new_kpis.items():
                plan.kpis[name] = {**fields, **plan.kpis.get(name, {})}
            overlay = plan.overlay()
            tables = _discovery_tables(config, plan.metadata, plan.tables)
            single_file = self.files() == [path]
            for table in tables:
                table["can_save"] = (
                    single_file and not table["issue"] and table["identity"] in plan.table_targets
                )
            checks = {
                name: {**check, "change": "register" if name in new_kpis else
                       "sources" if name in plan.kpis else None}
                for name, check in plan.kpi_checks.items()
            }
            review = json.dumps(
                (selected, retention, allow_lossy, overlay, tables, checks), sort_keys=True
            ).encode("utf-8")
            revision = sha256(original + review).hexdigest()
            can_apply = bool(overlay) and not plan.issues and single_file
            applied = data.get("apply") is True
            requested_table = data.get("apply_table")
            saved_table = None
            if requested_table is not None:
                if (applied or not isinstance(requested_table, list) or len(requested_table) != 4
                        or not all(isinstance(part, str) and part for part in requested_table)):
                    raise ConfigurationError("Select one source table to save")
                review_table = next((table for table in tables
                                     if table["identity"] == tuple(requested_table)), None)
                if review_table is None or not review_table["can_save"]:
                    raise ConfigurationError("Resolve this table's review issues and preview it before saving")
                saved_table = review_table["identity"]
            cdc_only_sync_queued = False
            if applied or saved_table is not None:
                if data.get("revision") != revision:
                    raise ConfigurationError("Discovery changed. Review a fresh preview.")
                if not single_file:
                    raise ConfigurationError("Apply requires a single config.yaml. Use the preview with fragments.")
                if applied and not can_apply:
                    raise ConfigurationError("Review an issue-free plan with changes before applying")
                save_plan = plan if saved_table is None else plan.for_table(saved_table, original)
                with self.lock:
                    apply_plan(path, original, save_plan)
                if any(table.get("initial_load") == "cdc_only" for table in save_plan.tables.values()):
                    try:
                        status = self.request(config, "duckdb", "status")
                        if "cdc_only_autostart" in status.get("capabilities", ()):
                            cdc_only_sync_queued = self.request(config, "duckdb", "sync").get("queued") is True
                    except (KPIEngineError, OSError):
                        pass  # The saved table will initialize the next time replication starts.
            return {
                "yaml": _dump(overlay), "tables": tables, "kpis": checks,
                "issue_count": len(plan.issues), "has_changes": bool(overlay),
                "can_apply": can_apply and not applied and saved_table is None, "single_file": single_file,
                "revision": revision, "applied": applied, "saved_table": saved_table,
                "cdc_only_sync_queued": cdc_only_sync_queued,
            }
        finally:
            self.discovery_slot.release()


class ConsoleServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, port: int, dashboard: Dashboard, *, host: str = "127.0.0.1") -> None:
        self.dashboard = dashboard
        self.token = token_urlsafe(32)
        self.slots = BoundedSemaphore(8)
        super().__init__((host, port), Handler)
        bound = self.server_address[1]
        names = {host, "localhost"} if host == "127.0.0.1" else {host}
        self.hosts = {f"{name}:{bound}" for name in names}
        if bound == 80:
            self.hosts.update(names)

    def server_bind(self) -> None:
        if os.name == "nt":
            # A shared Windows listener can serve another app's HTML at this dashboard's URL.
            self.allow_reuse_address = False
            self.allow_reuse_port = False
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()

    def process_request(self, request: Any, address: Any) -> None:
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request: Any, address: Any) -> None:
        try:
            super().process_request_thread(request, address)
        finally:
            self.slots.release()


class Handler(BaseHTTPRequestHandler):
    server: ConsoleServer
    timeout = 10

    def log_message(self, _: str, *args: Any) -> None:
        return

    def respond(self, status: int, payload: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Content-Security-Policy",
                         "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(payload)

    def json(self, value: Any, status: int = 200) -> None:
        self.respond(status, json_response(value), "application/json; charset=utf-8")

    def allowed(self, api: bool = False) -> bool:
        host = self.headers.get("Host", "")
        origin = self.headers.get("Origin")
        if host not in self.server.hosts or origin not in (None, f"http://{host}"):
            self.json({"error": "Use the dashboard URL shown at startup"}, 403)
            return False
        if api and not compare_digest(
            self.headers.get("X-Console-Token", "").encode(), self.server.token.encode()
        ):
            self.json({"error": "Refresh the dashboard to reconnect"}, 403)
            return False
        return True

    def do_GET(self) -> None:
        url = urlsplit(self.path)
        is_api = url.path.startswith("/api/")
        if not self.allowed(is_api):
            return
        if is_api:
            try:
                if url.path == "/api/access":
                    from industrial_kpi_engine.api_access import ApiAccess

                    self.json(ApiAccess(self.server.dashboard.config().ipc.run_directory).list())
                    return
                query = {key: values[-1] for key, values in parse_qs(
                    url.query, max_num_fields=20
                ).items()}
                self.json(self.server.dashboard.get(url.path, query))
            except (KPIEngineError, ValueError, TypeError, OSError, KeyError) as exc:
                self.problem(exc)
            return
        assets = {"/": ("index.html", "text/html"), "/app.js": ("app.js", "text/javascript"),
                  "/style.css": ("style.css", "text/css")}
        if url.path not in assets:
            self.json({"error": "Not found"}, 404)
            return
        filename, kind = assets[url.path]
        body = (_ASSETS / filename).read_bytes()
        if url.path == "/":
            body = body.replace(b"__CONSOLE_TOKEN__", self.server.token.encode())
        self.respond(200, body, kind + "; charset=utf-8")

    def do_POST(self) -> None:
        if not self.allowed(api=True):
            return
        route = urlsplit(self.path).path
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= _LIMIT or self.headers.get_content_type() != "application/json":
                raise ConfigurationError("Send JSON no larger than 2 MiB")
            data = json.loads(self.rfile.read(size))
            if not isinstance(data, dict):
                raise ConfigurationError("Send a JSON object")
            if route == "/api/access":
                from industrial_kpi_engine.api_access import ApiAccess

                self.json(ApiAccess(self.server.dashboard.config().ipc.run_directory).update(data))
            else:
                self.json(self.server.dashboard.post(route, data))
        except (KPIEngineError, ValueError, TypeError, OSError, KeyError, AttributeError) as exc:
            self.problem(exc)

    def problem(self, exc: Exception) -> None:
        self.json({"error": str(exc) if isinstance(exc, KPIEngineError)
                   else "The request could not be completed. Check its values and local permissions."}, 400)


def serve(directory: Path, port: int, *, host: str = "127.0.0.1") -> int:
    if not 0 <= port <= 65535:
        raise ConfigurationError("Choose a valid dashboard port")
    try:
        address = IPv4Address(host)
    except ValueError:
        raise ConfigurationError("Choose a specific IPv4 address for the dashboard") from None
    if address.is_unspecified or address.is_multicast or int(address) == 0xFFFFFFFF:
        raise ConfigurationError("Choose a specific unicast IPv4 address for the dashboard")
    try:
        server = ConsoleServer(port, Dashboard(directory), host=str(address))
    except OSError:
        raise ConfigurationError(
            f"Cannot listen on {address}:{port}. Check that the address belongs to this machine "
            "and the port is free."
        ) from None
    with server:
        print(f"KPI dashboard available at http://{address}:{server.server_address[1]}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
    return 0
