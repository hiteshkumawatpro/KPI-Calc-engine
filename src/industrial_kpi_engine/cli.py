"""Command-line entry point for validation and foundational startup."""

import argparse
import json
from collections.abc import Callable, Sequence
from contextlib import closing
from dataclasses import asdict
from datetime import UTC, date, datetime
from decimal import Decimal
from heapq import nlargest
from itertools import islice
from pathlib import Path
from signal import SIGTERM, getsignal, signal

from industrial_kpi_engine.configuration import load_config
from industrial_kpi_engine.configuration.models import AppConfig, MSSQLConfig, MSSQLSourceConfig
from industrial_kpi_engine.core.exceptions import ConfigurationError, KPIEngineError
from industrial_kpi_engine.core.logging import configure_logging, get_logger


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="industrial-kpi-engine")
    parser.add_argument("--config-dir", type=Path, default=Path("config"))
    subparsers = parser.add_subparsers(dest="command", required=True)
    for name, help_text in (
        ("duckdb", "manage the DuckDB replication service"),
        ("calengine", "manage the SQL KPI calculation service"),
    ):
        service = subparsers.add_parser(name, help=help_text)
        service.set_defaults(controlled=False)
        service.add_argument(
            "action", choices=("start", "stop", "status", "_serve"), metavar="{start,stop,status}"
        )
        if name == "duckdb":
            service.add_argument(
                "--controlled", action="store_true", help="attest controlled CDC cutover"
            )
    subparsers.add_parser("validate-config", help="load and validate configuration")
    dashboard = subparsers.add_parser("dashboard", help="open the operator dashboard")
    dashboard.add_argument("--host", default="127.0.0.1", help="IPv4 bind address (default: 127.0.0.1)")
    dashboard.add_argument("--port", type=int, default=8766, help="dashboard port (default: 8766)")
    api = subparsers.add_parser("api", help="serve read-only saved KPI results as JSON")
    api.set_defaults(controlled=False)
    api.add_argument("action", nargs="?", default="serve",
                     choices=("serve", "start", "stop", "status", "_serve"),
                     metavar="{serve,start,stop,status}")
    api.add_argument("--host", help="override the saved IPv4 bind address")
    api.add_argument("--port", type=int, help="override the saved results API port")
    subparsers.add_parser("list-kpis", help="list SQL files and enabled KPI IDs")
    discover_kpis = subparsers.add_parser("discover", help="discover the staging needs of KPI SQL")
    discover_kpis.add_argument("resource", choices=("tables",))
    discover_kpis.add_argument("scope", choices=("kpis",))
    discover_kpis.add_argument("--retention-days", type=int, default=7, help="default raw window")
    discover_kpis.add_argument("--kpi", action="append", default=[], metavar="ID",
                               help="limit discovery to this KPI (repeatable)")
    metadata = discover_kpis.add_mutually_exclusive_group()
    metadata.add_argument("--metadata", action="store_true", help="show one catalog line per table")
    metadata.add_argument("--full-metadata", action="store_true", help="show full catalog YAML")
    discover_kpis.add_argument(
        "--allow-lossy", action="store_true", help="accept the reported lossy type mappings"
    )
    discover_kpis.add_argument(
        "--apply", action="store_true", help="merge the plan into config.yaml"
    )
    delete = subparsers.add_parser("delete", help="reset a KPI's saved results")
    delete_commands = delete.add_subparsers(dest="delete_command", required=True)
    delete_kpi = delete_commands.add_parser("kpi", help="delete one KPI's local calculation state")
    delete_kpi.add_argument("kpi_id", help="KPI ID from calengine.kpis")
    discover = subparsers.add_parser(
        "discover-mssql", help="discover MSSQL tables and CDC metadata"
    )
    discover.add_argument("--source", help="source ID from config/config.yaml, defaults to all")
    discover.add_argument(
        "--database", help="database to inspect (defaults to source configuration)"
    )
    scope = discover.add_mutually_exclusive_group()
    scope.add_argument("--list-tables", action="store_true", help="list table names and CDC flags")
    scope.add_argument("--table", help="inspect one table's columns, indexes and CDC metadata")
    discover.add_argument("--schema", help="schema for --table (defaults to dbo)")
    snapshot = subparsers.add_parser(
        "load-history", help="build a DuckDB snapshot of one MSSQL table"
    )
    snapshot.add_argument("--source", required=True)
    snapshot.add_argument("--database")
    snapshot.add_argument("--schema", default="dbo")
    snapshot.add_argument("--table", required=True)
    snapshot.add_argument("--start-date", type=date.fromisoformat, help="inclusive YYYY-MM-DD")
    snapshot.add_argument("--end-date", type=date.fromisoformat, help="exclusive YYYY-MM-DD")
    snapshot.add_argument("--full", action="store_true", help="ignore configured date bounds")
    snapshot.add_argument("--replace", action="store_true", help="replace an existing snapshot-only table")
    snapshot.add_argument("--batch-size", type=int)
    initialize = subparsers.add_parser("initialize-cdc", help="initialize configured CDC staging")
    initialize.add_argument("--source")
    initialize.add_argument("--database")
    initialize.add_argument("--schema", default="dbo")
    initialize.add_argument("--table", help="name of one table, defaults to configured CDC tables")
    initialize.add_argument("--replace", action="store_true", help="replace existing staged tables")
    initialize.add_argument(
        "--controlled",
        action="store_true",
        help="required for snapshot loads; attest that writes and DDL are paused and CDC has drained",
    )
    synchronize = subparsers.add_parser("sync-cdc", help="synchronize the registered CDC scope")
    synchronize.add_argument("--watch", action="store_true", help="poll until interrupted")
    synchronize.add_argument(
        "--poll-only", action="store_true", help="refresh rolling-poll tables only"
    )
    query = subparsers.add_parser("sql-query", help="compile or run read-only SQL on staged data")
    query.add_argument("sql")
    query.add_argument("--source")
    query.add_argument("--database")
    query.add_argument("--at", type=datetime.fromisoformat, help="aware ISO calculation timestamp")
    query.add_argument(
        "--mode", choices=("compile", "rows", "scalar", "explain", "analyze"), default="compile"
    )
    query.add_argument("--params", default="{}", help="named parameters as a JSON object")
    query.add_argument("--repeat", type=int, default=1, help="repeat the query in one snapshot")
    query.add_argument(
        "--cache-stats", action="store_true", help="include process-local cache counters"
    )
    state = subparsers.add_parser("state-db", help="manage the local RocksDB state store")
    state.add_argument("--calengine", action="store_true", help="inspect SQL calculation state")
    state_commands = state.add_subparsers(dest="state_command", required=True)
    state_commands.add_parser("init", help="initialize or reopen the configured state database")
    state_commands.add_parser("stats", help="read state storage statistics")
    backup = state_commands.add_parser("backup", help="create a consistent RocksDB checkpoint")
    backup.add_argument("destination", type=Path)
    checkpoint = state_commands.add_parser("checkpoint", help="read a KPI checkpoint")
    checkpoint.add_argument("kpi_id")
    state_commands.add_parser("checkpoints", help="list saved checkpoints for all KPIs")
    history = state_commands.add_parser("history", help="read persisted reporting period results")
    history.add_argument("kpi_id")
    history.add_argument("--limit", type=int, default=20)
    history.add_argument("--granularity", choices=("shift", "day", "month", "year"))
    history.add_argument("--category", choices=("yearly", "monthly", "shifts", "variable_shift"))
    history.add_argument("--latest", action="store_true", help="show most recent periods first")
    subparsers.add_parser("status", help="read persistent checkpoints and pending output")
    return parser


def _source_config(config: MSSQLConfig, source_id: str) -> MSSQLSourceConfig:
    source = next((item for item in config.sources if item.source_id == source_id), None)
    if source is None:
        raise ConfigurationError(f"Unknown MSSQL source: {source_id}")
    return source


def discover_mssql(
    config: MSSQLConfig,
    source_id: str | None,
    database: str | None,
    *,
    list_tables: bool = False,
    only: tuple[str, str] | None = None,
) -> None:
    if (database is not None or only is not None) and source_id is None:
        raise ConfigurationError("Select --source when specifying --database or --table")
    sources = (_source_config(config, source_id),) if source_id else config.sources
    if not sources:
        raise ConfigurationError("Configure at least one MSSQL source before discovery")
    try:
        from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector
        from industrial_kpi_engine.ingestion.schema_discovery import SchemaDiscovery
        from industrial_kpi_engine.ingestion.source_registry import SourceRegistry
    except ImportError:
        raise ConfigurationError(
            "MSSQL dependencies unavailable. Install the mssql extra and Microsoft ODBC Driver."
        ) from None

    entries: list[dict[str, object]] = []
    for source in sources:
        with MSSQLConnector(source) as connector:
            if list_tables:
                entries.extend(
                    asdict(table)
                    for table in SchemaDiscovery(connector).list_tables(database or source.database)
                )
            else:
                entries.extend(
                    dict(asdict(entry), has_reliable_key=entry.has_reliable_key)
                    for entry in SourceRegistry(config.tables).discover(
                        connector, database, only=only
                    )
                )
        get_logger("discovery").info("mssql_discovered", source=source.source_id)
    print(json.dumps(entries, default=_encode_metadata, indent=2))


def _load_history(config: AppConfig, args: argparse.Namespace) -> None:
    source = _source_config(config.mssql, args.source)
    start = args.start_date or (None if args.full else config.ingestion.historical_start_date)
    end = args.end_date or (None if args.full else config.ingestion.historical_end_date)
    if not args.full and (start is None or end is None):
        raise ConfigurationError("Supply both history date bounds or explicitly select --full")
    try:
        import duckdb

        from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector
        from industrial_kpi_engine.ingestion.snapshot_loader import SnapshotLoader
        from industrial_kpi_engine.ingestion.source_registry import SourceRegistry
        from industrial_kpi_engine.ingestion.staging_manager import StagingManager
    except ImportError:
        raise ConfigurationError(
            "Historical load requires the mssql and staging extras and the Microsoft ODBC driver."
        ) from None

    database = source.database if args.database is None else args.database
    try:
        with MSSQLConnector(source) as connector:
            (table,) = SourceRegistry(config.mssql.tables).discover(
                connector, database, only=(args.schema, args.table)
            )
            identity = (
                table.table.source_id,
                database,
                table.table.schema_name,
                table.table.table_name,
            )
            override = next(
                (
                    item
                    for item in config.mssql.tables
                    if (item.source_id, item.database, item.schema_name, item.table) == identity
                ),
                None,
            )
            if args.replace and (override is None or override.initial_load != "snapshot_only"):
                raise ConfigurationError("load-history --replace applies to snapshot-only tables")
            with StagingManager(config.duckdb) as staging:
                result = SnapshotLoader(connector, staging, config.ingestion).load(
                    table,
                    override,
                    start=start,
                    end=end,
                    full=args.full,
                    batch_size=args.batch_size,
                    replace_existing=args.replace,
                )
    except (duckdb.Error, OSError) as exc:
        raise KPIEngineError(f"DuckDB historical load failed ({type(exc).__name__})") from None
    print(json.dumps(asdict(result)))


def _encode_metadata(value: object) -> str:
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, date):
        return value.isoformat()
    raise TypeError(f"Cannot encode metadata value of type {type(value).__name__}")


def _run_cdc(config: AppConfig, args: argparse.Namespace) -> int:
    try:
        import duckdb

        from industrial_kpi_engine.ingestion.staging_manager import StagingManager
        from industrial_kpi_engine.ingestion.synchronization_manager import SynchronizationManager
    except ImportError:
        raise ConfigurationError(
            "CDC requires the mssql and staging extras and the Microsoft ODBC driver."
        ) from None

    try:
        with (
            StagingManager(config.duckdb) as staging,
            SynchronizationManager(config, staging) as cdc,
        ):
            if args.command == "initialize-cdc":
                if args.table:
                    if not args.source:
                        raise ConfigurationError("Select --source when specifying --table")
                    source = _source_config(config.mssql, args.source)
                    identities = [
                        (
                            source.source_id,
                            args.database or source.database,
                            args.schema,
                            args.table,
                        )
                    ]
                else:
                    if args.database or args.source:
                        raise ConfigurationError("Specify --source and --table to select one table")
                    enabled = {item.source_id for item in config.mssql.sources if item.cdc_enabled}
                    identities = [
                        (table.source_id, table.database, table.schema_name, table.table)
                        for table in config.mssql.tables
                        if table.cdc_enabled and table.source_id in enabled
                    ]
                if not identities:
                    raise ConfigurationError("Configure CDC tables or select --source and --table")
                for identity in identities:
                    checkpoint = cdc.get_checkpoint(identity)
                    if (
                        checkpoint is not None
                        and checkpoint.status == "synchronized"
                        and not args.replace
                    ):
                        print(json.dumps({"source": identity, "status": "already_initialized"}))
                        continue
                    result = cdc.initialize_source(
                        identity, controlled=args.controlled, replace_existing=args.replace
                    )
                    print(json.dumps(asdict(result)))
                return 0
            if not args.watch:
                cycle = cdc.synchronize_all(poll_only=args.poll_only)
                print(json.dumps(asdict(cycle)))
                return 2 if cycle.errors else 0
            previous_handler = getsignal(SIGTERM)
            signal(SIGTERM, lambda *_: cdc.stop())
            try:
                for cycle in cdc.poll(poll_only=args.poll_only):
                    print(json.dumps(asdict(cycle)), flush=True)
            finally:
                signal(SIGTERM, previous_handler)
    except (KeyboardInterrupt, InterruptedError):
        return 130
    except (duckdb.Error, OSError) as exc:
        raise KPIEngineError(f"CDC staging failed ({type(exc).__name__})") from None
    return 0


def _run_sql(config: AppConfig, args: argparse.Namespace) -> int:
    try:
        import duckdb

        from industrial_kpi_engine.cache_engine.cache_key import CacheContext
        from industrial_kpi_engine.cache_engine.cache_manager import CacheManager
        from industrial_kpi_engine.ingestion.staging_manager import StagingManager
        from industrial_kpi_engine.ingestion.synchronization_manager import SynchronizationManager
        from industrial_kpi_engine.sql_engine.executor import SQLEngine
    except ImportError:
        raise ConfigurationError("SQL execution requires the native V1 dependencies") from None
    if not 1 <= args.repeat <= 100:
        raise ConfigurationError("SQL --repeat must be between 1 and 100")
    try:
        params = json.loads(args.params, parse_float=Decimal)
        if not isinstance(params, dict):
            raise ConfigurationError("SQL --params must be a JSON object")
        for name, value in params.items():
            if isinstance(value, dict) and len(value) == 1:
                tag, raw = next(iter(value.items()))
                converters: dict[str, Callable[[str], object]] = {
                    "date": date.fromisoformat,
                    "datetime": datetime.fromisoformat,
                    "decimal": Decimal,
                    "float": float,
                }
                if tag in converters and isinstance(raw, str):
                    params[name] = converters[tag](raw)
    except (ValueError, ArithmeticError):
        raise ConfigurationError("Invalid SQL parameter JSON or typed value") from None
    try:
        with (
            StagingManager(config.duckdb) as staging,
            SynchronizationManager(config, staging) as cdc,
            CacheManager(config.cache, journal=cdc.journal) as cache,
        ):
            engine = SQLEngine(config.sql_engine, source_timezone=config.calendar.timezone)
            with engine.snapshot(
                cdc,
                calculated_at=args.at or datetime.now(UTC),
                source_id=args.source,
                database=args.database,
            ) as session:
                result: object
                if args.mode == "compile":
                    plan = session.compile(args.sql)
                    result = {
                        "original": plan.original_sql,
                        "translated": plan.translated_sql,
                        "optimized": plan.optimized_sql,
                        "fingerprint": plan.optimized_fingerprint,
                        "analysis": asdict(plan.analysis),
                        "subqueries": [
                            asdict(subquery.with_bindings(params)) for subquery in plan.subqueries
                        ],
                    }
                elif args.mode in {"explain", "analyze"}:
                    result = session.explain(args.sql, params, analyze=args.mode == "analyze")
                else:
                    executor = cache.bind(session, CacheContext("cli.sql", cycle_id="cli-run"))
                    result = None
                    for _ in range(args.repeat):
                        result = (
                            executor.scalar(args.sql, params)
                            if args.mode == "scalar"
                            else executor.execute(args.sql, params)
                        )
                if args.cache_stats:
                    result = {"result": result, "cache": cache.get_stats()}
    except duckdb.Error as exc:
        raise KPIEngineError(
            f"Unable to read the staging snapshot ({type(exc).__name__})"
        ) from None
    print(json.dumps(result, default=str, indent=2))
    return 0


def _run_state(config: AppConfig, args: argparse.Namespace) -> int:
    try:
        from industrial_kpi_engine.state_engine.rocksdb_manager import RocksDBManager
        from industrial_kpi_engine.state_engine.state_store import StateStore
    except ImportError:
        raise ConfigurationError("Install the native RocksDB state dependencies") from None
    action = args.state_command
    with RocksDBManager(
        config.rocksdb,
        read_only=action in {"stats", "checkpoint", "checkpoints", "history"},
        create=action == "init",
    ) as manager:
        result: object
        if action == "init":
            result = {"path": str(manager.path), "status": "ready"}
        elif action == "stats":
            result = manager.stats()
        elif action == "backup":
            result = {"destination": str(manager.create_backup(args.destination))}
        elif action == "checkpoints":
            state = StateStore(manager, config.persistent_cache)
            result = [checkpoint.model_dump(mode="json") for checkpoint in state.get_checkpoints()]
        else:
            state = StateStore(manager, config.persistent_cache)
            checkpoint = state.get_checkpoint(args.kpi_id)
            result = checkpoint.model_dump(mode="json") if checkpoint else None
            if action == "history":
                if not 1 <= args.limit <= 1000:
                    raise ConfigurationError("History limit must be between 1 and 1000")
                result = []
                if checkpoint is not None:
                    metadata = state.get_kpi_metadata(args.kpi_id, checkpoint.formula_version)
                    cutoff = metadata.get("live_begin") if isinstance(metadata, dict) else None
                    with closing(
                        state.scan_periods(
                            args.kpi_id, checkpoint.formula_version, category=args.category
                        )
                    ) as rows:
                        selected = (
                            row
                            for row in rows
                            if (args.granularity is None or row.granularity == args.granularity)
                            and not (
                                cutoff and row.granularity == "shift" and row.period_start < cutoff
                            )
                        )
                        latest = (
                            nlargest(args.limit, selected, key=lambda row: row.period_start)
                            if args.latest
                            else islice(selected, args.limit)
                        )
                        result = [
                            row.model_dump(exclude={"incoming_state", "outgoing_state"})
                            for row in latest
                        ]
    print(json.dumps(result, indent=2, default=str))
    return 0


def _status(config: AppConfig) -> None:
    import duckdb

    from industrial_kpi_engine.state_engine.rocksdb_manager import RocksDBManager
    from industrial_kpi_engine.state_engine.state_store import StateStore

    status: dict[str, object] = {
        "engine": config.engine.name,
        "checkpoints": {},
        "pending_outbox": 0,
        "staging": {"status": "not_initialized"},
        "outputs": config.output.model_dump(
            include={"kafka_enabled", "database_enabled", "s3_enabled"}
        ),
    }
    if (config.rocksdb.path / "CURRENT").is_file():
        with RocksDBManager(config.rocksdb, read_only=True, create=False) as rocks:
            state = StateStore(rocks, config.persistent_cache)
            status["checkpoints"] = {
                item.kpi_id: item.model_dump(mode="json") for item in state.get_checkpoints()
            }
            with closing(state.get_pending_outbox()) as pending:
                status["pending_outbox"] = sum(1 for _ in pending)
    if config.duckdb.path.is_file():
        try:
            with duckdb.connect(str(config.duckdb.path), read_only=True) as connection:
                metadata = {
                    name
                    for (name,) in connection.execute("""
                        SELECT table_name FROM information_schema.tables
                        WHERE table_schema = '_kpi_meta'
                        """).fetchall()
                }
                row = None
                if "cdc_publications" in metadata:
                    row = connection.execute("""
                        SELECT version, is_baseline FROM _kpi_meta.cdc_publications
                        ORDER BY version DESC LIMIT 1
                        """).fetchone()
                columns_sql = "snap.sync_status AS cdc_status"
                joins_sql = ""
                if {"cdc_sources", "cdc_checkpoints"} <= metadata:
                    columns_sql = (
                        "COALESCE(c.status, snap.sync_status) AS cdc_status, "
                        "c.last_error, ck.checkpoint_lsn"
                    )
                    joins_sql = """
                        LEFT JOIN _kpi_meta.cdc_sources c USING (source_key)
                        LEFT JOIN _kpi_meta.cdc_checkpoints ck
                          ON ck.source_key = s.source_key
                             AND ck.capture_instance = c.capture_instance
                    """
                if "hybrid_scopes" in metadata:
                    columns_sql += (
                        ", h.history_start, h.live_from, h.live_days, "
                        "h.seed_version AS history_seed_version"
                    )
                    joins_sql += " LEFT JOIN _kpi_meta.hybrid_scopes h USING (source_key)"
                if "poll_sources" in metadata:
                    columns_sql += (
                        ", moving.window_start, moving.data_before, moving.refreshed_at, "
                        "moving.cycle_version AS poll_cycle_version"
                    )
                    joins_sql += " LEFT JOIN _kpi_meta.poll_sources moving USING (source_key)"
                sources = connection.execute(f"""
                    SELECT s.source_key, snap.status, snap.loaded_rows,
                           snap.version AS snapshot_version, snap.start_date, snap.end_date,
                           {columns_sql}
                    FROM _kpi_meta.source_tables s
                    LEFT JOIN _kpi_meta.snapshots snap USING (source_key)
                    {joins_sql}
                    ORDER BY s.source_key
                    """)
                columns = [item[0] for item in sources.description or []]
                entries = {
                    record[0]: dict(zip(columns, record, strict=True))
                    for record in sources.fetchall()
                }
                for item in config.mssql.tables:
                    if item.cdc_enabled or item.poll_window_days is not None:
                        key = json.dumps(
                            (item.source_id, item.database, item.schema_name, item.table)
                        )
                        pending_status = (
                            "pending_first_poll"
                            if item.poll_window_days is not None
                            else "pending_initialization"
                        )
                        entries.setdefault(key, {"source_key": key, "cdc_status": pending_status})
                staging = {"last_publication": row, "sources": list(entries.values())}
                if "cdc_retention_gaps" in metadata:
                    gaps = connection.execute("""
                        SELECT source_key, capture_instance, checkpoint_lsn, next_lsn,
                               minimum_lsn, detected_at, replaced_at_version
                        FROM _kpi_meta.cdc_retention_gaps
                        ORDER BY detected_at DESC LIMIT 100
                    """)
                    columns = [item[0] for item in gaps.description or []]
                    staging["recent_cdc_retention_gaps"] = [
                        dict(zip(columns, record, strict=True)) for record in gaps.fetchall()
                    ]
                status["staging"] = staging
        except duckdb.CatalogException:
            status["staging"] = {"status": "cdc_not_initialized"}
        except duckdb.Error:
            status["staging"] = {
                "status": "unavailable",
                "detail": "Check staging ownership and access",
            }
    print(json.dumps(status, indent=2, default=_encode_metadata))


def _delete_kpi(config: AppConfig, kpi_id: str) -> None:
    from industrial_kpi_engine.state_engine.rocksdb_manager import RocksDBManager
    from industrial_kpi_engine.state_engine.serialization import prefix
    from industrial_kpi_engine.state_engine.state_store import StateStore

    prefix("kpi_reset", kpi_id)
    rocks = config.rocksdb.model_copy(update={"database_path": config.calengine.state_path})
    with RocksDBManager(rocks) as manager:
        state = StateStore(manager)
        state.reset_kpi(kpi_id, 0)
    print(
        json.dumps(
            {
                "kpi_id": kpi_id,
                "status": "reset",
                "recalculate_window_on_next_cycle": True,
            }
        )
    )


def run(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "dashboard":
            from industrial_kpi_engine.dashboard import serve

            return serve(args.config_dir, args.port, host=args.host)
        if args.command == "api" and args.action in {"serve", "_serve"}:
            from industrial_kpi_engine.results_api import serve as serve_api

            return serve_api(args.config_dir, args.port, host=args.host)
        if args.command in {"duckdb", "calengine", "api"}:
            from industrial_kpi_engine.runtime_services import command

            return command(args)
        if args.command == "discover":
            try:
                from industrial_kpi_engine.ingestion.kpi_discovery import command as discover_command
            except ImportError:
                raise ConfigurationError("KPI discovery requires the mssql and staging extras") from None

            return discover_command(
                args.config_dir,
                retention=args.retention_days,
                allow_lossy=args.allow_lossy,
                include_metadata=args.metadata,
                full_metadata=args.full_metadata,
                kpi_ids=tuple(args.kpi),
                apply=args.apply,
            )
        config = load_config(args.config_dir)
        configure_logging(level=config.logging.level, json_output=config.logging.json_output)
        if args.command == "delete":
            _delete_kpi(config, args.kpi_id)
            return 0
        if args.command == "validate-config":
            from industrial_kpi_engine.bucket_engine.calendar import ProductionCalendar

            ProductionCalendar(config.calendar, config.shifts, allow_gaps=True)
            if config.output.database_enabled and (
                config.destination.connection is None or config.destination.connection.read_only
            ):
                raise ConfigurationError(
                    "Database output requires a writable destination connection"
                )
            print("Configuration is valid.")
            return 0
        if args.command == "discover-mssql":
            if args.schema and not args.table:
                raise ConfigurationError("Use --schema with --table")
            discover_mssql(
                config.mssql,
                args.source,
                args.database,
                list_tables=args.list_tables,
                only=(args.schema or "dbo", args.table) if args.table else None,
            )
            return 0
        if args.command == "load-history":
            _load_history(config, args)
            return 0
        if args.command in {"initialize-cdc", "sync-cdc"}:
            return _run_cdc(config, args)
        if args.command == "sql-query":
            return _run_sql(config, args)
        if args.command == "state-db":
            if args.calengine:
                config = config.model_copy(
                    update={
                        "rocksdb": config.rocksdb.model_copy(
                            update={"database_path": config.calengine.state_path},
                        )
                    }
                )
            return _run_state(config, args)
        if args.command == "list-kpis":
            root = config.engine.plugin_root
            print(
                json.dumps(
                    {
                        "sql_files": sorted(
                            path.relative_to(root).as_posix() for path in root.rglob("*.sql")
                        ),
                        "enabled_kpis": sorted(
                            id_ for id_, kpi in config.calengine.kpis.items() if kpi.enabled
                        ),
                    },
                    indent=2,
                )
            )
            return 0
        _status(config)
        return 0
    except KPIEngineError as exc:
        print(f"ERROR: {exc}")
        return 2


def main() -> None:
    raise SystemExit(run())


if __name__ == "__main__":
    main()
