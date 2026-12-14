"""Strongly typed application configuration."""

from datetime import date, time
from enum import StrEnum
from ipaddress import IPv4Address
from pathlib import Path
from typing import Any, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    PositiveInt,
    SecretStr,
    field_validator,
    model_validator,
)


class Environment(StrEnum):
    DEVELOPMENT = "development"
    TEST = "test"
    PRODUCTION = "production"


class ConfigModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class EngineConfig(ConfigModel):
    name: str = "industrial-kpi-engine"
    environment: Environment = Environment.DEVELOPMENT
    refresh_interval_seconds: PositiveInt = 60
    default_bucket_minutes: PositiveInt = 15
    max_parallel_kpis: PositiveInt = Field(default=4, le=256)
    scheduler_interval_seconds: PositiveInt = 1
    run_interval_minutes: PositiveInt | None = None
    prevent_overlapping_cycles: bool = True
    plugin_root: Path = Path("kpis")


class CalendarConfig(ConfigModel):
    timezone: str = "Asia/Kolkata"
    production_day_start: time | None = None

    @field_validator("timezone")
    @classmethod
    def valid_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except ZoneInfoNotFoundError as exc:
            raise ValueError(f"unknown IANA timezone: {value}") from exc
        return value


class ShiftConfig(ConfigModel):
    id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    start: time
    end: time

    @model_validator(mode="before")
    @classmethod
    def name_as_default_id(cls, value: Any) -> Any:
        if isinstance(value, dict) and "id" not in value and "name" in value:
            return {**value, "id": value["name"]}
        return value


class ShiftsConfig(ConfigModel):
    shifts: tuple[ShiftConfig, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def unique_identifiers(self) -> "ShiftsConfig":
        ids = [shift.id for shift in self.shifts]
        if len(ids) != len(set(ids)):
            raise ValueError("shift IDs must be unique")
        return self


class IngestionConfig(ConfigModel):
    cdc_poll_interval_seconds: PositiveInt = 5
    batch_size: PositiveInt = 10_000
    initial_batch_size: PositiveInt = 100_000
    historical_start_date: date | None = None
    historical_end_date: date | None = None
    load_required_columns_only: bool = True

    @model_validator(mode="after")
    def ordered_history(self) -> "IngestionConfig":
        if (
            self.historical_start_date is not None
            and self.historical_end_date is not None
            and self.historical_start_date >= self.historical_end_date
        ):
            raise ValueError("historical_start_date must precede historical_end_date")
        return self


class CacheConfig(ConfigModel):
    enabled: bool = True
    query_result_cache: bool = True
    automatic_subquery_cache: bool = True
    shared_cache: bool = Field(
        default=True,
        validation_alias=AliasChoices(
            "shared_cache",
            "shared_intermediate_cache",
        ),
    )
    cross_cycle_cache: bool = True
    memory_limit_mb: PositiveInt = Field(
        default=2048,
        validation_alias=AliasChoices(
            "memory_limit_mb",
            "max_memory_mb",
        ),
    )
    disk_limit_mb: int = Field(default=10240, ge=0)
    max_entries: PositiveInt = 5000
    ttl_seconds: PositiveInt = 3600
    min_reuse_count: PositiveInt = 2
    min_compute_time_ms: int = Field(default=50, ge=0)
    eviction_policy: Literal["lru"] = "lru"
    version_based_invalidation: Literal[True] = True
    single_flight_enabled: bool = True
    granular_invalidation: bool = False
    subquery_limit_mb: PositiveInt = 16
    disk_threshold_mb: PositiveInt = 32
    scratch_directory: Path = Path("storage/temporary")


class ComputationConfig(ConfigModel):
    primary_backend: str = "duckdb"
    exact_mode_default: bool = True

    @field_validator("primary_backend")
    @classmethod
    def only_declared_backend(cls, value: str) -> str:
        if value != "duckdb":
            raise ValueError("Phase 01 supports only the declared 'duckdb' backend")
        return value


class NumbaConfig(ConfigModel):
    enabled: bool = True
    fastmath: bool = False


class OutputConfig(ConfigModel):
    kafka_enabled: bool = False
    database_enabled: bool = False
    s3_enabled: bool = False
    batch_size: PositiveInt = Field(default=250, le=2000)
    retries: int = Field(default=2, ge=0, le=5)
    timeout_seconds: PositiveInt = Field(default=30, le=120)


class MSSQLSourceConfig(ConfigModel):
    source_id: str = Field(min_length=1)
    server: str | None = Field(default=None, min_length=1)
    dsn: str | None = Field(default=None, min_length=1)
    username: SecretStr | None = Field(default=None, min_length=1, exclude=True, repr=False)
    password: SecretStr | None = Field(default=None, min_length=1, exclude=True, repr=False)
    server_env: str = "KPI_MSSQL_SERVER"
    dsn_env: str = "KPI_MSSQL_DSN"
    username_env: str = "KPI_MSSQL_USERNAME"
    password_env: str = "KPI_MSSQL_PASSWORD"
    database: str = Field(min_length=1, max_length=128)
    authentication: Literal["sql", "windows"] = "sql"
    driver: Literal["ODBC Driver 17 for SQL Server", "ODBC Driver 18 for SQL Server"] = (
        "ODBC Driver 18 for SQL Server"
    )
    read_only: bool = True
    trust_server_certificate: bool = False
    connection_timeout_seconds: PositiveInt = 5
    query_timeout_seconds: PositiveInt = 30
    pool_size: PositiveInt = Field(default=4, le=32)
    max_database_pools: PositiveInt = Field(default=16, le=128)
    connection_retries: int = Field(default=2, ge=0, le=5)
    cdc_enabled: bool = True


class MSSQLTableOverride(ConfigModel):
    source_id: str
    database: str
    schema_name: str = "dbo"
    table: str
    event_timestamp_column: str | None = None
    target_table: str | None = Field(default=None, pattern=r"^[a-z_][a-z0-9_]*$")
    key_index: str | None = None
    target_schema: str | None = Field(default=None, pattern=r"^[a-z_][a-z0-9_]*$")
    required_columns: tuple[str, ...] = ()
    allow_lossy_columns: tuple[str, ...] = ()
    full_history: bool = False
    cdc_enabled: bool = True
    cdc_capture_instance: str | None = None
    cdc_mode: Literal["auto", "net", "all"] | None = None
    cdc_batch_size: PositiveInt | None = None
    hybrid_history_start: date | None = None
    hybrid_summary_columns: tuple[str, ...] = ()
    hybrid_live_days: PositiveInt = 2
    poll_window_days: PositiveInt | None = None
    poll_full: bool = False
    poll_interval_seconds: PositiveInt | None = None
    poll_isolation: Literal["read_committed", "snapshot"] = "read_committed"
    poll_group_by: tuple[str, ...] = ()
    sync_mode: Literal["cdc_mirror", "incremental_append"] = "cdc_mirror"
    retention_days: PositiveInt | None = None
    source_retention_hours: PositiveInt | None = Field(default=None, le=876_000)
    persistent: bool = False
    primary_key: tuple[str, ...] = ()
    incremental_column: str | None = None
    initial_load: Literal["full", "snapshot_only", "cdc_only"] | None = None

    @property
    def is_polled(self) -> bool:
        return self.poll_full or self.poll_window_days is not None

    @property
    def without_age_limit(self) -> bool:
        return self.persistent or self.poll_full or self.initial_load == "snapshot_only" or (
            self.cdc_enabled and self.retention_days is None and self.hybrid_history_start is None
        )

    @model_validator(mode="after")
    def validate_hybrid(self) -> "MSSQLTableOverride":
        if self.persistent and (
            self.retention_days is not None or self.poll_window_days is not None
            or self.hybrid_history_start is not None
        ):
            raise ValueError("Persistent staging cannot use an age-based retention window")
        if self.poll_full and (
            self.cdc_enabled
            or self.poll_window_days is not None
            or self.retention_days
            or self.hybrid_history_start is not None
            or (not self.persistent and (
                self.sync_mode == "incremental_append" or self.event_timestamp_column is not None
            ))
        ):
            raise ValueError(
                "Full reference polling requires CDC disabled and no event-time window"
            )
        if self.retention_days and not self.event_timestamp_column:
            raise ValueError("Bounded replication requires an event timestamp")
        if self.source_retention_hours and not self.event_timestamp_column:
            raise ValueError("Source retention requires an event timestamp")
        if self.initial_load == "snapshot_only" and (
            self.cdc_enabled or self.poll_full or self.poll_window_days is not None
            or self.retention_days is not None or self.hybrid_history_start is not None
            or self.sync_mode != "cdc_mirror"
        ):
            raise ValueError("Snapshot-only staging cannot use CDC, polling, or rolling retention")
        if self.initial_load == "cdc_only" and (
            not self.cdc_enabled
            or (not self.event_timestamp_column and not (self.persistent and self.sync_mode == "cdc_mirror"))
            or self.hybrid_history_start is not None
            or self.cdc_mode == "net"
        ):
            raise ValueError(
                "CDC-only initialization requires all-changes CDC and an event timestamp or a persistent mirror"
            )
        if self.retention_days and self.hybrid_history_start is not None:
            raise ValueError("Use raw retention or legacy hybrid summaries, not both")
        if self.sync_mode == "incremental_append" and not self.cdc_enabled:
            if not self.incremental_column or not (self.poll_full or self.retention_days or self.poll_window_days):
                raise ValueError("Non-CDC append needs a watermark and a configured poll window or full poll")
            if not self.poll_full and self.poll_window_days is None:
                self.poll_window_days = self.retention_days
        if self.poll_window_days is not None and (
            self.cdc_enabled
            or self.hybrid_history_start is not None
            or not self.event_timestamp_column
        ):
            raise ValueError(
                "Rolling polling requires a timestamp column and table CDC disabled in YAML"
            )
        if self.poll_group_by and self.poll_window_days is None and not self.poll_full:
            raise ValueError("poll_group_by requires a configured poll")
        if (
            self.poll_interval_seconds is not None or self.poll_isolation == "snapshot"
        ) and not (self.poll_full or self.poll_window_days is not None):
            raise ValueError("Polling cadence and isolation require a configured poll")
        if self.hybrid_summary_columns and self.hybrid_history_start is None:
            raise ValueError("Hybrid summary columns require hybrid_history_start")
        if self.hybrid_history_start is not None and (
            not self.event_timestamp_column or not self.cdc_enabled or self.cdc_mode == "net"
        ):
            raise ValueError("Hybrid staging requires an event timestamp and all-changes CDC")
        if len(set(self.hybrid_summary_columns)) != len(self.hybrid_summary_columns):
            raise ValueError("Hybrid summary columns must be unique")
        return self


class CDCConfig(ConfigModel):
    enabled: bool = True
    poll_interval_seconds: PositiveInt = 5
    mode: Literal["auto", "net", "all"] = "auto"
    batch_size: PositiveInt = 100_000
    max_retries: int = Field(default=3, ge=0, le=10)
    catchup_window_minutes: PositiveInt = Field(default=60, le=1440)
    max_capture_lag_seconds: PositiveInt | None = 900
    capture_old_values: Literal[True] = True
    auto_resnapshot: Literal[False] = False
    change_journal_enabled: Literal[True] = True


class SQLEngineConfig(ConfigModel):
    source_dialect: Literal["tsql", "duckdb"] = "tsql"
    target_dialect: Literal["duckdb"] = "duckdb"
    optimization_enabled: bool = True
    compilation_cache_enabled: bool = True
    max_cached_plans: PositiveInt = Field(default=2000, le=50_000)
    subquery_analysis_enabled: bool = True
    strict_translation: bool = True
    query_profiling_enabled: bool = True
    source_timezone: str | None = None

    @field_validator("source_timezone")
    @classmethod
    def valid_source_timezone(cls, value: str | None) -> str | None:
        return CalendarConfig.valid_timezone(value) if value is not None else None


class MSSQLConfig(ConfigModel):
    sources: tuple[MSSQLSourceConfig, ...] = ()
    tables: tuple[MSSQLTableOverride, ...] = ()

    @model_validator(mode="after")
    def unique_sources_and_overrides(self) -> "MSSQLConfig":
        sources = {source.source_id for source in self.sources}
        if len(sources) != len(self.sources):
            raise ValueError("MSSQL source IDs must be unique")
        keys = {(t.source_id, t.database, t.schema_name, t.table) for t in self.tables}
        if len(keys) != len(self.tables) or any(key[0] not in sources for key in keys):
            raise ValueError(
                "MSSQL table overrides must be unique and reference configured sources"
            )
        return self


class DuckDBConfig(ConfigModel):
    path: Path = Path("storage/duckdb/staging.duckdb")
    threads: PositiveInt = 4
    memory_limit: str = "2GB"
    temp_directory: Path = Path("storage/temporary")
    max_worker_connections: PositiveInt = Field(default=8, le=128)
    tables: dict[str, dict[str, Any]] = Field(default_factory=dict)


class RocksDBConfig(ConfigModel):
    enabled: bool = True
    database_path: Path = Field(
        default=Path("storage/rocksdb/state"),
        validation_alias=AliasChoices("database_path", "path"),
    )
    block_cache_mb: PositiveInt = 512
    write_buffer_mb: PositiveInt = 64
    compression: Literal["none", "snappy", "lz4", "zstd"] = "lz4"
    wal_enabled: Literal[True] = True
    sync_critical_writes: Literal[True] = Field(
        default=True, validation_alias=AliasChoices("sync_critical_writes", "sync_writes")
    )
    historical_retention_days: PositiveInt | None = None

    @property
    def path(self) -> Path:
        return self.database_path

    @property
    def sync_writes(self) -> bool:
        return self.sync_critical_writes


class PersistentCacheConfig(ConfigModel):
    enabled: bool = True
    version_based_invalidation: Literal[True] = True
    custom_cache_ttl_seconds: PositiveInt = 86400


class KafkaConfig(ConfigModel):
    bootstrap_servers_env: str = "KPI_KAFKA_BOOTSTRAP_SERVERS"
    bootstrap_servers: str = "localhost:9092"
    client_id: str = "industrial-kpi-engine"
    transactional_id: str = "industrial-kpi-engine-outbox"
    result_topic: str = "kpi.results.latest"
    revision_topic: str = "kpi.results.history"
    replication_factor: PositiveInt = 1
    security_protocol: Literal["PLAINTEXT", "SSL", "SASL_SSL"] = "PLAINTEXT"
    sasl_mechanism: Literal["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] = "PLAIN"
    username_env: str = "KPI_KAFKA_USERNAME"
    password_env: str = "KPI_KAFKA_PASSWORD"

    @model_validator(mode="after")
    def distinct_topics(self) -> "KafkaConfig":
        if (
            not self.result_topic
            or not self.revision_topic
            or self.result_topic == self.revision_topic
        ):
            raise ValueError("Kafka latest and history topic names must be distinct and nonempty")
        return self


class DestinationConfig(ConfigModel):
    connection: MSSQLSourceConfig | None = None
    schema_name: str = "dbo"
    consumer_group: str = "industrial-kpi-db"


class S3Config(ConfigModel):
    bucket_env: str = "KPI_S3_BUCKET"
    prefix: str = "industrial-kpi-engine/results"
    region: str | None = None
    consumer_group: str = "industrial-kpi-s3"


class LoggingConfig(ConfigModel):
    level: str = "INFO"
    json_output: bool = True

    @field_validator("level")
    @classmethod
    def valid_level(cls, value: str) -> str:
        normalized = value.upper()
        if normalized not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError(f"unsupported log level: {value}")
        return normalized


class SQLKPIConfig(ConfigModel):
    enabled: bool = False
    file: str | None = None
    cutoff_days: PositiveInt | None = None
    every_n_cycles: PositiveInt = 1
    formula_version: str = Field(default="1.0.0", min_length=1)
    boundary_type: Literal["timestamp", "timestamptz"] = "timestamp"
    sources: tuple[tuple[str, str, str, str], ...] = ()
    merge_strategy: Literal[
        "sum",
        "count",
        "avg",
        "weighted_avg",
        "ratio",
        "min",
        "max",
        "distinct",
        "latest",
        "direct",
        "custom",
    ] = "direct"
    state_columns: dict[str, str] = Field(default_factory=dict)


class CalculationConfig(ConfigModel):
    state_path: Path = Path("storage/rocksdb/calengine")
    cutoff_days: PositiveInt = 2
    loop_interval_minutes: PositiveInt = 5
    workers: PositiveInt = Field(default=4, le=128)
    timezone: str | None = None
    production_day_start: time | None = None
    shifts: tuple[ShiftConfig, ...] | None = None
    kpis: dict[str, SQLKPIConfig] = Field(default_factory=dict)


class IPCConfig(ConfigModel):
    duckdb_port: int = Field(default=50731, ge=1024, le=65535)
    calengine_port: int = Field(default=50732, ge=1024, le=65535)
    api_port: int = Field(default=50733, ge=1024, le=65535)
    run_directory: Path = Path("storage/runtime")
    timeout_seconds: PositiveInt = 300
    calculation_lease_seconds: PositiveInt = 1800

    def service_port(self, role: str) -> int:
        return {"duckdb": self.duckdb_port, "calengine": self.calengine_port, "api": self.api_port}[role]


class ResultsAPIConfig(ConfigModel):
    host: IPv4Address = IPv4Address("127.0.0.1")
    port: int = Field(default=8767, ge=1, le=65535)

    @field_validator("host")
    @classmethod
    def unicast_address(cls, address: IPv4Address) -> IPv4Address:
        if address.is_unspecified or address.is_multicast or int(address) == 0xFFFFFFFF:
            raise ValueError("Choose a specific unicast IPv4 address")
        return address


class AppConfig(ConfigModel):
    engine: EngineConfig = EngineConfig()
    calendar: CalendarConfig = CalendarConfig()
    shifts: ShiftsConfig
    ingestion: IngestionConfig = IngestionConfig()
    cdc: CDCConfig = CDCConfig()
    sql_engine: SQLEngineConfig = SQLEngineConfig()
    cache: CacheConfig = CacheConfig()
    computation: ComputationConfig = ComputationConfig()
    numba: NumbaConfig = NumbaConfig()
    output: OutputConfig = OutputConfig()
    mssql: MSSQLConfig = MSSQLConfig()
    duckdb: DuckDBConfig = DuckDBConfig()
    rocksdb: RocksDBConfig = RocksDBConfig()
    persistent_cache: PersistentCacheConfig = PersistentCacheConfig()
    kafka: KafkaConfig = KafkaConfig()
    destination: DestinationConfig = DestinationConfig()
    s3: S3Config = S3Config()
    logging: LoggingConfig = LoggingConfig()
    ipc: IPCConfig = IPCConfig()
    calengine: CalculationConfig = CalculationConfig()
    results_api: ResultsAPIConfig = ResultsAPIConfig()
    kpi_overrides: dict[str, dict[str, Any]] = Field(default_factory=dict)

    @model_validator(mode="after")
    def safe_numerics(self) -> "AppConfig":
        ports = {self.ipc.duckdb_port, self.ipc.calengine_port, self.ipc.api_port}
        if len(ports) != 3 or self.results_api.port in ports:
            raise ValueError("Service IPC and results API ports must be distinct")
        if self.calengine.timezone or self.calengine.production_day_start is not None:
            self.calendar = CalendarConfig(
                timezone=self.calengine.timezone or self.calendar.timezone,
                production_day_start=self.calengine.production_day_start
                if self.calengine.production_day_start is not None
                else self.calendar.production_day_start,
            )
        if self.calengine.shifts is not None:
            self.shifts = ShiftsConfig(shifts=self.calengine.shifts)
        if self.duckdb.tables:
            sources = {source.source_id: source for source in self.mssql.sources}
            overrides = list(self.mssql.tables)
            for name, fields in self.duckdb.tables.items():
                item = fields.copy()
                aliases = {"source_table": "table", "event_timestamp": "event_timestamp_column"}
                for alias, target in aliases.items():
                    if alias in item:
                        if target in item:
                            raise ValueError(f"Use one spelling for {target} in {name}")
                        item[target] = item.pop(alias)
                source_id = item.setdefault("source_id", next(iter(sources), ""))
                if source_id not in sources:
                    raise ValueError(f"Unknown replication source for {name}")
                item.setdefault("database", sources[source_id].database)
                item.setdefault("target_table", name)
                if item.get("sync_mode") == "incremental_append" and item.get("incremental_column"):
                    item.setdefault("cdc_enabled", False)
                overrides.append(MSSQLTableOverride.model_validate(item))
            self.mssql = MSSQLConfig(sources=self.mssql.sources, tables=tuple(overrides))
        if self.numba.fastmath and self.computation.exact_mode_default:
            raise ValueError("numba.fastmath cannot be enabled while exact_mode_default is true")
        if (
            self.output.database_enabled
            and self.output.s3_enabled
            and (self.destination.consumer_group == self.s3.consumer_group)
        ):
            raise ValueError("Database and S3 consumers require distinct Kafka consumer groups")
        return self


class ResolvedCredential(ConfigModel):
    """Runtime-only secret holder; excluded from YAML and safe repr."""

    username: SecretStr
    password: SecretStr
