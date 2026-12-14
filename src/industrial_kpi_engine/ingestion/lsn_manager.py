"""Inclusive SQL Server CDC windows and atomic checkpoint storage."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from industrial_kpi_engine.ingestion.cdc_discovery import _lsn
from industrial_kpi_engine.ingestion.duckdb_manager import DuckDBManager, StagingError
from industrial_kpi_engine.ingestion.mssql_connector import MSSQLConnector


class ResyncRequired(StagingError):
    """The existing checkpoint cannot be applied safely."""


class CDCRetentionGap(ResyncRequired):
    """The next LSN is outside the capture instance's retained interval."""

    def __init__(self, instance: str, checkpoint: bytes, next_lsn: bytes, minimum: bytes) -> None:
        super().__init__("CDC retention expired. Restore the missing history from an archive or take a controlled baseline.")
        self.instance, self.checkpoint, self.next_lsn, self.minimum = (
            instance, checkpoint, next_lsn, minimum,
        )


@dataclass(frozen=True, slots=True)
class CDCFence:
    lsn: bytes
    lag_seconds: int | None
    observed_at: datetime

    @property
    def captured_through(self) -> datetime | None:
        if self.lag_seconds is None or self.lag_seconds < 0:
            return None
        return self.observed_at - timedelta(seconds=self.lag_seconds + 1)


def capture_fence(connector: MSSQLConnector, database: str) -> CDCFence:
    observed_at = datetime.now(UTC)
    row = connector.execute("""
        SELECT point.lsn, DATEDIFF_BIG(second, sys.fn_cdc_map_lsn_to_time(point.lsn),
                                       GETDATE()) AS lag_seconds
        FROM (SELECT sys.fn_cdc_get_max_lsn() AS lsn) AS point
    """, database=database)[0]
    lsn = _lsn(row["lsn"])
    if lsn is None:
        raise StagingError("Source CDC high watermark is unavailable")
    return CDCFence(lsn, row["lag_seconds"], observed_at)


@dataclass(frozen=True, slots=True)
class LSNWindow:
    start: bytes
    end: bytes


def window(
    connector: MSSQLConnector,
    database: str,
    instance: str,
    previous: bytes,
    *,
    through: bytes | None = None,
    catchup_minutes: int | None = None,
) -> LSNWindow | None:
    row = connector.execute(
        """
        SELECT sys.fn_cdc_increment_lsn(CAST(? AS binary(10))) AS next_lsn,
               sys.fn_cdc_get_min_lsn(?) AS minimum_lsn,
               sys.fn_cdc_get_max_lsn() AS maximum_lsn
        """,
        (previous, instance),
        database=database,
    )[0]
    start = _lsn(row["next_lsn"])
    minimum = _lsn(row["minimum_lsn"])
    maximum = _lsn(row["maximum_lsn"])
    if minimum is None or maximum is None or start is None:
        raise StagingError("CDC LSN bounds are unavailable. Check capture and permissions.")
    if maximum < previous:
        raise ResyncRequired("Source CDC high watermark is behind the stored checkpoint")
    if start < minimum:
        raise CDCRetentionGap(instance, previous, start, minimum)
    if through is not None:
        if not previous <= through <= maximum:
            raise ResyncRequired("CDC capture fence is inconsistent with the stored checkpoint")
        maximum = through
    if catchup_minutes is not None and start <= maximum:
        row = connector.execute("""
            SELECT CASE WHEN times.lower_time IS NULL THEN CAST(? AS binary(10))
                        WHEN times.upper_time > cutoff.target_time THEN
                            CASE WHEN candidate.lsn > CAST(? AS binary(10)) THEN candidate.lsn
                                 ELSE sys.fn_cdc_map_time_to_lsn('smallest greater than',
                                                                 cutoff.target_time)
                            END
                        END AS batch_end
            FROM (SELECT sys.fn_cdc_map_lsn_to_time(CAST(? AS binary(10))) AS lower_time,
                         sys.fn_cdc_map_lsn_to_time(CAST(? AS binary(10))) AS upper_time) AS times
            CROSS APPLY (SELECT DATEADD(minute, ?, times.lower_time) AS target_time) AS cutoff
            CROSS APPLY (SELECT sys.fn_cdc_map_time_to_lsn('largest less than or equal',
                                                            cutoff.target_time) AS lsn) AS candidate
        """, (minimum, previous, previous, maximum, catchup_minutes), database=database)[0]
        batch_end = _lsn(row["batch_end"])
        if batch_end is not None and start <= batch_end < maximum:
            maximum = batch_end
    return LSNWindow(start, maximum) if start <= maximum else None


@dataclass(frozen=True, slots=True)
class Checkpoint:
    source_key: str
    capture_instance: str
    signature: str
    status: str
    lsn: bytes | None
    version: int | None
    error: str | None


class LSNManager:
    def __init__(self, db: DuckDBManager) -> None:
        self.db = db
        with db.transaction():
            db.execute("""
                CREATE TABLE IF NOT EXISTS _kpi_meta.replica_identity (
                    slot BOOLEAN PRIMARY KEY CHECK (slot), identity VARCHAR NOT NULL
                )
            """)
            db.execute("INSERT INTO _kpi_meta.replica_identity VALUES (true, ?) ON CONFLICT DO NOTHING",
                       (str(uuid4()),))
            (self.replica_id,), = db.execute("SELECT identity FROM _kpi_meta.replica_identity")
            db.execute("""
                CREATE TABLE IF NOT EXISTS _kpi_meta.cdc_sources (
                    source_key VARCHAR PRIMARY KEY, capture_instance VARCHAR NOT NULL,
                    signature VARCHAR NOT NULL, status VARCHAR NOT NULL, last_error VARCHAR
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS _kpi_meta.cdc_publications (
                    version BIGINT PRIMARY KEY, published_at TIMESTAMPTZ NOT NULL,
                    is_baseline BOOLEAN NOT NULL, reset_source VARCHAR
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS _kpi_meta.cdc_version_links (
                    source_key VARCHAR, next_version BIGINT, previous_version BIGINT NOT NULL,
                    PRIMARY KEY (source_key, next_version)
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS _kpi_meta.cdc_publication_errors (
                    version BIGINT, source_key VARCHAR, detail VARCHAR NOT NULL,
                    PRIMARY KEY (version, source_key)
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS _kpi_meta.cdc_retention_gaps (
                    source_key VARCHAR, capture_instance VARCHAR, checkpoint_lsn BLOB,
                    next_lsn BLOB NOT NULL, minimum_lsn BLOB NOT NULL,
                    detected_at TIMESTAMPTZ NOT NULL, replaced_at_version BIGINT,
                    PRIMARY KEY (source_key, capture_instance, checkpoint_lsn)
                )
            """)

    def keys(self) -> tuple[str, ...]:
        return tuple(
            row[0]
            for row in self.db.execute(
                "SELECT source_key FROM _kpi_meta.cdc_sources ORDER BY source_key"
            )
        )

    def registered_scope(self) -> tuple[str, ...]:
        return tuple(
            row[0]
            for row in self.db.execute("""
            SELECT DISTINCT s.source_key
            FROM _kpi_meta.source_tables AS s
            LEFT JOIN _kpi_meta.cdc_sources AS c USING (source_key)
            WHERE c.source_key IS NOT NULL
               OR (s.version IS NOT NULL AND
                   json_extract_string(s.schema_metadata, '$.cdc.table_enabled') = 'true')
            ORDER BY s.source_key
        """)
        )

    def get(self, key: str) -> Checkpoint | None:
        rows = self.db.execute(
            """
            SELECT s.source_key, s.capture_instance, s.signature,
                   CASE WHEN snap.status = 'loaded' THEN s.status
                        ELSE 'requires_resync' END,
                   c.checkpoint_lsn, c.staging_version, s.last_error
            FROM _kpi_meta.cdc_sources AS s
            LEFT JOIN _kpi_meta.cdc_checkpoints AS c USING (source_key, capture_instance)
            LEFT JOIN _kpi_meta.snapshots AS snap USING (source_key)
            WHERE s.source_key = ?
        """,
            (key,),
        )
        return Checkpoint(*rows[0]) if rows else None

    def enroll(self, key: str, instance: str, signature: str, lsn: bytes, version: int) -> None:
        self.db.execute(
            """
            INSERT INTO _kpi_meta.cdc_sources VALUES (?, ?, ?, 'synchronized', NULL)
            ON CONFLICT (source_key) DO UPDATE SET
                capture_instance = excluded.capture_instance, signature = excluded.signature,
                status = 'synchronized', last_error = NULL
        """,
            (key, instance, signature),
        )
        self.db.execute(
            "DELETE FROM _kpi_meta.cdc_checkpoints WHERE source_key = ? AND capture_instance <> ?",
            (key, instance),
        )
        self.save(key, instance, lsn, version)
        self.db.execute(
            "UPDATE _kpi_meta.cdc_retention_gaps SET replaced_at_version = ? "
            "WHERE source_key = ? AND replaced_at_version IS NULL",
            (version, key),
        )

    def save(self, key: str, instance: str, lsn: bytes, version: int) -> None:
        self.db.execute(
            """
            INSERT INTO _kpi_meta.cdc_checkpoints VALUES (?, ?, ?, ?)
            ON CONFLICT (source_key, capture_instance) DO UPDATE SET
                checkpoint_lsn = excluded.checkpoint_lsn,
                staging_version = excluded.staging_version
        """,
            (key, instance, lsn, version),
        )
        self.db.execute(
            "UPDATE _kpi_meta.cdc_sources SET last_error = NULL WHERE source_key = ?", (key,)
        )
        self.db.execute(
            "UPDATE _kpi_meta.snapshots SET sync_status = 'synchronized' WHERE source_key = ?",
            (key,),
        )

    def fail(
        self, key: str, reason: str, *, resync: bool, gap: CDCRetentionGap | None = None,
    ) -> None:
        with self.db.transaction():
            if gap is not None:
                self.db.execute(
                    "INSERT INTO _kpi_meta.cdc_retention_gaps VALUES (?, ?, ?, ?, ?, ?, NULL) "
                    "ON CONFLICT DO NOTHING",
                    (key, gap.instance, gap.checkpoint, gap.next_lsn, gap.minimum, datetime.now(UTC)),
                )
            self.db.execute(
                "UPDATE _kpi_meta.cdc_sources SET last_error = ?, "
                "status = CASE WHEN ? THEN 'requires_resync' ELSE status END WHERE source_key = ?",
                (reason, resync, key),
            )
            if resync:
                self.db.execute(
                    "UPDATE _kpi_meta.snapshots SET sync_status = 'requires_resync' "
                    "WHERE source_key = ?",
                    (key,),
                )

    def latest_retention_gaps(self) -> list[tuple[str, datetime, int | None]]:
        return self.db.execute("""
            SELECT source_key, detected_at, replaced_at_version
            FROM _kpi_meta.cdc_retention_gaps
            QUALIFY row_number() OVER (PARTITION BY source_key ORDER BY detected_at DESC) = 1
        """)

    def next_version(self) -> int:
        return int(self.db.execute("SELECT nextval('_kpi_meta.versions')")[0][0])

    def publish(
        self, version: int, *, baseline: bool = False, reset_source: str | None = None,
        errors: dict[str, str] | None = None,
    ) -> None:
        self.db.execute(
            "INSERT INTO _kpi_meta.cdc_publications VALUES (?, ?, ?, ?)",
            (version, datetime.now(UTC), baseline, reset_source),
        )
        for key, detail in sorted((errors or {}).items()):
            self.db.execute(
                "INSERT INTO _kpi_meta.cdc_publication_errors VALUES (?, ?, ?)",
                (version, key, detail),
            )

    def publication_errors(self, version: int | None = None) -> dict[str, str]:
        return dict(self.db.execute("""
            SELECT source_key, detail FROM _kpi_meta.cdc_publication_errors
            WHERE version = coalesce(?, (SELECT MAX(version) FROM _kpi_meta.cdc_publications
                                        WHERE NOT is_baseline))
            ORDER BY source_key
        """, (version,)))

    def latest_version(self) -> int | None:
        rows = self.db.execute(
            "SELECT version, is_baseline FROM _kpi_meta.cdc_publications "
            "ORDER BY version DESC LIMIT 1"
        )
        return int(rows[0][0]) if rows and not rows[0][1] else None

    def has_published_cycle(self) -> bool:
        return bool(
            self.db.execute(
                "SELECT 1 FROM _kpi_meta.cdc_publications WHERE NOT is_baseline LIMIT 1"
            )
        )
