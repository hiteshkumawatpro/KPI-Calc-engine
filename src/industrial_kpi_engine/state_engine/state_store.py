"""Central authoritative state commits and scoped SDK access."""

from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from typing import Any, TypeVar

from industrial_kpi_engine.configuration.models import PersistentCacheConfig
from industrial_kpi_engine.models.enums import Granularity
from industrial_kpi_engine.models.state import (
    Dimensions,
    DirtyBucket,
    KPICheckpoint,
    KPIStateCommit,
    OutboxRecord,
    PeriodState,
    TimeBucketState,
)
from industrial_kpi_engine.state_engine.bucket_store import BucketStore, dirty_key
from industrial_kpi_engine.state_engine.checkpoint_store import (
    CheckpointStore,
    checkpoint_key,
    invalid_formula_key,
    outbox_key,
    prepare_outbox,
)
from industrial_kpi_engine.state_engine.period_store import PeriodStore, period_series
from industrial_kpi_engine.state_engine.rocksdb_manager import RocksDBManager
from industrial_kpi_engine.state_engine.serialization import (
    MISSING,
    StateError,
    dimension_bytes,
    pack_model,
    pack_value,
    prefix,
    time_key,
    unpack_model,
    unpack_value,
)

_State = TypeVar("_State", TimeBucketState, PeriodState)
_MAX_RETIRE = 10_000
_COMMIT_SEQUENCES = (
    "buckets",
    "periods",
    "dirty_to_clear",
    "dirty_to_set",
    "outbox",
)


def _commit_id(request: KPIStateCommit) -> str:
    """Hash individual records so the whole commit need not fit in a single encoded value."""
    header = request.model_dump(mode="python", round_trip=True, exclude=set(_COMMIT_SEQUENCES))
    digest = sha256(pack_value(("kpi-commit-v2", header)))
    for name in _COMMIT_SEQUENCES:
        records = getattr(request, name)
        digest.update(pack_value((name, len(records))))
        for record in records:
            digest.update(sha256(pack_model(record)).digest())
    return digest.hexdigest()


class StateStore:
    def __init__(
        self,
        db: RocksDBManager,
        cache_config: PersistentCacheConfig | None = None,
    ) -> None:
        self._db = db
        self._cache_config = (cache_config or PersistentCacheConfig()).model_copy(deep=True)
        self._buckets = BucketStore(db)
        self._periods = PeriodStore(db)
        self._checkpoints = CheckpointStore(db)

    @contextmanager
    def consistent_read(self) -> Iterator[None]:
        """Keep a checkpoint read and snapshot creation on the same committed state."""
        with self._db.serialized():
            yield

    # The unstructured host API is isolated from authoritative state namespaces.
    def get(self, key: str) -> Any:
        raw = self._db.get_raw(_application_key(key))
        return unpack_value(raw) if raw is not None else MISSING

    def put(self, key: str, value: Any) -> None:
        self.put_many({key: value})

    def delete(self, key: str) -> None:
        self._db.write_raw({}, (_application_key(key),))

    def get_many(self, keys: Sequence[str]) -> list[Any]:
        values = self._db.get_many_raw([_application_key(key) for key in keys])
        return [unpack_value(value) if value is not None else MISSING for value in values]

    def put_many(self, records: Mapping[str, Any]) -> None:
        self._db.write_raw(
            {_application_key(key): pack_value(value) for key, value in records.items()}
        )

    def scan_prefix(self, key_prefix: str = "") -> Iterator[tuple[str, Any]]:
        # Application keys are UTF-8 suffixes in a separately framed namespace.
        yield from self._scan_application(key_prefix, None, starts_with=True)

    def scan_range(self, start_key: str, end_key: str) -> Iterator[tuple[str, Any]]:
        yield from self._scan_application(start_key, end_key, starts_with=False)

    def _scan_application(
        self,
        start: str,
        end: str | None,
        *,
        starts_with: bool,
    ) -> Iterator[tuple[str, Any]]:
        root = prefix("application")
        with closing(
            self._db.scan_raw(
                _application_key(start, boundary=True),
                _application_key(end, boundary=True) if end is not None else None,
                key_prefix=_application_key(start, boundary=True) if starts_with else root,
            )
        ) as rows:
            for key, raw in rows:
                yield key[len(root) :].decode(), unpack_value(raw)

    def get_checkpoint(self, kpi_id: str) -> KPICheckpoint | None:
        return self._checkpoints.get(kpi_id)

    def memory_usage(self) -> dict[str, int]:
        return self._db.memory_usage()

    def get_checkpoints(self) -> Generator[KPICheckpoint, None, None]:
        root = prefix("kpi_checkpoint")
        with closing(self._db.scan_raw(root, key_prefix=root)) as rows:
            for _, raw in rows:
                yield unpack_model(raw, KPICheckpoint)

    def scan_buckets(
        self, kpi_id: str, formula_version: str
    ) -> Generator[TimeBucketState, None, None]:
        root = prefix("bucket_state", kpi_id, formula_version)
        with closing(self._db.scan_raw(root, key_prefix=root)) as rows:
            for _, raw in rows:
                yield unpack_model(raw, TimeBucketState)

    def scan_periods(
        self, kpi_id: str, formula_version: str, *, category: str | None = None
    ) -> Generator[PeriodState, None, None]:
        group = (dimension_bytes(category),) if category is not None else ()
        root = prefix("period_state", kpi_id, formula_version, *group)
        with closing(self._db.scan_raw(root, key_prefix=root)) as rows:
            for _, raw in rows:
                yield unpack_model(raw, PeriodState)

    def _formula(
        self,
        kpi_id: str,
        formula_version: str | None,
        include_invalid: bool,
    ) -> str | None:
        if formula_version is None:
            checkpoint = self._checkpoints.get(kpi_id)
            formula_version = checkpoint.formula_version if checkpoint else None
        if formula_version and (
            include_invalid or not self._checkpoints.invalidated(kpi_id, formula_version)
        ):
            return formula_version
        return None

    def get_bucket(
        self,
        kpi_id: str,
        dimensions: Dimensions,
        bucket_start: datetime,
        *,
        formula_version: str | None = None,
        include_invalid: bool = False,
    ) -> TimeBucketState | None:
        with self._db.serialized():
            formula = self._formula(kpi_id, formula_version, include_invalid)
            return self._buckets.get(kpi_id, formula, dimensions, bucket_start) if formula else None

    def get_bucket_range(
        self,
        kpi_id: str,
        dimensions: Dimensions,
        start: datetime,
        end: datetime,
        *,
        formula_version: str | None = None,
        include_invalid: bool = False,
    ) -> Iterator[TimeBucketState]:
        yield from self._scan_history(
            kpi_id,
            formula_version,
            include_invalid,
            lambda formula: self._buckets.scan(kpi_id, formula, dimensions, start, end),
        )

    def get_period(
        self,
        kpi_id: str,
        dimensions: Dimensions,
        granularity: Granularity,
        period: datetime,
        *,
        formula_version: str | None = None,
        include_invalid: bool = False,
        period_id: str | None = None,
    ) -> PeriodState | None:
        with self._db.serialized():
            formula = self._formula(kpi_id, formula_version, include_invalid)
            return (
                self._periods.get(
                    kpi_id, formula, dimensions, granularity, period, period_id=period_id,
                )
                if formula
                else None
            )

    def get_period_range(
        self,
        kpi_id: str,
        dimensions: Dimensions,
        granularity: Granularity,
        start: datetime,
        end: datetime,
        *,
        formula_version: str | None = None,
        include_invalid: bool = False,
    ) -> Iterator[PeriodState]:
        yield from self._scan_history(
            kpi_id,
            formula_version,
            include_invalid,
            lambda formula: self._periods.scan(
                kpi_id, formula, dimensions, granularity, start, end
            ),
        )

    def _scan_history(
        self,
        kpi: str,
        formula: str | None,
        include_invalid: bool,
        factory: Callable[[str], Generator[_State, None, None]],
    ) -> Iterator[_State]:
        rows: Generator[_State, None, None] | None = None
        try:
            with self._db.serialized():
                selected = self._formula(kpi, formula, include_invalid)
                if selected is None:
                    return
                rows = factory(selected)
                first = next(rows, None)
            if first is not None:
                yield first
                yield from rows
        finally:
            if rows is not None:
                rows.close()

    def save_bucket(self, state: TimeBucketState) -> None:
        self._save_prepared(state)

    def save_period(self, state: PeriodState) -> None:
        self._save_prepared(state)

    def _save_prepared(self, state: TimeBucketState | PeriodState) -> None:
        """Host maintenance before checkpoint enrollment. Enrolled KPIs use a state commit."""
        with self._db.serialized():
            if self._checkpoints.get(state.kpi_id) is not None:
                raise StateError("An enrolled KPI must use an atomic state commit")
            if self._checkpoints.invalidated(state.kpi_id, state.formula_version):
                raise StateError("The formula version is invalid")
            if isinstance(state, TimeBucketState):
                key, value = self._buckets.prepare(state)
                deletes = ()
            else:
                key, value = self._periods.prepare(state)
                deletes = tuple(self._periods.superseded_shifts((state,)))
            self._db.write_raw({key: value}, deletes)

    def commit_kpi_state(self, request: KPIStateCommit) -> KPICheckpoint:
        if request.result_version >= (1 << 64):
            raise StateError("Result version exceeds the persistent key range")
        commit_id = _commit_id(request)
        kpi, formula = request.kpi_id, request.formula_version
        with self._db.serialized():
            if self._db.get_raw(prefix("kpi_deletion", kpi)) is not None:
                raise StateError("KPI deletion is pending. Complete it before calculating this KPI.")
            previous = self._checkpoints.get(kpi)
            if previous is not None and request.result_version == previous.result_version:
                if commit_id == previous.commit_id:
                    return previous
                # Existing checkpoints used the digest of the complete serialized request.
                try:
                    if sha256(pack_model(request)).hexdigest() == previous.commit_id:
                        return previous
                except StateError:
                    pass
                raise StateError("A different commit already owns this result version")
            if request.expected_result_version != (previous.result_version if previous else 0):
                raise StateError(
                    "KPI checkpoint changed; reread it before computing another commit"
                )
            reset_version = self.pending_reset(kpi)
            if reset_version is not None:
                if request.result_version <= reset_version:
                    raise StateError("A rebuilt KPI must advance the pre-reset result version")
                if not (request.periods or request.buckets):
                    raise StateError("A KPI reset requires a rebuilt baseline")
            if previous is not None and request.source_version < previous.source_version:
                raise StateError("Cannot advance a KPI from an obsolete staging version")
            switching = previous is not None and previous.formula_version != formula
            if switching and (
                not request.activate_formula or not (request.buckets or request.periods)
            ):
                raise StateError("A new formula requires explicit activation and state changes")
            if self._checkpoints.invalidated(kpi, formula):
                raise StateError("An invalidated formula version cannot resume commits")

            stamp = datetime.now(UTC)
            puts: dict[bytes, bytes] = {}
            bucket_updates: dict[bytes, TimeBucketState] = {}
            for bucket in request.buckets:
                _validate_versions(request, bucket)
                key, raw = self._buckets.prepare(bucket)
                bucket_updates[dirty_key(kpi, formula, bucket.dimensions, bucket.bucket_start)] = (
                    bucket
                )
                _reserve(puts, key, raw)
            for period in request.periods:
                _validate_versions(request, period)
                key, raw = self._periods.prepare(period)
                _reserve(puts, key, raw)
            deletes = [prefix("kpi_reset", kpi)] if reset_version is not None else []
            deletes.extend(self._periods.superseded_shifts(request.periods))
            for item in request.dirty_to_clear:
                key = dirty_key(kpi, formula, item.dimensions, item.bucket_start)
                replacement = bucket_updates.get(key)
                if replacement is None or replacement.dirty or replacement.validity != "valid":
                    raise StateError("Clearing a dirty marker requires a valid updated bucket")
                old = self._db.get_raw(key)
                if (
                    old is not None
                    and unpack_model(old, DirtyBucket).source_version > request.source_version
                ):
                    raise StateError("Cannot clear a dirty marker from a newer staging version")
                deletes.append(key)
            for item in request.dirty_to_set:
                if item.source_version > request.source_version:
                    raise StateError("A commit cannot claim changes from a future source version")
                key, raw = self._prepare_dirty(kpi, formula, item)
                _reserve(puts, key, raw)
            for result in request.outbox:
                if (
                    result.kpi_id,
                    result.formula_version,
                    result.source_staging_version,
                    result.result_version,
                ) != (kpi, formula, request.source_version, request.result_version):
                    raise StateError("Outbox result does not match the committed KPI versions")
                key, raw = prepare_outbox(result, commit_id, stamp)
                if self._db.get_raw(key) is not None:
                    raise StateError("Outbox result identity already exists")
                _reserve(puts, key, raw)
            checkpoint = KPICheckpoint(
                kpi_id=kpi,
                formula_version=formula,
                source_version=request.source_version,
                result_version=request.result_version,
                commit_id=commit_id,
                committed_at=stamp,
            )
            puts[checkpoint_key(kpi)] = pack_model(checkpoint)
            if switching and previous is not None:
                puts[invalid_formula_key(kpi, previous.formula_version)] = pack_value(stamp)
            if request.metadata is not None:
                puts[prefix("kpi_metadata", kpi, formula, "data")] = pack_value(request.metadata)
            if request.execution is not None:
                puts[prefix("execution_state", kpi, formula)] = pack_value(request.execution)
            self._db.write_raw(puts, deletes)
            return checkpoint

    def _prepare_dirty(self, kpi: str, formula: str, item: DirtyBucket) -> tuple[bytes, bytes]:
        key = dirty_key(kpi, formula, item.dimensions, item.bucket_start)
        old = self._db.get_raw(key)
        if old is not None and unpack_model(old, DirtyBucket).source_version > item.source_version:
            raise StateError("Cannot overwrite a newer dirty marker")
        return key, pack_model(item)

    def save_dirty(self, kpi_id: str, formula_version: str, item: DirtyBucket) -> None:
        """Enqueue a correction without changing its KPI computation checkpoint."""
        with self._db.serialized():
            if self._checkpoints.invalidated(kpi_id, formula_version):
                raise StateError("The formula version is invalid")
            key, raw = self._prepare_dirty(kpi_id, formula_version, item)
            self._db.write_raw({key: raw})

    def get_dirty(self, kpi_id: str, formula_version: str) -> Iterator[DirtyBucket]:
        root = prefix("dirty_bucket", kpi_id, formula_version)
        with closing(self._db.scan_raw(root, key_prefix=root)) as rows:
            for _, raw in rows:
                yield unpack_model(raw, DirtyBucket)

    def get_pending_outbox(self, kpi_id: str | None = None) -> Generator[OutboxRecord, None, None]:
        root = prefix("outbox", kpi_id) if kpi_id is not None else prefix("outbox")
        with closing(self._db.scan_raw(root, key_prefix=root)) as rows:
            for _, raw in rows:
                yield unpack_model(raw, OutboxRecord)

    def acknowledge_outbox(self, records: Sequence[OutboxRecord]) -> None:
        with self._db.serialized():
            keys = []
            for record in records:
                key = outbox_key(record)
                raw = self._db.get_raw(key)
                if raw is not None:
                    if unpack_model(raw, OutboxRecord).commit_id != record.commit_id:
                        raise StateError("Outbox acknowledgement does not match the durable commit")
                    keys.append(key)
            if keys:
                self._db.write_raw({}, keys)

    def begin_kpi_deletion(self, kpi_id: str, revision: int) -> None:
        key = prefix("kpi_deletion", kpi_id)
        with self._db.serialized():
            raw = self._db.get_raw(key)
            previous = unpack_value(raw)[1] if raw is not None else 0
            self._db.write_raw({key: pack_value((kpi_id, max(previous, revision)))})

    def pending_kpi_deletions(self) -> tuple[str, ...]:
        root = prefix("kpi_deletion")
        with closing(self._db.scan_raw(root, key_prefix=root)) as rows:
            return tuple(unpack_value(raw)[0] for _, raw in rows)

    def pending_reset(self, kpi_id: str) -> int | None:
        raw = self._db.get_raw(prefix("kpi_reset", kpi_id))
        if raw is None:
            return None
        revision = unpack_value(raw)
        if type(revision) is not int or not 0 <= revision < (1 << 64):
            raise StateError("Invalid KPI reset result version")
        return revision

    def reset_kpi(self, kpi_id: str, kafka_revision: int) -> None:
        """Clear all formulas for one KPI and request a fresh baseline on the next run."""
        with self._db.serialized():
            checkpoint = self.get_checkpoint(kpi_id)
            deletion_key = prefix("kpi_deletion", kpi_id)
            deletion = self._db.get_raw(deletion_key)
            revision = max(
                kafka_revision,
                self.pending_reset(kpi_id) or 0,
                checkpoint.result_version if checkpoint else 0,
                unpack_value(deletion)[1] if deletion is not None else 0,
            )
            namespaces = (
                "bucket_state",
                "period_state",
                "custom_cache",
                "kpi_checkpoint",
                "dirty_bucket",
                "kpi_metadata",
                "outbox",
                "execution_state",
            )
            self._db.write_raw(
                {prefix("kpi_reset", kpi_id): pack_value(revision)},
                (deletion_key,),
                delete_prefixes=tuple(prefix(namespace, kpi_id) for namespace in namespaces),
            )

    def get_kpi_metadata(self, kpi_id: str, formula_version: str) -> Any:
        raw = self._db.get_raw(prefix("kpi_metadata", kpi_id, formula_version, "data"))
        return unpack_value(raw) if raw is not None else MISSING

    def get_execution_state(self, kpi_id: str, formula_version: str) -> Any:
        raw = self._db.get_raw(prefix("execution_state", kpi_id, formula_version))
        return unpack_value(raw) if raw is not None else MISSING

    def invalidate_formula(self, kpi_id: str, formula_version: str) -> None:
        # Mark old state unusable without erasing corrections, checkpoints or outbox.
        self._db.write_raw(
            {
                invalid_formula_key(kpi_id, formula_version): pack_value(datetime.now(UTC)),
            }
        )

    def historical(self, kpi_id: str, formula_version: str) -> "HistoricalBuckets":
        return HistoricalBuckets(self, kpi_id, formula_version)

    def custom_cache(
        self,
        kpi_id: str,
        formula_version: str,
        source_versions: Mapping[str, int] | None = None,
        *,
        source_independent: bool = False,
    ) -> "ScopedCustomCache":
        versions = dict(source_versions or {})
        if source_independent == bool(versions) or any(
            not name or type(version) is not int or version < 1
            for name, version in versions.items()
        ):
            raise StateError("Supply source dependency versions or declare source independence")
        scope = prefix(
            "custom_cache",
            kpi_id,
            formula_version,
            sha256(pack_value((source_independent, versions))).digest(),
        )
        return ScopedCustomCache(self, kpi_id, formula_version, scope, versions)

    def invalidate_custom_cache(
        self,
        kpi_id: str,
        formula_version: str | None = None,
        *,
        limit: int = 1000,
    ) -> int:
        root = (
            prefix("custom_cache", kpi_id, formula_version)
            if formula_version is not None
            else prefix("custom_cache", kpi_id)
        )
        return self._retire_custom(root, limit, expired_only=False)

    def cleanup_custom_cache(self, *, limit: int = 1000) -> int:
        return self._retire_custom(prefix("custom_cache"), limit, expired_only=True)

    def _retire_custom(self, root: bytes, limit: int, *, expired_only: bool) -> int:
        _check_limit(limit)
        now = datetime.now(UTC)
        with self._db.serialized(), closing(self._db.scan_raw(root, key_prefix=root)) as rows:
            keys = []
            for key, raw in rows:
                if not expired_only or _expired(unpack_value(raw), now):
                    keys.append(key)
                    if len(keys) == limit:
                        break
            self._db.write_raw({}, keys)
            return len(keys)

    def prune_history(self, kpi_id: str, before: datetime, *, limit: int = 1000) -> int:
        """Explicitly prune states outside the correction horizon for an idle KPI."""
        _check_limit(limit)
        days = self._db.config.historical_retention_days
        if days is None:
            raise StateError("Historical pruning is disabled")
        if time_key(before) > time_key(datetime.now(UTC) - timedelta(days=days)):
            raise StateError("Requested cutoff is within the configured correction horizon")
        with self._db.serialized():
            checkpoint = self._checkpoints.get(kpi_id)
            if checkpoint is None:
                raise StateError("Historical pruning requires an existing KPI checkpoint")
            for namespace in ("dirty_bucket", "outbox"):
                root = prefix(namespace, kpi_id)
                with closing(self._db.scan_raw(root, key_prefix=root)) as rows:
                    if next(rows, None) is not None:
                        raise StateError(
                            "Pending corrections or outbox records block historical pruning"
                        )
            keys: list[bytes] = []
            for namespace in ("bucket_state", "period_state"):
                root = prefix(namespace, kpi_id)
                with closing(self._db.scan_raw(root, key_prefix=root)) as rows:
                    previous_row = next(rows, None)
                    for current_row in rows:
                        if previous_row is None:
                            break
                        key, raw = previous_row
                        previous_row = current_row
                        # The last record in each series may be its restart anchor.
                        if namespace == "bucket_state" and key[:-8] != current_row[0][:-8]:
                            continue
                        state: TimeBucketState | PeriodState = (
                            unpack_model(raw, TimeBucketState)
                            if namespace == "bucket_state"
                            else unpack_model(raw, PeriodState)
                        )
                        if isinstance(state, PeriodState) and not current_row[0].startswith(
                            period_series(state)
                        ):
                            continue
                        end = (
                            state.bucket_end
                            if isinstance(state, TimeBucketState)
                            else state.period_end
                        )
                        if (
                            time_key(end) <= time_key(before)
                            and state.source_version <= checkpoint.source_version
                        ):
                            keys.append(key)
                            if len(keys) == limit:
                                break
                if len(keys) == limit:
                    break
            self._db.write_raw({}, keys)
            return len(keys)


@dataclass(frozen=True, slots=True)
class HistoricalBuckets:
    _state: StateStore
    _kpi: str
    _formula: str

    def get(self, kpi_id: str, dimension_key: str, at: datetime) -> TimeBucketState | None:
        if kpi_id != self._kpi:
            raise StateError("Historical reader is scoped to its KPI")
        return self._state.get_bucket(kpi_id, dimension_key, at, formula_version=self._formula)

    def bucket(self, dimensions: Dimensions, at: datetime) -> TimeBucketState | None:
        return self._state.get_bucket(self._kpi, dimensions, at, formula_version=self._formula)

    def bucket_range(
        self, dimensions: Dimensions, start: datetime, end: datetime
    ) -> Iterator[TimeBucketState]:
        yield from self._state.get_bucket_range(
            self._kpi,
            dimensions,
            start,
            end,
            formula_version=self._formula,
        )

    def period(
        self,
        dimensions: Dimensions,
        granularity: Granularity,
        at: datetime,
    ) -> PeriodState | None:
        return self._state.get_period(
            self._kpi,
            dimensions,
            granularity,
            at,
            formula_version=self._formula,
        )


@dataclass(frozen=True, slots=True)
class ScopedCustomCache:
    _state: StateStore
    _kpi: str
    _formula: str
    _scope: bytes
    _source_versions: dict[str, int]

    def _key(self, name: str) -> bytes:
        if not name or len(name.encode("utf-8")) > 16_384:
            raise StateError("Invalid custom cache key")
        return self._scope + name.encode("utf-8")

    def get(self, name: str) -> Any:
        store = self._state
        with store._db.serialized():
            if not store._cache_config.enabled or store._checkpoints.invalidated(
                self._kpi, self._formula
            ):
                return MISSING
            key = self._key(name)
            raw = store._db.get_raw(key)
            if raw is None:
                return MISSING
            entry = unpack_value(raw)
            if _expired(entry, datetime.now(UTC)):
                return MISSING
            if entry.get("source_versions") != self._source_versions:
                raise StateError("Custom cache version metadata does not match its key")
            return entry["value"]

    def put(self, name: str, value: Any) -> bool:
        store = self._state
        with store._db.serialized():
            if not store._cache_config.enabled or store._checkpoints.invalidated(
                self._kpi, self._formula
            ):
                return False
            expiry = datetime.now(UTC) + timedelta(
                seconds=store._cache_config.custom_cache_ttl_seconds
            )
            store._db.write_raw(
                {
                    self._key(name): pack_value(
                        {
                            "value": value,
                            "expires_at": expiry,
                            "source_versions": self._source_versions,
                        }
                    ),
                }
            )
            return True

    def delete(self, name: str) -> None:
        self._state._db.write_raw({}, (self._key(name),))


def _validate_versions(request: KPIStateCommit, state: TimeBucketState | PeriodState) -> None:
    if (state.kpi_id, state.formula_version, state.source_version, state.state_version) != (
        request.kpi_id,
        request.formula_version,
        request.source_version,
        request.result_version,
    ):
        raise StateError("State record does not match the committed KPI versions")


def _application_key(key: str, *, boundary: bool = False) -> bytes:
    data = key.encode("utf-8")
    if len(data) > 16_384 or (not data and not boundary):
        raise StateError("Invalid application state key")
    return prefix("application") + data


def _reserve(puts: dict[bytes, bytes], key: bytes, raw: bytes) -> None:
    if key in puts:
        raise StateError("KPI commit contains duplicate state addresses")
    puts[key] = raw


def _check_limit(limit: int) -> None:
    if not 1 <= limit <= _MAX_RETIRE:
        raise StateError("Cleanup limit must be between 1 and 10000")


def _expired(entry: Any, now: datetime) -> bool:
    expires = entry.get("expires_at") if isinstance(entry, dict) else None
    if (
        not isinstance(entry, dict)
        or "value" not in entry
        or not isinstance(expires, datetime)
        or expires.utcoffset() is None
    ):
        raise StateError("Invalid persistent custom cache record")
    return expires <= now
