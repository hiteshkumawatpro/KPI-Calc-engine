"""Single-owner native RocksDB access with synced raw-mode batches."""

from collections.abc import Generator, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from pathlib import Path
from threading import Lock, RLock
from types import TracebackType
from typing import Any, ClassVar, cast

from rocksdict import (
    AccessType,
    BlockBasedOptions,
    Cache,
    Checkpoint,
    DBCompressionType,
    DBRecoveryMode,
    Options,
    Rdict,
    ReadOptions,
    WriteBatch,
    WriteBufferManager,
    WriteOptions,
)

from industrial_kpi_engine.configuration.models import RocksDBConfig
from industrial_kpi_engine.state_engine.serialization import StateError

_MIB = 1024 * 1024
_FORMAT_KEY = b"\x00kpi-state-format"
_FORMAT = b"industrial-kpi-state-v1"
_MAX_BATCH = 128 * _MIB
_MAX_ITEMS = 10_000
_MAX_BATCH_ITEMS = 20_000


class RocksDBManager:
    _owners: ClassVar[set[Path]] = set()
    _owners_lock: ClassVar[Lock] = Lock()

    def __init__(
        self,
        config: RocksDBConfig,
        *,
        read_only: bool = False,
        create: bool = True,
    ) -> None:
        if not config.enabled:
            raise StateError("RocksDB persistent state is disabled")
        self.config = config.model_copy(deep=True)
        self.path = config.database_path.resolve()
        self.read_only = read_only
        self._lock = RLock()
        self._scans = 0
        self._db: Rdict | None = None
        self._key = self.path
        with self._owners_lock:
            if self._key in self._owners:
                raise StateError("This process already owns the configured RocksDB path")
            self._owners.add(self._key)
        try:
            self._open(create=create and not read_only)
        except BaseException:
            if self._db is not None:
                with suppress(Exception):
                    self._db.close()
                self._db = None
            self._release_owner()
            raise

    def _open(self, *, create: bool) -> None:
        try:
            exists = (self.path / "CURRENT").is_file()
            if not exists:
                if not create:
                    raise StateError("RocksDB does not exist at the configured path")
                if self.path.exists() and (not self.path.is_dir() or any(self.path.iterdir())):
                    raise StateError(
                        "RocksDB CURRENT is missing in a nonempty path; recover explicitly"
                    )
                self.path.mkdir(parents=True, exist_ok=True)
            options = Options(raw_mode=True)
            options.create_if_missing(not exists and create)
            options.set_paranoid_checks(True)
            options.set_wal_recovery_mode(DBRecoveryMode.absolute_consistency())
            self._cache = Cache(self.config.block_cache_mb * _MIB)
            blocks = BlockBasedOptions()
            blocks.set_block_cache(self._cache)
            blocks.set_cache_index_and_filter_blocks(True)
            options.set_block_based_table_factory(blocks)
            limit = self.config.write_buffer_mb * _MIB
            self._buffers = WriteBufferManager(limit, True)
            options.set_write_buffer_manager(self._buffers)
            options.set_write_buffer_size(limit)
            options.set_max_write_buffer_number(2)
            compression = {
                "none": DBCompressionType.none,
                "snappy": DBCompressionType.snappy,
                "lz4": DBCompressionType.lz4,
                "zstd": DBCompressionType.zstd,
            }
            options.set_compression_type(compression[self.config.compression]())
            access = AccessType.read_only(False) if self.read_only else AccessType.read_write()
            self._db = Rdict(str(self.path), options=options, access_type=access)
            marker = self._db.get(_FORMAT_KEY)
            if marker == _FORMAT:
                return
            if marker is None and create and self._is_empty():
                self.write_raw({_FORMAT_KEY: _FORMAT})
                return
            raise StateError("Unknown RocksDB state format; recover or migrate explicitly")
        except StateError:
            raise
        except Exception as exc:
            raise StateError(
                f"Unable to open RocksDB at {self.path}; directory left intact: {exc}"
            ) from exc

    def _is_empty(self) -> bool:
        iterator = self._native().iter()
        iterator.seek_to_first()
        iterator.status()
        return not iterator.valid()

    def _release_owner(self) -> None:
        with self._owners_lock:
            self._owners.discard(self._key)

    def _native(self) -> Rdict:
        if self._db is None:
            raise StateError("RocksDB manager is closed")
        return self._db

    @contextmanager
    def serialized(self) -> Iterator[None]:
        """Hold the owner lock through read/validate/commit of a write batch."""
        with self._lock:
            self._native()
            yield

    def get_raw(self, key: bytes) -> bytes | None:
        with self.serialized():
            try:
                return _raw(self._native().get(key))
            except StateError:
                raise
            except Exception as exc:
                raise StateError("RocksDB read failed") from exc

    def get_many_raw(self, keys: Sequence[bytes]) -> list[bytes | None]:
        if len(keys) > _MAX_ITEMS:
            raise StateError("Use smaller RocksDB multi-get requests")
        if not keys:
            return []
        with self.serialized():
            try:
                values = self._native().get(
                    cast(list[str | int | float | bytes | bool], list(keys))
                )
                if not isinstance(values, list) or len(values) != len(keys):
                    raise StateError("RocksDB returned an invalid multi-get response")
                return [_raw(value) for value in values]
            except StateError:
                raise
            except Exception as exc:
                raise StateError("RocksDB multi-get failed") from exc

    def write_raw(
        self,
        puts: Mapping[bytes, bytes],
        deletes: Sequence[bytes] = (),
        *,
        critical: bool = True,
        delete_prefixes: Sequence[bytes] = (),
    ) -> None:
        if len(puts) + len(deletes) + len(delete_prefixes) > _MAX_BATCH_ITEMS:
            raise StateError("RocksDB atomic batch exceeds the operation limit")
        if (
            sum(len(key) + len(value) + 12 for key, value in puts.items())
            + sum(len(key) + 12 for key in deletes)
            > _MAX_BATCH
        ):
            raise StateError("RocksDB atomic batch exceeds 128 MiB")
        if len(set(deletes)) != len(deletes) or any(key in puts for key in deletes):
            raise StateError("RocksDB atomic batch has conflicting keys")
        with self.serialized():
            if self.read_only:
                raise StateError("RocksDB was opened read-only")
            batch = WriteBatch(raw_mode=True)
            for key, value in puts.items():
                batch.put(key, value)
            for key in deletes:
                batch.delete(key)
            for root in delete_prefixes:
                boundary = root.rstrip(b"\xff")
                if not boundary or any(key.startswith(root) for key in puts):
                    raise StateError("RocksDB batch has an invalid or conflicting deletion prefix")
                batch.delete_range(root, boundary[:-1] + bytes([boundary[-1] + 1]))
            if batch.is_empty():
                return
            options = WriteOptions()
            options.sync = critical and self.config.sync_critical_writes
            try:
                self._native().write(batch, options)
            except Exception as exc:
                raise StateError(
                    "RocksDB batch write failed; reread the checkpoint before retrying"
                ) from exc

    def scan_raw(
        self,
        start: bytes,
        end: bytes | None = None,
        *,
        key_prefix: bytes | None = None,
    ) -> Generator[tuple[bytes, bytes], None, None]:
        if end is not None and start > end:
            raise StateError("Invalid RocksDB range")
        with self.serialized():
            snapshot = self._native().snapshot()
            self._scans += 1
        try:
            options = ReadOptions()
            options.set_verify_checksums(True)
            options.set_total_order_seek(True)
            if end is not None:
                options.set_iterate_upper_bound(end)
            iterator = snapshot.iter(options)
            iterator.seek(start)
            while iterator.valid():
                key, value = _raw(iterator.key()), _raw(iterator.value())
                if key is None or value is None:
                    raise StateError("RocksDB iterator returned an invalid record")
                if (end is not None and key >= end) or (
                    key_prefix is not None and not key.startswith(key_prefix)
                ):
                    return
                yield key, value
                iterator.next()
            iterator.status()
        except StateError:
            raise
        except Exception as exc:
            raise StateError("RocksDB snapshot scan failed") from exc
        finally:
            # Drop iterator/snapshot references before allowing the native owner to close.
            if "iterator" in locals():
                del iterator
            del snapshot
            with self._lock:
                self._scans -= 1

    def create_backup(self, destination: Path) -> Path:
        target = destination.resolve()
        if target == self.path or target.is_relative_to(self.path) or target.exists():
            raise StateError("Backup destination must be a new path outside the RocksDB directory")
        with self.serialized():
            if self.read_only:
                raise StateError("Take a backup through the writable RocksDB owner")
            try:
                self._native().flush_wal(True)
                Checkpoint(self._native()).create_checkpoint(str(target))
            except Exception as exc:
                raise StateError(
                    f"RocksDB backup failed at {target}; inspect the destination"
                ) from exc
        return target

    def memory_usage(self) -> dict[str, int]:
        with self.serialized():
            return {
                "block_cache_bytes": self._cache.get_usage(),
                "write_buffer_bytes": self._buffers.get_usage(),
            }

    def stats(self) -> dict[str, int | None]:
        with self.serialized():
            disk = 0
            for file in self.path.iterdir():
                if file.is_file():
                    with suppress(FileNotFoundError):
                        disk += file.stat().st_size
            return {
                "directory_bytes": disk,
                "estimated_keys": self._native().property_int_value("rocksdb.estimate-num-keys"),
                "sst_bytes": self._native().property_int_value("rocksdb.total-sst-files-size"),
                "pinned_cache_bytes": self._cache.get_pinned_usage(),
                **self.memory_usage(),
                "active_scans": self._scans,
            }

    def close(self) -> None:
        with self._lock:
            db = self._db
            if db is None:
                return
            if self._scans:
                raise StateError("Close RocksDB scan iterators before closing the owner")
            try:
                if not self.read_only:
                    db.flush_wal(True)
                    db.flush(True)
            finally:
                db.close()
                self._db = None
                self._release_owner()

    def __enter__(self) -> "RocksDBManager":
        return self

    def __exit__(
        self,
        _kind: type[BaseException] | None,
        _error: BaseException | None,
        _trace: TracebackType | None,
    ) -> None:
        self.close()


def _raw(value: Any) -> bytes | None:
    if value is None or isinstance(value, bytes):
        return value
    raise StateError("RocksDB returned data outside raw mode")
