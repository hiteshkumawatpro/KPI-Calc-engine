"""Size-aware LRU shared by Python, Arrow and disk cache entries."""

from collections import OrderedDict
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from threading import RLock
from time import monotonic
from typing import Any

from industrial_kpi_engine.cache_engine.cache_key import CacheKey
from industrial_kpi_engine.cache_engine.cache_metrics import CacheMetrics
from industrial_kpi_engine.cache_engine.duckdb_cache import DiskArtifact


@dataclass(frozen=True, slots=True)
class CacheMetadata:
    key: CacheKey
    storage: str
    location: str | None
    data_type: str
    schema: str | None
    row_count: int | None
    memory_bytes: int
    disk_bytes: int
    created_at: datetime
    accessed_at: datetime
    execution_ns: int
    hits: int = 0
    valid: bool = True


@dataclass(slots=True)
class _Entry:
    metadata: CacheMetadata
    value: Any
    expires: float
    leases: int = 0


class MemoryCache:
    def __init__(self, max_entries: int, memory: int, disk: int, ttl: int, metrics: CacheMetrics):
        self._limits = max_entries, memory, disk
        self._ttl = ttl
        self._metrics = metrics
        self._entries: OrderedDict[str, _Entry] = OrderedDict()
        self._retired: dict[int, _Entry] = {}
        self._lock = RLock()
        self._memory = self._disk = 0
        self._closed = False

    @contextmanager
    def lease(
        self, key: CacheKey, *, count_miss: bool = True
    ) -> Iterator[tuple[CacheMetadata, Any] | None]:
        with self._lock:
            entry = self._entries.get(key.address)
            if entry is not None and entry.expires <= monotonic():
                self._retire(key.address, "expired")
                entry = None
            if entry is not None:
                entry.leases += 1
                entry.metadata = replace(
                    entry.metadata,
                    accessed_at=datetime.now(UTC),
                    hits=entry.metadata.hits + 1,
                )
                self._entries.move_to_end(key.address)
                self._metrics.add("hits")
                result = (entry.metadata, entry.value)
            else:
                if count_miss:
                    self._metrics.add("misses")
                result = None
        try:
            yield result
        finally:
            if entry is not None:
                with self._lock:
                    entry.leases -= 1
                    if not entry.metadata.valid and not entry.leases:
                        self._retired.pop(id(entry), None)
                        self._dispose(entry)

    def put(self, meta: CacheMetadata, value: Any) -> bool:
        with self._lock:
            self._expire()
            if self._closed or meta.key.address in self._entries:
                return False
            max_entries, memory, disk = self._limits
            if meta.memory_bytes > memory or meta.disk_bytes > disk:
                return False
            while (
                len(self._entries) + len(self._retired) >= max_entries
                or self._memory + meta.memory_bytes > memory
                or self._disk + meta.disk_bytes > disk
            ):
                victim = next(
                    (key for key, entry in self._entries.items() if not entry.leases), None
                )
                if victim is None:
                    return False
                self._retire(victim, "evicted")
            self._entries[meta.key.address] = _Entry(meta, value, monotonic() + self._ttl)
            self._memory += meta.memory_bytes
            self._disk += meta.disk_bytes
            return True

    def has(self, key: CacheKey) -> bool:
        with self._lock:
            self._expire()
            return key.address in self._entries

    def metadata(self, key: CacheKey) -> CacheMetadata | None:
        with self._lock:
            self._expire()
            entry = self._entries.get(key.address)
            return entry.metadata if entry is not None else None

    def disk_budget(self, expected: int = 0) -> int:
        with self._lock:
            self._expire()
            limit = self._limits[2]
            for address, entry in tuple(self._entries.items()):
                if limit - self._disk >= min(expected, limit):
                    break
                if entry.metadata.disk_bytes and not entry.leases:
                    self._retire(address, "evicted")
            return max(0, limit - self._disk)

    def predecessor(self, key: CacheKey) -> CacheKey | None:
        with self._lock:
            self._expire()
            candidates = [
                entry.metadata.key
                for entry in self._entries.values()
                if entry.metadata.key.logical == key.logical
                and entry.metadata.key.staging_version < key.staging_version
            ]
            return max(candidates, key=lambda old: old.staging_version) if candidates else None

    def promote(self, old: CacheKey, new: CacheKey) -> bool:
        with self._lock:
            self._expire()
            if new.address in self._entries:
                return True
            entry = self._entries.pop(old.address, None)
            if entry is None or entry.metadata.key != old:
                if entry is not None:
                    self._entries[old.address] = entry
                return False
            entry.metadata = replace(entry.metadata, key=new)
            self._entries[new.address] = entry
            return True

    def invalidate(self, predicate: Callable[[CacheKey], bool]) -> int:
        with self._lock:
            matches = [
                address for address, entry in self._entries.items() if predicate(entry.metadata.key)
            ]
            for address in matches:
                self._retire(address, "invalidated")
            return len(matches)

    def _expire(self) -> None:
        now = monotonic()
        for address in [key for key, entry in self._entries.items() if entry.expires <= now]:
            self._retire(address, "expired")

    def _retire(self, address: str, reason: str) -> None:
        entry = self._entries.pop(address)
        entry.metadata = replace(entry.metadata, valid=False)
        self._metrics.add(reason)
        if entry.leases:
            self._retired[id(entry)] = entry
        else:
            self._dispose(entry)

    def _dispose(self, entry: _Entry) -> None:
        self._memory -= entry.metadata.memory_bytes
        if isinstance(entry.value, DiskArtifact):
            try:
                entry.value.remove()
            except OSError:
                # Retain the bytes in accounting until the scratch directory is cleaned.
                return
        self._disk -= entry.metadata.disk_bytes

    def usage(self) -> dict[str, int]:
        with self._lock:
            self._expire()
            return {
                "entries": len(self._entries),
                "pinned_retired_entries": len(self._retired),
                "memory_bytes": self._memory,
                "disk_bytes": self._disk,
            }

    def close(self) -> bool:
        with self._lock:
            self._closed = True
            self.invalidate(lambda _: True)
            return not self._retired
