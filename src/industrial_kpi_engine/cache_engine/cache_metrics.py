"""Process-local cache counters."""

from collections import Counter
from threading import Lock


class CacheMetrics:
    def __init__(self) -> None:
        self._counts: Counter[str] = Counter()
        self._lock = Lock()

    def add(self, metric: str, amount: int = 1) -> None:
        with self._lock:
            self._counts[metric] += amount

    def snapshot(self) -> dict[str, int | float]:
        with self._lock:
            output: dict[str, int | float] = {
                name: self._counts[name]
                for name in (
                    "hits",
                    "misses",
                    "invalidated",
                    "evicted",
                    "expired",
                    "reused_subqueries",
                    "materialization_ns",
                    "retrieval_ns",
                    "estimated_saved_ns",
                    "fallbacks",
                )
            }
            requests = self._counts["hits"] + self._counts["misses"]
            output["hit_percentage"] = 100 * self._counts["hits"] / requests if requests else 0.0
            return output
