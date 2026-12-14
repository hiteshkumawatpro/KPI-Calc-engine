"""Bounded, thread-safe LRU for compiled SQL structures."""

from collections import OrderedDict
from threading import Lock
from typing import Generic, TypeVar

Plan = TypeVar("Plan")


class PlanCache(Generic[Plan]):
    def __init__(self, capacity: int, max_bytes: int = 32 * 1024 * 1024) -> None:
        self._capacity = capacity
        self._max_bytes = max_bytes
        self._bytes = 0
        self._plans: OrderedDict[tuple[str, str], tuple[Plan, int]] = OrderedDict()
        self._lock = Lock()

    def get(self, key: tuple[str, str]) -> Plan | None:
        with self._lock:
            entry = self._plans.get(key)
            if entry is None:
                return None
            self._plans.move_to_end(key)
            return entry[0]

    def put(self, key: tuple[str, str], plan: Plan, weight: int) -> None:
        if weight > self._max_bytes:
            return
        with self._lock:
            if old := self._plans.pop(key, None):
                self._bytes -= old[1]
            self._plans[key] = (plan, weight)
            self._bytes += weight
            while len(self._plans) > self._capacity or self._bytes > self._max_bytes:
                _, (_, size) = self._plans.popitem(last=False)
                self._bytes -= size
