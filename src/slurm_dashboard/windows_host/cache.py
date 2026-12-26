"""A byte-bounded LRU cache with explicit high and low watermarks."""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Hashable
from dataclasses import dataclass
from typing import Generic, TypeVar

K = TypeVar("K", bound=Hashable)
V = TypeVar("V")


@dataclass(frozen=True, slots=True)
class CacheStats:
    entries: int
    bytes: int
    high_watermark_bytes: int
    low_watermark_bytes: int


class ByteLRUCache(Generic[K, V]):
    """LRU whose capacity is the caller-provided byte weight, not entry count."""

    def __init__(self, *, high_watermark_bytes: int, low_watermark_bytes: int) -> None:
        if high_watermark_bytes <= 0:
            raise ValueError("high watermark must be positive")
        if not 0 <= low_watermark_bytes <= high_watermark_bytes:
            raise ValueError("low watermark must be between zero and high watermark")
        self._high = high_watermark_bytes
        self._low = low_watermark_bytes
        self._entries: OrderedDict[K, tuple[V, int]] = OrderedDict()
        self._bytes = 0

    def get(self, key: K) -> V | None:
        item = self._entries.get(key)
        if item is None:
            return None
        self._entries.move_to_end(key)
        return item[0]

    def put(self, key: K, value: V, *, weight_bytes: int) -> bool:
        """Insert a value and evict least-recently-used entries when required.

        An individual value larger than the high watermark is never retained;
        this prevents a single response from violating the RAM bound.
        """
        if weight_bytes < 0:
            raise ValueError("weight must not be negative")
        if weight_bytes > self._high:
            self.remove(key)
            return False
        old = self._entries.pop(key, None)
        if old is not None:
            self._bytes -= old[1]
        self._entries[key] = (value, weight_bytes)
        self._bytes += weight_bytes
        if self._bytes > self._high:
            self._evict_to_low_watermark()
        return key in self._entries

    def remove(self, key: K) -> bool:
        old = self._entries.pop(key, None)
        if old is None:
            return False
        self._bytes -= old[1]
        return True

    def clear(self) -> int:
        entries = len(self._entries)
        self._entries.clear()
        self._bytes = 0
        return entries

    def stats(self) -> CacheStats:
        return CacheStats(
            entries=len(self._entries),
            bytes=self._bytes,
            high_watermark_bytes=self._high,
            low_watermark_bytes=self._low,
        )

    def _evict_to_low_watermark(self) -> None:
        while self._entries and self._bytes > self._low:
            _, (_, weight) = self._entries.popitem(last=False)
            self._bytes -= weight
