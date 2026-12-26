"""Memory-first metadata cache with low-frequency crash-safe checkpoints."""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import os
import threading
import time
from collections import OrderedDict
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, Hashable

SCHEMA_VERSION = 1


@dataclass(frozen=True)
class CacheHit:
    value: Any
    created_at: float
    restored: bool
    stale: bool


@dataclass
class _Entry:
    value: Any
    created_at: float
    restored: bool
    weight: int


def _json_bytes(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")


def normalize_cache_path(path: str) -> str:
    """Return one OS-canonical key without resolving or touching the filesystem."""
    return os.path.normcase(os.path.abspath(path))


def cache_path_within(path: str, root: str) -> bool:
    return path == root or path.startswith(root.rstrip(os.sep) + os.sep)


def cache_paths_related(left: str, right: str) -> bool:
    return not left or not right or cache_path_within(left, right) or cache_path_within(right, left)


def _readonly_copy(value: Any) -> Any:
    value = deepcopy(value)

    def visit(item):
        if isinstance(item, dict):
            for key in ("allow_write", "can_edit", "can_mutate", "can_write"):
                if key in item:
                    item[key] = False
            item["restored"] = True
            for child in item.values():
                visit(child)
        elif isinstance(item, list):
            for child in item:
                visit(child)

    visit(value)
    return value


class FileMetadataCache:
    def __init__(
        self,
        checkpoint_path: str | Path,
        *,
        max_entries: int = 2048,
        max_bytes: int = 512 * 1024 * 1024,
        ttl_seconds: float = 15.0,
        restored_max_age_seconds: float = 24 * 3600,
        clock: Callable[[], float] = time.time,
    ):
        self.path = Path(checkpoint_path)
        self.previous_path = self.path.with_name(self.path.name + ".prev")
        self.max_entries = max(1, int(max_entries))
        self.max_bytes = max(1024, int(max_bytes))
        self.ttl_seconds = max(0.0, float(ttl_seconds))
        self.restored_max_age_seconds = max(0.0, float(restored_max_age_seconds))
        self.clock = clock
        self._entries: OrderedDict[Hashable, _Entry] = OrderedDict()
        self.total_bytes = 0
        self.dirty = False
        self.generation = 0
        self._lock = threading.RLock()

    @staticmethod
    def _serialize_key(key: Hashable) -> list:
        if isinstance(key, tuple):
            return list(key)
        return [key]

    @staticmethod
    def _deserialize_key(key: list) -> tuple:
        return tuple(key)

    def _weight(self, key: Hashable, value: Any) -> int:
        return len(_json_bytes({"key": self._serialize_key(key), "value": value}))

    def set(self, key: Hashable, value: Any, *, created_at: float | None = None, restored: bool = False) -> bool:
        copied = deepcopy(value)
        weight = self._weight(key, copied)
        if weight > self.max_bytes:
            return False
        with self._lock:
            previous = self._entries.pop(key, None)
            if previous:
                self.total_bytes -= previous.weight
            self._entries[key] = _Entry(copied, self.clock() if created_at is None else created_at, restored, weight)
            self.total_bytes += weight
            while len(self._entries) > self.max_entries or self.total_bytes > self.max_bytes:
                _, evicted = self._entries.popitem(last=False)
                self.total_bytes -= evicted.weight
            if not restored:
                self.dirty = True
        return True

    def get(self, key: Hashable, *, allow_stale: bool = False) -> CacheHit | None:
        with self._lock:
            entry = self._entries.get(key)
            if not entry:
                return None
            age = max(0.0, self.clock() - entry.created_at)
            stale = entry.restored or age > self.ttl_seconds
            if stale and not allow_stale:
                return None
            self._entries.move_to_end(key)
            return CacheHit(deepcopy(entry.value), entry.created_at, entry.restored, stale)

    def invalidate(self, target: str | None, path: str = "", *, kind: str | None = None) -> int:
        path = normalize_cache_path(path) if path else ""
        removed = 0
        with self._lock:
            for key in list(self._entries):
                parts = self._serialize_key(key)
                if not parts or (target is not None and parts[0] != target):
                    continue
                if kind is not None and (len(parts) < 3 or parts[2] != kind):
                    continue
                cached_path = normalize_cache_path(str(parts[1])) if len(parts) > 1 else ""
                if cache_paths_related(path, cached_path):
                    entry = self._entries.pop(key)
                    self.total_bytes -= entry.weight
                    removed += 1
            if removed:
                self.dirty = True
        return removed

    def clear(self) -> int:
        with self._lock:
            count = len(self._entries)
            self._entries.clear()
            self.total_bytes = 0
            self.dirty = True
            return count

    def _checkpoint_document(self) -> dict:
        with self._lock:
            entries = [
                {
                    "key": self._serialize_key(key),
                    "created_at": entry.created_at,
                    "value": entry.value,
                }
                for key, entry in self._entries.items()
                if not entry.restored or self.clock() - entry.created_at <= self.restored_max_age_seconds
            ]
            payload = {
                "schema": SCHEMA_VERSION,
                "generation": self.generation + 1,
                "created_at": self.clock(),
                "entries": entries,
            }
        checksum = hashlib.sha256(_json_bytes(payload)).hexdigest()
        return {**payload, "checksum": checksum}

    def checkpoint(self, *, force: bool = False) -> bool:
        with self._lock:
            if not force and not self.dirty:
                return False
        document = self._checkpoint_document()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(f".{self.path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
        try:
            with open(tmp, "wb") as raw:
                os.chmod(tmp, 0o600)
                with gzip.GzipFile(fileobj=raw, mode="wb", compresslevel=5, mtime=0) as zipped:
                    zipped.write(_json_bytes(document))
                raw.flush()
                os.fsync(raw.fileno())
            if self.path.exists():
                os.replace(self.path, self.previous_path)
            os.replace(tmp, self.path)
            try:
                directory_fd = os.open(str(self.path.parent), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            except OSError:
                pass
            with self._lock:
                self.generation = int(document["generation"])
                self.dirty = False
            return True
        finally:
            try:
                tmp.unlink()
            except FileNotFoundError:
                pass

    def _read_document(self, path: Path) -> dict:
        with gzip.open(path, "rb") as handle:
            document = json.loads(handle.read().decode("utf-8"))
        checksum = document.pop("checksum", "")
        if document.get("schema") != SCHEMA_VERSION:
            raise ValueError("unsupported checkpoint schema")
        expected = hashlib.sha256(_json_bytes(document)).hexdigest()
        if checksum != expected:
            raise ValueError("checkpoint checksum mismatch")
        return document

    def load(self) -> int:
        document = None
        for candidate in (self.path, self.previous_path):
            try:
                document = self._read_document(candidate)
                break
            except (FileNotFoundError, OSError, ValueError, json.JSONDecodeError, gzip.BadGzipFile):
                continue
        if document is None:
            return 0
        now = self.clock()
        loaded = 0
        with self._lock:
            self._entries.clear()
            self.total_bytes = 0
            self.generation = int(document.get("generation", 0))
            for raw in document.get("entries", []):
                try:
                    created_at = float(raw["created_at"])
                    if now - created_at > self.restored_max_age_seconds:
                        continue
                    key = self._deserialize_key(raw["key"])
                    value = _readonly_copy(raw["value"])
                    if self.set(key, value, created_at=created_at, restored=True):
                        loaded += 1
                except (KeyError, TypeError, ValueError):
                    continue
            self.dirty = False
        return loaded

    def stats(self) -> dict:
        with self._lock:
            return {
                "entries": len(self._entries),
                "bytes": self.total_bytes,
                "max_entries": self.max_entries,
                "max_bytes": self.max_bytes,
                "dirty": self.dirty,
                "generation": self.generation,
            }


class AsyncSingleFlight:
    def __init__(self):
        self._tasks: dict[Hashable, asyncio.Task] = {}
        self._lock = None
        self._loop = None

    def _active_lock(self):
        loop = asyncio.get_running_loop()
        if self._lock is None or self._loop is not loop:
            self._lock = asyncio.Lock()
            self._loop = loop
            self._tasks = {}
        return self._lock

    async def run(self, key: Hashable, loader: Callable[[], Awaitable[Any]]) -> Any:
        lock = self._active_lock()
        async with lock:
            task = self._tasks.get(key)
            if task is None:
                task = asyncio.create_task(loader())
                self._tasks[key] = task
        try:
            return await asyncio.shield(task)
        finally:
            if task.done():
                async with lock:
                    if self._tasks.get(key) is task:
                        self._tasks.pop(key, None)
