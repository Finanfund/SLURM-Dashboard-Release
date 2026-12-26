"""Bounded node-local structured debug and audit files."""

from __future__ import annotations

import json
import os
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any


def _fsync_parent(path: Path) -> None:
    if os.name == "nt":
        return
    try:
        descriptor = os.open(str(path.parent), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


class BoundedJsonlLog:
    """A JSONL file with a byte bound and no import-time I/O.

    Audit records remain best-effort local diagnostics.  Their authoritative
    copy is an ordered event only after a future shared-protocol Outbox makes
    it durable on Windows.
    """

    def __init__(self, path: Path, max_bytes: int) -> None:
        if max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        self._path = path
        self._max_bytes = max_bytes
        self._started = False

    @property
    def path(self) -> Path:
        return self._path

    def start(self) -> None:
        self._path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self._started = True

    def emit(self, kind: str, fields: Mapping[str, Any]) -> None:
        if not self._started:
            raise RuntimeError("bounded log has not been started")
        record = {"timestamp": time.time(), "kind": kind, "fields": dict(fields)}
        encoded = (
            json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
        ).encode("utf-8")
        if len(encoded) > self._max_bytes:
            raise ValueError("one log record exceeds the configured byte limit")
        previous = self._path.read_bytes() if self._path.exists() else b""
        retained = self._tail_complete_records(previous, self._max_bytes - len(encoded))
        temporary = self._path.with_suffix(self._path.suffix + ".partial")
        with temporary.open("wb") as handle:
            handle.write(retained)
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, self._path)
        _fsync_parent(self._path)

    @staticmethod
    def _tail_complete_records(data: bytes, max_bytes: int) -> bytes:
        if max_bytes <= 0:
            return b""
        tail = data[-max_bytes:]
        if len(tail) == len(data):
            return tail
        separator = tail.find(b"\n")
        return b"" if separator < 0 else tail[separator + 1 :]
