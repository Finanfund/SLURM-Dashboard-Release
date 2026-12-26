"""Narrow integration seams for the shared protocol layer.

The shared wire protocol is intentionally not imported here yet.  These
interfaces let the agent be exercised locally while that shared package is
implemented by its owning slice.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Protocol

from slurm_dashboard.shared.protocol import Cursor, EventRecord


class AuditSink(Protocol):
    def emit(self, kind: str, fields: Mapping[str, Any]) -> None:
        """Record a bounded local diagnostic/audit event."""


class WarmCheckpointSource(Protocol):
    def create_warm_checkpoint(self) -> bytes:
        """Return a self-contained checkpoint payload for the current live state."""


class WarmCheckpointRestorer(Protocol):
    def restore_warm_checkpoint(self, payload: bytes) -> None:
        """Restore a payload returned by ``create_warm_checkpoint``."""


class EventOutbox(Protocol):
    """Adapter seam for the shared immutable EventRecord/ACK protocol.

    The concrete node-local Outbox is owned by the persistence slice.  This
    agent only depends on its byte accounting and append operation, while the
    shared protocol remains the single source of cursor identity and batch
    encoding rules.
    """

    def pending_bytes(self) -> int:
        """Return bytes not yet durably acknowledged by Windows."""

    def append(self, event: EventRecord) -> None:
        """Append one ordered local event without granting deletion authority."""

    def durable_cursor(self) -> Cursor | None:
        """Return the Windows-durable cursor; received ACKs never advance it."""
