"""SQLite-WAL catalog backed by atomically published immutable segments."""

from __future__ import annotations

import os
import re
import sqlite3
import threading
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from hashlib import sha256
from pathlib import Path
from time import time_ns
from typing import BinaryIO, cast

from slurm_dashboard.shared.protocol import (
    BatchEnvelope,
    Cursor,
    DurableAck,
    EventRecord,
    PayloadIntegrityError,
    ProtocolError,
    ReceivedAck,
    canonical_pack,
    durable_ack,
    received_ack,
)

_SEGMENT_MAGIC = b"SLRSEG01"
_SEGMENT_HEADER_SIZE = len(_SEGMENT_MAGIC) + 8
_EPOCH_FILE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_UINT64_MAX = (1 << 64) - 1
_SCHEMA_VERSION = 3


class PersistenceError(RuntimeError):
    """Base error for local durable storage failures."""


class StoreHaltedError(PersistenceError):
    """Catalog recovery found a condition that makes cursor advancement unsafe."""


class CatalogCorruptionError(StoreHaltedError):
    """A catalog row cannot be reproduced from its immutable segment."""


class GapError(PersistenceError):
    """A batch is ahead of the durable cursor and cannot be committed yet."""


class EpochMismatchError(PersistenceError):
    """A different epoch was offered without a valid explicit transition."""


class OverlapError(PersistenceError):
    """A replay overlaps durable history but its canonical records conflict."""


class PublishOutcome(StrEnum):
    PERSISTED = "persisted"
    PARTIAL_REPLAY = "partial_replay"
    DUPLICATE = "duplicate"


@dataclass(frozen=True, slots=True)
class ReceivedBatch:
    """A validated batch and the ACK that may be emitted before persistence."""

    batch: BatchEnvelope
    ack: ReceivedAck
    wire_bytes: int


@dataclass(frozen=True, slots=True)
class DurabilityResult:
    """The durable ACK and publication result for one received envelope."""

    ack: DurableAck
    outcome: PublishOutcome


@dataclass(frozen=True, slots=True)
class IngestResult:
    received: ReceivedAck
    durable: DurableAck
    outcome: PublishOutcome


@dataclass(frozen=True, slots=True)
class GapMarker:
    dataset_id: str
    stream_epoch: str
    first_sequence: int
    last_sequence: int
    tail_batch_sha256: str
    decision_id: str
    reason: str
    first_occurred_at_ns: int
    last_occurred_at_ns: int
    created_at_ns: int

    @property
    def first_cursor(self) -> Cursor:
        return Cursor(self.dataset_id, self.stream_epoch, self.first_sequence)

    @property
    def last_cursor(self) -> Cursor:
        return Cursor(self.dataset_id, self.stream_epoch, self.last_sequence)

    def to_wire(self) -> dict[str, object]:
        return {
            "dataset_id": self.dataset_id,
            "stream_epoch": self.stream_epoch,
            "first_sequence": self.first_sequence,
            "last_sequence": self.last_sequence,
            "tail_batch_sha256": self.tail_batch_sha256,
            "decision_id": self.decision_id,
            "reason": self.reason,
            "first_occurred_at_ns": self.first_occurred_at_ns,
            "last_occurred_at_ns": self.last_occurred_at_ns,
            "created_at_ns": self.created_at_ns,
        }


@dataclass(frozen=True, slots=True)
class ReconciliationReport:
    removed_partials: int = 0
    registered_orphans: int = 0
    quarantined_orphans: int = 0
    halted_reason: str | None = None


@dataclass(frozen=True, slots=True)
class _Admission:
    storage_batch: BatchEnvelope | None
    outcome: PublishOutcome


@dataclass(frozen=True, slots=True)
class _EpochEntry:
    stream_epoch: str
    predecessor_stream_epoch: str | None
    predecessor_sequence: int | None
    durable_reason: str | None


@dataclass(frozen=True, slots=True)
class _CatalogSegment:
    first_sequence: int
    last_sequence: int


FaultHook = Callable[[str, BatchEnvelope], None]


def _u64_to_blob(value: int) -> bytes:
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= _UINT64_MAX:
        raise ValueError("value must be an unsigned 64-bit integer")
    return value.to_bytes(8, "big")


def _blob_to_u64(value: object, field_name: str) -> int:
    if isinstance(value, memoryview):
        raw = value.tobytes()
    elif isinstance(value, bytearray):
        raw = bytes(value)
    elif isinstance(value, bytes):
        raw = value
    else:
        raise CatalogCorruptionError(f"{field_name} is not an 8-byte uint64 BLOB")
    if len(raw) != 8:
        raise CatalogCorruptionError(f"{field_name} is not an 8-byte uint64 BLOB")
    return int.from_bytes(raw, "big")


class SegmentStore:
    """One local authority for immutable event segments.

    Construction and import are side-effect free. Call :meth:`open` (or use a
    context manager) to create the storage root, open SQLite, and reconcile a
    previous interrupted publication.
    """

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.segments_dir = self.root / "segments"
        self.quarantine_dir = self.root / "quarantine"
        self.catalog_path = self.root / "catalog.sqlite3"
        self._connection: sqlite3.Connection | None = None
        self._lock = threading.RLock()
        self._halt_reason: str | None = None
        self._last_reconciliation = ReconciliationReport()

    def __enter__(self) -> SegmentStore:
        return self.open()

    def __exit__(self, _exc_type: object, _exc: object, _traceback: object) -> None:
        self.close()

    @property
    def is_open(self) -> bool:
        return self._connection is not None

    @property
    def halt_reason(self) -> str | None:
        return self._halt_reason

    @property
    def last_reconciliation(self) -> ReconciliationReport:
        return self._last_reconciliation

    def open(self) -> SegmentStore:
        """Open the catalog with WAL durability and reconcile interrupted work."""

        with self._lock:
            if self._connection is not None:
                return self
            self.root.mkdir(parents=True, exist_ok=True)
            self.segments_dir.mkdir(exist_ok=True)
            self.quarantine_dir.mkdir(exist_ok=True)
            connection = sqlite3.connect(
                self.catalog_path,
                isolation_level=None,
                check_same_thread=False,
            )
            connection.row_factory = sqlite3.Row
            self._connection = connection
            try:
                connection.execute("PRAGMA journal_mode=WAL")
                connection.execute("PRAGMA synchronous=FULL")
                connection.execute("PRAGMA foreign_keys=ON")
                self._create_or_migrate_schema()
                self._halt_reason = self._load_halt_reason()
                self._last_reconciliation = self.reconcile()
            except BaseException:
                connection.close()
                self._connection = None
                raise
            return self

    def close(self) -> None:
        with self._lock:
            if self._connection is not None:
                self._connection.close()
                self._connection = None

    def _connection_or_raise(self) -> sqlite3.Connection:
        if self._connection is None:
            raise RuntimeError("SegmentStore is not open; call open() first")
        return self._connection

    def _create_or_migrate_schema(self) -> None:
        connection = self._connection_or_raise()
        version_row = connection.execute("PRAGMA user_version").fetchone()
        version = int(version_row[0]) if version_row is not None else 0
        if version not in (0, 2, _SCHEMA_VERSION):
            raise PersistenceError(
                f"unsupported persistence schema {version}; expected 0, 2, or {_SCHEMA_VERSION}"
            )

        column_type = self._column_type("catalog_segments", "first_sequence")
        if version == 0 and column_type == "INTEGER":
            self._migrate_uncommitted_integer_schema()
            return
        if column_type not in (None, "BLOB"):
            raise PersistenceError(f"unsupported catalog first_sequence type {column_type!r}")

        self._create_schema_objects()
        connection.execute(f"PRAGMA user_version={_SCHEMA_VERSION}")

    def _column_type(self, table: str, column: str) -> str | None:
        connection = self._connection_or_raise()
        table_exists = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
            (table,),
        ).fetchone()
        if table_exists is None:
            return None
        for row in connection.execute(f"PRAGMA table_info({table})"):
            if row["name"] == column:
                return cast(str, row["type"]).upper()
        return None

    def _create_schema_objects(self) -> None:
        connection = self._connection_or_raise()
        statements = (
            """
            CREATE TABLE IF NOT EXISTS catalog_segments (
                dataset_id TEXT NOT NULL,
                stream_epoch TEXT NOT NULL,
                first_sequence BLOB NOT NULL
                    CHECK(typeof(first_sequence) = 'blob' AND length(first_sequence) = 8),
                last_sequence BLOB NOT NULL
                    CHECK(typeof(last_sequence) = 'blob' AND length(last_sequence) = 8),
                payload_sha256 TEXT NOT NULL,
                filename TEXT NOT NULL UNIQUE,
                created_at_ns BLOB NOT NULL
                    CHECK(typeof(created_at_ns) = 'blob' AND length(created_at_ns) = 8),
                PRIMARY KEY (dataset_id, stream_epoch, first_sequence)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS epoch_chain (
                dataset_id TEXT NOT NULL,
                stream_epoch TEXT NOT NULL,
                predecessor_stream_epoch TEXT,
                predecessor_sequence BLOB,
                durable_reason TEXT,
                PRIMARY KEY (dataset_id, stream_epoch),
                CHECK (
                    (
                        predecessor_stream_epoch IS NULL
                        AND predecessor_sequence IS NULL
                        AND durable_reason IS NULL
                    )
                    OR
                    (
                        predecessor_stream_epoch IS NOT NULL
                        AND predecessor_sequence IS NOT NULL
                        AND typeof(predecessor_sequence) = 'blob'
                        AND length(predecessor_sequence) = 8
                        AND durable_reason IS NOT NULL
                        AND length(trim(durable_reason)) > 0
                    )
                )
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS durable_cursors (
                dataset_id TEXT PRIMARY KEY,
                stream_epoch TEXT NOT NULL,
                sequence BLOB NOT NULL
                    CHECK(typeof(sequence) = 'blob' AND length(sequence) = 8)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS gap_markers (
                dataset_id TEXT NOT NULL,
                stream_epoch TEXT NOT NULL,
                first_sequence BLOB NOT NULL
                    CHECK(typeof(first_sequence) = 'blob' AND length(first_sequence) = 8),
                last_sequence BLOB NOT NULL
                    CHECK(typeof(last_sequence) = 'blob' AND length(last_sequence) = 8),
                tail_batch_sha256 TEXT NOT NULL
                    CHECK(length(tail_batch_sha256) = 64),
                decision_id TEXT NOT NULL UNIQUE
                    CHECK(length(decision_id) = 64),
                reason TEXT NOT NULL CHECK(length(trim(reason)) > 0),
                first_occurred_at_ns BLOB NOT NULL
                    CHECK(typeof(first_occurred_at_ns) = 'blob'
                          AND length(first_occurred_at_ns) = 8),
                last_occurred_at_ns BLOB NOT NULL
                    CHECK(typeof(last_occurred_at_ns) = 'blob'
                          AND length(last_occurred_at_ns) = 8),
                created_at_ns BLOB NOT NULL
                    CHECK(typeof(created_at_ns) = 'blob' AND length(created_at_ns) = 8),
                PRIMARY KEY (dataset_id, stream_epoch, first_sequence)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS store_state (
                singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                halted_reason TEXT
            )
            """,
            """
            INSERT OR IGNORE INTO store_state(singleton, halted_reason)
            VALUES (1, NULL)
            """,
        )
        for statement in statements:
            connection.execute(statement)

    def _migrate_uncommitted_integer_schema(self) -> None:
        """Preserve the pre-review, never-released integer catalog as BLOB u64."""

        connection = self._connection_or_raise()
        old_segments = list(
            connection.execute(
                """
                SELECT dataset_id, stream_epoch, first_sequence, last_sequence,
                       payload_sha256, filename, created_at_ns
                FROM catalog_segments
                """
            )
        )
        old_cursors = list(
            connection.execute("SELECT dataset_id, stream_epoch, sequence FROM durable_cursors")
        )
        try:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute("ALTER TABLE catalog_segments RENAME TO catalog_segments_integer")
            connection.execute("ALTER TABLE durable_cursors RENAME TO durable_cursors_integer")
            self._create_schema_objects()
            epochs: set[tuple[str, str]] = set()
            for row in old_segments:
                dataset_id = cast(str, row["dataset_id"])
                stream_epoch = cast(str, row["stream_epoch"])
                epochs.add((dataset_id, stream_epoch))
                connection.execute(
                    """
                    INSERT INTO catalog_segments(
                        dataset_id, stream_epoch, first_sequence, last_sequence,
                        payload_sha256, filename, created_at_ns
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        dataset_id,
                        stream_epoch,
                        _u64_to_blob(int(row["first_sequence"])),
                        _u64_to_blob(int(row["last_sequence"])),
                        row["payload_sha256"],
                        row["filename"],
                        _u64_to_blob(int(row["created_at_ns"])),
                    ),
                )
            for dataset_id, stream_epoch in epochs:
                connection.execute(
                    """
                    INSERT INTO epoch_chain(
                        dataset_id, stream_epoch, predecessor_stream_epoch,
                        predecessor_sequence, durable_reason
                    ) VALUES (?, ?, NULL, NULL, NULL)
                    """,
                    (dataset_id, stream_epoch),
                )
            for row in old_cursors:
                connection.execute(
                    """
                    INSERT INTO durable_cursors(dataset_id, stream_epoch, sequence)
                    VALUES (?, ?, ?)
                    """,
                    (
                        row["dataset_id"],
                        row["stream_epoch"],
                        _u64_to_blob(int(row["sequence"])),
                    ),
                )
            connection.execute("DROP TABLE catalog_segments_integer")
            connection.execute("DROP TABLE durable_cursors_integer")
            connection.execute(f"PRAGMA user_version={_SCHEMA_VERSION}")
            connection.execute("COMMIT")
        except BaseException:
            if connection.in_transaction:
                connection.execute("ROLLBACK")
            raise

    def _load_halt_reason(self) -> str | None:
        row = (
            self._connection_or_raise()
            .execute("SELECT halted_reason FROM store_state WHERE singleton = 1")
            .fetchone()
        )
        return None if row is None else cast(str | None, row["halted_reason"])

    def _set_halted(self, reason: str) -> None:
        self._halt_reason = reason
        self._connection_or_raise().execute(
            "UPDATE store_state SET halted_reason = ? WHERE singleton = 1",
            (reason,),
        )

    def _ensure_writable(self) -> None:
        self._connection_or_raise()
        if self._halt_reason is not None:
            raise StoreHaltedError(self._halt_reason)

    @staticmethod
    def _segment_bytes(batch: BatchEnvelope) -> bytes:
        wire = batch.to_wire()
        return _SEGMENT_MAGIC + len(wire).to_bytes(8, "big") + wire

    @staticmethod
    def _read_segment(path: Path) -> BatchEnvelope:
        try:
            raw = path.read_bytes()
        except OSError as exc:
            raise CatalogCorruptionError(f"cannot read segment {path.name}: {exc}") from exc
        if len(raw) < _SEGMENT_HEADER_SIZE or not raw.startswith(_SEGMENT_MAGIC):
            raise CatalogCorruptionError(f"segment {path.name} has an invalid header")
        declared_length = int.from_bytes(
            raw[len(_SEGMENT_MAGIC) : _SEGMENT_HEADER_SIZE],
            "big",
        )
        wire = raw[_SEGMENT_HEADER_SIZE:]
        if declared_length != len(wire):
            raise CatalogCorruptionError(f"segment {path.name} is truncated or has trailing data")
        try:
            return BatchEnvelope.from_wire(wire)
        except (ProtocolError, PayloadIntegrityError) as exc:
            raise CatalogCorruptionError(f"segment {path.name} is corrupt: {exc}") from exc

    @staticmethod
    def _fsync_file(file_handle: BinaryIO) -> None:
        file_handle.flush()
        os.fsync(file_handle.fileno())

    def _fsync_directory(self) -> None:
        """Best-effort directory fsync; Windows does not expose it consistently."""

        try:
            descriptor = os.open(self.segments_dir, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(descriptor)
        except OSError:
            pass
        finally:
            os.close(descriptor)

    @staticmethod
    def _filename(batch: BatchEnvelope) -> str:
        if _EPOCH_FILE_RE.fullmatch(batch.stream_epoch):
            epoch_component = batch.stream_epoch
        else:
            epoch_component = "epoch-" + sha256(batch.stream_epoch.encode("utf-8")).hexdigest()[:16]
        return (
            f"{epoch_component}-{batch.first_sequence}-{batch.last_sequence}-"
            f"{batch.payload_sha256[:16]}.segment"
        )

    def _cursor_row(self, dataset_id: str) -> sqlite3.Row | None:
        return cast(
            sqlite3.Row | None,
            self._connection_or_raise()
            .execute(
                """
                SELECT dataset_id, stream_epoch, sequence
                FROM durable_cursors WHERE dataset_id = ?
                """,
                (dataset_id,),
            )
            .fetchone(),
        )

    def _cursor_from_row(self, row: sqlite3.Row) -> Cursor:
        return Cursor(
            dataset_id=cast(str, row["dataset_id"]),
            stream_epoch=cast(str, row["stream_epoch"]),
            sequence=_blob_to_u64(row["sequence"], "durable cursor sequence"),
        )

    def durable_cursor(self, dataset_id: str) -> Cursor | None:
        """Return an exactly reproducible durable cursor, never a received cursor."""

        with self._lock:
            self._ensure_writable()
            row = self._cursor_row(dataset_id)
            return None if row is None else self._cursor_from_row(row)

    def iter_durable_records(self, dataset_id: str | None = None) -> Iterator[EventRecord]:
        """Stream catalogued records once in publication order for local projections."""

        yield from self.iter_durable_records_after({}, dataset_id=dataset_id)

    def iter_durable_records_after(
        self,
        applied: Mapping[tuple[str, str], int],
        *,
        dataset_id: str | None = None,
    ) -> Iterator[EventRecord]:
        """Skip fully projected immutable segments before reading their payloads."""

        lower_bounds = dict(applied)
        with self._lock:
            self._ensure_writable()
            query = """
                SELECT dataset_id, stream_epoch, first_sequence, last_sequence,
                       payload_sha256, filename, created_at_ns
                FROM catalog_segments
            """
            parameters: tuple[object, ...] = ()
            if dataset_id is not None:
                query += " WHERE dataset_id = ?"
                parameters = (dataset_id,)
            query += " ORDER BY rowid"
            for row in self._connection_or_raise().execute(query, parameters):
                stream = (cast(str, row["dataset_id"]), cast(str, row["stream_epoch"]))
                last_sequence = _blob_to_u64(
                    row["last_sequence"],
                    f"{row['filename']} last_sequence",
                )
                if last_sequence <= lower_bounds.get(stream, -1):
                    continue
                yield from self._read_catalogued_batch(row).records

    def receive(self, wire: bytes) -> ReceivedBatch:
        """Validate wire bytes and expose the received ACK before any persistence."""

        batch = BatchEnvelope.from_wire(wire)
        return ReceivedBatch(batch=batch, ack=received_ack(batch), wire_bytes=len(wire))

    def make_durable(
        self,
        received: ReceivedBatch,
        *,
        fault_hook: FaultHook | None = None,
    ) -> DurabilityResult:
        """Publish one received envelope and return its original-envelope ACK."""

        outcome = self.persist(received.batch, fault_hook=fault_hook)
        return DurabilityResult(
            ack=durable_ack(received.batch),
            outcome=outcome,
        )

    def make_durable_group(
        self,
        received_batches: Sequence[ReceivedBatch],
        *,
        fault_hook: FaultHook | None = None,
    ) -> DurabilityResult:
        """Persist contiguous source envelopes as one immutable local segment."""

        batches = tuple(item.batch for item in received_batches)
        if not batches:
            raise ValueError("a durability group must contain at least one received batch")
        if len(batches) == 1:
            return self.make_durable(received_batches[0], fault_hook=fault_hook)
        first = batches[0]
        expected = first.first_sequence
        records: list[EventRecord] = []
        for batch in batches:
            if (
                batch.dataset_id != first.dataset_id
                or batch.stream_epoch != first.stream_epoch
                or batch.release_sha256 != first.release_sha256
                or batch.producer_instance_id != first.producer_instance_id
                or batch.protocol_version != first.protocol_version
                or batch.schema_version != first.schema_version
            ):
                raise ProtocolError("durability group source envelopes are incompatible")
            if batch.first_sequence != expected:
                raise GapError("durability group source envelopes are not contiguous")
            records.extend(batch.records)
            expected = batch.last_sequence + 1
        composite = BatchEnvelope.from_records(
            records,
            created_at_ns=first.created_at_ns,
            release_sha256=first.release_sha256,
            producer_instance_id=first.producer_instance_id,
        )
        outcome = self.persist(composite, fault_hook=fault_hook)
        return DurabilityResult(
            ack=durable_ack(batches[-1]),
            outcome=outcome,
        )

    def last_record_timestamp(self, cursor: Cursor) -> int:
        """Read only the last retained segment at or before a durable cursor."""

        with self._lock:
            self._ensure_writable()
            row = self._connection_or_raise().execute(
                """
                SELECT dataset_id, stream_epoch, first_sequence, last_sequence,
                       payload_sha256, filename, created_at_ns
                FROM catalog_segments
                WHERE dataset_id = ? AND stream_epoch = ? AND last_sequence <= ?
                ORDER BY last_sequence DESC LIMIT 1
                """,
                (cursor.dataset_id, cursor.stream_epoch, _u64_to_blob(cursor.sequence)),
            ).fetchone()
            if row is None:
                raise GapError("no retained record precedes the rollback gap")
            batch = self._read_catalogued_batch(row)
            return batch.records[-1].occurred_at_ns

    def record_gap(
        self,
        *,
        first_cursor: Cursor,
        last_cursor: Cursor,
        tail_batch_sha256: str,
        decision_id: str,
        reason: str,
        first_occurred_at_ns: int,
        last_occurred_at_ns: int,
        created_at_ns: int | None = None,
    ) -> GapMarker:
        """Atomically persist an explicit missing-range marker and advance the cursor."""

        if (
            first_cursor.dataset_id != last_cursor.dataset_id
            or first_cursor.stream_epoch != last_cursor.stream_epoch
            or last_cursor.sequence < first_cursor.sequence
        ):
            raise GapError("gap cursors must be ordered in one dataset and epoch")
        if not re.fullmatch(r"[0-9a-f]{64}", tail_batch_sha256):
            raise ValueError("tail_batch_sha256 must be a lower-case SHA-256")
        if not re.fullmatch(r"[0-9a-f]{64}", decision_id):
            raise ValueError("decision_id must be a lower-case SHA-256")
        if not reason.strip():
            raise ValueError("gap reason must contain non-whitespace text")
        if (
            first_occurred_at_ns < 0
            or last_occurred_at_ns < first_occurred_at_ns
            or last_occurred_at_ns > _UINT64_MAX
        ):
            raise ValueError("gap occurrence timestamps are invalid")
        marker = GapMarker(
            dataset_id=first_cursor.dataset_id,
            stream_epoch=first_cursor.stream_epoch,
            first_sequence=first_cursor.sequence,
            last_sequence=last_cursor.sequence,
            tail_batch_sha256=tail_batch_sha256,
            decision_id=decision_id,
            reason=reason.strip(),
            first_occurred_at_ns=first_occurred_at_ns,
            last_occurred_at_ns=last_occurred_at_ns,
            created_at_ns=time_ns() if created_at_ns is None else created_at_ns,
        )
        _u64_to_blob(marker.created_at_ns)

        with self._lock:
            self._ensure_writable()
            connection = self._connection_or_raise()
            existing = self._gap_by_decision(decision_id)
            if existing is not None:
                if existing.to_wire() | {"created_at_ns": marker.created_at_ns} != marker.to_wire():
                    raise GapError("decision_id already belongs to a different gap marker")
                return existing
            try:
                connection.execute("BEGIN IMMEDIATE")
                row = self._cursor_row(first_cursor.dataset_id)
                if row is None:
                    raise GapError("an initial stream must persist at least one record")
                durable = self._cursor_from_row(row)
                if (
                    durable.stream_epoch != first_cursor.stream_epoch
                    or durable.sequence == _UINT64_MAX
                    or first_cursor.sequence != durable.sequence + 1
                ):
                    raise GapError("gap must begin exactly after the durable cursor")
                connection.execute(
                    """
                    INSERT INTO gap_markers(
                        dataset_id, stream_epoch, first_sequence, last_sequence,
                        tail_batch_sha256, decision_id, reason,
                        first_occurred_at_ns, last_occurred_at_ns, created_at_ns
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        marker.dataset_id,
                        marker.stream_epoch,
                        _u64_to_blob(marker.first_sequence),
                        _u64_to_blob(marker.last_sequence),
                        marker.tail_batch_sha256,
                        marker.decision_id,
                        marker.reason,
                        _u64_to_blob(marker.first_occurred_at_ns),
                        _u64_to_blob(marker.last_occurred_at_ns),
                        _u64_to_blob(marker.created_at_ns),
                    ),
                )
                connection.execute(
                    """
                    UPDATE durable_cursors
                    SET sequence = ?
                    WHERE dataset_id = ? AND stream_epoch = ?
                    """,
                    (
                        _u64_to_blob(marker.last_sequence),
                        marker.dataset_id,
                        marker.stream_epoch,
                    ),
                )
                connection.execute("COMMIT")
            except BaseException:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise
        return marker

    def gap_markers(self, dataset_id: str | None = None) -> tuple[GapMarker, ...]:
        with self._lock:
            self._ensure_writable()
            query = """
                SELECT dataset_id, stream_epoch, first_sequence, last_sequence,
                       tail_batch_sha256, decision_id, reason,
                       first_occurred_at_ns, last_occurred_at_ns, created_at_ns
                FROM gap_markers
            """
            parameters: tuple[object, ...] = ()
            if dataset_id is not None:
                query += " WHERE dataset_id = ?"
                parameters = (dataset_id,)
            query += " ORDER BY dataset_id, stream_epoch, first_sequence"
            return tuple(
                self._gap_from_row(row)
                for row in self._connection_or_raise().execute(query, parameters)
            )

    def latest_gap(self, dataset_id: str) -> GapMarker | None:
        with self._lock:
            self._ensure_writable()
            row = self._connection_or_raise().execute(
                """
                SELECT dataset_id, stream_epoch, first_sequence, last_sequence,
                       tail_batch_sha256, decision_id, reason,
                       first_occurred_at_ns, last_occurred_at_ns, created_at_ns
                FROM gap_markers
                WHERE dataset_id = ?
                ORDER BY created_at_ns DESC
                LIMIT 1
                """,
                (dataset_id,),
            ).fetchone()
            return None if row is None else self._gap_from_row(row)

    def _gap_by_decision(self, decision_id: str) -> GapMarker | None:
        row = self._connection_or_raise().execute(
            """
            SELECT dataset_id, stream_epoch, first_sequence, last_sequence,
                   tail_batch_sha256, decision_id, reason,
                   first_occurred_at_ns, last_occurred_at_ns, created_at_ns
            FROM gap_markers WHERE decision_id = ?
            """,
            (decision_id,),
        ).fetchone()
        return None if row is None else self._gap_from_row(row)

    @staticmethod
    def _gap_from_row(row: sqlite3.Row) -> GapMarker:
        return GapMarker(
            dataset_id=cast(str, row["dataset_id"]),
            stream_epoch=cast(str, row["stream_epoch"]),
            first_sequence=_blob_to_u64(row["first_sequence"], "gap first_sequence"),
            last_sequence=_blob_to_u64(row["last_sequence"], "gap last_sequence"),
            tail_batch_sha256=cast(str, row["tail_batch_sha256"]),
            decision_id=cast(str, row["decision_id"]),
            reason=cast(str, row["reason"]),
            first_occurred_at_ns=_blob_to_u64(
                row["first_occurred_at_ns"],
                "gap first_occurred_at_ns",
            ),
            last_occurred_at_ns=_blob_to_u64(
                row["last_occurred_at_ns"],
                "gap last_occurred_at_ns",
            ),
            created_at_ns=_blob_to_u64(row["created_at_ns"], "gap created_at_ns"),
        )

    def ingest(
        self,
        wire: bytes,
        *,
        fault_hook: FaultHook | None = None,
    ) -> IngestResult:
        """Convenience composition of the separately observable ACK stages."""

        received = self.receive(wire)
        durable = self.make_durable(received, fault_hook=fault_hook)
        return IngestResult(
            received=received.ack,
            durable=durable.ack,
            outcome=durable.outcome,
        )

    def _epoch_exists(self, dataset_id: str, stream_epoch: str) -> bool:
        row = (
            self._connection_or_raise()
            .execute(
                """
            SELECT 1 FROM epoch_chain
            WHERE dataset_id = ? AND stream_epoch = ?
            """,
                (dataset_id, stream_epoch),
            )
            .fetchone()
        )
        return row is not None

    def _admit(self, batch: BatchEnvelope) -> _Admission:
        row = self._cursor_row(batch.dataset_id)
        if row is None:
            if batch.records[0].transition() is not None:
                raise EpochMismatchError("an initial dataset epoch cannot claim a predecessor")
            return _Admission(batch, PublishOutcome.PERSISTED)

        durable = self._cursor_from_row(row)
        if batch.stream_epoch == durable.stream_epoch:
            if batch.first_sequence <= durable.sequence:
                overlap_end = min(batch.last_sequence, durable.sequence)
                self._verify_overlap(batch, overlap_end)
                if batch.last_sequence <= durable.sequence:
                    return _Admission(None, PublishOutcome.DUPLICATE)
                suffix = batch.suffix_from(durable.sequence + 1)
                return _Admission(suffix, PublishOutcome.PARTIAL_REPLAY)

            if durable.sequence == _UINT64_MAX:
                raise GapError(
                    "the current epoch exhausted uint64 sequence space; "
                    "an explicit new epoch is required"
                )
            expected = durable.sequence + 1
            if batch.first_sequence != expected:
                raise GapError(
                    f"batch starts at {batch.first_sequence}, expected {expected}; "
                    "durable cursor cannot cross a gap"
                )
            return _Admission(batch, PublishOutcome.PERSISTED)

        if self._epoch_exists(batch.dataset_id, batch.stream_epoch):
            # A predecessor-epoch replay is idempotent only if every record is
            # still present and byte-canonical-identical. It never moves the
            # current cursor backwards.
            self._verify_overlap(batch, batch.last_sequence)
            return _Admission(None, PublishOutcome.DUPLICATE)

        if batch.first_sequence != 0:
            raise EpochMismatchError("a successor epoch must begin with sequence zero")
        transition = batch.records[0].transition()
        if transition is None:
            raise EpochMismatchError("a successor epoch must begin with stream.epoch_transition")
        if transition.predecessor != durable:
            raise EpochMismatchError(
                "epoch transition predecessor does not equal the durable cursor"
            )
        return _Admission(batch, PublishOutcome.PERSISTED)

    def _verify_overlap(
        self,
        incoming: BatchEnvelope,
        overlap_end: int,
    ) -> None:
        gap = self._connection_or_raise().execute(
            """
            SELECT first_sequence, last_sequence
            FROM gap_markers
            WHERE dataset_id = ?
              AND stream_epoch = ?
              AND last_sequence >= ?
              AND first_sequence <= ?
            LIMIT 1
            """,
            (
                incoming.dataset_id,
                incoming.stream_epoch,
                _u64_to_blob(incoming.first_sequence),
                _u64_to_blob(overlap_end),
            ),
        ).fetchone()
        if gap is not None:
            first = _blob_to_u64(gap["first_sequence"], "gap first_sequence")
            last = _blob_to_u64(gap["last_sequence"], "gap last_sequence")
            raise OverlapError(
                f"replay overlaps explicitly discarded gap {first}-{last}"
            )
        overlap_count = overlap_end - incoming.first_sequence + 1
        rows = self._connection_or_raise().execute(
            """
            SELECT dataset_id, stream_epoch, first_sequence, last_sequence,
                   payload_sha256, filename, created_at_ns
            FROM catalog_segments
            WHERE dataset_id = ?
              AND stream_epoch = ?
              AND last_sequence >= ?
              AND first_sequence <= ?
            ORDER BY first_sequence
            """,
            (
                incoming.dataset_id,
                incoming.stream_epoch,
                _u64_to_blob(incoming.first_sequence),
                _u64_to_blob(overlap_end),
            ),
        )
        verified = 0
        try:
            for row in rows:
                stored = self._read_catalogued_batch(row)
                for record in stored.records:
                    expected_sequence = incoming.first_sequence + verified
                    if record.cursor.sequence < expected_sequence:
                        continue
                    if verified >= overlap_count or record.cursor.sequence > overlap_end:
                        break
                    if record.cursor.sequence != expected_sequence:
                        raise CatalogCorruptionError("catalogued overlap contains a sequence gap")
                    incoming_record = incoming.records[verified]
                    if canonical_pack(record.to_wire()) != canonical_pack(
                        incoming_record.to_wire()
                    ):
                        raise OverlapError(f"conflicting replay at sequence {expected_sequence}")
                    verified += 1
        except CatalogCorruptionError as exc:
            self._set_halted(str(exc))
            raise StoreHaltedError(str(exc)) from exc
        if verified != overlap_count:
            raise OverlapError("replay overlap is not fully represented by durable segments")

    def persist(
        self,
        batch: BatchEnvelope,
        *,
        fault_hook: FaultHook | None = None,
    ) -> PublishOutcome:
        """Make a batch durable using partial -> fsync -> rename -> transaction."""

        with self._lock:
            self._ensure_writable()
            admission = self._admit(batch)
            storage_batch = admission.storage_batch
            if storage_batch is None:
                return admission.outcome

            filename = self._filename(storage_batch)
            final_path = self.segments_dir / filename
            partial_path = self.segments_dir / f"{filename}.partial"

            if final_path.exists():
                existing = self._read_segment(final_path)
                if existing.to_wire() != storage_batch.to_wire():
                    raise OverlapError(f"published segment filename conflict: {filename}")
            else:
                if partial_path.exists():
                    partial_path.unlink()
                segment_data = self._segment_bytes(storage_batch)
                with partial_path.open("xb") as file_handle:
                    file_handle.write(segment_data)
                    self._fsync_file(file_handle)
                self._call_fault(
                    fault_hook,
                    "after_partial_fsync",
                    storage_batch,
                )
                self._call_fault(fault_hook, "before_publish", storage_batch)
                os.replace(partial_path, final_path)
                self._fsync_directory()
                self._call_fault(fault_hook, "after_publish", storage_batch)

            self._call_fault(fault_hook, "before_catalog", storage_batch)
            self._commit_catalog(storage_batch, filename)
            self._call_fault(fault_hook, "after_catalog", storage_batch)
            return admission.outcome

    @staticmethod
    def _call_fault(
        hook: FaultHook | None,
        step: str,
        batch: BatchEnvelope,
    ) -> None:
        if hook is not None:
            hook(step, batch)

    def _commit_catalog(self, batch: BatchEnvelope, filename: str) -> None:
        connection = self._connection_or_raise()
        try:
            connection.execute("BEGIN IMMEDIATE")
            row = self._cursor_row(batch.dataset_id)
            if row is None:
                if batch.records[0].transition() is not None:
                    raise EpochMismatchError("an initial dataset epoch cannot claim a predecessor")
                connection.execute(
                    """
                    INSERT INTO epoch_chain(
                        dataset_id, stream_epoch, predecessor_stream_epoch,
                        predecessor_sequence, durable_reason
                    ) VALUES (?, ?, NULL, NULL, NULL)
                    """,
                    (batch.dataset_id, batch.stream_epoch),
                )
            else:
                durable = self._cursor_from_row(row)
                if durable.stream_epoch == batch.stream_epoch:
                    if (
                        durable.sequence == _UINT64_MAX
                        or batch.first_sequence != durable.sequence + 1
                    ):
                        raise GapError("durable cursor changed before catalog commit")
                else:
                    if batch.first_sequence != 0:
                        raise EpochMismatchError("a successor epoch must begin at sequence zero")
                    transition = batch.records[0].transition()
                    if transition is None or transition.predecessor != durable:
                        raise EpochMismatchError("invalid epoch transition at catalog commit")
                    connection.execute(
                        """
                        INSERT INTO epoch_chain(
                            dataset_id, stream_epoch, predecessor_stream_epoch,
                            predecessor_sequence, durable_reason
                        ) VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            batch.dataset_id,
                            batch.stream_epoch,
                            durable.stream_epoch,
                            _u64_to_blob(durable.sequence),
                            transition.durable_reason,
                        ),
                    )

            connection.execute(
                """
                INSERT INTO catalog_segments(
                    dataset_id, stream_epoch, first_sequence, last_sequence,
                    payload_sha256, filename, created_at_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    batch.dataset_id,
                    batch.stream_epoch,
                    _u64_to_blob(batch.first_sequence),
                    _u64_to_blob(batch.last_sequence),
                    batch.payload_sha256,
                    filename,
                    _u64_to_blob(batch.created_at_ns),
                ),
            )
            connection.execute(
                """
                INSERT INTO durable_cursors(dataset_id, stream_epoch, sequence)
                VALUES (?, ?, ?)
                ON CONFLICT(dataset_id) DO UPDATE SET
                    stream_epoch = excluded.stream_epoch,
                    sequence = excluded.sequence
                """,
                (
                    batch.dataset_id,
                    batch.stream_epoch,
                    _u64_to_blob(batch.last_sequence),
                ),
            )
            connection.execute("COMMIT")
        except BaseException:
            if connection.in_transaction:
                connection.execute("ROLLBACK")
            raise

    def reconcile(self) -> ReconciliationReport:
        """Repair safe crash windows and halt on unreconstructable history."""

        with self._lock:
            self._connection_or_raise()
            removed = 0
            registered = 0
            quarantined = 0

            for partial in sorted(self.segments_dir.glob("*.segment.partial")):
                partial.unlink(missing_ok=True)
                removed += 1

            if self._halt_reason is not None:
                return ReconciliationReport(
                    removed,
                    registered,
                    quarantined,
                    self._halt_reason,
                )

            bad_catalog = self._verify_catalog_files()
            if bad_catalog is not None:
                self._set_halted(bad_catalog)
                return ReconciliationReport(
                    removed,
                    registered,
                    quarantined,
                    bad_catalog,
                )

            catalogued = {
                cast(str, row["filename"])
                for row in self._connection_or_raise().execute(
                    "SELECT filename FROM catalog_segments"
                )
            }
            orphans: list[tuple[Path, BatchEnvelope]] = []
            for final_path in sorted(self.segments_dir.glob("*.segment")):
                if final_path.name in catalogued:
                    continue
                try:
                    orphans.append((final_path, self._read_segment(final_path)))
                except CatalogCorruptionError:
                    self._quarantine(final_path)
                    quarantined += 1

            pending = sorted(
                orphans,
                key=lambda item: (
                    item[1].dataset_id,
                    item[1].stream_epoch,
                    item[1].first_sequence,
                ),
            )
            progress = True
            while progress:
                progress = False
                for path, batch in tuple(pending):
                    try:
                        admission = self._admit(batch)
                    except (
                        GapError,
                        EpochMismatchError,
                        OverlapError,
                    ):
                        continue
                    if (
                        admission.outcome is not PublishOutcome.PERSISTED
                        or admission.storage_batch is None
                        or admission.storage_batch.to_wire() != batch.to_wire()
                    ):
                        self._quarantine(path)
                        pending.remove((path, batch))
                        quarantined += 1
                        progress = True
                        continue
                    try:
                        self._commit_catalog(batch, path.name)
                    except PersistenceError:
                        continue
                    pending.remove((path, batch))
                    registered += 1
                    progress = True

            for path, _batch in pending:
                self._quarantine(path)
                quarantined += 1

            report = ReconciliationReport(
                removed,
                registered,
                quarantined,
                self._halt_reason,
            )
            self._last_reconciliation = report
            return report

    def _read_catalogued_batch(self, row: sqlite3.Row) -> BatchEnvelope:
        filename = cast(str, row["filename"])
        if Path(filename).name != filename:
            raise CatalogCorruptionError(f"catalog segment filename is not local: {filename!r}")
        path = self.segments_dir / filename
        if not path.is_file():
            raise CatalogCorruptionError(f"catalog references missing segment {filename}")
        batch = self._read_segment(path)
        try:
            first_sequence = _blob_to_u64(
                row["first_sequence"],
                f"{filename} first_sequence",
            )
            last_sequence = _blob_to_u64(
                row["last_sequence"],
                f"{filename} last_sequence",
            )
            created_at_ns = _blob_to_u64(
                row["created_at_ns"],
                f"{filename} created_at_ns",
            )
        except CatalogCorruptionError:
            raise
        if (
            batch.dataset_id != row["dataset_id"]
            or batch.stream_epoch != row["stream_epoch"]
            or batch.first_sequence != first_sequence
            or batch.last_sequence != last_sequence
            or batch.payload_sha256 != row["payload_sha256"]
            or batch.created_at_ns != created_at_ns
        ):
            raise CatalogCorruptionError(f"catalog row disagrees with segment {filename}")
        return batch

    def _inspect_catalogued_file(self, row: sqlite3.Row) -> _CatalogSegment:
        """Check framing and catalog metadata without decoding historical payloads."""

        filename = cast(str, row["filename"])
        if Path(filename).name != filename:
            raise CatalogCorruptionError(f"catalog segment filename is not local: {filename!r}")
        path = self.segments_dir / filename
        if not path.is_file():
            raise CatalogCorruptionError(f"catalog references missing segment {filename}")
        try:
            file_size = path.stat().st_size
            with path.open("rb") as segment:
                header = segment.read(_SEGMENT_HEADER_SIZE)
        except OSError as exc:
            raise CatalogCorruptionError(f"cannot read segment {filename}: {exc}") from exc
        if len(header) != _SEGMENT_HEADER_SIZE or not header.startswith(_SEGMENT_MAGIC):
            raise CatalogCorruptionError(f"segment {filename} has an invalid header")
        declared_length = int.from_bytes(header[len(_SEGMENT_MAGIC) :], "big")
        if declared_length != file_size - _SEGMENT_HEADER_SIZE:
            raise CatalogCorruptionError(f"segment {filename} is truncated or has trailing data")

        first_sequence = _blob_to_u64(row["first_sequence"], f"{filename} first_sequence")
        last_sequence = _blob_to_u64(row["last_sequence"], f"{filename} last_sequence")
        _blob_to_u64(row["created_at_ns"], f"{filename} created_at_ns")
        payload_sha256 = row["payload_sha256"]
        if (
            not isinstance(payload_sha256, str)
            or re.fullmatch(r"[0-9a-f]{64}", payload_sha256) is None
        ):
            raise CatalogCorruptionError(f"segment {filename} has an invalid payload digest")
        if last_sequence < first_sequence:
            raise CatalogCorruptionError(f"segment {filename} has invalid sequence bounds")
        return _CatalogSegment(first_sequence, last_sequence)

    def _verify_catalog_files(self) -> str | None:
        """Verify the catalog and immutable file frames without decoding payload history.

        Catalogued payloads were fully validated before publication and are decoded
        again if projection replay actually needs them. Startup only checks the
        inexpensive invariants needed to detect missing, truncated, or structurally
        inconsistent durable history.
        """

        connection = self._connection_or_raise()
        batches: dict[tuple[str, str], list[_CatalogSegment]] = {}
        try:
            rows = connection.execute(
                """
                SELECT dataset_id, stream_epoch, first_sequence, last_sequence,
                       payload_sha256, filename, created_at_ns
                FROM catalog_segments
                ORDER BY dataset_id, stream_epoch, first_sequence
                """
            )
            for row in rows:
                segment = self._inspect_catalogued_file(row)
                key = (cast(str, row["dataset_id"]), cast(str, row["stream_epoch"]))
                batches.setdefault(key, []).append(segment)

            gaps: dict[tuple[str, str], list[GapMarker]] = {}
            gap_rows = connection.execute(
                """
                SELECT dataset_id, stream_epoch, first_sequence, last_sequence,
                       tail_batch_sha256, decision_id, reason,
                       first_occurred_at_ns, last_occurred_at_ns, created_at_ns
                FROM gap_markers
                ORDER BY dataset_id, stream_epoch, first_sequence
                """
            )
            for row in gap_rows:
                marker = self._gap_from_row(row)
                if (
                    marker.last_sequence < marker.first_sequence
                    or marker.last_occurred_at_ns < marker.first_occurred_at_ns
                    or not re.fullmatch(r"[0-9a-f]{64}", marker.tail_batch_sha256)
                    or not re.fullmatch(r"[0-9a-f]{64}", marker.decision_id)
                    or not marker.reason.strip()
                ):
                    return f"invalid durable gap marker {marker.decision_id!r}"
                gaps.setdefault(
                    (marker.dataset_id, marker.stream_epoch),
                    [],
                ).append(marker)

            if not set(gaps).issubset(batches):
                return "gap markers reference an epoch without durable segments"

            tail_by_epoch: dict[tuple[str, str], int] = {}
            for key, epoch_segments in batches.items():
                spans = [
                    (segment.first_sequence, segment.last_sequence, "segment")
                    for segment in epoch_segments
                ]
                spans.extend(
                    (marker.first_sequence, marker.last_sequence, "gap")
                    for marker in gaps.get(key, [])
                )
                spans.sort(key=lambda item: item[0])
                if not spans or spans[0][2] != "segment":
                    return f"epoch {key!r} does not begin with a durable segment"
                previous_last: int | None = None
                for first_sequence, last_sequence, _kind in spans:
                    if previous_last is not None and (
                        previous_last == _UINT64_MAX
                        or first_sequence != previous_last + 1
                    ):
                        return (
                            "catalog segments and gaps are not contiguous for "
                            f"{key[0]!r}/{key[1]!r}"
                        )
                    previous_last = last_sequence
                assert previous_last is not None
                tail_by_epoch[key] = previous_last

            entries_by_dataset: dict[str, dict[str, _EpochEntry]] = {}
            for row in connection.execute(
                """
                SELECT dataset_id, stream_epoch, predecessor_stream_epoch,
                       predecessor_sequence, durable_reason
                FROM epoch_chain
                """
            ):
                predecessor_raw = row["predecessor_sequence"]
                predecessor_sequence = (
                    None
                    if predecessor_raw is None
                    else _blob_to_u64(
                        predecessor_raw,
                        "epoch predecessor_sequence",
                    )
                )
                entry = _EpochEntry(
                    stream_epoch=cast(str, row["stream_epoch"]),
                    predecessor_stream_epoch=cast(
                        str | None,
                        row["predecessor_stream_epoch"],
                    ),
                    predecessor_sequence=predecessor_sequence,
                    durable_reason=cast(str | None, row["durable_reason"]),
                )
                entries_by_dataset.setdefault(
                    cast(str, row["dataset_id"]),
                    {},
                )[entry.stream_epoch] = entry

            catalog_keys = set(batches)
            chain_keys = {
                (dataset_id, epoch)
                for dataset_id, entries in entries_by_dataset.items()
                for epoch in entries
            }
            if catalog_keys != chain_keys:
                return "epoch chain rows do not exactly match catalogued epochs"

            final_by_dataset: dict[str, Cursor] = {}
            for dataset_id, entries in entries_by_dataset.items():
                roots = [
                    entry for entry in entries.values() if entry.predecessor_stream_epoch is None
                ]
                if len(roots) != 1:
                    return f"dataset {dataset_id!r} does not have exactly one initial epoch"
                successors: dict[str, list[_EpochEntry]] = {}
                for entry in entries.values():
                    if entry.predecessor_stream_epoch is not None:
                        successors.setdefault(
                            entry.predecessor_stream_epoch,
                            [],
                        ).append(entry)

                current = roots[0]
                seen: set[str] = set()
                while True:
                    if current.stream_epoch in seen:
                        return f"epoch chain cycle for {dataset_id!r}"
                    seen.add(current.stream_epoch)
                    tail = tail_by_epoch[(dataset_id, current.stream_epoch)]
                    next_entries = successors.get(
                        current.stream_epoch,
                        [],
                    )
                    if len(next_entries) > 1:
                        return f"epoch chain branches for {dataset_id!r}"
                    if not next_entries:
                        final_by_dataset[dataset_id] = Cursor(
                            dataset_id,
                            current.stream_epoch,
                            tail,
                        )
                        break

                    successor = next_entries[0]
                    successor_segments = batches[(dataset_id, successor.stream_epoch)]
                    if successor_segments[0].first_sequence != 0:
                        return (
                            f"successor epoch {successor.stream_epoch!r} "
                            "does not start at sequence zero"
                        )
                    if (
                        successor.predecessor_stream_epoch != current.stream_epoch
                        or successor.predecessor_sequence != tail
                        or successor.durable_reason is None
                        or not successor.durable_reason.strip()
                    ):
                        return (
                            f"successor epoch {successor.stream_epoch!r} "
                            "does not prove its catalogued predecessor"
                        )
                    current = successor

                if seen != set(entries):
                    return f"epoch chain is disconnected for {dataset_id!r}"

            cursor_datasets: set[str] = set()
            for row in connection.execute(
                """
                SELECT dataset_id, stream_epoch, sequence
                FROM durable_cursors
                """
            ):
                cursor = self._cursor_from_row(row)
                cursor_datasets.add(cursor.dataset_id)
                if final_by_dataset.get(cursor.dataset_id) != cursor:
                    return f"durable cursor cannot be reconstructed for {cursor.dataset_id!r}"
            if cursor_datasets != set(final_by_dataset):
                return "catalog history and durable cursor datasets differ"
        except CatalogCorruptionError as exc:
            return str(exc)
        return None

    def _quarantine(self, path: Path) -> None:
        target = self.quarantine_dir / path.name
        suffix = 1
        while target.exists():
            target = self.quarantine_dir / f"{path.name}.{suffix}"
            suffix += 1
        os.replace(path, target)
