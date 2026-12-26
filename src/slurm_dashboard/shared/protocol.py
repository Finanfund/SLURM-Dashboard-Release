"""Deterministic, versioned wire protocol for immutable event batches.

The protocol deliberately uses only standard Python values plus MessagePack.  A
canonical encoder is used for all signed/digested payloads so a digest proves
the exact logical records, not merely a decoder-dependent representation.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from hashlib import sha256
from math import isfinite
from time import time_ns
from typing import Any, ClassVar, cast

import msgpack  # type: ignore[import-untyped]
import zstandard as zstd

CURRENT_PROTOCOL_VERSION = (1, 0)
CURRENT_SCHEMA_VERSION = (1, 0)
EPOCH_TRANSITION_EVENT_NAME = "stream.epoch_transition"
_UINT64_MAX = (1 << 64) - 1
_ZSTD_COMPRESSOR = zstd.ZstdCompressor(
    level=3,
    write_checksum=False,
    write_content_size=True,
    write_dict_id=False,
)
_ZSTD_DECOMPRESSOR = zstd.ZstdDecompressor()


class ProtocolError(ValueError):
    """A wire object violates this protocol."""


class UnsupportedVersionError(ProtocolError):
    """The peer used a protocol or schema version this process cannot read."""


class PayloadIntegrityError(ProtocolError):
    """A batch payload is truncated, corrupt, or does not match its digest."""


class SequenceError(ProtocolError):
    """Records are not an exact contiguous cursor interval."""


def _require_text(value: object, field_name: str, *, limit: int = 256) -> str:
    if not isinstance(value, str) or not value or len(value) > limit:
        raise ProtocolError(
            f"{field_name} must be a non-empty string of at most {limit} characters"
        )
    return value


def _require_uint64(value: object, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= _UINT64_MAX:
        raise ProtocolError(f"{field_name} must be an unsigned 64-bit integer")
    return value


def _require_timestamp(value: object, field_name: str) -> int:
    return _require_uint64(value, field_name)


def _canonical_value(value: Any) -> Any:
    """Return a MessagePack-safe value with recursively canonical map order."""

    if value is None or isinstance(value, (str, bytes, bool)):
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        # MessagePack supports signed 64-bit and unsigned 64-bit integers.
        if -(1 << 63) <= value <= _UINT64_MAX:
            return value
        raise ProtocolError("integer values must fit in MessagePack's 64-bit range")
    if isinstance(value, float):
        if not isfinite(value):
            raise ProtocolError("floating point values must be finite")
        return value
    if isinstance(value, (list, tuple)):
        return [_canonical_value(item) for item in value]
    if isinstance(value, Mapping):
        canonical: dict[str, Any] = {}
        if any(not isinstance(key, str) for key in value):
            raise ProtocolError("MessagePack map keys must be strings")
        for key in sorted(value):
            if not isinstance(key, str):
                raise ProtocolError("MessagePack map keys must be strings")
            canonical[key] = _canonical_value(value[key])
        return canonical
    raise ProtocolError(f"unsupported canonical MessagePack value: {type(value).__name__}")


def canonical_pack(value: Any) -> bytes:
    """Serialize a supported value into deterministic MessagePack bytes."""

    return cast(bytes, msgpack.packb(_canonical_value(value), use_bin_type=True, strict_types=True))


def canonical_unpack(raw: bytes) -> Any:
    """Decode canonical MessagePack, rejecting alternate encodings and trailing bytes."""

    try:
        value = msgpack.unpackb(raw, raw=False, strict_map_key=False)
    except (msgpack.ExtraData, msgpack.FormatError, msgpack.StackError, ValueError) as exc:
        raise PayloadIntegrityError("invalid MessagePack payload") from exc
    try:
        repacked = canonical_pack(value)
    except ProtocolError as exc:
        raise PayloadIntegrityError("payload contains unsupported values") from exc
    if repacked != raw:
        raise PayloadIntegrityError("MessagePack payload is not canonical")
    return value


def _as_mapping(value: object, context: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping) or any(not isinstance(key, str) for key in value):
        raise ProtocolError(f"{context} must be a string-keyed map")
    return value


def _exact_keys(value: Mapping[str, Any], expected: set[str], context: str) -> None:
    actual = set(value)
    if actual != expected:
        raise ProtocolError(
            f"{context} fields are invalid; missing={sorted(expected - actual)}, "
            f"unknown={sorted(actual - expected)}"
        )


@dataclass(frozen=True, slots=True, order=True)
class Cursor:
    """The sole durable identity of an ordered record."""

    dataset_id: str
    stream_epoch: str
    sequence: int

    def __post_init__(self) -> None:
        _require_text(self.dataset_id, "dataset_id")
        _require_text(self.stream_epoch, "stream_epoch", limit=64)
        _require_uint64(self.sequence, "sequence")

    def to_wire(self) -> dict[str, Any]:
        return {
            "dataset_id": self.dataset_id,
            "sequence": self.sequence,
            "stream_epoch": self.stream_epoch,
        }

    @classmethod
    def from_wire(cls, value: object) -> Cursor:
        wire = _as_mapping(value, "cursor")
        _exact_keys(wire, {"dataset_id", "stream_epoch", "sequence"}, "cursor")
        return cls(
            dataset_id=_require_text(wire["dataset_id"], "dataset_id"),
            stream_epoch=_require_text(wire["stream_epoch"], "stream_epoch", limit=64),
            sequence=_require_uint64(wire["sequence"], "sequence"),
        )


class EventKind(StrEnum):
    LIFECYCLE = "lifecycle"
    AUDIT = "audit"
    DATA = "data"


@dataclass(frozen=True, slots=True)
class EpochTransition:
    """Typed proof that sequence zero starts an explicit successor epoch."""

    predecessor: Cursor
    durable_reason: str

    def __post_init__(self) -> None:
        reason = _require_text(self.durable_reason, "durable_reason", limit=1024)
        if not reason.strip():
            raise ProtocolError("durable_reason must contain non-whitespace text")

    def to_payload(self) -> dict[str, Any]:
        return {
            "durable_reason": self.durable_reason,
            "predecessor_cursor": self.predecessor.to_wire(),
        }

    @classmethod
    def from_payload(cls, value: object) -> EpochTransition:
        payload = _as_mapping(value, "epoch transition payload")
        _exact_keys(
            payload,
            {"durable_reason", "predecessor_cursor"},
            "epoch transition payload",
        )
        return cls(
            predecessor=Cursor.from_wire(payload["predecessor_cursor"]),
            durable_reason=_require_text(payload["durable_reason"], "durable_reason", limit=1024),
        )


@dataclass(frozen=True, slots=True)
class EventRecord:
    """One immutable record in a cursor stream."""

    cursor: Cursor
    kind: EventKind
    name: str
    occurred_at_ns: int
    payload: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.kind, EventKind):
            try:
                object.__setattr__(self, "kind", EventKind(self.kind))
            except (TypeError, ValueError) as exc:
                raise ProtocolError("event kind is invalid") from exc
        _require_text(self.name, "event name")
        _require_timestamp(self.occurred_at_ns, "occurred_at_ns")
        payload = _as_mapping(self.payload, "event payload")
        object.__setattr__(self, "payload", _canonical_value(payload))
        if self.name == EPOCH_TRANSITION_EVENT_NAME:
            if self.kind is not EventKind.LIFECYCLE:
                raise ProtocolError("an epoch transition must be a lifecycle event")
            if self.cursor.sequence != 0:
                raise SequenceError("an epoch transition must be sequence zero")
            transition = EpochTransition.from_payload(self.payload)
            if transition.predecessor.dataset_id != self.cursor.dataset_id:
                raise ProtocolError(
                    "epoch transition predecessor and successor must share dataset_id"
                )
            if transition.predecessor.stream_epoch == self.cursor.stream_epoch:
                raise ProtocolError("an epoch transition must change stream_epoch")

    @classmethod
    def lifecycle(
        cls,
        cursor: Cursor,
        name: str,
        payload: Mapping[str, Any],
        *,
        occurred_at_ns: int | None = None,
    ) -> EventRecord:
        return cls(
            cursor,
            EventKind.LIFECYCLE,
            name,
            time_ns() if occurred_at_ns is None else occurred_at_ns,
            payload,
        )

    @classmethod
    def audit(
        cls,
        cursor: Cursor,
        name: str,
        payload: Mapping[str, Any],
        *,
        occurred_at_ns: int | None = None,
    ) -> EventRecord:
        return cls(
            cursor,
            EventKind.AUDIT,
            name,
            time_ns() if occurred_at_ns is None else occurred_at_ns,
            payload,
        )

    @classmethod
    def epoch_transition(
        cls,
        cursor: Cursor,
        predecessor: Cursor,
        durable_reason: str,
        *,
        occurred_at_ns: int | None = None,
    ) -> EventRecord:
        transition = EpochTransition(predecessor, durable_reason)
        return cls(
            cursor=cursor,
            kind=EventKind.LIFECYCLE,
            name=EPOCH_TRANSITION_EVENT_NAME,
            occurred_at_ns=time_ns() if occurred_at_ns is None else occurred_at_ns,
            payload=transition.to_payload(),
        )

    def transition(self) -> EpochTransition | None:
        """Return typed transition data when this is the reserved lifecycle event."""

        if self.name != EPOCH_TRANSITION_EVENT_NAME:
            return None
        return EpochTransition.from_payload(self.payload)

    def to_wire(self) -> dict[str, Any]:
        return {
            "cursor": self.cursor.to_wire(),
            "kind": self.kind.value,
            "name": self.name,
            "occurred_at_ns": self.occurred_at_ns,
            "payload": self.payload,
        }

    @classmethod
    def from_wire(cls, value: object) -> EventRecord:
        wire = _as_mapping(value, "event")
        _exact_keys(wire, {"cursor", "kind", "name", "occurred_at_ns", "payload"}, "event")
        try:
            kind = EventKind(wire["kind"])
        except (TypeError, ValueError) as exc:
            raise ProtocolError("event kind is invalid") from exc
        return cls(
            cursor=Cursor.from_wire(wire["cursor"]),
            kind=kind,
            name=_require_text(wire["name"], "event name"),
            occurred_at_ns=_require_timestamp(wire["occurred_at_ns"], "occurred_at_ns"),
            payload=_as_mapping(wire["payload"], "event payload"),
        )


# These aliases make lifecycle/audit records explicit at call sites without
# introducing a second wire shape.
LifecycleEvent = EventRecord
AuditEvent = EventRecord


def _version_from_wire(value: object, name: str, current: tuple[int, int]) -> tuple[int, int]:
    if not isinstance(value, list) or len(value) != 2:
        raise ProtocolError(f"{name} must be a two-part version")
    major = _require_uint64(value[0], f"{name} major")
    minor = _require_uint64(value[1], f"{name} minor")
    if major != current[0] or minor > current[1]:
        raise UnsupportedVersionError(
            f"unsupported {name} {major}.{minor}; supported through {current[0]}.{current[1]}"
        )
    return major, minor


def _sha256_hex(value: object, field_name: str, *, allow_empty: bool = False) -> str:
    if allow_empty and value == "":
        return ""
    if not isinstance(value, str) or len(value) != 64:
        raise ProtocolError(f"{field_name} must be a SHA-256 hexadecimal string")
    try:
        int(value, 16)
    except ValueError as exc:
        raise ProtocolError(f"{field_name} must be a SHA-256 hexadecimal string") from exc
    if value != value.lower():
        raise ProtocolError(f"{field_name} must use lower-case hexadecimal")
    return value


@dataclass(frozen=True, slots=True)
class BatchEnvelope:
    """A self-contained compressed, digest-verified immutable batch."""

    protocol_version: tuple[int, int]
    schema_version: tuple[int, int]
    dataset_id: str
    stream_epoch: str
    first_sequence: int
    last_sequence: int
    record_count: int
    created_at_ns: int
    uncompressed_size: int
    codec: str
    payload_sha256: str
    release_sha256: str
    producer_instance_id: str
    compressed_payload: bytes
    _records: tuple[EventRecord, ...] = field(repr=False, compare=False)

    _WIRE_KEYS: ClassVar[set[str]] = {
        "codec",
        "compressed_payload",
        "created_at_ns",
        "dataset_id",
        "first_sequence",
        "last_sequence",
        "payload_sha256",
        "producer_instance_id",
        "protocol_version",
        "record_count",
        "release_sha256",
        "schema_version",
        "stream_epoch",
        "uncompressed_size",
    }

    def __post_init__(self) -> None:
        protocol = _version_from_wire(
            list(self.protocol_version), "protocol version", CURRENT_PROTOCOL_VERSION
        )
        schema = _version_from_wire(
            list(self.schema_version), "schema version", CURRENT_SCHEMA_VERSION
        )
        object.__setattr__(self, "protocol_version", protocol)
        object.__setattr__(self, "schema_version", schema)
        _require_text(self.dataset_id, "dataset_id")
        _require_text(self.stream_epoch, "stream_epoch", limit=64)
        first = _require_uint64(self.first_sequence, "first_sequence")
        last = _require_uint64(self.last_sequence, "last_sequence")
        count = _require_uint64(self.record_count, "record_count")
        if count == 0 or last < first or last - first + 1 != count:
            raise SequenceError("batch sequence bounds and record_count disagree")
        _require_timestamp(self.created_at_ns, "created_at_ns")
        if (
            isinstance(self.uncompressed_size, bool)
            or not isinstance(self.uncompressed_size, int)
            or self.uncompressed_size < 0
        ):
            raise ProtocolError("uncompressed_size must be a non-negative integer")
        if self.codec != "zstd":
            raise UnsupportedVersionError(f"unsupported batch codec {self.codec!r}")
        _sha256_hex(self.payload_sha256, "payload_sha256")
        _sha256_hex(self.release_sha256, "release_sha256", allow_empty=True)
        _require_text(self.producer_instance_id, "producer_instance_id")
        if not isinstance(self.compressed_payload, bytes):
            raise ProtocolError("compressed_payload must be bytes")
        records = tuple(self._records)
        if len(records) != count:
            raise SequenceError("record_count does not match decoded records")
        for offset, record in enumerate(records):
            if (
                record.cursor.dataset_id != self.dataset_id
                or record.cursor.stream_epoch != self.stream_epoch
            ):
                raise SequenceError("record cursor dataset or epoch disagrees with batch")
            if record.cursor.sequence != first + offset:
                raise SequenceError("batch records are not contiguous")
        payload = canonical_pack({"records": [record.to_wire() for record in records]})
        if len(payload) != self.uncompressed_size:
            raise PayloadIntegrityError("uncompressed payload size does not match records")
        if sha256(payload).hexdigest() != self.payload_sha256:
            raise PayloadIntegrityError("payload digest does not match records")
        try:
            decompressed = _ZSTD_DECOMPRESSOR.decompress(
                self.compressed_payload, max_output_size=self.uncompressed_size
            )
        except zstd.ZstdError as exc:
            raise PayloadIntegrityError("compressed payload is truncated or corrupt") from exc
        if decompressed != payload:
            raise PayloadIntegrityError("compressed payload does not encode the canonical records")

    @property
    def records(self) -> tuple[EventRecord, ...]:
        return self._records

    @property
    def first_cursor(self) -> Cursor:
        return Cursor(self.dataset_id, self.stream_epoch, self.first_sequence)

    @property
    def last_cursor(self) -> Cursor:
        return Cursor(self.dataset_id, self.stream_epoch, self.last_sequence)

    def suffix_from(self, first_sequence: int) -> BatchEnvelope:
        """Create a canonical sub-batch beginning at an existing record boundary."""

        requested = _require_uint64(first_sequence, "first_sequence")
        if not self.first_sequence <= requested <= self.last_sequence:
            raise SequenceError("suffix start is outside the batch interval")
        offset = requested - self.first_sequence
        return BatchEnvelope.from_records(
            self.records[offset:],
            created_at_ns=self.created_at_ns,
            release_sha256=self.release_sha256,
            producer_instance_id=self.producer_instance_id,
        )

    @classmethod
    def from_records(
        cls,
        records: Iterable[EventRecord],
        *,
        created_at_ns: int | None = None,
        release_sha256: str = "",
        producer_instance_id: str = "unknown",
    ) -> BatchEnvelope:
        immutable_records = tuple(records)
        if not immutable_records:
            raise SequenceError("a batch must contain at least one record")
        first = immutable_records[0].cursor
        for expected, record in enumerate(immutable_records, start=first.sequence):
            if (
                record.cursor.dataset_id != first.dataset_id
                or record.cursor.stream_epoch != first.stream_epoch
            ):
                raise SequenceError("all records in a batch must share dataset and epoch")
            if record.cursor.sequence != expected:
                raise SequenceError("batch records must be contiguous")
        payload = canonical_pack({"records": [record.to_wire() for record in immutable_records]})
        return cls(
            protocol_version=CURRENT_PROTOCOL_VERSION,
            schema_version=CURRENT_SCHEMA_VERSION,
            dataset_id=first.dataset_id,
            stream_epoch=first.stream_epoch,
            first_sequence=first.sequence,
            last_sequence=immutable_records[-1].cursor.sequence,
            record_count=len(immutable_records),
            created_at_ns=time_ns() if created_at_ns is None else created_at_ns,
            uncompressed_size=len(payload),
            codec="zstd",
            payload_sha256=sha256(payload).hexdigest(),
            release_sha256=release_sha256,
            producer_instance_id=producer_instance_id,
            compressed_payload=_ZSTD_COMPRESSOR.compress(payload),
            _records=immutable_records,
        )

    def _header(self) -> dict[str, Any]:
        return {
            "codec": self.codec,
            "created_at_ns": self.created_at_ns,
            "dataset_id": self.dataset_id,
            "first_sequence": self.first_sequence,
            "last_sequence": self.last_sequence,
            "payload_sha256": self.payload_sha256,
            "producer_instance_id": self.producer_instance_id,
            "protocol_version": list(self.protocol_version),
            "record_count": self.record_count,
            "release_sha256": self.release_sha256,
            "schema_version": list(self.schema_version),
            "stream_epoch": self.stream_epoch,
            "uncompressed_size": self.uncompressed_size,
        }

    def to_wire(self) -> bytes:
        """Return the deterministic MessagePack batch envelope."""

        wire = self._header()
        wire["compressed_payload"] = self.compressed_payload
        return canonical_pack(wire)

    @classmethod
    def from_wire(cls, raw: bytes) -> BatchEnvelope:
        if not isinstance(raw, bytes):
            raise ProtocolError("batch wire data must be bytes")
        try:
            wire = canonical_unpack(raw)
        except PayloadIntegrityError:
            raise
        values = _as_mapping(wire, "batch envelope")
        _exact_keys(values, cls._WIRE_KEYS, "batch envelope")
        try:
            compressed = values["compressed_payload"]
            if not isinstance(compressed, bytes):
                raise ProtocolError("compressed_payload must be bytes")
            declared_size = values["uncompressed_size"]
            if (
                isinstance(declared_size, bool)
                or not isinstance(declared_size, int)
                or declared_size < 0
            ):
                raise ProtocolError("uncompressed_size must be a non-negative integer")
            payload = _ZSTD_DECOMPRESSOR.decompress(compressed, max_output_size=declared_size)
        except zstd.ZstdError as exc:
            raise PayloadIntegrityError("zstd payload is truncated or corrupt") from exc
        if len(payload) != values["uncompressed_size"]:
            raise PayloadIntegrityError("zstd payload length differs from envelope")
        digest = sha256(payload).hexdigest()
        if digest != values["payload_sha256"]:
            raise PayloadIntegrityError("zstd payload digest mismatch")
        decoded_payload = canonical_unpack(payload)
        payload_map = _as_mapping(decoded_payload, "batch payload")
        _exact_keys(payload_map, {"records"}, "batch payload")
        raw_records = payload_map["records"]
        if not isinstance(raw_records, list):
            raise ProtocolError("batch records must be a list")
        records = tuple(EventRecord.from_wire(record) for record in raw_records)
        return cls(
            protocol_version=_version_from_wire(
                values["protocol_version"], "protocol version", CURRENT_PROTOCOL_VERSION
            ),
            schema_version=_version_from_wire(
                values["schema_version"], "schema version", CURRENT_SCHEMA_VERSION
            ),
            dataset_id=_require_text(values["dataset_id"], "dataset_id"),
            stream_epoch=_require_text(values["stream_epoch"], "stream_epoch", limit=64),
            first_sequence=_require_uint64(values["first_sequence"], "first_sequence"),
            last_sequence=_require_uint64(values["last_sequence"], "last_sequence"),
            record_count=_require_uint64(values["record_count"], "record_count"),
            created_at_ns=_require_timestamp(values["created_at_ns"], "created_at_ns"),
            uncompressed_size=values["uncompressed_size"],
            codec=values["codec"],
            payload_sha256=_sha256_hex(values["payload_sha256"], "payload_sha256"),
            release_sha256=_sha256_hex(
                values["release_sha256"], "release_sha256", allow_empty=True
            ),
            producer_instance_id=_require_text(
                values["producer_instance_id"], "producer_instance_id"
            ),
            compressed_payload=compressed,
            _records=records,
        )


class AckStage(StrEnum):
    RECEIVED = "received"
    DURABLE = "durable"


@dataclass(frozen=True, slots=True)
class ReceivedAck:
    """The Windows process parsed and validated a batch, but has not persisted it."""

    cursor: Cursor
    batch_sha256: str
    stage: AckStage = field(default=AckStage.RECEIVED, init=False)

    def __post_init__(self) -> None:
        _sha256_hex(self.batch_sha256, "batch_sha256")


@dataclass(frozen=True, slots=True)
class DurableAck:
    """The end cursor can be reconstructed from fsynced, catalogued segments."""

    cursor: Cursor
    batch_sha256: str
    stage: AckStage = field(default=AckStage.DURABLE, init=False)

    def __post_init__(self) -> None:
        _sha256_hex(self.batch_sha256, "batch_sha256")


def received_ack(batch: BatchEnvelope) -> ReceivedAck:
    """Build a received-stage acknowledgement for an already validated batch."""

    return ReceivedAck(batch.last_cursor, batch.payload_sha256)


def durable_ack(batch: BatchEnvelope) -> DurableAck:
    """Build a durable-stage acknowledgement for a committed batch."""

    return DurableAck(batch.last_cursor, batch.payload_sha256)
