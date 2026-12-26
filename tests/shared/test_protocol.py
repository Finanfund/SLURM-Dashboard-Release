from __future__ import annotations

from hashlib import sha256

import pytest

from slurm_dashboard.shared import (
    EPOCH_TRANSITION_EVENT_NAME,
    BatchEnvelope,
    Cursor,
    EventRecord,
    PayloadIntegrityError,
    ProtocolError,
    SequenceError,
    UnsupportedVersionError,
    canonical_pack,
    canonical_unpack,
)


def _batch(start: int = 0, count: int = 2) -> BatchEnvelope:
    records = tuple(
        EventRecord.audit(
            Cursor("history-2026", "epoch-a", sequence),
            "sync.accepted",
            {"z": [2, 1], "a": {"second": 2, "first": 1}},
            occurred_at_ns=1_000 + sequence,
        )
        for sequence in range(start, start + count)
    )
    return BatchEnvelope.from_records(
        records,
        created_at_ns=99_000,
        release_sha256="a" * 64,
        producer_instance_id="agent-7",
    )


def test_batch_wire_is_deterministic_golden_digest() -> None:
    first = _batch()
    # The nested map is intentionally supplied in a different order.  The
    # canonical bytes and both digest levels remain the fixture contract.
    reordered = tuple(
        EventRecord.audit(
            Cursor("history-2026", "epoch-a", sequence),
            "sync.accepted",
            {"a": {"first": 1, "second": 2}, "z": [2, 1]},
            occurred_at_ns=1_000 + sequence,
        )
        for sequence in range(2)
    )
    second = BatchEnvelope.from_records(
        reordered,
        created_at_ns=99_000,
        release_sha256="a" * 64,
        producer_instance_id="agent-7",
    )

    assert first.to_wire() == second.to_wire()
    assert (
        first.payload_sha256 == "22a5812a16129bd5c159a93cf99480db167ea892a3e0b45bdf7141455468ec28"
    )
    assert (
        sha256(first.to_wire()).hexdigest()
        == "77b1d2d709a4e0c123729a65fb4ac2812567a8265d1e28bd8241d66996195106"
    )


def test_truncation_corruption_and_unknown_versions_are_rejected() -> None:
    wire = _batch().to_wire()
    with pytest.raises(PayloadIntegrityError):
        BatchEnvelope.from_wire(wire[:-1])

    corrupt = bytearray(wire)
    corrupt[-1] ^= 1
    with pytest.raises((PayloadIntegrityError, UnsupportedVersionError)):
        BatchEnvelope.from_wire(bytes(corrupt))

    unknown_version = canonical_unpack(wire)
    unknown_version["protocol_version"] = [2, 0]
    with pytest.raises(UnsupportedVersionError):
        BatchEnvelope.from_wire(canonical_pack(unknown_version))


@pytest.mark.parametrize("boundary", [(1 << 63) - 1, 1 << 63, (1 << 64) - 1])
def test_uint64_boundaries_round_trip_canonically(boundary: int) -> None:
    record = EventRecord.audit(
        Cursor("uint64", "epoch", boundary),
        "boundary",
        {"boundary": boundary},
        occurred_at_ns=boundary,
    )
    batch = BatchEnvelope.from_records(
        [record],
        created_at_ns=boundary,
        producer_instance_id="boundary-test",
    )
    decoded = BatchEnvelope.from_wire(batch.to_wire())
    assert decoded.first_cursor.sequence == boundary
    assert decoded.created_at_ns == boundary
    assert decoded.records[0].occurred_at_ns == boundary
    assert decoded.records[0].payload["boundary"] == boundary


def test_values_above_uint64_are_rejected() -> None:
    with pytest.raises(ProtocolError, match="unsigned 64-bit"):
        Cursor("dataset", "epoch", 1 << 64)
    with pytest.raises(ProtocolError, match="unsigned 64-bit"):
        EventRecord.audit(
            Cursor("dataset", "epoch", 0),
            "bad-time",
            {},
            occurred_at_ns=1 << 64,
        )


def test_epoch_transition_is_typed_and_requires_sequence_zero() -> None:
    predecessor = Cursor("dataset", "epoch-1", 9)
    event = EventRecord.epoch_transition(
        Cursor("dataset", "epoch-2", 0),
        predecessor,
        "operator accepted an irrecoverable tail loss",
        occurred_at_ns=100,
    )
    assert event.name == EPOCH_TRANSITION_EVENT_NAME
    transition = event.transition()
    assert transition is not None
    assert transition.predecessor == predecessor
    assert transition.durable_reason.startswith("operator")

    with pytest.raises(SequenceError, match="sequence zero"):
        EventRecord.epoch_transition(
            Cursor("dataset", "epoch-2", 1),
            predecessor,
            "reason",
            occurred_at_ns=100,
        )
    with pytest.raises(ProtocolError, match="durable_reason"):
        EventRecord.epoch_transition(
            Cursor("dataset", "epoch-2", 0),
            predecessor,
            "",
            occurred_at_ns=100,
        )
