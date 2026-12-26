from __future__ import annotations

import shutil
import sqlite3
from collections.abc import Callable
from pathlib import Path

import pytest

from slurm_dashboard.shared import (
    BatchEnvelope,
    Cursor,
    EventRecord,
    ProtocolError,
)
from slurm_dashboard.windows_host.persistence import (
    CatalogCorruptionError,
    EpochMismatchError,
    GapError,
    OverlapError,
    PublishOutcome,
    SegmentStore,
    StoreHaltedError,
)


def _record(
    sequence: int,
    *,
    dataset: str = "dataset",
    epoch: str = "epoch-1",
    value: int | None = None,
) -> EventRecord:
    return EventRecord.audit(
        Cursor(dataset, epoch, sequence),
        "sample.recorded",
        {"value": sequence if value is None else value},
        occurred_at_ns=sequence,
    )


def _batch(
    start: int,
    count: int = 1,
    *,
    dataset: str = "dataset",
    epoch: str = "epoch-1",
    value_for: Callable[[int], int] | None = None,
    created_at_ns: int | None = None,
) -> BatchEnvelope:
    records = tuple(
        _record(
            sequence,
            dataset=dataset,
            epoch=epoch,
            value=None if value_for is None else value_for(sequence),
        )
        for sequence in range(start, start + count)
    )
    return BatchEnvelope.from_records(
        records,
        created_at_ns=7_000 + start if created_at_ns is None else created_at_ns,
        producer_instance_id="agent",
    )


def _transition_batch(
    predecessor: Cursor,
    *,
    epoch: str = "epoch-2",
    reason: str = "predecessor tail was irrecoverably lost",
    count: int = 1,
) -> BatchEnvelope:
    records = [
        EventRecord.epoch_transition(
            Cursor(predecessor.dataset_id, epoch, 0),
            predecessor,
            reason,
            occurred_at_ns=10_000,
        )
    ]
    records.extend(
        _record(
            sequence,
            dataset=predecessor.dataset_id,
            epoch=epoch,
        )
        for sequence in range(1, count)
    )
    return BatchEnvelope.from_records(
        records,
        created_at_ns=11_000,
        producer_instance_id="agent-successor",
    )


def _raise_on(step_name: str) -> Callable[[str, BatchEnvelope], None]:
    def fault(step: str, _batch: BatchEnvelope) -> None:
        if step == step_name:
            raise RuntimeError(f"simulated crash at {step}")

    return fault


def test_constructor_and_import_do_not_create_storage(tmp_path: Path) -> None:
    root = tmp_path / "durable-state"
    store = SegmentStore(root)
    assert not root.exists()
    assert not store.is_open


def test_received_ack_is_observable_before_durable_ack(tmp_path: Path) -> None:
    batch = _batch(0)
    with SegmentStore(tmp_path) as store:
        received = store.receive(batch.to_wire())
        assert received.ack.cursor == batch.last_cursor
        assert received.ack.batch_sha256 == batch.payload_sha256
        assert store.durable_cursor("dataset") is None

        result = store.make_durable(received)
        assert result.ack.cursor == batch.last_cursor
        assert result.outcome is PublishOutcome.PERSISTED
        assert store.durable_cursor("dataset") == batch.last_cursor


def test_contiguous_source_batches_share_one_local_durable_segment(
    tmp_path: Path,
) -> None:
    batches = [_batch(sequence) for sequence in range(3)]
    with SegmentStore(tmp_path) as store:
        received = [store.receive(batch.to_wire()) for batch in batches]
        result = store.make_durable_group(received)

        assert result.ack.cursor == batches[-1].last_cursor
        assert result.ack.batch_sha256 == batches[-1].payload_sha256
        assert store.durable_cursor("dataset") == Cursor("dataset", "epoch-1", 2)
        assert len(list(store.segments_dir.glob("*.segment"))) == 1
        assert store.ingest(batches[1].to_wire()).outcome is PublishOutcome.DUPLICATE


def test_durable_record_iteration_skips_fully_projected_segments(tmp_path: Path) -> None:
    with SegmentStore(tmp_path) as store:
        store.ingest(_batch(0, count=2).to_wire())
        store.ingest(_batch(2, count=2).to_wire())

        remaining = list(
            store.iter_durable_records_after({("dataset", "epoch-1"): 1})
        )
        complete = list(store.iter_durable_records())

    assert [record.cursor.sequence for record in remaining] == [2, 3]
    assert [record.cursor.sequence for record in complete] == [0, 1, 2, 3]


def test_gap_marker_is_atomic_idempotent_and_reconstructs_the_cursor(
    tmp_path: Path,
) -> None:
    with SegmentStore(tmp_path) as store:
        store.ingest(_batch(0).to_wire())
        marker = store.record_gap(
            first_cursor=Cursor("dataset", "epoch-1", 1),
            last_cursor=Cursor("dataset", "epoch-1", 3),
            tail_batch_sha256="a" * 64,
            decision_id="b" * 64,
            reason="operator confirmed discarded offline backlog",
            first_occurred_at_ns=10,
            last_occurred_at_ns=30,
        )
        duplicate = store.record_gap(
            first_cursor=Cursor("dataset", "epoch-1", 1),
            last_cursor=Cursor("dataset", "epoch-1", 3),
            tail_batch_sha256="a" * 64,
            decision_id="b" * 64,
            reason="operator confirmed discarded offline backlog",
            first_occurred_at_ns=10,
            last_occurred_at_ns=30,
        )
        assert duplicate == marker
        assert store.durable_cursor("dataset") == Cursor("dataset", "epoch-1", 3)
        assert store.ingest(_batch(4).to_wire()).outcome is PublishOutcome.PERSISTED
        with pytest.raises(OverlapError, match="discarded gap"):
            store.ingest(_batch(1).to_wire())

    with SegmentStore(tmp_path) as recovered:
        assert recovered.halt_reason is None
        assert recovered.durable_cursor("dataset") == Cursor("dataset", "epoch-1", 4)
        assert recovered.gap_markers("dataset") == (marker,)


def test_duplicate_and_out_of_order_batches_never_cross_gap(
    tmp_path: Path,
) -> None:
    with SegmentStore(tmp_path) as store:
        first = _batch(0)
        assert store.ingest(first.to_wire()).outcome is PublishOutcome.PERSISTED
        assert store.ingest(first.to_wire()).outcome is PublishOutcome.DUPLICATE

        with pytest.raises(GapError):
            store.ingest(_batch(2).to_wire())
        assert store.durable_cursor("dataset") == Cursor(
            "dataset",
            "epoch-1",
            0,
        )

        second = store.ingest(_batch(1).to_wire())
        assert second.outcome is PublishOutcome.PERSISTED
        assert second.durable.cursor == Cursor("dataset", "epoch-1", 1)


def test_partial_overlap_verifies_prefix_and_persists_only_suffix(
    tmp_path: Path,
) -> None:
    with SegmentStore(tmp_path) as store:
        store.ingest(_batch(0, 3).to_wire())
        replay = _batch(1, 4)
        result = store.ingest(replay.to_wire())

        assert result.outcome is PublishOutcome.PARTIAL_REPLAY
        assert result.durable.cursor == replay.last_cursor
        assert result.durable.batch_sha256 == replay.payload_sha256
        assert store.durable_cursor("dataset") == Cursor(
            "dataset",
            "epoch-1",
            4,
        )
        names = {path.name for path in (tmp_path / "segments").glob("*.segment")}
        assert any("-0-2-" in name for name in names)
        assert any("-3-4-" in name for name in names)
        assert not any("-1-4-" in name for name in names)


def test_overlap_is_idempotent_across_batch_boundaries_in_both_directions(
    tmp_path: Path,
) -> None:
    with SegmentStore(tmp_path) as store:
        store.ingest(_batch(0, 2).to_wire())
        store.ingest(_batch(2, 2).to_wire())

        spanning_replay = store.ingest(_batch(0, 4).to_wire())
        contained_replay = store.ingest(_batch(1, 2).to_wire())
        assert spanning_replay.outcome is PublishOutcome.DUPLICATE
        assert contained_replay.outcome is PublishOutcome.DUPLICATE
        assert store.durable_cursor("dataset") == Cursor(
            "dataset",
            "epoch-1",
            3,
        )


def test_conflicting_overlap_is_rejected_without_advancing(
    tmp_path: Path,
) -> None:
    with SegmentStore(tmp_path) as store:
        store.ingest(_batch(0, 3).to_wire())
        conflict = _batch(
            1,
            3,
            value_for=lambda sequence: 999 if sequence == 2 else sequence,
        )
        with pytest.raises(OverlapError, match="sequence 2"):
            store.ingest(conflict.to_wire())
        assert store.durable_cursor("dataset") == Cursor(
            "dataset",
            "epoch-1",
            2,
        )


def test_explicit_epoch_transition_is_atomic_and_rebuilt_on_restart(
    tmp_path: Path,
) -> None:
    with SegmentStore(tmp_path) as store:
        store.ingest(_batch(0, 2).to_wire())
        transition = _transition_batch(
            Cursor("dataset", "epoch-1", 1),
            count=2,
        )
        result = store.ingest(transition.to_wire())
        assert result.durable.cursor == Cursor("dataset", "epoch-2", 1)

    with SegmentStore(tmp_path) as recovered:
        assert recovered.halt_reason is None
        assert recovered.durable_cursor("dataset") == Cursor(
            "dataset",
            "epoch-2",
            1,
        )
        predecessor_replay = recovered.ingest(_batch(0, 2).to_wire())
        assert predecessor_replay.outcome is PublishOutcome.DUPLICATE


def test_silent_or_inaccurate_epoch_transitions_are_rejected(
    tmp_path: Path,
) -> None:
    with SegmentStore(tmp_path) as store:
        store.ingest(_batch(0, 2).to_wire())

        with pytest.raises(EpochMismatchError, match="transition"):
            store.ingest(_batch(0, epoch="epoch-2").to_wire())
        wrong_predecessor = _transition_batch(
            Cursor("dataset", "epoch-1", 0),
        )
        with pytest.raises(EpochMismatchError, match="predecessor"):
            store.ingest(wrong_predecessor.to_wire())
        with pytest.raises(ProtocolError, match="durable_reason"):
            _transition_batch(
                Cursor("dataset", "epoch-1", 1),
                reason="   ",
            )


@pytest.mark.parametrize("boundary", [(1 << 63) - 1, 1 << 63, (1 << 64) - 1])
def test_sqlite_round_trips_full_uint64_range(
    tmp_path: Path,
    boundary: int,
) -> None:
    dataset = f"dataset-{boundary}"
    batch = _batch(
        boundary,
        dataset=dataset,
        created_at_ns=boundary,
    )
    with SegmentStore(tmp_path) as store:
        store.ingest(batch.to_wire())
        assert store.durable_cursor(dataset) == Cursor(
            dataset,
            "epoch-1",
            boundary,
        )
        connection = sqlite3.connect(store.catalog_path)
        row = connection.execute(
            """
            SELECT typeof(first_sequence), hex(first_sequence),
                   typeof(last_sequence), hex(last_sequence),
                   typeof(created_at_ns), hex(created_at_ns)
            FROM catalog_segments WHERE dataset_id = ?
            """,
            (dataset,),
        ).fetchone()
        connection.close()
        expected_hex = boundary.to_bytes(8, "big").hex().upper()
        assert row == (
            "blob",
            expected_hex,
            "blob",
            expected_hex,
            "blob",
            expected_hex,
        )

    with SegmentStore(tmp_path) as recovered:
        assert recovered.durable_cursor(dataset) == Cursor(
            dataset,
            "epoch-1",
            boundary,
        )


def test_crash_before_publish_discards_valid_and_corrupt_partials(
    tmp_path: Path,
) -> None:
    store = SegmentStore(tmp_path).open()
    with pytest.raises(RuntimeError, match="after_partial_fsync"):
        store.persist(
            _batch(0),
            fault_hook=_raise_on("after_partial_fsync"),
        )
    corrupt_partial = tmp_path / "segments" / "corrupt.segment.partial"
    corrupt_partial.write_bytes(b"not-a-segment")
    store.close()

    with SegmentStore(tmp_path) as recovered:
        assert recovered.last_reconciliation.removed_partials == 2
        assert recovered.durable_cursor("dataset") is None


def test_orphan_final_after_publish_is_registered_on_restart(
    tmp_path: Path,
) -> None:
    store = SegmentStore(tmp_path).open()
    with pytest.raises(RuntimeError, match="after_publish"):
        store.persist(_batch(0), fault_hook=_raise_on("after_publish"))
    store.close()

    with SegmentStore(tmp_path) as recovered:
        assert recovered.last_reconciliation.registered_orphans == 1
        assert recovered.durable_cursor("dataset") == Cursor(
            "dataset",
            "epoch-1",
            0,
        )


def test_orphan_epoch_transition_rebuilds_chain_on_restart(
    tmp_path: Path,
) -> None:
    store = SegmentStore(tmp_path).open()
    store.ingest(_batch(0, 2).to_wire())
    transition = _transition_batch(Cursor("dataset", "epoch-1", 1))
    with pytest.raises(RuntimeError, match="after_publish"):
        store.persist(
            transition,
            fault_hook=_raise_on("after_publish"),
        )
    store.close()

    with SegmentStore(tmp_path) as recovered:
        assert recovered.last_reconciliation.registered_orphans == 1
        assert recovered.durable_cursor("dataset") == Cursor(
            "dataset",
            "epoch-2",
            0,
        )


def test_corrupt_orphan_is_quarantined_without_advancing(
    tmp_path: Path,
) -> None:
    with SegmentStore(tmp_path):
        pass
    orphan = tmp_path / "segments" / "corrupt.segment"
    orphan.write_bytes(b"invalid")

    with SegmentStore(tmp_path) as recovered:
        assert recovered.halt_reason is None
        assert recovered.last_reconciliation.quarantined_orphans == 1
        assert not orphan.exists()
        assert (tmp_path / "quarantine" / orphan.name).exists()


def test_missing_or_corrupt_catalogued_segment_halts_restart(
    tmp_path: Path,
) -> None:
    missing_root = tmp_path / "missing"
    with SegmentStore(missing_root) as store:
        store.ingest(_batch(0).to_wire())
        next((missing_root / "segments").glob("*.segment")).unlink()
    with SegmentStore(missing_root) as recovered:
        assert "missing segment" in (recovered.halt_reason or "")
        with pytest.raises(StoreHaltedError):
            recovered.ingest(_batch(1).to_wire())

    corrupt_root = tmp_path / "corrupt"
    with SegmentStore(corrupt_root) as store:
        store.ingest(_batch(0).to_wire())
        segment = next((corrupt_root / "segments").glob("*.segment"))
        segment.write_bytes(segment.read_bytes()[:-1])
    with SegmentStore(corrupt_root) as recovered:
        assert "truncated" in (recovered.halt_reason or "")
        with pytest.raises(StoreHaltedError):
            recovered.durable_cursor("dataset")


def test_catalogued_payload_validation_is_deferred_until_replay(tmp_path: Path) -> None:
    with SegmentStore(tmp_path) as store:
        store.ingest(_batch(0).to_wire())
        segment = next((tmp_path / "segments").glob("*.segment"))
        raw = bytearray(segment.read_bytes())
        raw[-1] ^= 1
        segment.write_bytes(raw)

    with SegmentStore(tmp_path) as recovered:
        assert recovered.halt_reason is None
        assert recovered.durable_cursor("dataset") == Cursor("dataset", "epoch-1", 0)
        with pytest.raises(CatalogCorruptionError):
            list(recovered.iter_durable_records())


def test_clean_restart_does_not_decode_catalogued_payloads(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with SegmentStore(tmp_path) as store:
        store.ingest(_batch(0).to_wire())
        store.ingest(_batch(1).to_wire())

    def fail_decode(_cls: type[BatchEnvelope], _raw: bytes) -> BatchEnvelope:
        raise AssertionError("catalogued payloads must stay lazy during startup")

    monkeypatch.setattr(BatchEnvelope, "from_wire", classmethod(fail_decode))
    with SegmentStore(tmp_path) as recovered:
        assert recovered.halt_reason is None
        assert recovered.durable_cursor("dataset") == Cursor("dataset", "epoch-1", 1)


def test_received_without_durable_replays_after_restart(
    tmp_path: Path,
) -> None:
    batch = _batch(0)
    store = SegmentStore(tmp_path).open()
    received = store.receive(batch.to_wire())
    assert received.ack.cursor == Cursor("dataset", "epoch-1", 0)
    assert store.durable_cursor("dataset") is None

    with pytest.raises(RuntimeError, match="after_publish"):
        store.make_durable(
            received,
            fault_hook=_raise_on("after_publish"),
        )
    assert store.durable_cursor("dataset") is None
    store.close()

    with SegmentStore(tmp_path) as recovered:
        replay = recovered.ingest(batch.to_wire())
        assert replay.received.stage.value == "received"
        assert replay.durable.stage.value == "durable"
        assert replay.outcome is PublishOutcome.DUPLICATE


def test_crash_after_catalog_retries_as_verified_duplicate(
    tmp_path: Path,
) -> None:
    batch = _batch(0, 2)
    store = SegmentStore(tmp_path).open()
    received = store.receive(batch.to_wire())
    with pytest.raises(RuntimeError, match="after_catalog"):
        store.make_durable(
            received,
            fault_hook=_raise_on("after_catalog"),
        )
    assert store.durable_cursor("dataset") == batch.last_cursor
    store.close()

    with SegmentStore(tmp_path) as recovered:
        replay = recovered.ingest(batch.to_wire())
        assert replay.outcome is PublishOutcome.DUPLICATE
        assert replay.durable.batch_sha256 == batch.payload_sha256


def test_uncommitted_integer_catalog_migrates_to_uint64_blobs(
    tmp_path: Path,
) -> None:
    batch = _batch(0)
    source = tmp_path / "source"
    with SegmentStore(source) as store:
        store.ingest(batch.to_wire())
    segment = next((source / "segments").glob("*.segment"))

    legacy = tmp_path / "legacy"
    (legacy / "segments").mkdir(parents=True)
    shutil.copy2(segment, legacy / "segments" / segment.name)
    connection = sqlite3.connect(legacy / "catalog.sqlite3")
    connection.executescript(
        """
        CREATE TABLE catalog_segments (
            dataset_id TEXT NOT NULL,
            stream_epoch TEXT NOT NULL,
            first_sequence INTEGER NOT NULL,
            last_sequence INTEGER NOT NULL,
            payload_sha256 TEXT NOT NULL,
            filename TEXT NOT NULL UNIQUE,
            created_at_ns INTEGER NOT NULL,
            PRIMARY KEY (dataset_id, stream_epoch, first_sequence)
        );
        CREATE TABLE durable_cursors (
            dataset_id TEXT PRIMARY KEY,
            stream_epoch TEXT NOT NULL,
            sequence INTEGER NOT NULL
        );
        CREATE TABLE store_state (
            singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
            halted_reason TEXT
        );
        INSERT INTO store_state VALUES (1, NULL);
        """
    )
    connection.execute(
        """
        INSERT INTO catalog_segments VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (
            batch.dataset_id,
            batch.stream_epoch,
            batch.first_sequence,
            batch.last_sequence,
            batch.payload_sha256,
            segment.name,
            batch.created_at_ns,
        ),
    )
    connection.execute(
        "INSERT INTO durable_cursors VALUES (?, ?, ?)",
        (batch.dataset_id, batch.stream_epoch, batch.last_sequence),
    )
    connection.commit()
    connection.close()

    with SegmentStore(legacy) as migrated:
        assert migrated.durable_cursor("dataset") == batch.last_cursor
        migrated_connection = sqlite3.connect(migrated.catalog_path)
        row = migrated_connection.execute(
            """
            SELECT typeof(first_sequence), typeof(created_at_ns)
            FROM catalog_segments
            """
        ).fetchone()
        version = migrated_connection.execute("PRAGMA user_version").fetchone()
        migrated_connection.close()
        assert row == ("blob", "blob")
        assert version == (3,)
