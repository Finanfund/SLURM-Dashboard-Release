from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from threading import Event, Timer

import pytest

from slurm_dashboard.shared.protocol import (
    BatchEnvelope,
    Cursor,
    DurableAck,
    EventRecord,
    ReceivedAck,
)
from slurm_dashboard.windows_host.persistence import SegmentStore
from slurm_dashboard.windows_host.sync import SyncState, SyncWorker


def _batch(sequence: int, *, epoch: str = "epoch-1") -> BatchEnvelope:
    return BatchEnvelope.from_records(
        [
            EventRecord.audit(
                Cursor("dataset", epoch, sequence),
                "sample",
                {"sequence": sequence},
                occurred_at_ns=sequence * 1_000_000_000,
            )
        ],
        producer_instance_id="agent",
    )


class MemoryAdapter:
    def __init__(self, batches: list[BatchEnvelope]) -> None:
        self.batches = batches
        self.next_calls = 0
        self.received: list[ReceivedAck] = []
        self.durable: list[DurableAck] = []
        self.fail_next_durable = False

    async def backlog(self) -> dict[str, object]:
        if not self.batches:
            return {
                "dataset_id": "dataset",
                "stream_epoch": "epoch-1",
                "pending_batches": 0,
                "pending_records": 0,
                "pending_bytes": 0,
                "first_sequence": None,
                "last_sequence": None,
                "first_occurred_at_ns": None,
                "last_occurred_at_ns": None,
                "tail_batch_sha256": None,
                "node_local_free_bytes": 1024,
                "node_local_protected": True,
            }
        return {
            "dataset_id": "dataset",
            "stream_epoch": self.batches[0].stream_epoch,
            "pending_batches": len(self.batches),
            "pending_records": sum(batch.record_count for batch in self.batches),
            "pending_bytes": sum(len(batch.to_wire()) for batch in self.batches),
            "first_sequence": self.batches[0].first_sequence,
            "last_sequence": self.batches[-1].last_sequence,
            "first_occurred_at_ns": self.batches[0].records[0].occurred_at_ns,
            "last_occurred_at_ns": self.batches[-1].records[-1].occurred_at_ns,
            "tail_batch_sha256": self.batches[-1].payload_sha256,
            "node_local_free_bytes": 1024,
            "node_local_protected": True,
            "capacity_state": "PROTECTED",
            "capacity_reason": "test",
        }

    async def next_batch(self, *, after_sequence: int | None = None) -> bytes | None:
        self.next_calls += 1
        for batch in self.batches:
            if after_sequence is None or batch.last_sequence > after_sequence:
                return batch.to_wire()
        return None

    async def ack_received(self, received: ReceivedAck) -> None:
        self.received.append(received)

    async def ack_durable(self, durable: DurableAck) -> None:
        if self.fail_next_durable:
            self.fail_next_durable = False
            raise ConnectionError("simulated lost durable ACK response")
        self.durable.append(durable)
        self.batches = [
            batch for batch in self.batches if batch.last_sequence > durable.cursor.sequence
        ]


async def _ignore_state(_state: SyncState) -> None:
    return None


class RollbackAdapter(MemoryAdapter):
    """Original Agent ledger is ahead of the restored Windows catalog."""

    def __init__(self) -> None:
        super().__init__([_batch(4), _batch(5), _batch(6)])
        self.anchor: dict[str, object] = {
            **Cursor("dataset", "epoch-1", 3).to_wire(),
            "batch_sha256": _batch(3).payload_sha256,
        }

    async def backlog(self) -> dict[str, object]:
        payload = await super().backlog()
        payload["durable_cursor"] = (
            self.durable[-1].cursor.to_wire() if self.durable
            else Cursor("dataset", "epoch-1", 3).to_wire()
        )
        return payload

    async def durable_anchor(self) -> dict[str, object]:
        return dict(self.anchor)


@pytest.mark.asyncio
async def test_rollback_replays_every_retained_record_and_only_marks_missing_prefix(
    tmp_path: Path,
) -> None:
    with SegmentStore(tmp_path) as store:
        store.ingest(_batch(1).to_wire())
        adapter = RollbackAdapter()
        changed = []
        worker = SyncWorker(
            store=store, adapter=adapter, enabled=True, on_state=_ignore_state,
            on_gaps_changed=lambda: changed.append(store.gap_markers("dataset")),
            flush_records=1,
        )
        assert await worker.run_once() is False
        assert worker.state is SyncState.BACKPRESSURE
        # A blocked handshake must reach the recoverable decision state.
        assert await worker.run_once() is False
        assert worker.state is SyncState.PENDING_DECISION
        status = await worker.backlog_status()
        recovery = status["recovery"]
        assert recovery["kind"] == "local_rollback"
        assert recovery["first_missing_sequence"] == 2
        assert recovery["last_missing_sequence"] == 3
        with pytest.raises(ValueError, match="本地历史发生回滚"):
            await worker.choose_replay(str(status["decision_id"]))
        assert not store.gap_markers("dataset")
        assert not adapter.durable and not adapter.received
        # The selected retained prefix remains valid while new samples append.
        adapter.batches.append(_batch(7))
        await worker.choose_replay(str(status["decision_id"]), confirm_missing=True)
        marker, = store.gap_markers("dataset")
        assert marker.first_cursor == Cursor("dataset", "epoch-1", 2)
        assert marker.last_cursor == Cursor("dataset", "epoch-1", 3)
        assert marker.tail_batch_sha256 == _batch(3).payload_sha256
        assert marker.tail_batch_sha256 != _batch(6).payload_sha256
        assert marker.first_occurred_at_ns == 1_000_000_001
        assert marker.last_occurred_at_ns == 3_999_999_999
        assert len(changed) == 1
        assert not adapter.durable  # Never ACK the still-retained suffix early.
        assert [b.last_sequence for b in adapter.batches] == [4, 5, 6, 7]
        for _ in range(4):
            assert await worker.run_once()
        assert not adapter.batches
        assert [ack.cursor.sequence for ack in adapter.durable] == [4, 5, 6, 7]
        assert [r.cursor.sequence for r in store.iter_durable_records()] == [1, 4, 5, 6, 7]
        assert store.durable_cursor("dataset").sequence == 7


@pytest.mark.asyncio
@pytest.mark.parametrize("change", [
    {"dataset_id": "foreign"}, {"stream_epoch": "foreign"}, {"sequence": 4},
    {"batch_sha256": None}, {"batch_sha256": "0" * 63}, {"batch_sha256": "Z" * 64},
])
async def test_rollback_refuses_invalid_agent_anchor_without_ack_or_gap(
    tmp_path: Path, change: dict[str, object],
) -> None:
    with SegmentStore(tmp_path) as store:
        store.ingest(_batch(1).to_wire())
        adapter = RollbackAdapter()
        adapter.anchor.update(change)
        worker = SyncWorker(
            store=store, adapter=adapter, enabled=True, on_state=_ignore_state,
        )
        await worker.run_once()
        status = await worker.backlog_status()
        with pytest.raises(ValueError):
            await worker.choose_replay(str(status["decision_id"]), confirm_missing=True)
        assert store.durable_cursor("dataset").sequence == 1
        assert not store.gap_markers("dataset")
        assert not adapter.received and not adapter.durable
        assert [b.last_sequence for b in adapter.batches] == [4, 5, 6]


@pytest.mark.asyncio
async def test_restart_after_committed_rollback_gap_resumes_without_acknowledging_gap(
    tmp_path: Path,
) -> None:
    adapter = RollbackAdapter()
    with SegmentStore(tmp_path) as store:
        store.ingest(_batch(1).to_wire())
        worker = SyncWorker(
            store=store, adapter=adapter, enabled=True, on_state=_ignore_state,
        )
        await worker.run_once()
        status = await worker.backlog_status()
        await worker.choose_replay(str(status["decision_id"]), confirm_missing=True)
        assert not adapter.durable
    # Simulate shutdown before the first retained batch has been fetched.
    with SegmentStore(tmp_path) as store:
        worker = SyncWorker(
            store=store, adapter=adapter, enabled=True, on_state=_ignore_state,
            flush_records=1,
        )
        for _ in range(3):
            assert await worker.run_once()
        assert [ack.cursor.sequence for ack in adapter.durable] == [4, 5, 6]
        assert [r.cursor.sequence for r in store.iter_durable_records()] == [1, 4, 5, 6]
        assert len(store.gap_markers("dataset")) == 1


@pytest.mark.asyncio
async def test_unproven_gap_cannot_be_replayed_even_with_confirmation(tmp_path: Path) -> None:
    with SegmentStore(tmp_path) as store:
        store.ingest(_batch(1).to_wire())
        adapter = MemoryAdapter([_batch(4)])
        worker = SyncWorker(
            store=store, adapter=adapter, enabled=True, on_state=_ignore_state,
        )
        await worker.run_once()
        status = await worker.backlog_status()
        with pytest.raises(ValueError, match="unverified history gap"):
            await worker.choose_replay(str(status["decision_id"]), confirm_missing=True)
        assert not store.gap_markers("dataset") and not adapter.durable


@pytest.mark.asyncio
async def test_received_projection_wait_does_not_block_event_loop(tmp_path: Path) -> None:
    entered = Event()
    release = Event()

    def blocked_preview(_records: object) -> None:
        entered.set()
        assert release.wait(5)

    watchdog = Timer(3, release.set)
    watchdog.start()
    with SegmentStore(tmp_path) as store:
        worker = SyncWorker(
            store=store, adapter=MemoryAdapter([_batch(1)]), enabled=True,
            on_state=_ignore_state, on_records_received=blocked_preview,
        )
        task = asyncio.create_task(worker.run_once())
        try:
            assert await asyncio.to_thread(entered.wait, 4)
            # The loop must run while the callback still waits for its DB lock.
            await asyncio.sleep(0)
            assert not release.is_set()
        finally:
            release.set()
            watchdog.cancel()
            assert await task
    assert len(worker.adapter.received) == 1


@pytest.mark.asyncio
async def test_cancelled_preview_finishes_before_releasing_projection(tmp_path: Path) -> None:
    entered = Event()
    release = Event()
    finished = Event()

    def blocked_preview(_records: object) -> None:
        entered.set()
        assert release.wait(5)
        finished.set()

    watchdog = Timer(3, release.set)
    watchdog.start()
    with SegmentStore(tmp_path) as store:
        worker = SyncWorker(
            store=store, adapter=MemoryAdapter([_batch(1)]), enabled=True,
            on_state=_ignore_state, on_records_received=blocked_preview,
        )
        task = asyncio.create_task(worker.run_once())
        try:
            assert await asyncio.to_thread(entered.wait, 4)
            task.cancel()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            assert not task.done()
            assert worker._run_lock.locked()
        finally:
            release.set()
            watchdog.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert finished.is_set()
        assert not worker.adapter.received


@pytest.mark.asyncio
async def test_worker_start_is_idempotent(tmp_path: Path) -> None:
    worker = SyncWorker(
        store=SegmentStore(tmp_path),
        adapter=MemoryAdapter([]),
        enabled=True,
        on_state=_ignore_state,
        interval_seconds=0.01,
    )

    await asyncio.gather(worker.start(), worker.start())
    first_task = worker._task

    assert first_task is not None
    assert worker._task is first_task
    await worker.stop()


@pytest.mark.asyncio
async def test_worker_groups_source_batches_into_one_bounded_segment(tmp_path: Path) -> None:
    store = SegmentStore(tmp_path).open()
    adapter = MemoryAdapter([_batch(1), _batch(2), _batch(3)])
    worker = SyncWorker(
        store=store,
        adapter=adapter,
        enabled=True,
        on_state=_ignore_state,
        flush_records=3,
    )
    try:
        assert await worker.run_once()
        assert await worker.run_once()
        assert store.durable_cursor("dataset") is None
        assert await worker.run_once()
        assert store.durable_cursor("dataset") == Cursor("dataset", "epoch-1", 3)
        assert len(list(store.segments_dir.glob("*.segment"))) == 1
        assert [ack.cursor.sequence for ack in adapter.received] == [1, 2, 3]
        assert [ack.cursor.sequence for ack in adapter.durable] == [3]
    finally:
        store.close()


@pytest.mark.asyncio
async def test_reconnected_contiguous_backlog_replays_automatically(tmp_path: Path) -> None:
    store = SegmentStore(tmp_path).open()
    store.ingest(_batch(1).to_wire())
    adapter = MemoryAdapter([_batch(2), _batch(3)])
    worker = SyncWorker(
        store=store,
        adapter=adapter,
        enabled=True,
        on_state=_ignore_state,
        flush_records=10,
    )
    try:
        assert await worker.run_once()
        assert await worker.run_once()
        assert store.durable_cursor("dataset") == Cursor("dataset", "epoch-1", 3)
        assert worker.state.value == SyncState.ONLINE.value
        assert adapter.next_calls == 2
    finally:
        store.close()


@pytest.mark.asyncio
async def test_valid_successor_epoch_transition_replays_automatically(tmp_path: Path) -> None:
    store = SegmentStore(tmp_path).open()
    store.ingest(_batch(1, epoch="epoch-old").to_wire())
    predecessor = Cursor("dataset", "epoch-old", 1)
    transition = BatchEnvelope.from_records(
        [
            EventRecord.epoch_transition(
                Cursor("dataset", "epoch-new", 0),
                predecessor,
                "explicit backend replacement",
                occurred_at_ns=0,
            )
        ],
        producer_instance_id="agent-new",
    )
    adapter = MemoryAdapter([transition, _batch(1, epoch="epoch-new")])
    worker = SyncWorker(
        store=store,
        adapter=adapter,
        enabled=True,
        on_state=_ignore_state,
        flush_records=2,
    )
    try:
        assert await worker.run_once()
        assert await worker.run_once()
        assert store.durable_cursor("dataset") == Cursor("dataset", "epoch-new", 1)
        assert adapter.batches == []
        assert worker.state is SyncState.ONLINE
    finally:
        store.close()


@pytest.mark.asyncio
async def test_lifecycle_restart_discards_old_received_cursor_before_new_epoch(
    tmp_path: Path,
) -> None:
    store = SegmentStore(tmp_path).open()
    store.ingest(_batch(1, epoch="epoch-old").to_wire())
    transition = BatchEnvelope.from_records(
        [
            EventRecord.epoch_transition(
                Cursor("dataset", "epoch-new", 0),
                Cursor("dataset", "epoch-old", 1),
                "running backend switch",
                occurred_at_ns=0,
            )
        ],
        producer_instance_id="agent-new",
    )
    adapter = MemoryAdapter([transition, _batch(1, epoch="epoch-new")])
    worker = SyncWorker(
        store=store,
        adapter=adapter,
        enabled=True,
        on_state=_ignore_state,
        interval_seconds=0.001,
        flush_records=2,
    )
    worker._session_ready = True
    worker._received_sequence = 999

    await worker.start()
    try:
        for _ in range(1000):
            if not adapter.batches:
                break
            await asyncio.sleep(0.001)
        assert adapter.batches == []
        assert store.durable_cursor("dataset") == Cursor("dataset", "epoch-new", 1)
    finally:
        await worker.stop()


@pytest.mark.asyncio
async def test_drain_forces_complete_outbox_durable_before_deadline(tmp_path: Path) -> None:
    store = SegmentStore(tmp_path).open()
    adapter = MemoryAdapter([_batch(1), _batch(2), _batch(3)])
    worker = SyncWorker(
        store=store,
        adapter=adapter,
        enabled=True,
        on_state=_ignore_state,
        flush_records=100,
        flush_seconds=300,
    )
    try:
        durable = await worker.drain(timeout_seconds=1)
        assert durable == Cursor("dataset", "epoch-1", 3)
        assert adapter.batches == []
    finally:
        store.close()


@pytest.mark.asyncio
async def test_reconnected_noncontiguous_backlog_stays_fail_closed(tmp_path: Path) -> None:
    store = SegmentStore(tmp_path).open()
    store.ingest(_batch(1).to_wire())
    adapter = MemoryAdapter([_batch(3)])
    worker = SyncWorker(
        store=store,
        adapter=adapter,
        enabled=True,
        on_state=_ignore_state,
    )
    try:
        assert await worker.run_once() is False
        assert worker.state is SyncState.BACKPRESSURE
        assert adapter.next_calls == 0
        status = await worker.backlog_status()
        with pytest.raises(ValueError, match="unverified history gap"):
            await worker.choose_replay(str(status["decision_id"]))
        assert adapter.next_calls == 0
        assert not adapter.durable and not store.gap_markers("dataset")
    finally:
        store.close()


@pytest.mark.asyncio
async def test_discard_gap_survives_lost_ack_and_is_retried_on_handshake(
    tmp_path: Path,
) -> None:
    store = SegmentStore(tmp_path).open()
    store.ingest(_batch(1).to_wire())
    adapter = MemoryAdapter([_batch(2), _batch(3)])
    worker = SyncWorker(
        store=store,
        adapter=adapter,
        enabled=True,
        on_state=_ignore_state,
    )
    try:
        worker._decision = await worker._fetch_decision()
        assert worker._decision is not None
        worker.state = SyncState.PENDING_DECISION
        status = await worker.backlog_status()
        adapter.fail_next_durable = True
        with pytest.raises(ConnectionError, match="lost durable ACK"):
            await worker.choose_discard(
                str(status["decision_id"]),
                confirmed=True,
            )
        assert store.durable_cursor("dataset") == Cursor("dataset", "epoch-1", 3)
        assert len(store.gap_markers("dataset")) == 1
        assert adapter.batches

        assert await worker.run_once() is False
        assert adapter.batches == []
        assert adapter.durable[-1].cursor == Cursor("dataset", "epoch-1", 3)
        assert worker.state is SyncState.ONLINE
    finally:
        store.close()


@pytest.mark.asyncio
async def test_discard_cutoff_leaves_data_appended_after_the_visible_decision(
    tmp_path: Path,
) -> None:
    store = SegmentStore(tmp_path).open()
    store.ingest(_batch(1).to_wire())
    adapter = MemoryAdapter([_batch(2)])
    worker = SyncWorker(
        store=store,
        adapter=adapter,
        enabled=True,
        on_state=_ignore_state,
    )
    try:
        worker._decision = await worker._fetch_decision()
        assert worker._decision is not None
        worker.state = SyncState.PENDING_DECISION
        selected = await worker.backlog_status()
        adapter.batches.append(_batch(3))
        await worker.choose_discard(
            str(selected["decision_id"]),
            confirmed=True,
        )
        assert store.durable_cursor("dataset") == Cursor("dataset", "epoch-1", 2)
        assert len(store.gap_markers("dataset")) == 1
        assert [batch.last_sequence for batch in adapter.batches] == [3]
    finally:
        store.close()


@pytest.mark.asyncio
async def test_flush_deadline_bounds_received_only_ram_tail(tmp_path: Path) -> None:
    now = [10.0]
    store = SegmentStore(tmp_path).open()
    adapter = MemoryAdapter([_batch(1)])
    worker = SyncWorker(
        store=store,
        adapter=adapter,
        enabled=True,
        on_state=_ignore_state,
        flush_seconds=5,
        clock=lambda: now[0],
    )
    try:
        assert await worker.run_once()
        assert store.durable_cursor("dataset") is None
        now[0] = 15.0
        assert await worker.run_once()
        assert store.durable_cursor("dataset") == Cursor("dataset", "epoch-1", 1)
        assert adapter.batches == []
    finally:
        store.close()


@pytest.mark.asyncio
async def test_received_records_update_live_local_projection_before_group_flush(
    tmp_path: Path,
) -> None:
    store = SegmentStore(tmp_path).open()
    batch = _batch(1)
    adapter = MemoryAdapter([batch])
    projected: list[EventRecord] = []
    durable: list[EventRecord] = []
    worker = SyncWorker(
        store=store,
        adapter=adapter,
        enabled=True,
        on_state=_ignore_state,
        on_records_received=lambda records: projected.extend(records),
        on_records_durable=lambda records: durable.extend(records),
        flush_records=10,
        flush_seconds=300,
    )
    try:
        assert await worker.run_once()
        assert projected == list(batch.records)
        assert durable == []
        assert store.durable_cursor("dataset") is None
    finally:
        await worker.stop()
    assert durable == list(batch.records)


@pytest.mark.asyncio
async def test_worker_preserves_actionable_error_until_a_successful_poll(tmp_path: Path) -> None:
    class RecoveringAdapter(MemoryAdapter):
        fail_once = True

        async def next_batch(self, *, after_sequence: int | None = None) -> bytes | None:
            if self.fail_once:
                self.fail_once = False
                raise ConnectionError("tunnel interrupted")
            return await super().next_batch(after_sequence=after_sequence)

    store = SegmentStore(tmp_path).open()
    adapter = RecoveringAdapter([])
    worker = SyncWorker(
        store=store,
        adapter=adapter,
        enabled=True,
        on_state=_ignore_state,
    )
    try:
        assert await worker.run_once() is False
        assert worker.state is SyncState.DEGRADED
        assert worker.last_error == "ConnectionError: tunnel interrupted"
        assert await worker.run_once() is False
        assert worker.state is SyncState.ONLINE
        assert worker.last_error is None
    finally:
        store.close()


@pytest.mark.asyncio
async def test_repeated_tunnel_failures_back_off_and_rate_limit_error_logs(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    class FailingAdapter(MemoryAdapter):
        fail = True

        async def backlog(self) -> dict[str, object]:
            if self.fail:
                raise ConnectionError("tunnel interrupted")
            return await super().backlog()

    now = [100.0]
    store = SegmentStore(tmp_path).open()
    adapter = FailingAdapter([])
    worker = SyncWorker(
        store=store,
        adapter=adapter,
        enabled=True,
        on_state=_ignore_state,
        clock=lambda: now[0],
    )
    sync_logger = logging.getLogger("slurm_dashboard.windows_host.sync")
    original_level = sync_logger.level
    original_propagate = sync_logger.propagate
    sync_logger.setLevel(logging.ERROR)
    sync_logger.propagate = False
    sync_logger.addHandler(caplog.handler)
    try:
        for _ in range(4):
            assert await worker.run_once() is False
        failures = [
            record
            for record in caplog.records
            if record.message.startswith("cluster history synchronization failed")
        ]
        assert len(failures) == 1
        assert worker._retry_after - now[0] == 8.0

        now[0] += 61.0
        assert await worker.run_once() is False
        failures = [
            record
            for record in caplog.records
            if record.message.startswith("cluster history synchronization failed")
        ]
        assert len(failures) == 2

        adapter.fail = False
        assert await worker.run_once() is False
        assert worker.last_error is None
        assert worker._retry_after == 0.0
    finally:
        sync_logger.removeHandler(caplog.handler)
        sync_logger.setLevel(original_level)
        sync_logger.propagate = original_propagate
        store.close()
