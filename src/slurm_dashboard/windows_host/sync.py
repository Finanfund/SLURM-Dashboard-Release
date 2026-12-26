"""Adapter-isolated, bounded durable synchronization owned by Windows."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from enum import StrEnum
from hashlib import sha256
from time import monotonic
from typing import Any, Protocol, cast

from slurm_dashboard.shared.protocol import (
    BatchEnvelope,
    Cursor,
    DurableAck,
    EventRecord,
    ReceivedAck,
)

logger = logging.getLogger(__name__)


class SyncState(StrEnum):
    OFFLINE = "offline"
    CONNECTING = "connecting"
    ONLINE = "online"
    DEGRADED = "degraded"
    PENDING_DECISION = "pending_decision"
    REPLAYING = "replaying"
    DISCARDING = "discarding"
    BACKPRESSURE = "backpressure"


class ReceivedBatchResult(Protocol):
    batch: BatchEnvelope
    ack: ReceivedAck
    wire_bytes: int


class DurableBatchResult(Protocol):
    ack: DurableAck


class GapRecord(Protocol):
    last_cursor: Cursor
    tail_batch_sha256: str


class BatchStore(Protocol):
    def open(self) -> object: ...

    def close(self) -> None: ...

    def receive(self, wire: bytes) -> Any: ...

    def make_durable(self, received: Any) -> Any: ...

    def make_durable_group(
        self,
        received_batches: Sequence[Any],
    ) -> Any: ...

    def durable_cursor(self, dataset_id: str) -> Cursor | None: ...

    def latest_gap(self, dataset_id: str) -> Any: ...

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
    ) -> Any: ...


class AgentSyncAdapter(Protocol):
    async def backlog(self) -> dict[str, Any]: ...

    async def next_batch(self, *, after_sequence: int | None = None) -> bytes | None: ...

    async def ack_received(self, received: ReceivedAck) -> None: ...

    async def ack_durable(self, durable: DurableAck) -> None: ...


StateListener = Callable[[SyncState], Awaitable[None]]
ReceivedRecordListener = Callable[[Sequence[EventRecord]], None]
Clock = Callable[[], float]


def _integer(
    payload: Mapping[str, Any],
    name: str,
    *,
    allow_none: bool = False,
) -> int | None:
    value = payload.get(name)
    if allow_none and value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"backlog {name} must be a non-negative integer")
    return value


@dataclass(frozen=True, slots=True)
class BacklogDecision:
    decision_id: str
    dataset_id: str
    stream_epoch: str
    first_sequence: int
    last_sequence: int
    pending_batches: int
    pending_records: int
    pending_bytes: int
    first_occurred_at_ns: int
    last_occurred_at_ns: int
    tail_batch_sha256: str
    node_local_free_bytes: int
    node_local_protected: bool
    capacity_state: str
    capacity_reason: str
    estimated_replay_seconds: float
    agent_durable_cursor: Cursor | None = None

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any]) -> BacklogDecision | None:
        pending_batches = cast(int, _integer(payload, "pending_batches"))
        if pending_batches == 0:
            return None
        pending_records = cast(int, _integer(payload, "pending_records"))
        pending_bytes = cast(int, _integer(payload, "pending_bytes"))
        first_sequence = cast(int, _integer(payload, "first_sequence"))
        last_sequence = cast(int, _integer(payload, "last_sequence"))
        first_time = cast(int, _integer(payload, "first_occurred_at_ns"))
        last_time = cast(int, _integer(payload, "last_occurred_at_ns"))
        free_bytes = cast(int, _integer(payload, "node_local_free_bytes"))
        dataset_id = payload.get("dataset_id")
        stream_epoch = payload.get("stream_epoch")
        tail_digest = payload.get("tail_batch_sha256")
        protected = payload.get("node_local_protected")
        if not isinstance(dataset_id, str) or not dataset_id:
            raise ValueError("backlog dataset_id is invalid")
        if not isinstance(stream_epoch, str) or not stream_epoch:
            raise ValueError("backlog stream_epoch is invalid")
        if (
            not isinstance(tail_digest, str)
            or len(tail_digest) != 64
            or any(character not in "0123456789abcdef" for character in tail_digest)
        ):
            raise ValueError("backlog tail_batch_sha256 is invalid")
        if not isinstance(protected, bool):
            raise ValueError("backlog node_local_protected must be boolean")
        if (
            first_sequence > last_sequence
            or first_time > last_time
            or pending_records == 0
            or pending_bytes == 0
        ):
            raise ValueError("backlog range or counters are inconsistent")
        agent_durable = payload.get("durable_cursor")
        agent_cursor = None if agent_durable is None else Cursor.from_wire(agent_durable)
        if agent_cursor is not None and (
            agent_cursor.dataset_id != dataset_id
            or agent_cursor.stream_epoch != stream_epoch
            or agent_cursor.sequence + 1 != first_sequence
        ):
            raise ValueError("backlog durable cursor does not precede its retained prefix")
        identity = {
            "dataset_id": dataset_id,
            "stream_epoch": stream_epoch,
            "first_sequence": first_sequence,
            "last_sequence": last_sequence,
            "pending_batches": pending_batches,
            "pending_records": pending_records,
            "pending_bytes": pending_bytes,
            "tail_batch_sha256": tail_digest,
        }
        decision_id = sha256(
            json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        estimated = max(
            0.1,
            pending_bytes / (8 * 1024 * 1024) + pending_batches / 3,
        )
        return cls(
            decision_id=decision_id,
            dataset_id=dataset_id,
            stream_epoch=stream_epoch,
            first_sequence=first_sequence,
            last_sequence=last_sequence,
            pending_batches=pending_batches,
            pending_records=pending_records,
            pending_bytes=pending_bytes,
            first_occurred_at_ns=first_time,
            last_occurred_at_ns=last_time,
            tail_batch_sha256=tail_digest,
            node_local_free_bytes=free_bytes,
            node_local_protected=protected,
            capacity_state=str(payload.get("capacity_state", "unknown")),
            capacity_reason=str(payload.get("capacity_reason", "")),
            estimated_replay_seconds=round(estimated, 2),
            agent_durable_cursor=agent_cursor,
        )

    @property
    def first_cursor(self) -> Cursor:
        return Cursor(self.dataset_id, self.stream_epoch, self.first_sequence)

    @property
    def last_cursor(self) -> Cursor:
        return Cursor(self.dataset_id, self.stream_epoch, self.last_sequence)

    def to_wire(self) -> dict[str, object]:
        return {
            "pending": True,
            "decision_id": self.decision_id,
            "dataset_id": self.dataset_id,
            "stream_epoch": self.stream_epoch,
            "first_sequence": self.first_sequence,
            "last_sequence": self.last_sequence,
            "pending_batches": self.pending_batches,
            "pending_records": self.pending_records,
            "pending_bytes": self.pending_bytes,
            "first_occurred_at_ns": self.first_occurred_at_ns,
            "last_occurred_at_ns": self.last_occurred_at_ns,
            "tail_batch_sha256": self.tail_batch_sha256,
            "node_local_free_bytes": self.node_local_free_bytes,
            "node_local_protected": self.node_local_protected,
            "capacity_state": self.capacity_state,
            "capacity_reason": self.capacity_reason,
            "estimated_replay_seconds": self.estimated_replay_seconds,
        }


@dataclass(slots=True)
class SyncWorker:
    store: BatchStore
    adapter: AgentSyncAdapter
    enabled: bool
    on_state: StateListener
    on_records_received: ReceivedRecordListener | None = None
    on_records_durable: ReceivedRecordListener | None = None
    on_gaps_changed: Callable[[], None] | None = None
    interval_seconds: float = 1.0
    flush_seconds: float = 300.0
    flush_bytes: int = 128 * 1024 * 1024
    flush_records: int = 4_096
    source_envelope_max_bytes: int = 32 * 1024 * 1024
    clock: Clock = monotonic
    state: SyncState = SyncState.OFFLINE
    _task: asyncio.Task[None] | None = None
    _start_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    _buffer: list[ReceivedBatchResult] = field(default_factory=list)
    _buffer_bytes: int = 0
    _buffer_records: int = 0
    _flush_deadline: float | None = None
    _received_sequence: int | None = None
    _session_ready: bool = False
    _decision: BacklogDecision | None = None
    _replay_cutoff: int | None = None
    _recovery_cutoff: int | None = None
    _decision_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    _run_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    last_error: str | None = None
    max_retry_seconds: float = 60.0
    repeated_error_log_seconds: float = 60.0
    _failure_count: int = 0
    _retry_after: float = 0.0
    _last_logged_error: str | None = None
    _last_failure_log_at: float | None = None

    def __post_init__(self) -> None:
        if (
            self.interval_seconds <= 0
            or self.flush_seconds <= 0
            or self.max_retry_seconds < self.interval_seconds
            or self.repeated_error_log_seconds <= 0
        ):
            raise ValueError("sync intervals must be positive")
        if (
            self.source_envelope_max_bytes <= 0
            or self.flush_bytes < self.source_envelope_max_bytes
            or self.flush_records <= 0
        ):
            raise ValueError("sync flush bounds must be positive and cover one envelope")

    async def start(self) -> None:
        async with self._start_lock:
            if self._task is not None and not self._task.done():
                return
            await asyncio.to_thread(self.store.open)
            async with self._run_lock:
                self._reset_session()
            if not self.enabled:
                await self._set_state(SyncState.OFFLINE)
                return
            await self._set_state(SyncState.CONNECTING)
            self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        async with self._start_lock:
            if self._task is not None:
                self._task.cancel()
                with suppress(asyncio.CancelledError):
                    await self._task
                self._task = None
            async with self._run_lock:
                if self._buffer:
                    try:
                        await asyncio.wait_for(self._flush_buffer(), timeout=10.0)
                    except Exception:
                        self._reset_buffer()
                self._reset_session()
            await asyncio.to_thread(self.store.close)
            await self._set_state(SyncState.OFFLINE)

    async def run_once(self) -> bool:
        async with self._run_lock:
            return await self._run_once_locked()

    async def _run_once_locked(self) -> bool:
        if not self.enabled:
            return False
        try:
            if self._decision is not None:
                await self._refresh_pending_decision()
                self._record_success()
                return False
            if not self._session_ready and not await self._handshake():
                self._record_success()
                return False

            did_work = False
            if (
                self._buffer
                and self._flush_deadline is not None
                and self.clock() >= self._flush_deadline
            ):
                await self._flush_buffer()
                did_work = True

            wire = await self.adapter.next_batch(after_sequence=self._received_sequence)
            if wire is None:
                self._record_success()
                await self._set_streaming_state()
                return did_work
            if len(wire) > self.source_envelope_max_bytes:
                raise ValueError("source envelope exceeds the configured hard byte limit")
            received = cast(
                ReceivedBatchResult,
                await asyncio.to_thread(self.store.receive, wire),
            )
            if self._buffer and (
                not self._compatible(self._buffer[-1].batch, received.batch)
                or self._buffer_bytes + received.wire_bytes > self.flush_bytes
                or self._buffer_records + received.batch.record_count > self.flush_records
            ):
                await self._flush_buffer()
            self._append_buffer(received)
            if self.on_records_received is not None:
                # Projection reads can hold its lock while decoding history.
                # Waiting here on the event loop freezes HTTP/WS/static requests.
                preview = asyncio.create_task(
                    asyncio.to_thread(self.on_records_received, received.batch.records)
                )
                try:
                    await asyncio.shield(preview)
                except asyncio.CancelledError:
                    # stop() must not close the projection or release _run_lock
                    # while this newly offloaded callback can still use SQLite.
                    with suppress(Exception):
                        await preview
                    raise
            await self.adapter.ack_received(received.ack)
            self._record_success()
            did_work = True

            cutoff = self._replay_cutoff
            recovery = self._recovery_cutoff
            if (
                self._buffer_bytes >= self.flush_bytes
                or self._buffer_records >= self.flush_records
                or (cutoff is not None and received.ack.cursor.sequence >= cutoff)
                or (recovery is not None and received.ack.cursor.sequence >= recovery)
            ):
                await self._flush_buffer()
            await self._set_streaming_state()
            return did_work
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._record_failure(exc)
            self._reset_buffer()
            self._session_ready = False
            await self._set_state(SyncState.DEGRADED)
            return False

    async def drain(self, *, timeout_seconds: float = 60.0) -> Cursor | None:
        """Receive and durably acknowledge the current Agent's complete Outbox."""

        if timeout_seconds <= 0:
            raise ValueError("drain timeout must be positive")
        deadline = self.clock() + timeout_seconds
        dataset_id: str | None = None
        while self.clock() < deadline:
            await self.run_once()
            async with self._run_lock:
                decision = await self._fetch_decision()
                if decision is None:
                    if self._buffer:
                        await self._flush_buffer()
                        continue
                    return (
                        await asyncio.to_thread(self.store.durable_cursor, dataset_id)
                        if dataset_id is not None
                        else None
                    )
                dataset_id = decision.dataset_id
                if (
                    self._decision is None
                    and self._session_ready
                    and self._received_sequence is not None
                    and self._received_sequence >= decision.last_sequence
                ):
                    await self._flush_buffer()
                    continue
            await asyncio.sleep(min(self.interval_seconds, 0.1))
        detail = f": {self.last_error}" if self.last_error else ""
        raise TimeoutError(f"timed out draining the Agent Outbox{detail}")

    async def backlog_status(self) -> dict[str, object]:
        async with self._decision_lock:
            if self._decision is not None:
                return {
                    **self._decision.to_wire(),
                    "sync_state": self.state.value,
                    "recovery": await self._rollback_recovery(self._decision),
                }
            decision = await self._fetch_decision()
            if decision is None:
                return {"pending": False, "sync_state": self.state.value}
            return {
                **decision.to_wire(),
                "sync_state": self.state.value,
                "recovery": await self._rollback_recovery(decision),
            }

    async def choose_replay(
        self, decision_id: str, *, confirm_missing: bool = False,
    ) -> dict[str, object]:
        async with self._run_lock, self._decision_lock:
            decision = await self._require_current_decision(decision_id)
            recovery = await self._rollback_recovery(decision)
            if recovery is not None:
                if not confirm_missing:
                    raise ValueError(
                        "本地历史发生回滚。请确认登记旧缺口并保留现有数据后恢复同步"
                    )
                await self._record_rollback_gap(decision)
            else:
                durable = await asyncio.to_thread(
                    self.store.durable_cursor, decision.dataset_id,
                )
                if durable is not None and (
                    (durable.stream_epoch == decision.stream_epoch
                     and decision.first_sequence > durable.sequence + 1)
                    or (durable.stream_epoch != decision.stream_epoch
                        and decision.first_sequence != 0)
                ):
                    raise ValueError("cannot replay across an unverified history gap")
            self._decision = None
            self._session_ready = True
            self._received_sequence = None
            self._replay_cutoff = decision.last_sequence
            await self._set_state(SyncState.REPLAYING)
            return {
                "status": "replaying",
                "decision_id": decision.decision_id,
                "through_sequence": decision.last_sequence,
                "recovery": recovery,
            }

    async def _rollback_recovery(self, decision: BacklogDecision) -> dict[str, object] | None:
        durable = await asyncio.to_thread(self.store.durable_cursor, decision.dataset_id)
        if (
            durable is None
            or durable.stream_epoch != decision.stream_epoch
            or durable.sequence + 1 >= decision.first_sequence
            or decision.agent_durable_cursor is None
        ):
            return None
        return {
            "kind": "local_rollback",
            "first_missing_sequence": durable.sequence + 1,
            "last_missing_sequence": decision.first_sequence - 1,
            "local_durable_cursor": durable.to_wire(),
            "agent_durable_cursor": decision.agent_durable_cursor.to_wire(),
        }

    async def _record_rollback_gap(self, decision: BacklogDecision) -> None:
        get_anchor = getattr(self.adapter, "durable_anchor", None)
        last_timestamp = getattr(self.store, "last_record_timestamp", None)
        if not callable(get_anchor) or not callable(last_timestamp):
            raise ValueError("Agent durable ledger is required for rollback recovery")
        anchor = await get_anchor()
        if not isinstance(anchor, dict):
            raise ValueError("Agent durable ledger is invalid")
        remote = Cursor.from_wire({
            key: anchor.get(key) for key in ("dataset_id", "stream_epoch", "sequence")
        })
        digest = anchor.get("batch_sha256")
        if (
            remote != decision.agent_durable_cursor
            or not isinstance(digest, str)
            or len(digest) != 64
            or any(character not in "0123456789abcdef" for character in digest)
        ):
            raise ValueError("Agent durable ledger changed or has an invalid digest")
        # Fence again after the metadata read. Appended batches are allowed;
        # removal/replacement of the selected retained prefix is not.
        await self._require_current_decision(decision.decision_id)
        durable = await asyncio.to_thread(self.store.durable_cursor, decision.dataset_id)
        if durable is None or durable.stream_epoch != decision.stream_epoch:
            raise ValueError("local durable cursor changed during rollback recovery")
        first_time = await asyncio.to_thread(last_timestamp, durable) + 1
        last_time = decision.first_occurred_at_ns - 1
        if first_time > last_time:
            raise ValueError("retained history timestamps do not bracket the missing range")
        first = Cursor(durable.dataset_id, durable.stream_epoch, durable.sequence + 1)
        identity = {
            "kind": "local_rollback",
            "first": first.to_wire(),
            "last": remote.to_wire(),
            "batch_sha256": digest,
        }
        await asyncio.to_thread(
            self.store.record_gap,
            first_cursor=first,
            last_cursor=remote,
            tail_batch_sha256=digest,
            decision_id=sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest(),
            reason="local history rollback; operator preserved all retained Agent backlog",
            first_occurred_at_ns=first_time,
            last_occurred_at_ns=last_time,
        )
        # No ACK is sent for this already-pruned prefix. Retained batches must
        # still pass through normal verification, local persistence and ACKs.
        if self.on_gaps_changed is not None:
            await asyncio.to_thread(self.on_gaps_changed)

    async def choose_discard(
        self,
        decision_id: str,
        *,
        confirmed: bool,
    ) -> dict[str, object]:
        if not confirmed:
            raise ValueError("discard requires explicit confirmation")
        async with self._decision_lock:
            decision = await self._require_current_decision(decision_id)
            durable = await asyncio.to_thread(
                self.store.durable_cursor,
                decision.dataset_id,
            )
            if (
                durable is None
                or durable.stream_epoch != decision.stream_epoch
                or durable.sequence == (1 << 64) - 1
                or decision.first_sequence != durable.sequence + 1
            ):
                raise ValueError("discard range is not immediately after the durable cursor")
            await self._set_state(SyncState.DISCARDING)
            try:
                marker = await asyncio.to_thread(
                    self.store.record_gap,
                    first_cursor=decision.first_cursor,
                    last_cursor=decision.last_cursor,
                    tail_batch_sha256=decision.tail_batch_sha256,
                    decision_id=decision.decision_id,
                    reason="operator confirmed discard of offline backlog",
                    first_occurred_at_ns=decision.first_occurred_at_ns,
                    last_occurred_at_ns=decision.last_occurred_at_ns,
                )
                if self.on_gaps_changed is not None:
                    await asyncio.to_thread(self.on_gaps_changed)
                await self.adapter.ack_durable(
                    DurableAck(decision.last_cursor, decision.tail_batch_sha256)
                )
            except Exception:
                self._decision = None
                self._session_ready = False
                await self._set_state(SyncState.DEGRADED)
                raise
            self._decision = None
            self._session_ready = True
            self._received_sequence = decision.last_sequence
            await self._set_state(SyncState.ONLINE)
            return {
                "status": "discarded",
                "decision_id": decision.decision_id,
                "gap": marker.last_cursor.to_wire(),
            }

    async def _handshake(self) -> bool:
        decision = await self._fetch_decision()
        if decision is None:
            self._session_ready = True
            self._received_sequence = None
            await self._set_state(SyncState.ONLINE)
            return True

        latest_gap = await asyncio.to_thread(
            self.store.latest_gap,
            decision.dataset_id,
        )
        if (
            latest_gap is not None
            and latest_gap.last_cursor.stream_epoch == decision.stream_epoch
            and decision.first_sequence <= latest_gap.last_cursor.sequence
            and latest_gap.last_cursor.sequence <= decision.last_sequence
        ):
            await self.adapter.ack_durable(
                DurableAck(latest_gap.last_cursor, latest_gap.tail_batch_sha256)
            )
            decision = await self._fetch_decision()
            if decision is None:
                self._session_ready = True
                self._received_sequence = None
                await self._set_state(SyncState.ONLINE)
                return True

        durable = await asyncio.to_thread(
            self.store.durable_cursor,
            decision.dataset_id,
        )
        if durable is None:
            self._session_ready = True
            self._received_sequence = None
            await self._set_state(SyncState.ONLINE)
            return True
        if durable.stream_epoch != decision.stream_epoch:
            if decision.first_sequence == 0:
                self._decision = None
                self._session_ready = True
                self._received_sequence = None
                self._replay_cutoff = decision.last_sequence
                await self._set_state(SyncState.REPLAYING)
                return True
            self._decision = decision
            await self._set_state(SyncState.BACKPRESSURE)
            return False
        if decision.first_sequence <= durable.sequence:
            self._session_ready = True
            self._received_sequence = durable.sequence
            self._recovery_cutoff = durable.sequence
            await self._set_state(SyncState.CONNECTING)
            return True
        if durable.sequence != (1 << 64) - 1 and decision.first_sequence == durable.sequence + 1:
            self._decision = None
            self._session_ready = True
            self._received_sequence = durable.sequence
            self._replay_cutoff = decision.last_sequence
            await self._set_state(SyncState.REPLAYING)
            return True
        self._decision = decision
        await self._set_state(SyncState.BACKPRESSURE)
        return False

    async def _refresh_pending_decision(self) -> None:
        selected = self._decision
        current = await self._fetch_decision()
        if current is None:
            self._decision = None
            self._session_ready = True
            await self._set_state(SyncState.ONLINE)
            return
        if selected is None or not self._contains_selected_prefix(current, selected):
            self._decision = current
        await self._set_state(SyncState.PENDING_DECISION)

    async def _require_current_decision(self, decision_id: str) -> BacklogDecision:
        if not decision_id:
            raise ValueError("decision_id is required")
        selected = self._decision
        if selected is None or selected.decision_id != decision_id:
            raise ValueError("backlog decision is stale; refresh before choosing")
        current = await self._fetch_decision()
        if current is None:
            raise ValueError("there is no pending backlog")
        if not self._contains_selected_prefix(current, selected):
            self._decision = current
            raise ValueError("backlog changed; refresh before choosing")
        return selected

    async def _fetch_decision(self) -> BacklogDecision | None:
        payload = await self.adapter.backlog()
        return BacklogDecision.from_payload(payload)

    def _append_buffer(self, received: ReceivedBatchResult) -> None:
        if not self._buffer:
            self._flush_deadline = self.clock() + self.flush_seconds
        self._buffer.append(received)
        self._buffer_bytes += received.wire_bytes
        self._buffer_records += received.batch.record_count
        self._received_sequence = received.ack.cursor.sequence

    @staticmethod
    def _contains_selected_prefix(
        current: BacklogDecision,
        selected: BacklogDecision,
    ) -> bool:
        return (
            current.dataset_id == selected.dataset_id
            and current.stream_epoch == selected.stream_epoch
            and current.first_sequence == selected.first_sequence
            and current.last_sequence >= selected.last_sequence
        )

    async def _flush_buffer(self) -> None:
        if not self._buffer:
            return
        buffered = tuple(self._buffer)
        durable = cast(
            DurableBatchResult,
            await asyncio.to_thread(self._make_group_durable, buffered),
        )
        if self.on_records_durable is not None:
            records = tuple(
                record for received in buffered for record in received.batch.records
            )
            await asyncio.to_thread(self.on_records_durable, records)
        await self.adapter.ack_durable(durable.ack)
        tail = durable.ack.cursor.sequence
        self._reset_buffer(keep_received_sequence=tail)
        if self._replay_cutoff is not None and tail >= self._replay_cutoff:
            self._replay_cutoff = None
        if self._recovery_cutoff is not None and tail >= self._recovery_cutoff:
            self._recovery_cutoff = None

    def _make_group_durable(
        self,
        buffered: Sequence[ReceivedBatchResult],
    ) -> DurableBatchResult:
        group = getattr(self.store, "make_durable_group", None)
        if callable(group):
            result = cast(DurableBatchResult, group(buffered))
        else:
            result = None
            for received in buffered:
                result = self.store.make_durable(received)
        if result is None:
            raise RuntimeError("cannot flush an empty durability group")
        return result

    def _reset_buffer(self, *, keep_received_sequence: int | None = None) -> None:
        self._buffer.clear()
        self._buffer_bytes = 0
        self._buffer_records = 0
        self._flush_deadline = None
        self._received_sequence = keep_received_sequence

    def _reset_session(self) -> None:
        self._reset_buffer()
        self._session_ready = False
        self._decision = None
        self._replay_cutoff = None
        self._recovery_cutoff = None

    @staticmethod
    def _compatible(previous: BatchEnvelope, current: BatchEnvelope) -> bool:
        return (
            previous.dataset_id == current.dataset_id
            and previous.stream_epoch == current.stream_epoch
            and previous.release_sha256 == current.release_sha256
            and previous.producer_instance_id == current.producer_instance_id
            and previous.protocol_version == current.protocol_version
            and previous.schema_version == current.schema_version
            and previous.last_sequence != (1 << 64) - 1
            and current.first_sequence == previous.last_sequence + 1
        )

    async def _set_streaming_state(self) -> None:
        if self._decision is not None:
            await self._set_state(SyncState.PENDING_DECISION)
        elif self._replay_cutoff is not None:
            await self._set_state(SyncState.REPLAYING)
        else:
            await self._set_state(SyncState.ONLINE)

    async def _run(self) -> None:
        while True:
            did_work = await self.run_once()
            if not did_work:
                retry_delay = max(0.0, self._retry_after - self.clock())
                await asyncio.sleep(max(self.interval_seconds, retry_delay))

    def _record_failure(self, exc: Exception) -> None:
        detail = f"{type(exc).__name__}: {exc}"
        now = self.clock()
        self.last_error = detail
        self._failure_count += 1
        delay = min(
            self.max_retry_seconds,
            self.interval_seconds * (2 ** min(self._failure_count - 1, 16)),
        )
        self._retry_after = now + delay
        should_log = (
            self._last_failure_log_at is None
            or detail != self._last_logged_error
            or now - self._last_failure_log_at >= self.repeated_error_log_seconds
        )
        if should_log:
            logger.exception(
                "cluster history synchronization failed; retrying in %.1fs",
                delay,
            )
            self._last_logged_error = detail
            self._last_failure_log_at = now

    def _record_success(self) -> None:
        if self._failure_count:
            logger.info(
                "cluster history synchronization recovered after %d failure(s)",
                self._failure_count,
            )
        self.last_error = None
        self._failure_count = 0
        self._retry_after = 0.0
        self._last_logged_error = None
        self._last_failure_log_at = None

    async def _set_state(self, state: SyncState) -> None:
        if self.state == state:
            return
        self.state = state
        await self.on_state(state)


def ack_payload(received: ReceivedAck, durable: DurableAck) -> dict[str, object]:
    """A single adapter point for compatibility acknowledgement changes."""
    return {"received": ack_document(received), "durable": ack_document(durable)}


def ack_document(ack: ReceivedAck | DurableAck) -> dict[str, object]:
    return {
        "cursor": ack.cursor.to_wire(),
        "batch_sha256": ack.batch_sha256,
        "stage": ack.stage.value,
    }
