"""Full in-memory live history plus a durable node-local ordered Outbox."""

from __future__ import annotations

import base64
import bisect
import json
import os
import time
from collections.abc import Mapping
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path
from typing import Any, ClassVar

from slurm_dashboard.shared.protocol import BatchEnvelope, Cursor, EventKind, EventRecord

from .local_logs import _fsync_parent
from .slurm import SlurmSnapshot


class OutboxError(RuntimeError):
    """The node-local Outbox cannot safely preserve stream continuity."""


class OutboxCapacityExceeded(OutboxError):
    """Publishing another immutable batch would exceed the Outbox byte ceiling."""


@dataclass(frozen=True, slots=True)
class _PendingBatchMetadata:
    first_sequence: int
    last_sequence: int
    record_count: int
    first_occurred_at_ns: int
    last_occurred_at_ns: int
    payload_sha256: str
    wire_bytes: int


class AgentOutbox:
    """Immutable one-event batches deleted only by a matching durable ACK."""

    def __init__(
        self,
        directory: Path,
        *,
        dataset_id: str,
        stream_epoch: str,
        producer_instance_id: str,
        release_sha256: str = "",
        max_bytes: int = 2 * 1024 * 1024 * 1024,
    ) -> None:
        if max_bytes < 1:
            raise ValueError("Outbox max_bytes must be positive")
        self._directory = directory
        self.dataset_id = dataset_id
        self.stream_epoch = stream_epoch
        self.producer_instance_id = producer_instance_id
        self.release_sha256 = release_sha256
        self.max_bytes = max_bytes
        self._started = False
        self._durable_sequence = -1
        self._durable_batch_sha256 = ""
        self._paths: list[Path] = []
        self._sequence_index: dict[int, Path] = {}
        self._metadata_index: dict[int, _PendingBatchMetadata] = {}
        self._pending_bytes = 0
        self._pending_records = 0
        self._write_blocked = False

    def start(self) -> None:
        self._directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self._durable_sequence, self._durable_batch_sha256 = self._load_durable_state()
        # Fail closed if any published batch in this epoch is corrupt.
        paths = sorted(self._directory.glob("event-*.batch"))
        sequence_index: dict[int, Path] = {}
        metadata_index: dict[int, _PendingBatchMetadata] = {}
        retained: list[Path] = []
        deleted = False
        pending_bytes = 0
        pending_records = 0
        for path in paths:
            batch = self._load_path(path)
            sequence = self._sequence_from_path(path)
            if batch.first_sequence != sequence or batch.last_sequence != sequence:
                raise OutboxError(f"Outbox filename cursor does not match batch: {path.name}")
            if sequence in sequence_index:
                raise OutboxError(f"duplicate sequence in Outbox: {sequence}")
            if sequence <= self._durable_sequence:
                if (
                    sequence == self._durable_sequence
                    and self._durable_batch_sha256
                    and batch.payload_sha256 != self._durable_batch_sha256
                ):
                    raise OutboxError("durable ledger digest conflicts with published batch")
                path.unlink()
                deleted = True
                continue
            sequence_index[sequence] = path
            retained.append(path)
            wire_bytes = path.stat().st_size
            metadata = self._metadata(batch, wire_bytes)
            metadata_index[sequence] = metadata
            pending_bytes += wire_bytes
            pending_records += metadata.record_count
        self._validate_pending_continuity(sequence_index)
        if deleted:
            _fsync_parent(self._directory / "durable-recovery")
        self._paths = retained
        self._sequence_index = sequence_index
        self._metadata_index = metadata_index
        self._pending_bytes = pending_bytes
        self._pending_records = pending_records
        self._write_blocked = pending_bytes >= self.max_bytes
        self._started = True

    def append(self, event: EventRecord) -> BatchEnvelope:
        if not self._started:
            raise RuntimeError("Outbox has not been started")
        if (
            event.cursor.dataset_id != self.dataset_id
            or event.cursor.stream_epoch != self.stream_epoch
        ):
            raise OutboxError("event cursor does not belong to this Outbox stream")
        batch = BatchEnvelope.from_records(
            [event],
            release_sha256=self.release_sha256,
            producer_instance_id=self.producer_instance_id,
        )
        if batch.first_sequence <= self._durable_sequence:
            raise OutboxError("event sequence is already covered by the durable ACK")
        existing_path = self._sequence_index.get(batch.first_sequence)
        if existing_path is not None:
            existing = self._load_path(existing_path)
            if existing.payload_sha256 != batch.payload_sha256:
                raise OutboxError("conflicting batch already exists for sequence")
            return existing
        expected = self.highest_sequence() + 1
        if self.highest_sequence() < 0:
            if batch.first_sequence not in {0, 1}:
                raise OutboxError("first Outbox sequence must be zero or one")
        elif batch.first_sequence != expected:
            raise OutboxError(
                f"Outbox sequence is not contiguous: expected {expected}, "
                f"received {batch.first_sequence}"
            )
        target = self._path_for(batch)
        temporary = target.with_suffix(".batch.partial")
        wire = batch.to_wire()
        if self._pending_bytes + len(wire) > self.max_bytes:
            self._write_blocked = True
            raise OutboxCapacityExceeded(
                "publishing the batch would exceed the Outbox byte ceiling"
            )
        with temporary.open("wb") as handle:
            handle.write(wire)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        _fsync_parent(target)
        self._paths.append(target)
        self._paths.sort(key=self._sequence_from_path)
        self._sequence_index[batch.first_sequence] = target
        metadata = self._metadata(batch, len(wire))
        self._metadata_index[batch.first_sequence] = metadata
        self._pending_bytes += len(wire)
        self._pending_records += metadata.record_count
        return batch

    def pending(self, *, after_sequence: int = -1, limit: int = 128) -> list[BatchEnvelope]:
        result: list[BatchEnvelope] = []
        paths = self._batch_paths()
        start = bisect.bisect_right(paths, after_sequence, key=self._sequence_from_path)
        stop = min(len(paths), start + max(1, min(limit, 1024)))
        for index in range(start, stop):
            result.append(self._load_path(paths[index]))
        return result

    def durable_ack(self, cursor: Cursor, *, batch_sha256: str = "") -> int:
        """Delete complete batches only for a matching dataset/epoch durable cursor."""

        if cursor.dataset_id != self.dataset_id or cursor.stream_epoch != self.stream_epoch:
            raise OutboxError("durable ACK belongs to a different dataset or epoch")
        if not self._valid_digest(batch_sha256):
            raise OutboxError("durable ACK batch digest is required")
        if cursor.sequence < self._durable_sequence:
            return 0
        if cursor.sequence == self._durable_sequence:
            if batch_sha256 != self._durable_batch_sha256:
                raise OutboxError("durable ACK digest conflicts with the durable ledger")
            return 0
        self._validate_pending_continuity(self._sequence_index)
        exact_path = self._sequence_index.get(cursor.sequence)
        if exact_path is None:
            raise OutboxError("durable ACK does not end at a pending batch cursor")
        exact = self._load_path(exact_path)
        if exact.payload_sha256 != batch_sha256:
            raise OutboxError("durable ACK batch digest does not match the pending batch")
        self._publish_durable_sequence(cursor.sequence, exact.payload_sha256)
        deleted = 0
        retained: list[Path] = []
        for path in self._paths:
            sequence = self._sequence_from_path(path)
            if sequence > cursor.sequence:
                retained.append(path)
                continue
            size = path.stat().st_size
            path.unlink()
            self._sequence_index.pop(sequence, None)
            metadata = self._metadata_index.pop(sequence)
            self._pending_bytes -= size
            self._pending_records -= metadata.record_count
            deleted += 1
        self._paths = retained
        if deleted:
            _fsync_parent(self._directory / "ack")
            self._write_blocked = False
        self._durable_sequence = cursor.sequence
        self._durable_batch_sha256 = exact.payload_sha256
        return deleted

    def validate_received_ack(self, cursor: Cursor, *, batch_sha256: str) -> None:
        """Validate a received-stage ACK without changing durable Outbox state."""

        if cursor.dataset_id != self.dataset_id or cursor.stream_epoch != self.stream_epoch:
            raise OutboxError("received ACK belongs to a different dataset or epoch")
        if cursor.sequence < self._durable_sequence:
            raise OutboxError("received ACK is older than the durable cursor")
        if cursor.sequence == self._durable_sequence:
            if batch_sha256 != self._durable_batch_sha256:
                raise OutboxError("received ACK digest conflicts with the durable ledger")
            return
        exact_path = self._sequence_index.get(cursor.sequence)
        if exact_path is None:
            raise OutboxError("received ACK does not end at a pending batch cursor")
        exact = self._load_path(exact_path)
        if exact.payload_sha256 != batch_sha256:
            raise OutboxError("received ACK batch digest does not match the pending batch")

    @property
    def durable_cursor(self) -> Cursor | None:
        if self._durable_sequence < 0:
            return None
        return Cursor(self.dataset_id, self.stream_epoch, self._durable_sequence)

    def pending_bytes(self) -> int:
        return self._pending_bytes

    @property
    def write_blocked(self) -> bool:
        return self._write_blocked

    def highest_sequence(self) -> int:
        return max(self._sequence_index, default=self._durable_sequence)

    def backlog_summary(self) -> dict[str, Any]:
        """Return an O(1) summary without rescanning or reopening Outbox files."""

        if not self._paths:
            return {
                "dataset_id": self.dataset_id,
                "stream_epoch": self.stream_epoch,
                "pending_batches": 0,
                "pending_records": 0,
                "pending_bytes": 0,
                "first_sequence": None,
                "last_sequence": None,
                "first_occurred_at_ns": None,
                "last_occurred_at_ns": None,
                "tail_batch_sha256": None,
                "durable_cursor": (
                    None if self.durable_cursor is None else self.durable_cursor.to_wire()
                ),
                "write_blocked": self._write_blocked,
                "limit_bytes": self.max_bytes,
            }
        first = self._metadata_index[self._sequence_from_path(self._paths[0])]
        last = self._metadata_index[self._sequence_from_path(self._paths[-1])]
        return {
            "dataset_id": self.dataset_id,
            "stream_epoch": self.stream_epoch,
            "pending_batches": len(self._paths),
            "pending_records": self._pending_records,
            "pending_bytes": self._pending_bytes,
            "first_sequence": first.first_sequence,
            "last_sequence": last.last_sequence,
            "first_occurred_at_ns": first.first_occurred_at_ns,
            "last_occurred_at_ns": last.last_occurred_at_ns,
            "tail_batch_sha256": last.payload_sha256,
            "durable_cursor": (
                None if self.durable_cursor is None else self.durable_cursor.to_wire()
            ),
            "write_blocked": self._write_blocked,
            "limit_bytes": self.max_bytes,
        }

    def wire_payload(self, *, after_sequence: int = -1, limit: int = 128) -> dict[str, Any]:
        batches = self.pending(after_sequence=after_sequence, limit=limit)
        return {
            "dataset_id": self.dataset_id,
            "stream_epoch": self.stream_epoch,
            "batches": [
                {
                    "first_sequence": batch.first_sequence,
                    "last_sequence": batch.last_sequence,
                    "payload_sha256": batch.payload_sha256,
                    "wire_b64": base64.b64encode(batch.to_wire()).decode("ascii"),
                }
                for batch in batches
            ],
            "pending_bytes": self.pending_bytes(),
        }

    def _path_for(self, batch: BatchEnvelope) -> Path:
        return self._directory / (
            f"event-{batch.first_sequence:020d}-{batch.payload_sha256[:16]}.batch"
        )

    def _batch_paths(self) -> list[Path]:
        if self._started:
            return list(self._paths)
        if not self._directory.exists():
            return []
        return sorted(self._directory.glob("event-*.batch"))

    @staticmethod
    def _sequence_from_path(path: Path) -> int:
        try:
            return int(path.name.split("-", 2)[1])
        except (IndexError, ValueError) as error:
            raise OutboxError(f"invalid Outbox batch filename: {path.name}") from error

    def _load_path(self, path: Path) -> BatchEnvelope:
        try:
            batch = BatchEnvelope.from_wire(path.read_bytes())
        except (OSError, ValueError) as error:
            raise OutboxError(f"corrupt Outbox batch: {path.name}") from error
        if batch.dataset_id != self.dataset_id or batch.stream_epoch != self.stream_epoch:
            raise OutboxError(f"foreign stream batch in Outbox: {path.name}")
        return batch

    @staticmethod
    def _metadata(batch: BatchEnvelope, wire_bytes: int) -> _PendingBatchMetadata:
        return _PendingBatchMetadata(
            first_sequence=batch.first_sequence,
            last_sequence=batch.last_sequence,
            record_count=batch.record_count,
            first_occurred_at_ns=batch.records[0].occurred_at_ns,
            last_occurred_at_ns=batch.records[-1].occurred_at_ns,
            payload_sha256=batch.payload_sha256,
            wire_bytes=wire_bytes,
        )

    def _ack_path(self) -> Path:
        return self._directory / "durable-ack.json"

    def _load_durable_state(self) -> tuple[int, str]:
        path = self._ack_path()
        if not path.exists():
            return -1, ""
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise OutboxError("durable ACK ledger is corrupt") from error
        if (
            document.get("dataset_id") != self.dataset_id
            or document.get("stream_epoch") != self.stream_epoch
            or not isinstance(document.get("sequence"), int)
            or isinstance(document.get("sequence"), bool)
            or document["sequence"] < 0
        ):
            raise OutboxError("durable ACK ledger belongs to a foreign or invalid stream")
        digest = document.get("batch_sha256")
        if not self._valid_digest(digest):
            raise OutboxError("durable ACK ledger batch digest is invalid")
        return int(document["sequence"]), digest

    @staticmethod
    def _valid_digest(value: object) -> bool:
        return isinstance(value, str) and len(value) == 64 and all(
            character in "0123456789abcdef" for character in value
        )

    def _validate_pending_continuity(self, sequences: Mapping[int, object]) -> None:
        ordered = sorted(sequences)
        if not ordered:
            return
        if self._durable_sequence >= 0:
            expected_first = self._durable_sequence + 1
            if ordered[0] != expected_first:
                raise OutboxError(
                    f"Outbox sequence gap after durable cursor: expected {expected_first}, "
                    f"found {ordered[0]}"
                )
        elif ordered[0] not in {0, 1}:
            raise OutboxError("first Outbox sequence must be zero or one")
        for previous, current in pairwise(ordered):
            if current != previous + 1:
                raise OutboxError(
                    f"Outbox sequence gap: expected {previous + 1}, found {current}"
                )

    def _publish_durable_sequence(self, sequence: int, batch_sha256: str) -> None:
        target = self._ack_path()
        temporary = target.with_suffix(".json.partial")
        document = {
            "dataset_id": self.dataset_id,
            "stream_epoch": self.stream_epoch,
            "sequence": sequence,
            "batch_sha256": batch_sha256,
        }
        with temporary.open("w", encoding="utf-8", newline="\n") as handle:
            json.dump(document, handle, sort_keys=True, separators=(",", ":"))
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        _fsync_parent(target)


class LiveHistory:
    """Bounded agent-side hot history backed by the durable Windows store."""

    _ACTIVE_STATES: ClassVar[set[str]] = {
        "PENDING",
        "CONFIGURING",
        "RUNNING",
        "COMPLETING",
        "SUSPENDED",
    }
    _HOT_TAIL_SECONDS: ClassVar[float] = 24 * 60 * 60
    _COMPACT_POINTS: ClassVar[int] = 4096

    def __init__(self, *, dataset_id: str, stream_epoch: str, outbox: AgentOutbox) -> None:
        self.dataset_id = dataset_id
        self.stream_epoch = stream_epoch
        self.outbox = outbox
        self.snapshot: dict[str, Any] | None = None
        self.node_history: dict[str, list[dict[str, Any]]] = {}
        self.job_history: dict[str, list[dict[str, Any]]] = {}
        self.node_history_times: dict[str, list[float]] = {}
        self.job_history_times: dict[str, list[float]] = {}
        self.archived_jobs: dict[str, dict[str, Any]] = {}
        self.next_sequence = 1
        self._next_history_trim_at = 0.0

    def reconcile_sequence(self) -> None:
        self.next_sequence = max(self.next_sequence, self.outbox.highest_sequence() + 1)

    def record(self, snapshot: SlurmSnapshot) -> EventRecord:
        payload = snapshot.to_legacy_dict()
        previous_jobs = (
            {str(item["job_id"]): item for item in self.snapshot.get("jobs", [])}
            if self.snapshot
            else {}
        )
        current_jobs = {str(item["job_id"]): item for item in payload.get("jobs", [])}
        cursor = Cursor(self.dataset_id, self.stream_epoch, self.next_sequence)
        event = EventRecord(
            cursor=cursor,
            kind=EventKind.DATA,
            name="cluster_snapshot",
            occurred_at_ns=max(0, int(snapshot.collected_at * 1_000_000_000)),
            payload=payload,
        )
        # Publish first: if the hard Outbox ceiling rejects this cursor, the
        # authoritative RAM history remains at the preceding complete cursor.
        self.outbox.append(event)
        self._reconcile_archived(previous_jobs, current_jobs, snapshot.collected_at)
        self.snapshot = payload
        self._append_history(payload)
        self.next_sequence += 1
        return event

    def get_node_history(
        self, node: str, *, points: int = 0, since: float = 0
    ) -> list[dict[str, Any]]:
        return self._history_query(
            self.node_history.get(node, []),
            self.node_history_times.get(node, []),
            points,
            since,
        )

    def get_job_history(
        self, job_id: str, *, points: int = 0, since: float = 0
    ) -> list[dict[str, Any]]:
        return self._history_query(
            self.job_history.get(job_id, []),
            self.job_history_times.get(job_id, []),
            points,
            since,
        )

    def get_history_batch(
        self,
        node: str | None,
        job_ids: list[str],
        *,
        points: int,
        since: float,
    ) -> dict[str, Any]:
        node_payload = (
            {"node": node, "data": self.get_node_history(node, points=points, since=since)}
            if node is not None
            else None
        )
        return {
            "node": node_payload,
            "jobs": [
                {
                    "job_id": job_id,
                    "data": self.get_job_history(job_id, points=points, since=since),
                }
                for job_id in job_ids
            ],
            "points": points,
            "since": since,
        }

    def archived_jobs_payload(self, *, limit: int = 100) -> dict[str, Any]:
        archived = list(self.archived_jobs.values())
        active = list(self.snapshot.get("jobs", [])) if self.snapshot else []
        active_ids = {str(item.get("job_id", "")) for item in archived}
        for item in active:
            if str(item.get("job_id", "")) not in active_ids:
                item = dict(item)
                item.update({"end_time": "", "end_timestamp": 0})
                archived.append(item)
        archived.sort(
            key=lambda item: (
                item.get("state") in self._ACTIVE_STATES,
                float(item.get("end_timestamp", 0) or 0),
                str(item.get("job_id", "")),
            ),
            reverse=True,
        )
        total = len(archived)
        selected = archived if limit == 0 else archived[:limit]
        return {"jobs": selected, "total": total, "limit": limit}

    def create_warm_checkpoint(self) -> bytes:
        document = {
            "format": "slurm-dashboard-agent-state-v2",
            "dataset_id": self.dataset_id,
            "stream_epoch": self.stream_epoch,
            "next_sequence": self.next_sequence,
            "snapshot": self.snapshot,
        }
        return json.dumps(
            document,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")

    def restore_warm_checkpoint(self, payload: bytes) -> None:
        try:
            document = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise OutboxError("warm checkpoint is not valid agent-state JSON") from error
        if document.get("format") not in {
            "slurm-dashboard-agent-state-v1",
            "slurm-dashboard-agent-state-v2",
        }:
            raise OutboxError("unsupported agent warm checkpoint format")
        if document.get("dataset_id") != self.dataset_id:
            raise OutboxError("warm checkpoint belongs to a different dataset")
        if document.get("stream_epoch") != self.stream_epoch:
            raise OutboxError("warm checkpoint belongs to a different stream epoch")
        self.snapshot = self._mapping_or_none(document.get("snapshot"))
        self.node_history = {}
        self.job_history = {}
        self.node_history_times = {}
        self.job_history_times = {}
        self.archived_jobs = {}
        sequence = document.get("next_sequence")
        if not isinstance(sequence, int) or isinstance(sequence, bool) or sequence < 1:
            raise OutboxError("checkpoint next_sequence is invalid")
        self.next_sequence = sequence
        self.reconcile_sequence()

    def _append_history(self, payload: Mapping[str, Any]) -> None:
        timestamp = float(payload.get("timestamp", time.time()))
        for raw_node in payload.get("nodes", []):
            if not isinstance(raw_node, Mapping) or raw_node.get("stale"):
                continue
            name = str(raw_node.get("name", ""))
            if not name:
                continue
            point: dict[str, Any] = {
                "t": timestamp,
                "cpu": float(raw_node.get("cpu_percent", 0) or 0),
                "mem_used": float(raw_node.get("mem_used_gb", 0) or 0),
                "mem_total": float(raw_node.get("mem_total_gb", 0) or 0),
            }
            if raw_node.get("gpu_count") or raw_node.get("gpu_mem_total_gb"):
                point.update(
                    {
                        "gpu": float(raw_node.get("gpu_util_percent", 0) or 0),
                        "gpu_mem_used": float(raw_node.get("gpu_mem_used_gb", 0) or 0),
                        "gpu_mem_total": float(raw_node.get("gpu_mem_total_gb", 0) or 0),
                        "gpu_count": int(raw_node.get("gpu_count", 0) or 0),
                    }
                )
            self.node_history.setdefault(name, []).append(point)
            self.node_history_times.setdefault(name, []).append(timestamp)
        for raw_job in payload.get("jobs", []):
            if (
                not isinstance(raw_job, Mapping)
                or raw_job.get("state") != "RUNNING"
                or raw_job.get("stale")
            ):
                continue
            job_id = str(raw_job.get("job_id", ""))
            if not job_id:
                continue
            point = {
                "t": timestamp,
                "cpu": float(raw_job.get("cpu_percent", 0) or 0),
                "mem": float(raw_job.get("mem_used_gb", 0) or 0),
                "num_cpus": int(raw_job.get("num_cpus", 0) or 0),
            }
            for source, target in (
                ("mem_rss_gb", "mem_rss"),
                ("mem_file_cache_gb", "mem_file_cache"),
            ):
                value = raw_job.get(source)
                if value is not None:
                    point[target] = float(value)
            if raw_job.get("gpu_count") or raw_job.get("gpu_mem_total_gb"):
                point.update(
                    {
                        "gpu": float(raw_job.get("gpu_util_percent", 0) or 0),
                        "gpu_mem": float(raw_job.get("gpu_mem_used_gb", 0) or 0),
                        "gpu_mem_total": float(raw_job.get("gpu_mem_total_gb", 0) or 0),
                        "gpu_count": int(raw_job.get("gpu_count", 0) or 0),
                    }
                )
            self.job_history.setdefault(job_id, []).append(point)
            self.job_history_times.setdefault(job_id, []).append(timestamp)
        self._trim_live_history(timestamp)

    def _trim_live_history(self, timestamp: float) -> None:
        if timestamp < self._next_history_trim_at:
            return
        self._next_history_trim_at = timestamp + 60.0
        cutoff = timestamp - self._HOT_TAIL_SECONDS
        for histories, timestamps in (
            (self.node_history, self.node_history_times),
            (self.job_history, self.job_history_times),
        ):
            for key in tuple(histories):
                history = histories[key]
                times = timestamps.get(key, [])
                trim_at = bisect.bisect_left(times, cutoff)
                if trim_at >= len(history):
                    histories.pop(key, None)
                    timestamps.pop(key, None)
                elif trim_at >= self._COMPACT_POINTS:
                    del history[:trim_at]
                    del times[:trim_at]
        for job_id, job in tuple(self.archived_jobs.items()):
            if float(job.get("end_timestamp", 0) or 0) < cutoff:
                self.archived_jobs.pop(job_id, None)

    def _reconcile_archived(
        self,
        previous: Mapping[str, Mapping[str, Any]],
        current: Mapping[str, Mapping[str, Any]],
        timestamp: float,
    ) -> None:
        for job_id, job in previous.items():
            if job_id in current or job.get("state") not in self._ACTIVE_STATES:
                continue
            archived = dict(job)
            archived["state"] = "COMPLETED"
            archived["end_timestamp"] = timestamp
            archived["end_time"] = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(timestamp))
            self.archived_jobs[job_id] = archived
        for job_id, job in current.items():
            if job.get("state") in self._ACTIVE_STATES:
                self.archived_jobs.pop(job_id, None)

    @staticmethod
    def _history_query(
        history: list[dict[str, Any]],
        timestamps: list[float],
        points: int,
        since: float,
    ) -> list[dict[str, Any]]:
        start = bisect.bisect_left(timestamps, since) if since > 0 else 0
        if points > 0:
            start = max(start, len(history) - points)
        return list(history[start:])

    @staticmethod
    def _mapping_or_none(value: object) -> dict[str, Any] | None:
        if value is None:
            return None
        if not isinstance(value, Mapping):
            raise OutboxError("checkpoint snapshot must be a mapping or null")
        return dict(value)

    @staticmethod
    def _history_mapping(value: object) -> dict[str, list[dict[str, Any]]]:
        if not isinstance(value, Mapping):
            raise OutboxError("checkpoint history must be a mapping")
        result: dict[str, list[dict[str, Any]]] = {}
        for key, raw_points in value.items():
            if not isinstance(raw_points, list) or not all(
                isinstance(point, Mapping) for point in raw_points
            ):
                raise OutboxError("checkpoint history series is invalid")
            result[str(key)] = [dict(point) for point in raw_points]
        return result
