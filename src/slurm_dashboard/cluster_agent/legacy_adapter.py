"""Adapters that attach the proven v3 data plane to the bounded Agent runtime."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any, cast

from slurm_dashboard.shared.protocol import Cursor, EventKind, EventRecord

from .history import AgentOutbox, OutboxError
from .legacy_collector import (
    ClusterSnapshot,
    DataCollector,
    JobInfo,
    NodeInfo,
    PartitionInfo,
)
from .slurm import SlurmSnapshot


class LegacySlurmProvider:
    """Run the migrated v3 collector without changing its sampling algorithms."""

    def __init__(self, collector: DataCollector) -> None:
        self.collector = collector
        self.pending_snapshot: ClusterSnapshot | None = None

    def start(self) -> None:
        self.collector.start()

    async def collect_snapshot(self) -> SlurmSnapshot:
        snapshot = await self.collector.collect(record_history=False)
        self.pending_snapshot = snapshot
        return _contract_snapshot(self.collector, snapshot)

    def commit_history(self, snapshot: SlurmSnapshot) -> None:
        pending = self.pending_snapshot
        if pending is None:
            pending = _legacy_snapshot(snapshot.to_legacy_dict())
            if pending is None:
                raise RuntimeError("legacy collector could not materialize the snapshot")
            self.collector._last_snapshot = pending
        elif pending.timestamp != snapshot.collected_at:
            raise RuntimeError("legacy collector has no matching snapshot to publish")
        self.collector.commit_history(pending)
        self.pending_snapshot = None

    def history_points(self, snapshot: SlurmSnapshot) -> dict[str, Any]:
        pending = self.pending_snapshot
        if pending is None:
            pending = _legacy_snapshot(snapshot.to_legacy_dict())
            if pending is None:
                raise RuntimeError("legacy collector could not materialize history points")
        elif pending.timestamp != snapshot.collected_at:
            raise RuntimeError("legacy collector has no matching snapshot for history points")
        return cast(dict[str, Any], self.collector.history_points(pending))

    def update_settings(self, settings: Mapping[str, Any]) -> None:
        self.collector.update_user_settings_cache(dict(settings))

    def close(self) -> None:
        self.collector.close()


class LegacyLiveHistory:
    """Outbox publisher and checkpoint facade over the v3 in-memory history."""

    def __init__(
        self,
        *,
        dataset_id: str,
        stream_epoch: str,
        outbox: AgentOutbox,
        provider: LegacySlurmProvider,
    ) -> None:
        self.dataset_id = dataset_id
        self.stream_epoch = stream_epoch
        self.outbox = outbox
        self.provider = provider
        self.snapshot: dict[str, Any] | None = None
        self.next_sequence = 1

    @property
    def collector(self) -> DataCollector:
        return self.provider.collector

    def reconcile_sequence(self) -> None:
        self.next_sequence = max(self.next_sequence, self.outbox.highest_sequence() + 1)

    def record(self, snapshot: SlurmSnapshot) -> EventRecord:
        payload = snapshot.to_legacy_dict()
        event = EventRecord(
            cursor=Cursor(self.dataset_id, self.stream_epoch, self.next_sequence),
            kind=EventKind.DATA,
            name="cluster_snapshot",
            occurred_at_ns=max(0, int(snapshot.collected_at * 1_000_000_000)),
            payload={
                "format": "cluster-history-sample-v1",
                "snapshot": payload,
                "history": self.provider.history_points(snapshot),
            },
        )
        self.outbox.append(event)
        self.provider.commit_history(snapshot)
        self.snapshot = payload
        self.next_sequence += 1
        return event

    def get_node_history(
        self,
        node: str,
        *,
        points: int = 0,
        since: float = 0,
    ) -> list[dict[str, Any]]:
        return self.collector.get_node_history(node, last_n=points, since=since)

    def get_job_history(
        self,
        job_id: str,
        *,
        points: int = 0,
        since: float = 0,
    ) -> list[dict[str, Any]]:
        return self.collector.get_job_history(job_id, last_n=points, since=since)

    def get_history_batch(
        self,
        node: str | None,
        job_ids: list[str],
        *,
        points: int,
        since: float,
    ) -> dict[str, Any]:
        return self.collector.get_history_batch(node, job_ids, last_n=points, since=since)

    def archived_jobs_payload(self, *, limit: int = 100) -> dict[str, Any]:
        jobs = self.collector.get_archived_jobs_list()
        total = len(jobs)
        return {"jobs": jobs if limit == 0 else jobs[:limit], "total": total, "limit": limit}

    def create_warm_checkpoint(self) -> bytes:
        # Windows owns durable historical queries. The Agent checkpoint only
        # needs enough state to resume the live stream; serializing every point
        # made restart memory proportional to the lifetime of the allocation.
        document = {
            "format": "slurm-dashboard-legacy-agent-state-v2",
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
            "slurm-dashboard-legacy-agent-state-v1",
            "slurm-dashboard-legacy-agent-state-v2",
        }:
            raise OutboxError("unsupported legacy collector checkpoint format")
        if document.get("dataset_id") != self.dataset_id:
            raise OutboxError("warm checkpoint belongs to a different dataset")
        if document.get("stream_epoch") != self.stream_epoch:
            raise OutboxError("warm checkpoint belongs to a different stream epoch")

        snapshot = _mapping_or_none(document.get("snapshot"), name="snapshot")
        sequence = document.get("next_sequence")
        if not isinstance(sequence, int) or isinstance(sequence, bool) or sequence < 1:
            raise OutboxError("checkpoint next_sequence is invalid")

        collector = self.collector
        collector._node_history = {}
        collector._node_history_times = {}
        collector._job_history = {}
        collector._job_history_times = {}
        collector._archived_jobs = {}
        collector._last_snapshot = _legacy_snapshot(snapshot)
        self.snapshot = snapshot
        self.next_sequence = sequence
        self.reconcile_sequence()


def _contract_snapshot(collector: DataCollector, snapshot: ClusterSnapshot) -> SlurmSnapshot:
    payload = collector.snapshot_to_dict(snapshot)
    return SlurmSnapshot(
        collected_at=float(payload["timestamp"]),
        nodes={
            str(item["name"]): dict(item)
            for item in payload.get("nodes", [])
            if isinstance(item, Mapping) and item.get("name")
        },
        jobs={
            str(item["job_id"]): dict(item)
            for item in payload.get("jobs", [])
            if isinstance(item, Mapping) and item.get("job_id") and not item.get("end_timestamp")
        },
        partitions={
            str(item["name"]): dict(item)
            for item in payload.get("partitions", [])
            if isinstance(item, Mapping) and item.get("name")
        },
        query_status={
            str(name): dict(status)
            for name, status in collector._slurm_query_status.items()
            if isinstance(status, Mapping)
        },
        legacy_payload=payload,
    )


def _legacy_snapshot(payload: dict[str, Any] | None) -> ClusterSnapshot | None:
    if payload is None:
        return None
    nodes = {
        str(item["name"]): NodeInfo(**_known(item, NodeInfo))
        for item in payload.get("nodes", [])
        if isinstance(item, Mapping) and item.get("name")
    }
    jobs = {
        str(item["job_id"]): JobInfo(**_known(item, JobInfo))
        for item in payload.get("jobs", [])
        if (
            isinstance(item, Mapping)
            and item.get("job_id")
            and not item.get("end_timestamp")
        )
    }
    partitions = {
        str(item["name"]): PartitionInfo(**_known(item, PartitionInfo))
        for item in payload.get("partitions", [])
        if isinstance(item, Mapping) and item.get("name")
    }
    return ClusterSnapshot(float(payload.get("timestamp", 0) or 0), nodes, jobs, partitions)


def _known(value: Mapping[str, Any], model: type[Any]) -> dict[str, Any]:
    return {
        name: value[name]
        for name in model.__dataclass_fields__
        if name in value
    }


def _mapping_or_none(value: object, *, name: str) -> dict[str, Any] | None:
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise OutboxError(f"checkpoint {name} must be a mapping or null")
    return dict(value)


def _history_mapping(value: object, *, name: str) -> dict[str, list[dict[str, Any]]]:
    if not isinstance(value, Mapping):
        raise OutboxError(f"checkpoint {name} must be a mapping")
    result: dict[str, list[dict[str, Any]]] = {}
    for key, points in value.items():
        if not isinstance(points, list) or not all(isinstance(point, Mapping) for point in points):
            raise OutboxError(f"checkpoint {name} contains an invalid series")
        result[str(key)] = [dict(point) for point in points]
    return result


def _history_times(history: Mapping[str, list[dict[str, Any]]]) -> dict[str, list[float]]:
    return {
        key: [float(point.get("t", 0) or 0) for point in points]
        for key, points in history.items()
    }


def _archived_mapping(value: object) -> dict[str, tuple[JobInfo, float]]:
    if not isinstance(value, Mapping):
        raise OutboxError("checkpoint archived_jobs must be a mapping")
    result: dict[str, tuple[JobInfo, float]] = {}
    for job_id, raw in value.items():
        if not isinstance(raw, Mapping) or not isinstance(raw.get("job"), Mapping):
            raise OutboxError("checkpoint archived_jobs contains an invalid entry")
        result[str(job_id)] = (
            JobInfo(**_known(raw["job"], JobInfo)),
            float(raw.get("end_timestamp", 0) or 0),
        )
    return result
