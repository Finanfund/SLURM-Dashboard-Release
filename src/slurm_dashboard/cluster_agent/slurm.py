"""Agent command contracts, snapshot DTOs and deterministic offline fakes."""

from __future__ import annotations

import re
import subprocess
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from time import perf_counter
from typing import Any, Protocol

from ..shared.job_ids import JOB_ID_RE
from .capacity import CapacityManager
from .protocols import AuditSink

_NODE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


@dataclass(frozen=True, slots=True)
class CommandOutput:
    argv: tuple[str, ...]
    returncode: int
    stdout: str
    stderr: str = ""


class CommandRunner(Protocol):
    def run(
        self,
        argv: Sequence[str],
        *,
        timeout_seconds: int,
        input_text: str | None = None,
    ) -> CommandOutput:
        """Run an argv vector without a shell or implicit working-directory change."""


class SubprocessCommandRunner:
    """Production command runner whose cwd is explicitly node-local."""

    def __init__(self, *, cwd: Path) -> None:
        self._cwd = cwd

    def run(
        self,
        argv: Sequence[str],
        *,
        timeout_seconds: int,
        input_text: str | None = None,
    ) -> CommandOutput:
        completed = subprocess.run(
            list(argv),
            cwd=self._cwd,
            input=input_text,
            capture_output=True,
            text=True,
            errors="replace",
            timeout=timeout_seconds,
            check=False,
            shell=False,
        )
        return CommandOutput(tuple(argv), completed.returncode, completed.stdout, completed.stderr)


class FakeCommandRunner:
    """Command fixture supporting exact argv results and invocation assertions."""

    def __init__(
        self,
        results: Mapping[tuple[str, ...], CommandOutput | Sequence[CommandOutput]] | None = None,
        *,
        default: CommandOutput | None = None,
    ) -> None:
        self._results: dict[tuple[str, ...], deque[CommandOutput]] = {}
        for argv, configured in (results or {}).items():
            values = [configured] if isinstance(configured, CommandOutput) else list(configured)
            self._results[tuple(argv)] = deque(values)
        self.default = default
        self.calls: list[tuple[tuple[str, ...], int, str | None]] = []

    def run(
        self,
        argv: Sequence[str],
        *,
        timeout_seconds: int,
        input_text: str | None = None,
    ) -> CommandOutput:
        key = tuple(argv)
        self.calls.append((key, timeout_seconds, input_text))
        queue = self._results.get(key)
        if queue:
            result = queue[0]
            if len(queue) > 1:
                queue.popleft()
            return result
        if self.default is not None:
            return CommandOutput(
                key, self.default.returncode, self.default.stdout, self.default.stderr
            )
        raise AssertionError(f"unexpected command: {key!r}")


@dataclass(frozen=True, slots=True)
class SlurmSnapshot:
    collected_at: float
    nodes: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    jobs: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    partitions: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    query_status: Mapping[str, Mapping[str, str]] = field(default_factory=dict)
    legacy_payload: Mapping[str, Any] | None = None
    collection_duration_ms: float | None = None

    def to_legacy_dict(self) -> dict[str, Any]:
        if self.legacy_payload is not None:
            payload = dict(self.legacy_payload)
            if self.collection_duration_ms is not None:
                payload["_collect_time_ms"] = self.collection_duration_ms
            return payload
        nodes = [dict(value) for _, value in sorted(self.nodes.items())]
        jobs = [dict(value) for _, value in sorted(self.jobs.items())]
        partitions = [dict(value) for _, value in sorted(self.partitions.items())]
        fresh_nodes = [node for node in nodes if not node.get("stale")]
        result: dict[str, Any] = {
            "timestamp": self.collected_at,
            "summary": {
                "total_nodes": len(nodes),
                "total_cpus": sum(int(node.get("cpus_total", 0) or 0) for node in nodes),
                "alloc_cpus": sum(int(node.get("cpus_alloc", 0) or 0) for node in nodes),
                "total_mem_gb": round(
                    sum(float(node.get("mem_total_gb", 0) or 0) for node in fresh_nodes), 2
                ),
                "used_mem_gb": round(
                    sum(float(node.get("mem_used_gb", 0) or 0) for node in fresh_nodes), 2
                ),
                "total_gpus": sum(int(node.get("gpu_count", 0) or 0) for node in fresh_nodes),
                "total_gpu_mem_gb": round(
                    sum(float(node.get("gpu_mem_total_gb", 0) or 0) for node in fresh_nodes), 2
                ),
                "used_gpu_mem_gb": round(
                    sum(float(node.get("gpu_mem_used_gb", 0) or 0) for node in fresh_nodes), 2
                ),
                "sampled_nodes": len(fresh_nodes),
                "stale_nodes": len(nodes) - len(fresh_nodes),
                "running_jobs": sum(job.get("state") == "RUNNING" for job in jobs),
                "pending_jobs": sum(job.get("state") == "PENDING" for job in jobs),
                "total_jobs": len(jobs),
            },
            "nodes": nodes,
            "jobs": jobs,
            "partitions": partitions,
            "all_partitions": [
                {"name": item.get("name", ""), "node_list": item.get("node_list", [])}
                for item in partitions
            ],
            "_slurm_query_status": {key: dict(value) for key, value in self.query_status.items()},
        }
        if self.collection_duration_ms is not None:
            result["_collect_time_ms"] = self.collection_duration_ms
        return result


class SlurmProvider(Protocol):
    async def collect_snapshot(self) -> SlurmSnapshot:
        """Collect one bounded snapshot without touching shared/NFS state."""




@dataclass(frozen=True, slots=True)
class CollectionResult:
    collected: bool
    snapshot: SlurmSnapshot | None
    reason: str


class ClusterCollector:
    """Capacity-aware collector preserving the last complete sample on failure."""

    def __init__(
        self, provider: SlurmProvider, capacity: CapacityManager, audit: AuditSink
    ) -> None:
        self._provider = provider
        self._capacity = capacity
        self._audit = audit
        self.last_snapshot: SlurmSnapshot | None = None

    async def collect_once(self) -> CollectionResult:
        if not self._capacity.sampling_allowed:
            reason = "sampling paused because node-local capacity is exhausted"
            self._audit.emit("sampling_paused", {"reason": reason})
            return CollectionResult(False, self.last_snapshot, reason)
        try:
            started_at = perf_counter()
            snapshot = await self._provider.collect_snapshot()
            snapshot = replace(
                snapshot,
                collection_duration_ms=round(
                    max(0.0, (perf_counter() - started_at) * 1000),
                    3,
                ),
            )
        except Exception as error:
            reason = str(error) or error.__class__.__name__
            self._audit.emit("sample_failed", {"reason": reason})
            return CollectionResult(False, self.last_snapshot, reason)
        self.last_snapshot = snapshot
        self._audit.emit(
            "sample_collected",
            {
                "nodes": len(snapshot.nodes),
                "jobs": len(snapshot.jobs),
                "partitions": len(snapshot.partitions),
            },
        )
        return CollectionResult(True, snapshot, "collected")


class FakeSlurmProvider:
    """Deterministic provider for offline tests and API wiring checks."""

    def __init__(self, snapshots: Sequence[SlurmSnapshot] = ()) -> None:
        self._snapshots: deque[SlurmSnapshot] = deque(snapshots)
        self.calls = 0

    async def collect_snapshot(self) -> SlurmSnapshot:
        self.calls += 1
        if not self._snapshots:
            return SlurmSnapshot(collected_at=0.0)
        snapshot = self._snapshots[0]
        if len(self._snapshots) > 1:
            self._snapshots.popleft()
        return snapshot


class SlurmCommandExecutor(Protocol):
    def run(self, argv: Sequence[str], *, timeout_seconds: int) -> str:
        """Execute a validated renewal command as an argv vector."""


class FakeSlurmCommandExecutor:
    """Records renewal argv vectors instead of interacting with Slurm."""

    def __init__(self, result: str = "1") -> None:
        self.result = result
        self.calls: list[tuple[str, ...]] = []

    def run(self, argv: Sequence[str], *, timeout_seconds: int) -> str:
        self.calls.append(tuple(argv))
        return self.result


def validate_job_id(job_id: str) -> str:
    if not JOB_ID_RE.fullmatch(job_id):
        raise ValueError("invalid Slurm job id")
    return job_id


def validate_node_name(node_name: str) -> str:
    if not _NODE_RE.fullmatch(node_name):
        raise ValueError("invalid Slurm node name")
    return node_name
