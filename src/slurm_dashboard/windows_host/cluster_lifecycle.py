"""Explicit, user-driven lifecycle for the remote cluster Agent."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import os
import re
import secrets
import subprocess
import tempfile
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from pathlib import Path, PurePosixPath
from typing import Any, Literal, Protocol

from pydantic import BaseModel, ConfigDict, field_validator, model_validator

from slurm_dashboard.shared.protocol import Cursor, DurableAck, ReceivedAck
from slurm_dashboard.shared.slurm import renewal_submission_token

from .client import (
    AgentIdentityExpectation,
    BinarySaveResponse,
    ClusterClient,
    ClusterHealth,
    HttpTunnelClusterClient,
    JsonObject,
    OfflineClusterClient,
    ProxyRequest,
    ProxyResponse,
)
from .rollover import (
    JobAccounting,
    RecoveryNode,
    accounting_command,
    is_resource_wait,
    parse_recovery_nodes,
    parse_terminal_accounting,
)
from .submission import SubmissionResult
from .supervisor import (
    AgentDiscovery,
    AgentJobConfig,
    DiscoveryError,
    LifecycleBackend,
    ProcessFactory,
    RuntimeSupervisor,
    TunnelConfig,
    agent_job_comment,
    discovery_command,
    known_job_command,
    parse_agent_discovery,
    select_available_loopback_port,
)

logger = logging.getLogger(__name__)

_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_WALLTIME_RE = re.compile(r"^(\d+)-(\d{2}):(\d{2}):(\d{2})$")
_JOB_ID_RE = re.compile(r"^\d+$")
_CANCELABLE_SUCCESSOR_STATES = {"PENDING", "CONFIGURING", "SUSPENDED"}

_COMMON_SHORT_WALLTIMES = (
    "0-01:00:00",
    "0-04:00:00",
    "0-08:00:00",
    "0-12:00:00",
)
_LIFECYCLE_LAUNCH_OPTIONS = (
    (
        "servicelow",
        "10-00:00:00",
        ("svc01",),
        (*_COMMON_SHORT_WALLTIMES, "0-23:50:00", "2-23:50:00", "9-23:50:00"),
    ),
    (
        "batchlow",
        "3-00:00:00",
        tuple(f"batch{number:02d}" for number in range(1, 11)),
        (*_COMMON_SHORT_WALLTIMES, "0-23:50:00", "2-23:50:00"),
    ),
    (
        "cpulow",
        "1-00:00:00",
        tuple(f"cpu{number:02d}" for number in range(1, 5)),
        (*_COMMON_SHORT_WALLTIMES, "0-23:50:00"),
    ),
    (
        "cpuhigh",
        "3-00:00:00",
        tuple(f"cpu{number:02d}" for number in range(1, 5)),
        (*_COMMON_SHORT_WALLTIMES, "0-23:50:00", "2-23:50:00"),
    ),
    (
        "debuglow",
        "1-00:00:00",
        ("debug01", "debug02"),
        (*_COMMON_SHORT_WALLTIMES, "0-23:50:00"),
    ),
    (
        "accelerated",
        "3-00:00:00",
        ("accel01",),
        (*_COMMON_SHORT_WALLTIMES, "0-23:50:00", "2-23:50:00"),
    ),
)
_RECOVERY_PARTITION_PRIORITY = ("servicelow", "cpuhigh", "batchlow", "debuglow")
_LEGACY_ROLLOVER_RELEASE = "legacy-agent-v1"


def recovery_capacity_command(partition: str | None = None) -> tuple[str, ...]:
    partitions: tuple[str, ...] = _RECOVERY_PARTITION_PRIORITY
    if partition is not None and partition not in partitions:
        partitions = (*partitions, partition)
    return (
        "sinfo",
        "--Node",
        "--noheader",
        f"--partition={','.join(partitions)}",
        "--format=%P|%N|%T|%C|%e|%m",
    )


def lifecycle_launch_options() -> list[dict[str, Any]]:
    """Return the bounded product catalog used by both API and UI."""

    return [
        {
            "partition": partition,
            "max_walltime": maximum,
            "nodes": (["auto", *nodes] if len(nodes) > 1 else list(nodes)),
            "walltimes": list(walltimes),
        }
        for partition, maximum, nodes, walltimes in _LIFECYCLE_LAUNCH_OPTIONS
    ]


class LifecycleError(RuntimeError):
    """A lifecycle command could not be completed safely."""


class _SubmissionRejected(LifecycleError):
    """The remote receipt proves that no sbatch submission was attempted."""


class LifecycleBusyError(LifecycleError):
    pass


class BackendBlockedError(LifecycleError):
    """Slurm cannot resume this allocation by ordinary queue waiting."""


class LifecycleConflictError(LifecycleError):
    pass


class LifecyclePreferences(BaseModel):
    model_config = ConfigDict(extra="forbid")

    node: str = "svc01"
    partition: str = "servicelow"
    walltime: str = "9-23:50:00"
    auto_renew: bool = True

    @model_validator(mode="before")
    @classmethod
    def migrate_legacy_servicelow_node(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        migrated = dict(value)
        if migrated.get("node") == "servicelow" and migrated.get("partition") == "servicelow":
            migrated["node"] = "svc01"
        return migrated

    @field_validator("node", "partition")
    @classmethod
    def validate_identifier(cls, value: str) -> str:
        if not _IDENTIFIER_RE.fullmatch(value):
            raise ValueError("must be a Slurm-safe node or partition identifier")
        return value

    @field_validator("walltime")
    @classmethod
    def validate_walltime(cls, value: str) -> str:
        walltime_seconds(value)
        return value

    @model_validator(mode="after")
    def validate_launch_catalog(self) -> LifecyclePreferences:
        for partition, maximum, nodes, walltimes in _LIFECYCLE_LAUNCH_OPTIONS:
            if self.partition != partition:
                continue
            if self.node != "auto" and self.node not in nodes:
                raise ValueError(f"node {self.node} is not available in partition {partition}")
            if self.node == "auto" and len(nodes) == 1:
                raise ValueError(f"partition {partition} does not have alternate nodes")
            if self.walltime not in walltimes:
                raise ValueError(
                    f"walltime {self.walltime} is not an allowed choice for partition {partition}"
                )
            if walltime_seconds(self.walltime) > walltime_seconds(maximum):
                raise ValueError(f"walltime exceeds the {partition} partition limit")
            return self
        raise ValueError(f"partition {self.partition} is not available for Agent launch")


class LifecycleRolloverHold(BaseModel):
    model_config = ConfigDict(extra="forbid")

    token: str
    reason: str
    cancel_requested: bool = False


class LifecycleDeferredSuccessor(BaseModel):
    model_config = ConfigDict(extra="forbid")

    release_id: str
    release_sha256: str


class LifecycleAllocation(BaseModel):
    model_config = ConfigDict(extra="forbid")

    job_id: str
    node: str = ""
    submitted_at: float
    started_at: float | None = None
    connected_at: float | None = None
    dataset_id: str
    stream_epoch: str
    release_id: str
    release_sha256: str
    agent_instance_id: str
    release_token: str
    prepared: bool = False
    successor_job_id: str | None = None
    successor_pending_since: float | None = None
    successor_hold: LifecycleRolloverHold | None = None
    deferred_successor: LifecycleDeferredSuccessor | None = None
    previous_job_id: str | None = None
    handoff_at: float | None = None
    predecessor_stream_epoch: str | None = None
    predecessor_sequence: int | None = None
    submission_token: str | None = None
    scheduler_comment: str | None = None
    rollover_recovery_detail: str | None = None

    @field_validator("job_id")
    @classmethod
    def validate_job_id(cls, value: str) -> str:
        if not _JOB_ID_RE.fullmatch(value):
            raise ValueError("job_id must contain only decimal digits")
        return value

    @field_validator("successor_job_id", "previous_job_id")
    @classmethod
    def validate_related_job_id(cls, value: str | None) -> str | None:
        if value is not None and not _JOB_ID_RE.fullmatch(value):
            raise ValueError("related job ids must contain only decimal digits")
        return value

    @field_validator("submission_token")
    @classmethod
    def validate_submission_token(cls, value: str | None) -> str | None:
        if value is not None and not _IDENTIFIER_RE.fullmatch(value):
            raise ValueError("submission_token is invalid")
        return value

    @field_validator("handoff_at", "successor_pending_since")
    @classmethod
    def validate_handoff_at(cls, value: float | None) -> float | None:
        if value is not None and (not math.isfinite(value) or value <= 0):
            raise ValueError("handoff_at must be a positive finite timestamp")
        return value

    @field_validator("release_sha256")
    @classmethod
    def validate_release_hash(cls, value: str) -> str:
        if not _SHA256_RE.fullmatch(value):
            raise ValueError("release_sha256 must be lower-case SHA-256")
        return value

    @model_validator(mode="after")
    def validate_predecessor(self) -> LifecycleAllocation:
        if (self.predecessor_stream_epoch is None) != (self.predecessor_sequence is None):
            raise ValueError("predecessor epoch and sequence must be supplied together")
        if self.predecessor_stream_epoch is not None:
            if not _IDENTIFIER_RE.fullmatch(self.predecessor_stream_epoch):
                raise ValueError("predecessor_stream_epoch is invalid")
            if self.predecessor_stream_epoch == self.stream_epoch:
                raise ValueError("predecessor stream epoch must differ from the new stream epoch")
            if self.predecessor_sequence is None or self.predecessor_sequence < 0:
                raise ValueError("predecessor_sequence must be non-negative")
        return self


class LifecycleSubmissionIntent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    allocation: LifecycleAllocation
    attempted_at: float | None = None
    receipt_version: Literal[0, 1] = 0

    @model_validator(mode="after")
    def validate_pending_allocation(self) -> LifecycleSubmissionIntent:
        if self.allocation.job_id != "0" or self.allocation.submission_token is None:
            raise ValueError("submission intent must contain an unassigned tokenized allocation")
        return self


class LifecycleSwitchIntent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    old_job_id: str
    old_successor_job_id: str | None = None
    target_preferences: LifecyclePreferences
    allocation: LifecycleAllocation
    attempted_at: float | None = None
    receipt_version: Literal[0, 1] = 0
    target_healthy: bool = False
    successor_canceled: bool = False
    cutover_committed: bool = False

    @field_validator("old_job_id", "old_successor_job_id")
    @classmethod
    def validate_old_job_ids(cls, value: str | None) -> str | None:
        if value is not None and not _JOB_ID_RE.fullmatch(value):
            raise ValueError("switch Job ids must contain only decimal digits")
        return value

    @model_validator(mode="after")
    def validate_switch_allocation(self) -> LifecycleSwitchIntent:
        if self.allocation.submission_token is None:
            raise ValueError("switch allocation requires a durable submission token")
        if self.cutover_committed and not self.target_healthy:
            raise ValueError("switch cutover cannot precede target health")
        return self


class ForcedStopRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    job_id: str
    successor_job_id: str | None = None
    requested_at: float
    completed_at: float | None = None
    unsynced_data_may_be_lost: bool = True


class LifecycleDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: int = 1
    dataset_id: str
    preferences: LifecyclePreferences
    allocation: LifecycleAllocation | None = None
    submission_intent: LifecycleSubmissionIntent | None = None
    switch_intent: LifecycleSwitchIntent | None = None
    restore_tunnel_on_startup: bool = True
    forced_stop: ForcedStopRecord | None = None


class LifecycleRepository:
    """Atomic lifecycle state store; allocation identity survives Host restarts."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def load(self, defaults: LifecyclePreferences) -> LifecycleDocument:
        try:
            payload = json.loads(self.path.read_text(encoding="utf-8"))
            document = LifecycleDocument.model_validate(payload)
        except (FileNotFoundError, OSError, ValueError, json.JSONDecodeError):
            document = LifecycleDocument(
                dataset_id=f"local-{secrets.token_hex(8)}",
                preferences=defaults,
            )
        return document

    def save(self, document: LifecycleDocument) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{self.path.name}.", suffix=".tmp", dir=self.path.parent
        )
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                json.dump(
                    document.model_dump(mode="json"),
                    handle,
                    ensure_ascii=False,
                    indent=2,
                    sort_keys=True,
                )
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_name, self.path)
        except BaseException:
            with suppress(FileNotFoundError):
                os.unlink(temporary_name)
            raise


class DeploymentMetadata(BaseModel):
    model_config = ConfigDict(extra="ignore")

    format: str
    release_id: str
    manifest_sha256: str
    archive_sha256: str
    archive: str

    @field_validator("release_id")
    @classmethod
    def validate_release_id(cls, value: str) -> str:
        if not _IDENTIFIER_RE.fullmatch(value):
            raise ValueError("invalid release_id")
        return value

    @field_validator("manifest_sha256", "archive_sha256")
    @classmethod
    def validate_hash(cls, value: str) -> str:
        if not _SHA256_RE.fullmatch(value):
            raise ValueError("invalid deployment SHA-256")
        return value


class DeploymentBundle(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    metadata_path: Path
    release_id: str
    release_sha256: str
    archive_sha256: str
    archive_path: Path

    @classmethod
    def load(cls, metadata_path: Path) -> DeploymentBundle:
        payload = json.loads(metadata_path.read_text(encoding="utf-8-sig"))
        metadata = DeploymentMetadata.model_validate(payload)
        if metadata.format != "slurm-dashboard-local-deployment-v1":
            raise ValueError("unsupported cluster deployment metadata format")
        configured_archive = Path(metadata.archive)
        archive_path = (
            configured_archive
            if configured_archive.is_file()
            else metadata_path.parent / configured_archive.name
        )
        if not archive_path.is_file():
            raise FileNotFoundError(f"cluster bundle archive not found: {archive_path}")
        return cls(
            metadata_path=metadata_path.resolve(),
            release_id=metadata.release_id,
            release_sha256=metadata.manifest_sha256,
            archive_sha256=metadata.archive_sha256,
            archive_path=archive_path.resolve(),
        )

    def verify_archive(self) -> None:
        digest = hashlib.sha256()
        with self.archive_path.open("rb") as handle:
            while chunk := handle.read(1024 * 1024):
                digest.update(chunk)
        if digest.hexdigest() != self.archive_sha256:
            raise LifecycleError("cluster bundle archive digest does not match metadata")


def discover_deployment_file(explicit: Path | None, asset_root: Path) -> Path | None:
    if explicit is not None:
        return explicit.resolve() if explicit.is_file() else None
    roots = (
        asset_root / "cluster-agent",
        asset_root / "dist" / "cluster",
    )
    candidates = [
        path
        for root in roots
        if root.is_dir()
        for path in root.glob("*.deployment.json")
        if path.is_file()
    ]
    return max(candidates, key=lambda path: path.stat().st_mtime).resolve() if candidates else None


class SwitchableClusterClient:
    """Stable dependency boundary around the currently selected Agent client."""

    def __init__(self, client: ClusterClient | None = None) -> None:
        self._client: ClusterClient = client or OfflineClusterClient()
        self._active = not isinstance(self._client, OfflineClusterClient)

    @property
    def active(self) -> bool:
        return self._active

    def replace(self, client: ClusterClient, *, active: bool) -> ClusterClient:
        previous = self._client
        self._client = client
        self._active = active
        return previous

    def cached_status(self, *, max_age_seconds: float) -> JsonObject | None:
        method = getattr(self._client, "cached_status", None)
        return method(max_age_seconds=max_age_seconds) if callable(method) else None

    def invalidate_status_cache(self) -> None:
        method = getattr(self._client, "invalidate_status_cache", None)
        if callable(method):
            method()

    async def ensure_identity(self) -> None:
        await self._client.ensure_identity()

    async def health(self) -> ClusterHealth:
        return await self._client.health()

    async def status(self) -> JsonObject:
        return await self._client.status()

    async def snapshot(self) -> JsonObject:
        return await self._client.snapshot()

    async def stream_request(self, request: ProxyRequest) -> ProxyResponse:
        return await self._client.stream_request(request)

    async def backlog(self) -> JsonObject:
        return await self._client.backlog()

    async def durable_anchor(self) -> JsonObject:
        method = getattr(self._client, "durable_anchor", None)
        if not callable(method):
            raise ValueError("selected Agent cannot provide a durable ledger")
        anchor = await method()
        if not isinstance(anchor, dict):
            raise ValueError("selected Agent returned an invalid durable ledger")
        return anchor

    async def next_batch(self, *, after_sequence: int | None = None) -> bytes | None:
        return await self._client.next_batch(after_sequence=after_sequence)

    async def ack_received(self, received: ReceivedAck) -> None:
        await self._client.ack_received(received)

    async def ack_durable(self, durable: DurableAck) -> None:
        await self._client.ack_durable(durable)

    async def set_sampling(self, *, paused: bool) -> JsonObject:
        return await self._client.set_sampling(paused=paused)

    async def update_settings(self, settings: JsonObject) -> JsonObject:
        return await self._client.update_settings(settings)

    async def file_cache_stats(self) -> JsonObject:
        return await self._client.file_cache_stats()

    async def clear_file_cache(self) -> JsonObject:
        return await self._client.clear_file_cache()

    async def submit_successor(self) -> JsonObject:
        return await self._client.submit_successor()

    async def cancel_successor(self, expected_successor_job_id: str) -> JsonObject:
        return await self._client.cancel_successor(expected_successor_job_id)

    async def shutdown_agent(self) -> JsonObject:
        return await self._client.shutdown_agent()

    async def save_binary(
        self,
        *,
        target: str,
        path: str,
        content: bytes,
        overwrite: bool,
    ) -> BinarySaveResponse:
        return await self._client.save_binary(
            target=target,
            path=path,
            content=content,
            overwrite=overwrite,
        )

    async def aclose(self) -> None:
        method = getattr(self._client, "aclose", None)
        if callable(method):
            await method()


class AgentTransport(Protocol):
    @property
    def connected(self) -> bool: ...

    @property
    def active_processes(self) -> int: ...

    @property
    def last_error(self) -> str | None: ...

    async def activate(self, node: str, identity: AgentIdentityExpectation) -> None: ...

    async def health_payload(self) -> JsonObject: ...

    async def submit_successor(self) -> JsonObject: ...

    async def cancel_successor(self, expected_successor_job_id: str) -> JsonObject: ...

    async def set_sampling(self, *, paused: bool) -> JsonObject: ...

    async def shutdown_agent(self) -> None: ...

    async def deactivate(self) -> None: ...


class ManagedAgentTransport:
    """Own one dynamically selected tunnel and fenced HTTP client."""

    def __init__(
        self,
        client: SwitchableClusterClient,
        *,
        ssh_host: str,
        ssh_user: str,
        local_port: int,
        remote_port: int,
        process_factory: ProcessFactory,
        interval_seconds: float = 5.0,
        port_selector: Callable[[int], int] = select_available_loopback_port,
    ) -> None:
        self._client = client
        self._ssh_host = ssh_host
        self._ssh_user = ssh_user
        self._preferred_local_port = local_port
        self._local_port: int | None = None
        self._remote_port = remote_port
        self._process_factory = process_factory
        self._interval_seconds = interval_seconds
        self._port_selector = port_selector
        self._supervisor: RuntimeSupervisor | None = None

    @property
    def connected(self) -> bool:
        return self._client.active

    @property
    def active_processes(self) -> int:
        return self._supervisor.active_processes if self._supervisor is not None else 0

    @property
    def last_error(self) -> str | None:
        return self._supervisor.last_error if self._supervisor is not None else None

    @property
    def local_port(self) -> int | None:
        return self._local_port

    async def activate(self, node: str, identity: AgentIdentityExpectation) -> None:
        await self.deactivate()
        local_port = self._port_selector(self._preferred_local_port)
        tunnel = TunnelConfig.system_default(
            ssh_host=self._ssh_host,
            ssh_user=self._ssh_user,
            local_port=local_port,
            remote_host=node,
            remote_port=self._remote_port,
        )
        supervisor = RuntimeSupervisor(
            tunnel,
            self._process_factory,
            interval_seconds=self._interval_seconds,
        )
        await supervisor.start()
        self._supervisor = supervisor
        self._local_port = local_port
        self._client.replace(
            HttpTunnelClusterClient(
                f"http://127.0.0.1:{local_port}",
                identity=identity,
            ),
            active=True,
        )

    async def health_payload(self) -> JsonObject:
        return await self._client.status()

    async def submit_successor(self) -> JsonObject:
        return await self._client.submit_successor()

    async def cancel_successor(self, expected_successor_job_id: str) -> JsonObject:
        return await self._client.cancel_successor(expected_successor_job_id)

    async def set_sampling(self, *, paused: bool) -> JsonObject:
        return await self._client.set_sampling(paused=paused)

    async def shutdown_agent(self) -> None:
        await self._client.shutdown_agent()

    async def deactivate(self) -> None:
        previous = self._client.replace(OfflineClusterClient(), active=False)
        if self._supervisor is not None:
            await self._supervisor.stop()
            self._supervisor = None
        self._local_port = None
        close = getattr(previous, "aclose", None)
        if callable(close):
            await close()


class ClusterLifecycleController:
    """Serialize all explicit Agent discovery, provisioning, and transport actions."""

    def __init__(
        self,
        *,
        repository: LifecycleRepository,
        defaults: LifecyclePreferences,
        deployment: DeploymentBundle | None,
        backend: LifecycleBackend,
        transport: AgentTransport,
        job_name: str,
        profile: str,
        namespace: str,
        agent_port: int,
        operation_timeout_seconds: float = 900.0,
        query_interval_seconds: float = 2.0,
        health_interval_seconds: float = 1.0,
        recovery_interval_seconds: float = 300.0,
        failover_after_seconds: float = 600.0,
        agent_memory_gib: int = 64,
        agent_file_root: PurePosixPath = PurePosixPath("/home/example"),
    ) -> None:
        for value in (job_name, profile, namespace):
            if not _IDENTIFIER_RE.fullmatch(value):
                raise ValueError("invalid lifecycle identifier")
        self.repository = repository
        self.defaults = defaults
        self.deployment = deployment
        self.backend = backend
        self.transport = transport
        self.job_name = job_name
        self.profile = profile
        self.namespace = namespace
        self.agent_port = agent_port
        self.operation_timeout_seconds = operation_timeout_seconds
        self.query_interval_seconds = query_interval_seconds
        self.health_interval_seconds = health_interval_seconds
        if (
            recovery_interval_seconds <= 0
            or failover_after_seconds < recovery_interval_seconds
            or agent_memory_gib <= 0
        ):
            raise ValueError("lifecycle recovery intervals are invalid")
        self.recovery_interval_seconds = recovery_interval_seconds
        self.failover_after_seconds = failover_after_seconds
        self.agent_memory_gib = agent_memory_gib
        self.agent_file_root = agent_file_root
        self.document: LifecycleDocument | None = None
        self.phase = "unconfigured" if deployment is None else "offline"
        self.health_reason = (
            "No current cluster Agent bundle is available" if deployment is None else ""
        )
        self.operation: dict[str, Any] | None = None
        self.revision = 0
        self._task: asyncio.Task[None] | None = None
        self._watchdog_task: asyncio.Task[None] | None = None
        self._command_lock = asyncio.Lock()
        self._agent_request_lock = asyncio.Lock()
        self._data_plane_lock = asyncio.Lock()
        self._start_data_plane: Callable[[], Awaitable[None]] | None = None
        self._stop_data_plane: Callable[[], Awaitable[None]] | None = None
        self._drain_data_plane: Callable[[], Awaitable[None]] | None = None
        self._created_job_id: str | None = None
        self._switch_source_paused = False
        self._runtime_uid: str | None = None
        self._durable_cursor_provider: Callable[[str], Cursor | None] | None = None
        self._data_plane_active = False
        self._observed_job_state: str | None = None
        self._observed_job_reason = ""
        self._scheduler_checked_at: float | None = None
        self._last_health_succeeded = False
        self._pending_observed_at: float | None = None
        self._renewal_state = "unavailable"
        self._renewal_detail = ""
        self._renewal_dependency: str | None = None
        self._renewal_last_checked_at: float | None = None
        self._renewal_remaining_seconds: int | None = None
        self._manual_successor_supported = False
        self._manual_successor_cancellation_supported = False
        self._diagnostics: dict[str, Any] = {
            "state": "unchecked", "checked_at": None, "scheduler_reachable": None,
            "agent_healthy": None, "detail": "",
        }
        self._successor_job_state: str | None = None

    @property
    def connected(self) -> bool:
        return self.transport.connected and self.phase in {"connecting", "online", "degraded"}

    def bind_data_plane(
        self,
        *,
        start: Callable[[], Awaitable[None]],
        stop: Callable[[], Awaitable[None]],
        drain: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self._start_data_plane = start
        self._stop_data_plane = stop
        self._drain_data_plane = drain

    def bind_durable_cursor_provider(
        self,
        provider: Callable[[str], Cursor | None],
    ) -> None:
        self._durable_cursor_provider = provider

    async def start(self) -> None:
        self.document = self.repository.load(self.defaults)
        if self.deployment is not None and self.phase == "unconfigured":
            self._set_phase("offline")
        document = self._require_document()
        allocation = document.allocation
        if (
            self.deployment is not None
            and document.restore_tunnel_on_startup
            and allocation is not None
            and allocation.prepared
            and allocation.node
        ):
            try:
                await self.transport.activate(allocation.node, self._identity(allocation))
            except Exception as exc:
                self.health_reason = f"Automatic tunnel restore failed: {_error_detail(exc)}"
                self._set_phase("failed")
            else:
                self.health_reason = "Restoring the preserved Agent tunnel"
                self._set_phase("connecting")
        if document.switch_intent is not None:
            self._task = asyncio.create_task(self._switch_operation())
        self._watchdog_task = asyncio.create_task(self._recovery_watchdog())

    async def close(self) -> None:
        watchdog = self._watchdog_task
        if watchdog is not None:
            watchdog.cancel()
            with suppress(asyncio.CancelledError):
                await watchdog
            self._watchdog_task = None
        task = self._task
        if task is not None and not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        await self._stop_runtime()

    def status(self) -> dict[str, Any]:
        document = self._require_document()
        allocation = document.allocation
        runtime = 0
        remaining: int | None = None
        requested = walltime_seconds(document.preferences.walltime)
        running = self._observed_job_state == "RUNNING"
        if allocation is not None and allocation.started_at is not None and running:
            runtime = max(0, int(time.time() - allocation.started_at))
            remaining = max(0, requested - runtime)
        handoff_remaining = remaining
        if (
            self._renewal_remaining_seconds is not None
            and self._renewal_last_checked_at is not None
        ):
            handoff_remaining = max(
                0,
                int(
                    self._renewal_remaining_seconds
                    - max(0.0, time.time() - self._renewal_last_checked_at)
                ),
            )
        successor_job_id = allocation.successor_job_id if allocation is not None else None
        blocked = _job_is_blocked(self._observed_job_state, self._observed_job_reason)
        if blocked:
            handoff_state = "blocked"
        elif successor_job_id is not None and not self._last_health_succeeded:
            handoff_state = "unverified"
        elif successor_job_id is not None:
            handoff_state = "scheduled"
        elif self._renewal_state in {"uncertain", "cancel_uncertain"}:
            handoff_state = "uncertain"
        elif self._renewal_state == "canceled":
            handoff_state = "canceled"
        elif allocation is not None and allocation.previous_job_id and allocation.handoff_at:
            handoff_state = "completed"
        elif allocation is None or self.phase not in {"online", "degraded"}:
            handoff_state = "unavailable"
        elif document.preferences.auto_renew:
            handoff_state = "ready"
        else:
            handoff_state = "disabled"
        expected_handoff_at = (
            time.time() + handoff_remaining
            if handoff_state == "scheduled" and handoff_remaining is not None
            else None
        )
        handoff_dependency = self._renewal_dependency
        if handoff_state == "completed" and allocation is not None:
            handoff_dependency = f"afterany:{allocation.previous_job_id}"
        elif (
            handoff_dependency is None
            and allocation is not None
            and (successor_job_id is not None or handoff_state == "uncertain")
        ):
            handoff_dependency = f"afterany:{allocation.job_id}"
        return {
            "state": self.phase,
            "revision": self.revision,
            "observed_at": time.time(),
            "scheduler_checked_at": self._scheduler_checked_at,
            "configured": self.deployment is not None,
            "preferences": document.preferences.model_dump(),
            "launch_options": lifecycle_launch_options(),
            "job_id": allocation.job_id if allocation is not None else None,
            "job_state": self._observed_job_state,
            "job_reason": self._observed_job_reason,
            "successor_job_id": successor_job_id,
            "compute_node": allocation.node if allocation is not None and running else None,
            "requested_walltime_seconds": requested,
            "remaining_walltime_seconds": remaining,
            "backend_runtime_seconds": runtime,
            "auto_renew": document.preferences.auto_renew,
            "release_id": allocation.release_id
            if allocation is not None
            else (self.deployment.release_id if self.deployment is not None else None),
            "health_reason": self.health_reason,
            "job_blocked": blocked,
            "diagnostics": dict(self._diagnostics),
            "last_forced_stop": (
                document.forced_stop.model_dump() if document.forced_stop is not None else None
            ),
            "handoff": {
                "state": handoff_state,
                "current_job_id": allocation.job_id if allocation is not None else None,
                "current_node": allocation.node
                if allocation is not None and running else None,
                "current_started_at": allocation.started_at
                if allocation is not None and running else None,
                "successor_job_id": successor_job_id,
                "successor_job_state": self._successor_job_state if successor_job_id else None,
                "successor_node": allocation.node if allocation is not None else None,
                "dependency": handoff_dependency,
                "expected_at": expected_handoff_at,
                "expected_in_seconds": (
                    handoff_remaining if handoff_state == "scheduled" else None
                ),
                "time_source": (
                    "scheduler"
                    if self._renewal_remaining_seconds is not None
                    and self._renewal_last_checked_at is not None
                    else "host_estimate"
                ),
                "successor_walltime_seconds": requested,
                "manual_submission_supported": self._manual_successor_supported,
                "manual_cancellation_supported": (
                    self._manual_successor_cancellation_supported
                ),
                "detail": self._renewal_detail,
                "previous_job_id": (allocation.previous_job_id if allocation is not None else None),
                "last_handoff_at": allocation.handoff_at if allocation is not None else None,
            },
            "operation": dict(self.operation) if self.operation is not None else None,
            "switch_target": (
                document.switch_intent.target_preferences.model_dump()
                if document.switch_intent is not None
                else None
            ),
            "tunnel": {
                "active_processes": self.transport.active_processes,
                "last_error": self.transport.last_error,
                "local_port": getattr(self.transport, "local_port", None),
            },
            "allowed_commands": self._allowed_commands(),
        }

    async def refresh_health(self) -> dict[str, Any]:
        if self.phase not in {"connecting", "online", "degraded"} or not self.transport.connected:
            return self.status()
        async with self._agent_request_lock:
            try:
                payload = await asyncio.wait_for(self.transport.health_payload(), timeout=4.0)
            except Exception as exc:
                self._last_health_succeeded = False
                self.health_reason = _error_detail(exc)
                self._set_phase("degraded")
            else:
                self._last_health_succeeded = True
                self._observe_health(payload)
                degraded_reason = _agent_degraded_reason(payload)
                switch_failure = self.health_reason.startswith("Backend switch failed")
                if degraded_reason or not switch_failure:
                    self.health_reason = degraded_reason
                if not degraded_reason:
                    await self._start_runtime_data_plane()
                self._set_phase(
                    "degraded" if degraded_reason or switch_failure else "online"
                )
        return self.status()

    async def check_backend(self) -> dict[str, Any]:
        """Check exact scheduler identities and the Agent without submitting jobs."""
        async with self._command_lock:
            self._ensure_idle()
            self._diagnostics = {
                "state": "checking", "checked_at": None, "scheduler_reachable": None,
                "agent_healthy": None, "detail": "正在检测 Slurm 作业和后端服务",
            }
            self.operation = self._operation("check", "正在检测集群后端", 10)
            self._set_phase("querying")
            self._task = asyncio.create_task(self._check_backend_operation())
            return self.status()

    async def _refresh_known_successor(
        self, allocation: LifecycleAllocation, *, predecessor_missing: bool = False,
    ) -> AgentDiscovery | None:
        successor = allocation.successor_job_id
        if successor is None:
            self._successor_job_state = None
            return None
        discovery = await self._query_known(successor, observe=False)
        self._successor_job_state = discovery.state if discovery else None
        if discovery is None and not predecessor_missing and allocation.successor_hold is None:
            allocation.successor_job_id = None
            allocation.successor_pending_since = None
            self._renewal_state = "unavailable"
            self._renewal_detail = f"续接任务 {successor} 已结束或不存在"
            self._renewal_remaining_seconds = None
            self._renewal_last_checked_at = None
            self.repository.save(self._require_document())
        return discovery

    async def _check_backend_operation(self) -> None:
        probing_agent = False
        try:
            async with self._agent_request_lock:
                document = self._require_document()
                allocation = document.allocation
                if allocation is None:
                    self._diagnostics.update(
                        state="missing", detail="没有已记录的后端, 可选择节点启动"
                    )
                    self.health_reason = self._diagnostics["detail"]
                    self._set_phase("offline")
                    return
                discovery = await self._query_known(allocation.job_id)
                self._diagnostics["scheduler_reachable"] = True
                successor = await self._refresh_known_successor(
                    allocation, predecessor_missing=discovery is None,
                )
                if discovery is None and successor is not None and successor.state == "RUNNING":
                    if allocation.deferred_successor is not None:
                        probing_agent = True
                        await self._adopt_deferred_successor(allocation, successor)
                        return
                    discovery = successor
                    self._observe_discovery(discovery)
                if discovery is None:
                    self._observed_job_state = "MISSING"
                    self._observed_job_reason = ""
                    await self._stop_runtime()
                    if allocation.successor_job_id is not None:
                        await self._diagnose_rollover(allocation, successor, automatic=False)
                        return
                    if allocation.rollover_recovery_detail and allocation.connected_at is None:
                        await self._diagnose_failed_replacement(allocation)
                        return
                    self._diagnostics.update(
                        state="missing", agent_healthy=False,
                        detail="后端作业已结束或不存在; 可强制结束旧后端记录后重新启动",
                    )
                    self._set_phase("failed")
                elif discovery.state != "RUNNING":
                    await self._stop_runtime()
                    blocked = _job_is_blocked(discovery.state, discovery.reason)
                    self._diagnostics.update(
                        state="blocked" if blocked else "queued", agent_healthy=False,
                        detail=(
                            f"后端作业被挂起或无法启动: {discovery.reason}。"
                            "可强制结束后重新选择节点启动"
                            if blocked else f"后端尚未运行: {discovery.reason or discovery.state}"
                        ),
                    )
                    self._set_phase("failed" if blocked else "offline")
                else:
                    probing_agent = True
                    self.operation = self._operation("check", "正在检测 Agent 服务", 65)
                    if not allocation.prepared:
                        raise LifecycleError("作业正在运行, 但 Agent 尚未部署完成; 请重新连接")
                    node_changed = allocation.node != discovery.node
                    allocation.node = discovery.node
                    if not self.transport.connected or node_changed:
                        await self.transport.activate(allocation.node, self._identity(allocation))
                    payload = await self._probe_agent()
                    if (
                        discovery.job_id != allocation.job_id
                        and str(payload.get("job_id")) != discovery.job_id
                    ):
                        raise LifecycleError(
                            f"Agent health did not identify successor Job {discovery.job_id}"
                        )
                    self._observe_health(payload)
                    reason = _agent_degraded_reason(payload)
                    self._last_health_succeeded = True
                    self._diagnostics.update(
                        state="unhealthy" if reason else "healthy", agent_healthy=not bool(reason),
                        detail=reason or "Slurm 作业运行中, Agent 服务正常",
                    )
                    stop = document.forced_stop
                    if stop is None or stop.completed_at is not None:
                        document.restore_tunnel_on_startup = True
                        self.repository.save(document)
                        if not reason:
                            await self._start_runtime_data_plane()
                    self._set_phase("degraded" if reason else "online")
                self.health_reason = self._diagnostics["detail"]
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            reachable = probing_agent
            self._diagnostics.update(
                state="unreachable" if reachable else "unknown",
                agent_healthy=False if reachable else None,
                detail=("Slurm 可连接, 但后端服务未就绪: " if reachable else
                        "无法确认 Slurm 状态, 请先检查 SSH 连接: ") + _error_detail(exc),
            )
            self.health_reason = self._diagnostics["detail"]
            await self._stop_runtime()
            self._set_phase("failed")
        finally:
            self._diagnostics["checked_at"] = time.time()
            self.operation = None
            self._task = None

    async def _probe_agent(self) -> JsonObject:
        timeout_seconds = min(self.operation_timeout_seconds, 15.0)
        last_error: Exception | None = None
        try:
            # Bound the whole probe, including requests and retry backoff.
            async with asyncio.timeout(timeout_seconds):
                while True:
                    try:
                        return await asyncio.wait_for(self.transport.health_payload(), timeout=4.0)
                    except Exception as exc:
                        last_error = exc
                        await asyncio.sleep(self.health_interval_seconds)
        except TimeoutError as exc:
            detail = f": {_error_detail(last_error)}" if last_error is not None else ""
            raise TimeoutError(f"Agent health probe exceeded {timeout_seconds:g}s{detail}") from exc

    async def _recovery_watchdog(self) -> None:
        await asyncio.sleep(min(5.0, self.recovery_interval_seconds))
        while True:
            try:
                await self._run_recovery_check()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.health_reason = f"Automatic recovery check failed: {_error_detail(exc)}"
                if self.phase not in {"offline", "unconfigured"}:
                    self._set_phase("degraded")
            await asyncio.sleep(self.recovery_interval_seconds)

    async def _run_recovery_check(self) -> None:
        async with self._command_lock:
            document = self._require_document()
            allocation = document.allocation
            if not document.restore_tunnel_on_startup or self._task is not None:
                return
            if document.submission_intent is not None:
                if document.submission_intent.allocation.rollover_recovery_detail:
                    self._task = asyncio.create_task(self._connect_operation())
                return
            if allocation is None:
                return
            if allocation.prepared and allocation.node and not self.transport.connected:
                await self.transport.activate(allocation.node, self._identity(allocation))
                self.health_reason = "Restoring the preserved Agent tunnel"
                self._set_phase("connecting")
            await self.refresh_health()
            if self._last_health_succeeded or not document.preferences.auto_renew:
                return

            job_id = allocation.job_id
            discovery = await self._query_known(job_id)
            if discovery is None:
                async with self._agent_request_lock:
                    if allocation.job_id == job_id and not self._last_health_succeeded:
                        await self._recover_missing_allocation(allocation)
                return
            if _job_is_blocked(discovery.state, discovery.reason):
                await self._refresh_known_successor(allocation)
                await self._stop_runtime()
                self.health_reason = f"后端作业无法启动: {discovery.reason}; 可强制结束后重新启动"
                self._set_phase("failed")
                return
            if discovery.state == "RUNNING":
                allocation.node = discovery.node
                if discovery.elapsed_seconds is not None:
                    allocation.started_at = time.time() - discovery.elapsed_seconds
                self.repository.save(document)
                await self._stop_runtime()
                await self.transport.activate(allocation.node, self._identity(allocation))
                self.health_reason = "Rebuilding the tunnel to the running Agent Job"
                self._set_phase("connecting")
                return

            reason = discovery.reason or "waiting for Slurm scheduling"
            self.health_reason = f"Agent Job is {discovery.state.lower()} in Slurm: {reason}"
            self._set_phase("degraded")
            pending_age = max(0.0, time.time() - allocation.submitted_at)
            if self._pending_observed_at is not None:
                pending_age = max(pending_age, time.monotonic() - self._pending_observed_at)
            if pending_age >= self.failover_after_seconds and self._node_is_unavailable(reason):
                self._schedule_automatic_failover(allocation.job_id)

    def _legacy_rollover_upgrade(self, allocation: LifecycleAllocation) -> bool:
        return (
            allocation.release_id == _LEGACY_ROLLOVER_RELEASE
            and self.deployment is not None
            and self.deployment.release_sha256 != allocation.release_sha256
        )

    async def _recover_missing_allocation(self, allocation: LifecycleAllocation) -> None:
        if allocation.rollover_recovery_detail and allocation.connected_at is None:
            await self._diagnose_failed_replacement(allocation)
            return
        successor = await self._refresh_known_successor(allocation, predecessor_missing=True)
        if allocation.successor_job_id is None and allocation.prepared:
            successor = await self._discover_renewal(allocation)
            if successor is not None:
                allocation.successor_job_id = successor.job_id
                self.repository.save(self._require_document())
                if successor.state not in {
                    "RUNNING",
                    "PENDING",
                    "CONFIGURING",
                    "COMPLETING",
                    "SUSPENDED",
                }:
                    successor = None
        if successor is not None and successor.state == "RUNNING":
            await self._adopt_rollover(allocation, successor)
        elif allocation.successor_job_id is not None or self._legacy_rollover_upgrade(allocation):
            await self._diagnose_rollover(allocation, successor, automatic=True)
        else:
            self._schedule_automatic_failover(allocation.job_id)

    async def _discover_renewal(self, allocation: LifecycleAllocation) -> AgentDiscovery | None:
        output = await self.backend.discover(
            discovery_command(job_name=self.job_name, all_states=True)
        )
        return parse_agent_discovery(
            output,
            job_name=self.job_name,
            profile=self.profile,
            submission_token=renewal_submission_token(allocation.job_id),
            all_states=True,
        )

    def _allocation_comments(self, allocation: LifecycleAllocation) -> set[str]:
        comments = {agent_job_comment(self.profile, allocation.submission_token or "")}
        if allocation.scheduler_comment is not None:
            comments.add(allocation.scheduler_comment)
        if allocation.previous_job_id is not None:
            comments.add(
                agent_job_comment(
                    self.profile, renewal_submission_token(allocation.previous_job_id)
                )
            )
        return comments

    async def _accounted_job(self, job_id: str, comments: set[str]) -> JobAccounting | None:
        try:
            output = await self.backend.discover(accounting_command(job_id))
        except (DiscoveryError, OSError, subprocess.SubprocessError) as exc:
            logger.warning(
                "Slurm accounting was unavailable for Job %s: %s", job_id, _error_detail(exc)
            )
            return None
        return parse_terminal_accounting(
            output,
            job_id=job_id,
            job_name=self.job_name,
            partition=self._require_document().preferences.partition,
            comments=comments,
        )

    def _report_rollover(self, detail: str, state: str) -> None:
        self.operation = None
        self.health_reason = detail
        self._renewal_detail = detail
        self._observed_job_state = "MISSING"
        self._observed_job_reason = ""
        self._diagnostics.update(
            state=state,
            checked_at=time.time(),
            scheduler_reachable=True,
            agent_healthy=False,
            detail=detail,
        )
        self._set_phase("degraded" if state == "queued" else "failed")

    async def _diagnose_failed_replacement(self, allocation: LifecycleAllocation) -> None:
        accounting = await self._accounted_job(
            allocation.job_id, self._allocation_comments(allocation)
        )
        if accounting is None:
            self._report_rollover(
                f"无法确认新后端 Job {allocation.job_id} 的 Slurm 会计结果", "unknown"
            )
        else:
            self._report_rollover(
                f"新后端 Job {allocation.job_id} 已结束 "
                f"({accounting.state}, ExitCode={accounting.exit_code}); "
                "需要检查新后端的启动或运行日志",
                "blocked",
            )

    async def _adopt_rollover(
        self, allocation: LifecycleAllocation, successor: AgentDiscovery
    ) -> None:
        if allocation.successor_hold is not None:
            await self._release_rollover_hold(allocation, successor)
        try:
            if allocation.deferred_successor is None:
                await self._attach_allocation(
                    allocation, successor, expected_health_job_id=successor.job_id
                )
            else:
                await self._adopt_deferred_successor(allocation, successor)
        except LifecycleError as exc:
            latest = await self._refresh_known_successor(allocation, predecessor_missing=True)
            if latest is None:
                await self._diagnose_rollover(allocation, latest, automatic=True)
                return
            self._report_rollover(
                f"续接 Job {successor.job_id} 的 Agent 未通过健康检查: {_error_detail(exc)}",
                "blocked",
            )

    async def _adopt_deferred_successor(
        self, allocation: LifecycleAllocation, successor: AgentDiscovery,
    ) -> None:
        deferred = allocation.deferred_successor
        assert deferred is not None
        expected_comment = agent_job_comment(
            self.profile, renewal_submission_token(allocation.job_id),
        )
        if (
            successor.job_id != allocation.successor_job_id
            or successor.node != allocation.node
            or successor.profile != expected_comment
            or await self._query_known(allocation.job_id, observe=False) is not None
        ):
            raise LifecycleConflictError("无法确认原作业已结束及新版续接作业身份")
        target = allocation.model_copy(update={
            "job_id": successor.job_id,
            "previous_job_id": allocation.job_id,
            "release_id": deferred.release_id,
            "release_sha256": deferred.release_sha256,
            "scheduler_comment": successor.profile,
            "successor_job_id": None,
            "successor_pending_since": None,
            "successor_hold": None,
            "deferred_successor": None,
        })
        await self._stop_runtime()
        payload = await self._wait_for_target_health(target)
        if (
            payload.get("release_id") != target.release_id
            or payload.get("stream_epoch") != target.stream_epoch
        ):
            raise LifecycleConflictError("新版接班 Agent 的发布版本或数据流不匹配")
        target.handoff_at = _valid_runtime_started_at(
            payload.get("runtime_started_at"), time.time(),
        )
        target.started_at = target.handoff_at
        target.connected_at = time.time()
        document = self._require_document()
        document.allocation = target
        document.restore_tunnel_on_startup = True
        self.repository.save(document)
        self._observe_discovery(successor)
        self._last_health_succeeded = True
        self._observe_health(payload)
        self.health_reason = ""
        self.operation = None
        self.revision += 1
        await self._start_runtime_data_plane()
        self._set_phase("online")

    async def _diagnose_rollover(
        self,
        allocation: LifecycleAllocation,
        successor: AgentDiscovery | None,
        *,
        automatic: bool,
    ) -> None:
        document = self._require_document()
        current = document.preferences
        successor_id = allocation.successor_job_id
        old_upgrade = self._legacy_rollover_upgrade(allocation)
        repair = successor_id is None and old_upgrade
        resource_reason = ""
        accounted: JobAccounting | None = None
        hold = allocation.successor_hold
        comment = agent_job_comment(self.profile, renewal_submission_token(allocation.job_id))
        held_comment = agent_job_comment(self.profile, hold.token) if hold is not None else None
        if successor is not None:
            self._successor_job_state = successor.state
            waited = time.time() - (allocation.successor_pending_since or time.time())
            our_hold = successor.profile == held_comment and successor.reason == "JobHeldUser"
            if successor.state != "PENDING" or not (our_hold or is_resource_wait(successor.reason)):
                stranded = waited >= self.failover_after_seconds or _job_is_blocked(
                    successor.state, successor.reason
                )
                if allocation.successor_pending_since is None and automatic:
                    allocation.successor_pending_since = time.time()
                    self.repository.save(document)
                pending_reason = successor.reason or "Slurm 未提供原因"
                self._report_rollover(
                    f"续接 Job {successor_id} {successor.state} ({pending_reason}); 保留续接任务",
                    "blocked" if stranded else "queued",
                )
                return
            if successor.profile not in {comment, held_comment}:
                self._report_rollover(f"无法验证续接 Job {successor_id} 的 Slurm 身份", "unknown")
                return
            resource_reason = hold.reason if our_hold and hold is not None else successor.reason
        elif successor_id is not None:
            comments = {comment} if held_comment is None else {comment, held_comment}
            accounted = await self._accounted_job(successor_id, comments)
            if accounted is None:
                self._report_rollover(
                    f"无法确认续接 Job {successor_id} 的 Slurm 会计结果", "unknown"
                )
                return
            self._successor_job_state = accounted.state
            repair = (
                old_upgrade
                and accounted.state == "FAILED"
                and accounted.exit_code == "70:0"
                and accounted.started_at is not None
                and accounted.allocated_cpus > 0
            )
            if (
                hold is not None
                and hold.cancel_requested
                and accounted.state == "CANCELLED"
                and accounted.comment == held_comment
                and accounted.exit_code == "0:0"
                and accounted.never_allocated
            ):
                resource_reason = hold.reason
            elif not repair:
                context = (
                    "启动或运行失败"
                    if accounted.state
                    in {
                        "FAILED",
                        "BOOT_FAIL",
                        "NODE_FAIL",
                        "OUT_OF_MEMORY",
                    }
                    else "未完成后端接续"
                )
                self._report_rollover(
                    f"续接 Job {successor_id} {context} "
                    f"({accounted.state}, ExitCode={accounted.exit_code})",
                    "blocked",
                )
                return

        predecessor = await self._accounted_job(
            allocation.job_id, self._allocation_comments(allocation)
        )
        if predecessor is None:
            self._report_rollover(
                f"无法确认原 Agent Job {allocation.job_id} 已结束; 保留接续记录", "unknown"
            )
            return
        if repair and predecessor.state != "TIMEOUT":
            self._report_rollover(
                f"原 Agent Job {allocation.job_id} 已结束 ({predecessor.state}); 保留接续记录",
                "blocked",
            )
            return

        if successor is not None and allocation.successor_pending_since is None and automatic:
            allocation.successor_pending_since = time.time()
            self.repository.save(document)
        records = parse_recovery_nodes(
            await self.backend.discover(recovery_capacity_command(current.partition))
        )
        same_partition = self._select_recovery_preferences(current, records, (current.partition,))
        current_nodes = [
            records.get((current.partition, node))
            for node in self._partition_nodes(current.partition)
        ]
        exhausted = (
            same_partition is None
            and bool(current_nodes)
            and all(record is not None and record.observed for record in current_nodes)
        )
        replacement = same_partition if repair else None
        if exhausted:
            alternatives = tuple(
                part for part in _RECOVERY_PARTITION_PRIORITY if part != current.partition
            )
            replacement = self._select_recovery_preferences(current, records, alternatives)
        context = (
            f"旧版 Agent 接续未完成 (原 Job {allocation.job_id} TIMEOUT"
            + (f", 续接 Job {successor_id} FAILED 70:0)" if successor_id else ")")
            if repair
            else f"续接 Job {successor_id} 等待分区 {current.partition} 的资源 ({resource_reason})"
        )
        if replacement is None:
            if (
                automatic
                and successor is not None
                and hold is not None
                and not hold.cancel_requested
            ):
                await self._release_rollover_hold(allocation, successor)
            detail = (
                "已确认当前分区无足够资源, 其他允许的分区也没有可选节点"
                if exhausted
                else "当前分区有符合条件的节点"
                if same_partition is not None
                else "当前分区的节点容量无法完整确认"
            )
            self._report_rollover(
                f"{context}; {detail}; 保留接续记录", "queued" if same_partition else "blocked"
            )
            return
        if successor is not None and hold is None:
            waited = time.time() - (allocation.successor_pending_since or time.time())
            unavailable_now = all(
                record is not None and record.unavailable for record in current_nodes
            )
            if waited < self.failover_after_seconds and not unavailable_now:
                self._report_rollover(f"{context}; 继续等待 Slurm 分配", "queued")
                return

        target = f"{replacement.partition}/{replacement.node}"
        detail = (
            f"{context}; {current.partition} 无符合要求的可用节点, 恢复目标为 {target}"
            if exhausted
            else f"{context}; 在 {target} 启动更新的 Agent"
        )
        if not automatic or self.deployment is None:
            self._report_rollover(detail, "blocked")
            return
        await asyncio.to_thread(self.deployment.verify_archive)
        if not await self._predecessor_still_exited(allocation, predecessor):
            return
        if successor is not None:
            if not await self._retire_rollover_successor(allocation, successor, resource_reason):
                return
            if not await self._predecessor_still_exited(allocation, predecessor):
                return
        elif successor_id is not None and accounted is not None:
            latest = await self._query_known(successor_id, observe=False, all_states=True)
            if latest is not None and (latest.state, latest.profile) != (
                accounted.state,
                accounted.comment,
            ):
                self._report_rollover(
                    f"续接 Job {successor_id} 的 Slurm 状态已变化; 保留接续记录", "unknown"
                )
                return
        if successor_id is None:
            active_renewal = await self._discover_renewal(allocation)
            if active_renewal is not None:
                allocation.successor_job_id = active_renewal.job_id
                self.repository.save(document)
                return
        await self._stop_runtime()
        self._task = asyncio.create_task(self._finish_rollover_recovery(replacement, detail))

    async def _predecessor_still_exited(
        self, allocation: LifecycleAllocation, accounting: JobAccounting
    ) -> bool:
        current = await self._query_known(allocation.job_id, observe=False, all_states=True)
        if current is None or (
            current.state == accounting.state and current.profile == accounting.comment
        ):
            return True
        self._report_rollover(
            f"原 Agent Job {allocation.job_id} 的 Slurm 状态已变化; 保留接续记录", "unknown"
        )
        return False

    async def _release_rollover_hold(
        self, allocation: LifecycleAllocation, successor: AgentDiscovery
    ) -> None:
        hold = allocation.successor_hold
        assert hold is not None
        held_comment = agent_job_comment(self.profile, hold.token)
        current = await self._query_known(successor.job_id, observe=False, all_states=True)
        original_comment = agent_job_comment(
            self.profile, renewal_submission_token(allocation.job_id)
        )
        if current is None or current.profile not in {held_comment, original_comment}:
            return
        if current.profile == held_comment:
            await self.backend.clear_rollover_hold(
                successor.job_id,
                original_comment,
                release=current.reason == "JobHeldUser",
            )
        allocation.successor_hold = None
        self.repository.save(self._require_document())

    async def _retire_rollover_successor(
        self,
        allocation: LifecycleAllocation,
        successor: AgentDiscovery,
        reason: str,
    ) -> bool:
        document = self._require_document()
        job_id = successor.job_id
        current = await self._query_known(job_id, observe=False, all_states=True)
        if current is not None and current.state == "RUNNING":
            await self._adopt_rollover(allocation, current)
            return False
        if current is None or (current.state, current.profile, current.reason) != (
            "PENDING",
            successor.profile,
            successor.reason,
        ):
            self._report_rollover(f"续接 Job {job_id} 的 Slurm 状态已变化; 保留接续记录", "unknown")
            return False

        hold = allocation.successor_hold
        if hold is None:
            hold = LifecycleRolloverHold(token=f"rollover-{secrets.token_hex(12)}", reason=reason)
            allocation.successor_hold = hold
            self.repository.save(document)
        held_comment = agent_job_comment(self.profile, hold.token)
        if current.profile != held_comment:
            try:
                await self.backend.mark_rollover_hold(job_id, held_comment)
            except Exception:
                # Re-read the tagged job even if SSH lost the scheduler reply.
                logger.warning("Slurm did not acknowledge the hold of renewal Job %s", job_id)
            current = await self._query_known(job_id, observe=False, all_states=True)
        if current is not None and current.state == "RUNNING":
            await self._adopt_rollover(allocation, current)
            return False
        if current is None or (current.state, current.profile, current.reason) != (
            "PENDING",
            held_comment,
            "JobHeldUser",
        ):
            self._report_rollover(
                f"无法确认续接 Job {job_id} 的保护性挂起; 保留接续记录", "unknown"
            )
            return False

        # Slurm 23.11 applies scancel's state filter on the client. A verified
        # user hold prevents scheduling between the identity check and scancel.
        hold.cancel_requested = True
        self.repository.save(document)
        try:
            await self.backend.cancel(job_id)
        except Exception:
            logger.warning("Slurm did not acknowledge cancellation of renewal Job %s", job_id)
        latest = await self._query_known(job_id, observe=False, all_states=True)
        if latest is None or latest.state == "CANCELLED":
            accounting = await self._accounted_job(job_id, {held_comment})
            if (
                accounting is not None
                and accounting.state == "CANCELLED"
                and accounting.exit_code == "0:0"
                and accounting.never_allocated
            ):
                return True
        self._report_rollover(
            f"等待 Slurm 确认续接 Job {job_id} 已在启动前取消; 保留接续记录", "unknown"
        )
        return False

    async def _finish_rollover_recovery(
        self, replacement: LifecyclePreferences, detail: str
    ) -> None:
        try:
            await self._provision(replacement=replacement, rollover_detail=detail)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._report_rollover(f"{detail}; 自动恢复失败: {_error_detail(exc)}", "blocked")
            await self._stop_runtime()
        finally:
            self._task = None
            self._created_job_id = None

    def _schedule_automatic_failover(self, job_id: str) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._automatic_failover(job_id))

    async def _automatic_failover(self, job_id: str) -> None:
        try:
            document = self._require_document()
            allocation = document.allocation
            if allocation is None or allocation.job_id != job_id:
                return
            self.operation = self._operation(
                "recover",
                "Verifying the failed Agent Job before automatic recovery",
                12,
            )
            self._set_phase("querying")
            discovery = await self._query_known(job_id)
            if discovery is not None and discovery.state == "RUNNING":
                await self._attach_allocation(allocation, discovery)
                return
            if discovery is not None and not self._node_is_unavailable(discovery.reason):
                self.operation = None
                self.health_reason = (
                    f"Agent Job is {discovery.state.lower()} in Slurm: "
                    f"{discovery.reason or 'waiting for Slurm'}"
                )
                self._set_phase("degraded")
                return
            self.operation = self._operation(
                "recover",
                "Checking compute capacity for an automatic replacement",
                18,
            )
            records = parse_recovery_nodes(await self.backend.discover(recovery_capacity_command()))
            replacement = self._select_recovery_preferences(document.preferences, records)
            if replacement is None:
                self.operation = None
                self.health_reason = (
                    f"No recovery node currently has one idle CPU and "
                    f"{self.agent_memory_gib} GiB free memory; "
                    "the existing Job was preserved"
                )
                self._set_phase("degraded")
                return
            if (
                discovery is not None
                and replacement.partition == document.preferences.partition
                and replacement.node == document.preferences.node
            ):
                self.operation = None
                self.health_reason = (
                    "The requested node is schedulable again; "
                    "the existing pending Job was preserved"
                )
                self._set_phase("degraded")
                return
            discovery = await self._query_known(job_id)
            if discovery is not None and discovery.state == "RUNNING":
                await self._attach_allocation(allocation, discovery)
                return
            if discovery is not None and not self._node_is_unavailable(discovery.reason):
                self.operation = None
                self.health_reason = (
                    f"Agent Job is {discovery.state.lower()} in Slurm: "
                    f"{discovery.reason or 'waiting for Slurm'}"
                )
                self._set_phase("degraded")
                return
            if discovery is not None:
                self.operation = self._operation(
                    "recover",
                    "Canceling the exact unavailable Agent Job",
                    20,
                )
                await self.backend.cancel(job_id)
            elif allocation.prepared:
                active_renewal = await self._discover_renewal(allocation)
                if active_renewal is not None:
                    allocation.successor_job_id = active_renewal.job_id
                    self.repository.save(document)
                    self._report_rollover(
                        f"已发现续接 Job {active_renewal.job_id}; 等待核对状态", "queued"
                    )
                    return
            await self._stop_runtime()
            document.preferences = replacement
            document.allocation = None
            self.repository.save(document)
            self._clear_observed_job()
            self.operation = self._operation(
                "recover",
                "Starting a replacement Agent on an available compute partition",
                24,
            )
            await self._provision()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.operation = None
            self.health_reason = f"Automatic backend recovery failed: {_error_detail(exc)}"
            await self._stop_runtime()
            self._set_phase("failed")
        finally:
            self._task = None
            self._created_job_id = None

    @staticmethod
    def _node_is_unavailable(reason: str) -> bool:
        normalized = re.sub(r"[^A-Z0-9]+", "", reason.upper())
        return any(
            marker in normalized
            for marker in (
                "DOWN",
                "DRAIN",
                "NODEFAIL",
                "UNAVAILABLENODES",
            )
        )

    @staticmethod
    def _partition_nodes(partition: str) -> tuple[str, ...]:
        return next(
            (nodes for name, _, nodes, _ in _LIFECYCLE_LAUNCH_OPTIONS if name == partition), ()
        )

    def _select_recovery_preferences(
        self,
        current: LifecyclePreferences,
        records: dict[tuple[str, str], RecoveryNode | None],
        partitions: tuple[str, ...] = _RECOVERY_PARTITION_PRIORITY,
    ) -> LifecyclePreferences | None:
        catalog = {
            partition: (nodes, walltimes)
            for partition, _, nodes, walltimes in _LIFECYCLE_LAUNCH_OPTIONS
        }
        for partition in partitions:
            allowed_nodes, walltimes = catalog[partition]
            partition_candidates = [
                (node, record) for node in allowed_nodes
                if (record := records.get((partition, node))) is not None
                and record.has_capacity(self.agent_memory_gib * 1024)
            ]
            if not partition_candidates:
                continue
            node, _ = max(
                partition_candidates, key=lambda item: (item[1].free_memory_mib, item[1].idle_cpus)
            )
            walltime = current.walltime if current.walltime in walltimes else walltimes[-1]
            return LifecyclePreferences(
                partition=partition,
                node=node,
                walltime=walltime,
                auto_renew=current.auto_renew,
            )
        return None

    async def connect(self, preferences: LifecyclePreferences | None = None) -> dict[str, Any]:
        async with self._command_lock:
            self._ensure_idle()
            if self.deployment is None:
                raise LifecycleError("No current cluster Agent bundle is available")
            document = self._require_document()
            if document.forced_stop is not None and document.forced_stop.completed_at is None:
                raise LifecycleConflictError("旧后端的强制结束尚未确认, 请先重试强制结束")
            if preferences is not None:
                if document.allocation is None:
                    document.preferences = preferences
                elif preferences != document.preferences:
                    raise LifecycleConflictError("已有后端作业, 请先结束旧后端或使用切换功能")
            document.restore_tunnel_on_startup = True
            self.repository.save(document)
            self._created_job_id = None
            self._task = asyncio.create_task(self._connect_operation())
            return self.status()

    async def reconnect(self) -> dict[str, Any]:
        await self.disconnect()
        return await self.connect()

    async def disconnect(self) -> dict[str, Any]:
        async with self._command_lock:
            self._ensure_idle()
            document = self._require_document()
            document.restore_tunnel_on_startup = False
            self.repository.save(document)
            await self._stop_runtime()
            self.health_reason = "Disconnected locally; the Slurm Job was preserved"
            self._set_phase("offline")
            return self.status()

    async def cancel_operation(self) -> dict[str, Any]:
        async with self._command_lock:
            if self.operation is not None and self.operation["kind"] == "force_stop":
                raise LifecycleConflictError("正在确认 Slurm 取消结果, 请等待强制结束完成")
            task = self._task
            document = self._require_document()
            intent = document.submission_intent
            if (
                document.switch_intent is not None
                and document.switch_intent.successor_canceled
                and not document.switch_intent.cutover_committed
            ):
                raise LifecycleConflictError(
                    "The switch has passed its rollback boundary and must finish cutover"
                )
            task_active = task is not None and not task.done()
            if not task_active and intent is None:
                raise LifecycleError("No lifecycle operation is active")
            created_job_id = self._created_job_id
            if task_active:
                assert task is not None
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
            self._task = None
            self.operation = None
            switch_intent = document.switch_intent
            if switch_intent is not None:
                if switch_intent.cutover_committed:
                    await self._finish_switch_cleanup(switch_intent)
                    return self.status()
                target_job_id = (
                    switch_intent.allocation.job_id
                    if switch_intent.allocation.job_id != "0"
                    else None
                )
                if (target_job_id is None and switch_intent.attempted_at is not None
                        and not await self._cancel_pending_submission(switch_intent)):
                    self.health_reason = (
                        "Switch cancellation could not reconcile the replacement submission; "
                        "the durable intent was retained"
                    )
                    self._set_phase("failed")
                    return self.status()
                if target_job_id is not None:
                    await self._cancel_job_confirmed(target_job_id)
                old = document.allocation
                if old is not None and old.job_id == switch_intent.old_job_id:
                    if self._switch_source_paused or not self.transport.connected:
                        await self.transport.activate(old.node, self._identity(old))
                    await self.transport.set_sampling(paused=False)
                    await self._start_runtime_data_plane()
                    self._observe_health(await self.transport.health_payload())
                document.switch_intent = None
                self.repository.save(document)
                self._switch_source_paused = False
                self.health_reason = "Backend switch canceled; the original backend was preserved"
                self._set_phase("online")
                return self.status()
            if created_job_id is not None:
                try:
                    await self._cancel_job_confirmed(created_job_id)
                except Exception as exc:
                    self.health_reason = (
                        f"Operation canceled, but Job cleanup failed: {_error_detail(exc)}"
                    )
                    self._set_phase("failed")
                    return self.status()
                if document.allocation is not None and document.allocation.job_id == created_job_id:
                    document.allocation = None
                    document.restore_tunnel_on_startup = False
                    self.repository.save(document)
                    self._clear_observed_job()
            intent = document.submission_intent
            if intent is not None:
                try:
                    canceled = await self._cancel_pending_submission(intent)
                except Exception as exc:
                    self.health_reason = (
                        "Cancellation could not reconcile the pending submission: "
                        f"{_error_detail(exc)}"
                    )
                    self._set_phase("failed")
                    return self.status()
                if canceled:
                    document.submission_intent = None
                    self.repository.save(document)
                else:
                    self.health_reason = (
                        "Submission cancellation is still uncertain; the durable intent was "
                        "retained, so retry cancel after Slurm has settled"
                    )
                    self._set_phase("failed")
                    return self.status()
            await self._stop_runtime()
            self.health_reason = "Lifecycle operation canceled"
            self._set_phase("offline")
            return self.status()

    async def stop_backend(self, confirm_job_id: str) -> dict[str, Any]:
        async with self._command_lock:
            self._ensure_idle()
            document = self._require_document()
            allocation = document.allocation
            if allocation is None:
                raise LifecycleError("No known cluster backend allocation exists")
            if confirm_job_id != allocation.job_id:
                raise LifecycleError("Job confirmation does not match the active backend")
            self.operation = self._operation("stop", "Verifying exact owned Job", 10)
            self._set_phase("querying")
            try:
                await self._query_known(allocation.job_id)
                successor = allocation.successor_job_id
                if successor is not None:
                    await self._cancel_retiring_successor(allocation.job_id, successor)
                document.restore_tunnel_on_startup = False
                self.repository.save(document)
                with suppress(Exception):
                    await asyncio.wait_for(self.transport.shutdown_agent(), timeout=4.0)
                await self._stop_runtime()
                await self._cancel_job_confirmed(allocation.job_id)
                document.allocation = None
                self.repository.save(document)
                self._clear_observed_job()
                self.health_reason = "Cluster backend stopped"
                self._set_phase("offline")
            except Exception as exc:
                self.health_reason = f"停止未完成, 可重试或强制结束: {_error_detail(exc)}"
                self._set_phase("failed")
                raise LifecycleError(self.health_reason) from exc
            finally:
                self.operation = None
            return self.status()

    def _can_force_stop(self) -> bool:
        document = self._require_document()
        if (document.allocation is None or document.submission_intent is not None
                or document.switch_intent is not None):
            return False
        if self._task is not None and not self._task.done():
            return bool(
                self._observed_job_state == "PENDING" and self.operation is not None
                and self.operation["kind"] in {"connect", "provision"}
            )
        return self.operation is None

    async def force_stop_backend(self, confirm_job_id: str) -> dict[str, Any]:
        async with self._command_lock:
            document = self._require_document()
            allocation = document.allocation
            if allocation is None or confirm_job_id != allocation.job_id:
                raise LifecycleConflictError("后端 Job 已变化, 请刷新后重新确认")
            if not self._can_force_stop():
                raise LifecycleBusyError("当前操作必须先完成或取消, 才能强制结束后端")
            task = self._task
            if task is not None and not task.done():
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
            document.restore_tunnel_on_startup = False
            record = document.forced_stop
            if record is None or record.job_id != allocation.job_id or record.completed_at:
                document.forced_stop = ForcedStopRecord(
                    job_id=allocation.job_id, successor_job_id=allocation.successor_job_id,
                    requested_at=time.time(),
                )
            self.repository.save(document)
            self.operation = self._operation("force_stop", "正在确认并结束旧后端作业", 10)
            self._set_phase("querying")
            self._task = asyncio.create_task(self._force_stop_operation())
            return self.status()

    async def _force_stop_operation(self) -> None:
        try:
            async with self._agent_request_lock:
                document = self._require_document()
                record = document.forced_stop
                assert record is not None
                # Validate both exact identities before changing either job. Stop the
                # parent first to fence autonomous renewal; a started successor is
                # still part of this explicitly confirmed backend chain.
                await self._query_known(record.job_id)
                if record.successor_job_id is not None:
                    await self._query_known(record.successor_job_id, observe=False)
                await self._stop_runtime()
                await self._cancel_job_confirmed(record.job_id)
                if record.successor_job_id is not None:
                    self.operation = self._operation("force_stop", "正在结束旧续接任务", 70)
                    await self._cancel_job_confirmed(record.successor_job_id)
                document.allocation = None
                record.completed_at = time.time()
                self.repository.save(document)
                self._clear_observed_job()
                self._diagnostics = {
                    "state": "stopped", "checked_at": time.time(),
                    "scheduler_reachable": True, "agent_healthy": False,
                    "detail": (
                        "旧后端已结束, 可重新选择节点启动。本地历史保留, 未同步数据可能缺失。"
                    ),
                }
                self.health_reason = self._diagnostics["detail"]
                self._set_phase("offline")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.health_reason = (
                f"强制结束尚未确认, 已保留旧 Job 记录, 可检测后重试: {_error_detail(exc)}"
            )
            self._diagnostics.update(state="unknown", detail=self.health_reason, agent_healthy=None)
            self._set_phase("failed")
        finally:
            self.operation = None
            self._task = None

    async def _cancel_job_confirmed(self, job_id: str, *, known_owned: bool = False) -> None:
        if not known_owned and await self._query_known(job_id, observe=False) is None:
            return
        try:
            await self.backend.cancel(job_id)
        except Exception:
            # SSH may lose the response after Slurm accepted the cancellation.
            if await self._query_known(job_id, observe=False) is None:
                return
            raise
        for attempt in range(3):
            if await self._query_known(job_id, observe=False) is None:
                return
            if attempt < 2:
                await asyncio.sleep(self.query_interval_seconds)
        raise LifecycleError(f"Slurm 尚未确认 Job {job_id} 已结束; 请稍后重试")

    async def request_successor(self, expected_job_id: str) -> dict[str, Any]:
        """Ask the identity-fenced active Agent to create its one successor."""

        async with self._command_lock:
            self._ensure_idle()
            document = self._require_document()
            allocation = document.allocation
            if allocation is None or expected_job_id != allocation.job_id:
                raise LifecycleError("Backend Job changed; refresh before submitting a successor")
            if allocation.successor_job_id is not None:
                return self.status()
            if not document.preferences.auto_renew:
                raise LifecycleError("Automatic renewal is disabled for this backend")
            if (
                self.phase not in {"online", "degraded"}
                or not self.transport.connected
                or not self._last_health_succeeded
            ):
                raise LifecycleError("The active Agent must be healthy before successor submission")
            if not self._manual_successor_supported:
                raise LifecycleError(
                    "The running Agent version does not support immediate successor submission"
                )
            self.operation = self._operation(
                "successor",
                "Submitting successor dependency Job",
                45,
            )
            try:
                async with self._agent_request_lock:
                    if self._legacy_rollover_upgrade(allocation):
                        result = await self._submit_deferred_successor(allocation)
                    else:
                        result = await asyncio.wait_for(
                            self.transport.submit_successor(),
                            timeout=35.0,
                        )
                    if str(result.get("current_job_id", "")) != allocation.job_id:
                        raise LifecycleError("Agent Job changed during successor submission")
                    self._renewal_state = str(result.get("state", "unknown"))
                    self._renewal_detail = str(result.get("detail", ""))[:512]
                    dependency = result.get("dependency")
                    self._renewal_dependency = (
                        str(dependency) if isinstance(dependency, str) else None
                    )
                    successor = result.get("successor_job_id")
                    if successor is not None and _JOB_ID_RE.fullmatch(str(successor)):
                        allocation.successor_job_id = str(successor)
                        self.repository.save(document)
                    elif self._renewal_state != "uncertain":
                        raise LifecycleError("Agent did not return a valid successor Job id")
                self.revision += 1
                self.operation = None
                return self.status()
            except TimeoutError as exc:
                raise LifecycleError(
                    "Successor submission timed out; refresh status before trying again"
                ) from exc
            except LifecycleError:
                raise
            except Exception as exc:
                raise LifecycleError(f"Successor submission failed: {_error_detail(exc)}") from exc
            finally:
                self.operation = None

    async def _submit_deferred_successor(self, allocation: LifecycleAllocation) -> JsonObject:
        deployment = self.deployment
        assert deployment is not None
        discovery = await self._query_known(allocation.job_id, observe=False)
        if discovery is None or discovery.state != "RUNNING" or discovery.node != allocation.node:
            raise LifecycleConflictError("原 Agent 作业已变化, 无法预排新版续接")
        deferred = LifecycleDeferredSuccessor(
            release_id=deployment.release_id, release_sha256=deployment.release_sha256,
        )
        if allocation.deferred_successor not in (None, deferred):
            raise LifecycleConflictError("另一版本的续接提交结果尚待确认")
        target = allocation.model_copy(update=deferred.model_dump())
        job = await self._job_config(target)
        self.operation = self._operation("successor", "正在暂存并校验新版 Agent", 35)
        await self.backend.prepare_release(job, discovery, publish_current=False)
        allocation.deferred_successor = deferred
        self.repository.save(self._require_document())
        self.operation = self._operation("successor", "正在提交到期接班作业", 75)
        successor_id = await self.backend.submit_deferred_successor(
            job, discovery, allocation.release_id,
        )
        self._successor_job_state = "PENDING"
        return {
            "current_job_id": allocation.job_id, "successor_job_id": successor_id,
            "state": "submitted", "dependency": f"afterany:{allocation.job_id}",
            "detail": f"新版 Agent {deferred.release_id} 等待原作业结束",
        }

    async def cancel_successor(
        self,
        expected_job_id: str,
        expected_successor_job_id: str,
    ) -> dict[str, Any]:
        """Cancel only the active Agent's exact non-running successor."""

        async with self._command_lock:
            self._ensure_idle()
            document = self._require_document()
            allocation = document.allocation
            if allocation is None or allocation.job_id != expected_job_id:
                raise LifecycleConflictError(
                    "Backend Job changed; refresh before canceling the successor"
                )
            if allocation.successor_job_id != expected_successor_job_id:
                raise LifecycleConflictError(
                    "Successor Job changed; refresh before canceling"
                )
            if (
                self.phase not in {"online", "degraded"}
                or not self.transport.connected
                or not self._last_health_succeeded
            ):
                raise LifecycleError("The active Agent must be healthy before cancellation")
            if not self._manual_successor_cancellation_supported:
                raise LifecycleError(
                    "The running Agent version does not support successor cancellation"
                )
            self.operation = self._operation(
                "cancel_successor",
                "Verifying and canceling the exact successor Job",
                55,
            )
            try:
                async with self._agent_request_lock:
                    result = await asyncio.wait_for(
                        self.transport.cancel_successor(expected_successor_job_id),
                        timeout=35.0,
                    )
                if str(result.get("current_job_id", "")) != allocation.job_id:
                    raise LifecycleConflictError(
                        "Agent Job changed during successor cancellation"
                    )
                if result.get("successor_job_id") is not None:
                    raise LifecycleError("Agent still reports a successor after cancellation")
                allocation.successor_job_id = None
                allocation.deferred_successor = None
                self._renewal_state = str(result.get("state", "canceled"))
                self._renewal_detail = str(result.get("detail", ""))[:512]
                self.repository.save(document)
                self.revision += 1
                self.operation = None
                return self.status()
            except TimeoutError as exc:
                raise LifecycleError(
                    "Successor cancellation timed out; refresh status before trying again"
                ) from exc
            except LifecycleError:
                raise
            except Exception as exc:
                raise LifecycleError(
                    f"Successor cancellation failed: {_error_detail(exc)}"
                ) from exc
            finally:
                self.operation = None

    async def switch_backend(
        self,
        expected_job_id: str,
        preferences: LifecyclePreferences,
    ) -> dict[str, Any]:
        """Provision another node, drain the old Agent, then cut over durably."""

        async with self._command_lock:
            self._ensure_idle()
            document = self._require_document()
            allocation = document.allocation
            if allocation is None or allocation.job_id != expected_job_id:
                raise LifecycleConflictError(
                    "Backend Job changed; refresh before switching"
                )
            if document.switch_intent is not None:
                raise LifecycleBusyError("A backend switch is already pending")
            if (
                self.phase not in {"online", "degraded"}
                or not self.transport.connected
                or not self._last_health_succeeded
            ):
                raise LifecycleError("The active Agent must be healthy before switching")
            if preferences.node == "auto":
                raise LifecycleError("Select an explicit target node for a running switch")
            if preferences.node == allocation.node:
                raise LifecycleError("The switch target must be a different compute node")
            predecessor = await self._durable_cursor(document.dataset_id)
            if predecessor is None:
                raise LifecycleError(
                    "Authoritative history has no durable cursor for backend switching"
                )
            deployment = self.deployment
            if deployment is None:
                raise LifecycleError("No current cluster Agent bundle is available")
            target = LifecycleAllocation(
                job_id="0",
                submitted_at=time.time(),
                dataset_id=document.dataset_id,
                stream_epoch=f"epoch-{secrets.token_hex(8)}",
                release_id=deployment.release_id,
                release_sha256=deployment.release_sha256,
                agent_instance_id=f"agent-{secrets.token_hex(8)}",
                release_token=secrets.token_urlsafe(32),
                predecessor_stream_epoch=predecessor.stream_epoch,
                predecessor_sequence=predecessor.sequence,
                submission_token=f"switch-{secrets.token_hex(12)}",
            )
            document.switch_intent = LifecycleSwitchIntent(
                old_job_id=allocation.job_id,
                old_successor_job_id=allocation.successor_job_id,
                target_preferences=preferences,
                allocation=target,
                receipt_version=1,
            )
            self.repository.save(document)
            self._created_job_id = None
            self.health_reason = ""
            self.operation = self._operation(
                "switch",
                "Preparing the replacement backend",
                8,
            )
            self._set_phase("switching")
            self._task = asyncio.create_task(self._switch_operation())
            return self.status()

    async def _switch_operation(self) -> None:
        old_paused = False
        try:
            document = self._require_document()
            intent = document.switch_intent
            if intent is None:
                return
            old_allocation = document.allocation
            if intent.cutover_committed:
                await self._finish_switch_cleanup(intent)
                return
            if old_allocation is None or old_allocation.job_id != intent.old_job_id:
                raise LifecycleConflictError(
                    "Persisted switch source no longer matches the backend"
                )
            discovery = await self._query_known(intent.old_job_id, observe=False)
            if discovery is None or discovery.state != "RUNNING":
                raise LifecycleConflictError("The source backend is no longer running")

            target = await self._submit_switch_target(intent)
            target_discovery = await self._wait_for_switch_running(target.job_id)
            target.node = target_discovery.node
            target.started_at = time.time()
            self.repository.save(document)

            # Bundle transfer and verification must not extend the sampling outage.
            # The target launcher remains gated until the post-drain cursor is written.
            self.operation = self._operation(
                "switch",
                "Preparing the replacement release while the current Agent keeps sampling",
                45,
            )
            await self.backend.prepare_release(
                await self._job_config(
                    target,
                    preferences=intent.target_preferences,
                    deferred_predecessor=True,
                ),
                target_discovery,
            )

            self.operation = self._operation(
                "switch",
                "Pausing the current Agent and draining authoritative history",
                58,
            )
            self._set_phase("switching")
            await self.transport.set_sampling(paused=True)
            old_paused = True
            self._switch_source_paused = True
            if self._drain_data_plane is None:
                raise LifecycleError("The lifecycle data-plane drain is not configured")
            await self._drain_data_plane()
            predecessor = await self._durable_cursor(document.dataset_id)
            if predecessor is None:
                raise LifecycleError("The final source cursor was not durably recorded")
            target.predecessor_stream_epoch = predecessor.stream_epoch
            target.predecessor_sequence = predecessor.sequence
            self.repository.save(document)

            self.operation = self._operation(
                "switch",
                "Starting the replacement Agent from the final durable cursor",
                70,
            )
            await self.backend.activate_release(
                await self._job_config(
                    target,
                    preferences=intent.target_preferences,
                    deferred_predecessor=True,
                ),
                target_discovery,
            )
            target.prepared = True
            self.repository.save(document)
            await self._stop_runtime()
            payload = await self._wait_for_target_health(target)
            intent.target_healthy = True
            target.connected_at = time.time()
            target.started_at = _valid_runtime_started_at(
                payload.get("runtime_started_at"),
                target.connected_at,
            )
            self.repository.save(document)

            if intent.old_successor_job_id is not None and not intent.successor_canceled:
                self.operation = self._operation(
                    "switch",
                    "Canceling the exact successor of the retiring backend",
                    82,
                )
                await self._cancel_retiring_successor(
                    intent.old_job_id,
                    intent.old_successor_job_id,
                )
                intent.successor_canceled = True
                self.repository.save(document)

            self.operation = self._operation(
                "switch",
                "Committing the replacement backend",
                90,
            )
            target.previous_job_id = intent.old_job_id
            target.handoff_at = time.time()
            document.preferences = intent.target_preferences
            document.allocation = target
            intent.cutover_committed = True
            self.repository.save(document)
            self._observe_health(payload)
            await self._start_runtime_data_plane()
            await self._finish_switch_cleanup(intent)
            self._switch_source_paused = False
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("backend switch failed; attempting rollback")
            await self._recover_failed_switch(exc, old_paused=old_paused)
        finally:
            self._task = None
            self._created_job_id = None

    async def _submit_switch_target(
        self,
        intent: LifecycleSwitchIntent,
    ) -> LifecycleAllocation:
        document = self._require_document()
        target = intent.allocation
        deployment = self.deployment
        if deployment is None or target.release_id != deployment.release_id:
            raise LifecycleError("Pending backend switch has no matching release bundle")
        await asyncio.to_thread(deployment.verify_archive)
        if target.job_id != "0":
            return target
        assert target.submission_token is not None
        if intent.attempted_at is not None:
            receipt = await self._submission_receipt(intent)
            if receipt is not None and receipt.state == "accepted":
                assert receipt.job_id is not None
                target.job_id = receipt.job_id
                target.submitted_at = intent.attempted_at
                self._created_job_id = target.job_id
                self.repository.save(document)
                return target
            if receipt is not None and receipt.state in {"rejected", "canceled"}:
                raise _SubmissionRejected(f"Agent was not submitted: {receipt.detail}")
            discovery = await self._reconcile_submission(target.submission_token)
            if discovery is None:
                raise LifecycleError(
                    "Previous switch submission outcome is still unknown; cancel the "
                    "pending operation after Slurm has settled"
                )
            target.job_id = discovery.job_id
            target.submitted_at = intent.attempted_at
            self._created_job_id = target.job_id
            self.repository.save(document)
            return target
        self.operation = self._operation(
            "switch",
            "Submitting the replacement Agent Job",
            22,
        )
        self._set_phase("switching")
        job = await self._job_config(
            target,
            preferences=intent.target_preferences,
            deferred_predecessor=True,
        )
        intent.attempted_at = time.time()
        self.repository.save(document)
        submit_error: Exception | None = None
        try:
            submitted = (await self._submit_job(job, intent)).strip()
        except _SubmissionRejected:
            raise
        except Exception as exc:
            submit_error = exc
            submitted = ""
            logger.error(
                "Replacement submission failed before reconciliation: %s", _error_detail(exc),
            )
        match = re.match(r"^(\d+)", submitted)
        if match is None:
            discovery = await self._reconcile_submission(target.submission_token)
            if discovery is None:
                detail = (
                    _error_detail(submit_error)
                    if submit_error is not None
                    else repr(submitted)
                )
                raise LifecycleError(
                    "Replacement submission outcome is unknown; the durable switch intent "
                    f"was retained and no blind retry was made ({detail})"
                )
            target.job_id = discovery.job_id
        else:
            target.job_id = match.group(1)
        target.submitted_at = intent.attempted_at
        self._created_job_id = target.job_id
        self.repository.save(document)
        return target

    async def _wait_for_switch_running(self, job_id: str) -> AgentDiscovery:
        deadline = time.monotonic() + self.operation_timeout_seconds
        seen = False
        while time.monotonic() < deadline:
            discovery = await self._query_known(job_id, observe=False)
            if discovery is not None:
                seen = True
                if discovery.state == "RUNNING":
                    return discovery
                reason = f": {discovery.reason}" if discovery.reason else ""
                self.health_reason = f"Replacement Agent Job is pending in Slurm{reason}"
                self.operation = self._operation(
                    "switch",
                    f"Replacement Agent Job is pending in Slurm{reason}",
                    36,
                )
            elif seen:
                raise LifecycleError("Replacement Agent Job disappeared before reaching RUNNING")
            await asyncio.sleep(self.query_interval_seconds)
        raise LifecycleError("Timed out waiting for the replacement Agent Job to start")

    async def _wait_for_target_health(self, target: LifecycleAllocation) -> JsonObject:
        await self.transport.activate(target.node, self._identity(target))
        deadline = time.monotonic() + min(self.operation_timeout_seconds, 180.0)
        last_error = "Replacement Agent health endpoint is not ready"
        while time.monotonic() < deadline:
            try:
                payload = await self.transport.health_payload()
                if str(payload.get("job_id", "")) != target.job_id:
                    raise LifecycleConflictError(
                        "Replacement Agent health reported a different Job"
                    )
                degraded = _agent_degraded_reason(payload)
                if degraded:
                    raise LifecycleError(degraded)
                return payload
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                last_error = _error_detail(exc)
            await asyncio.sleep(self.health_interval_seconds)
        raise LifecycleError(last_error)

    async def _cancel_retiring_successor(
        self,
        predecessor_job_id: str,
        successor_job_id: str,
    ) -> None:
        discovery = await self._query_known(successor_job_id, observe=False)
        if discovery is None:
            return
        if discovery.state not in _CANCELABLE_SUCCESSOR_STATES:
            raise LifecycleConflictError(
                f"Successor Job {successor_job_id} is {discovery.state.lower()} and cannot "
                "be retired safely"
            )
        await self.backend.cancel(successor_job_id)
        for attempt in range(3):
            if await self._query_known(successor_job_id, observe=False) is None:
                return
            if attempt < 2:
                await asyncio.sleep(self.query_interval_seconds)
        raise LifecycleError(
            f"Cancellation of successor Job {successor_job_id} is not yet confirmed"
        )

    async def _finish_switch_cleanup(self, intent: LifecycleSwitchIntent) -> None:
        document = self._require_document()
        self.operation = self._operation(
            "switch",
            "Retiring the previous Agent Job",
            96,
        )
        discovery = await self._query_known(intent.old_job_id, observe=False)
        if discovery is not None:
            await self.backend.cancel(intent.old_job_id)
            for attempt in range(3):
                if await self._query_known(intent.old_job_id, observe=False) is None:
                    break
                if attempt < 2:
                    await asyncio.sleep(self.query_interval_seconds)
            else:
                raise LifecycleError(
                    f"Retirement of previous Agent Job {intent.old_job_id} is not confirmed"
                )
        document.switch_intent = None
        self.repository.save(document)
        self.operation = None
        self.health_reason = ""
        self._last_health_succeeded = True
        self._set_phase("online")

    async def _recover_failed_switch(self, error: Exception, *, old_paused: bool) -> None:
        document = self._require_document()
        intent = document.switch_intent
        detail = _error_detail(error)
        if intent is None:
            self.health_reason = f"Backend switch failed: {detail}"
            self.operation = None
            self._set_phase("failed")
            return
        if intent.cutover_committed:
            self.health_reason = f"Backend switched, but old Job cleanup failed: {detail}"
            self.operation = None
            self._set_phase("degraded")
            return
        if intent.successor_canceled:
            self.health_reason = (
                "Backend switch passed its rollback boundary and will resume cutover: "
                f"{detail}"
            )
            self.operation = None
            self._set_phase("failed")
            return
        target = intent.allocation
        target_cleanup_safe = target.job_id == "0" and (
            intent.attempted_at is None or isinstance(error, _SubmissionRejected)
        )
        if target.job_id != "0":
            try:
                await self.backend.cancel(target.job_id)
                for attempt in range(3):
                    if await self._query_known(target.job_id, observe=False) is None:
                        target_cleanup_safe = True
                        break
                    if attempt < 2:
                        await asyncio.sleep(self.query_interval_seconds)
            except Exception:
                target_cleanup_safe = False
        old = document.allocation
        restored = False
        if old is not None and old.job_id == intent.old_job_id:
            try:
                if not self._data_plane_active or not self.transport.connected:
                    await self.transport.activate(old.node, self._identity(old))
                if old_paused:
                    await self.transport.set_sampling(paused=False)
                await self._start_runtime_data_plane()
                payload = await self.transport.health_payload()
                self._observe_health(payload)
                restored = True
            except Exception:
                restored = False
        if target_cleanup_safe:
            document.switch_intent = None
            self.repository.save(document)
        self.operation = None
        if restored:
            self._switch_source_paused = False
            self.health_reason = f"Backend switch failed; the previous backend resumed: {detail}"
            self._last_health_succeeded = True
            self._set_phase("degraded")
        else:
            self.health_reason = f"Backend switch failed and recovery needs attention: {detail}"
            self._set_phase("failed")

    async def _durable_cursor(self, dataset_id: str) -> Cursor | None:
        if self._durable_cursor_provider is None:
            return None
        return await asyncio.to_thread(self._durable_cursor_provider, dataset_id)

    async def signal_mgmt_process(
        self,
        pid: int,
        start_ticks: int,
        *,
        force: bool,
    ) -> dict[str, object]:
        """Control one mgmt process through the Windows-owned SSH backend."""
        return await self.backend.signal_mgmt_process(
            pid,
            start_ticks,
            force=force,
        )

    def observe_sync_state(self, state: str) -> None:
        if state in {"online", "ready", "caught_up"} and self.transport.connected:
            self._set_phase("online")
        elif state == "degraded" and self.transport.connected and self.phase == "online":
            self.health_reason = "Cluster data synchronization is degraded"
            self._set_phase("degraded")

    async def _connect_operation(self) -> None:
        try:
            document = self._require_document()
            if document.submission_intent is not None:
                await self._resume_submission(document.submission_intent)
                return
            allocation = document.allocation
            if allocation is not None:
                self.operation = self._operation("connect", "Checking known Agent Job", 8)
                self._set_phase("querying")
                discovery = await self._query_known(allocation.job_id)
                successor = await self._refresh_known_successor(
                    allocation, predecessor_missing=discovery is None,
                )
                if discovery is None:
                    if successor is not None and successor.state == "RUNNING":
                        await self._adopt_rollover(allocation, successor)
                        return
                    if (
                        allocation.successor_job_id is not None
                        or self._legacy_rollover_upgrade(allocation)
                    ):
                        await self._diagnose_rollover(allocation, successor, automatic=False)
                        return
                    if allocation.rollover_recovery_detail and allocation.connected_at is None:
                        await self._diagnose_failed_replacement(allocation)
                        return
                if discovery is not None and discovery.state in {
                    "RUNNING",
                    "PENDING",
                    "CONFIGURING",
                }:
                    await self._attach_allocation(allocation, discovery)
                    return
                if discovery is not None:
                    self.operation = None
                    self.health_reason = (
                        f"Agent Job is {discovery.state.lower()} in Slurm; "
                        "waiting for the next bounded recovery check"
                    )
                    self._set_phase("degraded")
                    return
                document.allocation = None
                self._clear_observed_job()
                self.repository.save(document)
            await self._provision()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.operation = None
            self.health_reason = _error_detail(exc)
            logger.error("Agent connection failed: %s", self.health_reason)
            await self._stop_runtime()
            self._set_phase("failed")
        finally:
            self._task = None
            self._created_job_id = None

    async def _provision(
        self, *, replacement: LifecyclePreferences | None = None,
        rollover_detail: str | None = None,
    ) -> None:
        deployment = self.deployment
        if deployment is None:
            raise LifecycleError("No current cluster Agent bundle is available")
        document = self._require_document()
        self._diagnostics = {
            "state": "unchecked", "checked_at": None, "scheduler_reachable": None,
            "agent_healthy": None, "detail": "",
        }
        self.operation = self._operation("provision", "Verifying Agent bundle", 12)
        self.health_reason = ""
        self._set_phase("provisioning")
        await asyncio.to_thread(deployment.verify_archive)
        predecessor = (
            await asyncio.to_thread(self._durable_cursor_provider, document.dataset_id)
            if self._durable_cursor_provider is not None
            else None
        )
        allocation = LifecycleAllocation(
            job_id="0",
            submitted_at=time.time(),
            dataset_id=document.dataset_id,
            stream_epoch=f"epoch-{secrets.token_hex(8)}",
            release_id=deployment.release_id,
            release_sha256=deployment.release_sha256,
            agent_instance_id=f"agent-{secrets.token_hex(8)}",
            release_token=secrets.token_urlsafe(32),
            predecessor_stream_epoch=(
                predecessor.stream_epoch if predecessor is not None else None
            ),
            predecessor_sequence=(predecessor.sequence if predecessor is not None else None),
            submission_token=f"submit-{secrets.token_hex(12)}",
            rollover_recovery_detail=rollover_detail,
        )
        intent = LifecycleSubmissionIntent(allocation=allocation, receipt_version=1)
        if replacement is not None:
            document.preferences = replacement
            document.allocation = None
            self._clear_observed_job()
        document.submission_intent = intent
        self.repository.save(document)
        await self._resume_submission(intent)

    async def _resume_submission(self, intent: LifecycleSubmissionIntent) -> None:
        document = self._require_document()
        allocation = intent.allocation
        deployment = self.deployment
        if deployment is None or allocation.release_id != deployment.release_id:
            raise LifecycleError("Pending Agent submission has no matching release bundle")
        assert allocation.submission_token is not None
        if intent.attempted_at is not None:
            self.operation = self._operation("connect", "核对上次提交结果", 18)
            self.health_reason = "正在核对原提交回执和 Slurm 作业, 不会重复提交"
            self._set_phase("querying")
            receipt = await self._submission_receipt(intent)
            if receipt is not None and receipt.state == "accepted":
                assert receipt.job_id is not None
                accepted = self._accept_submission(intent, receipt.job_id)
                await self._finish_provisioning(accepted)
                return
            if receipt is not None and receipt.state in {"rejected", "canceled"}:
                document.submission_intent = None
                self.repository.save(document)
                raise LifecycleError(f"Agent was not submitted: {receipt.detail}")
            discovery = await self._reconcile_submission(allocation.submission_token)
            if discovery is not None:
                accepted = self._accept_submission(intent, discovery.job_id)
                await self._finish_provisioning(accepted, discovery=discovery)
                return
            raise LifecycleError(
                "Previous Agent submission outcome is still unknown; cancel the pending "
                "submission before creating a new one"
            )
        self.operation = self._operation("provision", "连接集群并准备提交 Agent", 18)
        self.health_reason = "正在建立 SSH 连接, 尚未提交 Slurm 作业"
        self._set_phase("provisioning")
        job = await self._job_config(allocation)
        self.operation = self._operation("provision", "Submitting Agent Job", 20)
        self.health_reason = "正在提交 Agent 作业, 等待 Slurm 返回作业编号"
        intent.attempted_at = time.time()
        self.repository.save(document)
        submit_error: Exception | None = None
        try:
            submitted = (await self._submit_job(job, intent)).strip()
        except _SubmissionRejected:
            document.submission_intent = None
            self.repository.save(document)
            raise
        except Exception as exc:
            submit_error = exc
            submitted = ""
            # Reconciliation can fail or the user can cancel it. Record the
            # original command failure before either can overwrite the status.
            detail = _error_detail(exc)
            self.health_reason = f"Agent 提交尚未确认: {detail}"
            logger.error("Agent submission failed before reconciliation: %s", detail)
        match = re.match(r"^(\d+)", submitted)
        if match is None:
            discovery = await self._reconcile_submission(allocation.submission_token)
            if discovery is None:
                detail = (
                    _error_detail(submit_error) if submit_error is not None else repr(submitted)
                )
                raise LifecycleError(
                    "Agent submission outcome is unknown; the durable intent was retained "
                    f"and no blind retry was made ({detail})"
                )
            allocation = self._accept_submission(intent, discovery.job_id)
            await self._finish_provisioning(allocation, discovery=discovery)
            return
        allocation = self._accept_submission(intent, match.group(1))
        await self._finish_provisioning(allocation)

    async def _submit_job(
        self, job: AgentJobConfig, intent: LifecycleSubmissionIntent | LifecycleSwitchIntent,
    ) -> str:
        if intent.receipt_version == 0:
            return await self.backend.submit(job.sbatch_command())
        receipt = await self.backend.submit_agent(job)
        if receipt.state == "accepted":
            assert receipt.job_id is not None
            return receipt.job_id
        if receipt.state in {"rejected", "canceled"}:
            raise _SubmissionRejected(f"Agent was not submitted: {receipt.detail}")
        raise LifecycleError(
            f"Submission receipt is {receipt.state}; no retry was made: {receipt.detail}"
        )

    async def _submission_receipt(
        self, intent: LifecycleSubmissionIntent | LifecycleSwitchIntent, *, cancel: bool = False,
    ) -> SubmissionResult | None:
        if intent.receipt_version == 0:
            return None
        job = await self._job_config(
            intent.allocation,
            preferences=(
                intent.target_preferences if isinstance(intent, LifecycleSwitchIntent) else None
            ),
            deferred_predecessor=isinstance(intent, LifecycleSwitchIntent),
        )
        return await self.backend.submission_status(job, cancel=cancel)

    async def _cancel_pending_submission(
        self, intent: LifecycleSubmissionIntent | LifecycleSwitchIntent,
    ) -> bool:
        if intent.attempted_at is None:
            return True
        receipt_error: Exception | None = None
        try:
            receipt = await self._submission_receipt(intent, cancel=True)
        except Exception as exc:
            # A different/missing local bundle or damaged remote receipt must
            # not prevent exact-token cleanup of a positively identified Job.
            receipt_error = exc
            receipt = None
        if receipt is not None and receipt.state in {"canceled", "rejected"}:
            return True
        if receipt is not None and receipt.state == "accepted":
            assert receipt.job_id is not None
            await self._cancel_job_confirmed(receipt.job_id, known_owned=True)
            return True
        assert intent.allocation.submission_token is not None
        discovery = await self._reconcile_submission(intent.allocation.submission_token)
        if discovery is not None:
            await self._cancel_job_confirmed(discovery.job_id)
            return True
        if receipt_error is not None:
            raise receipt_error
        return False

    def _accept_submission(
        self,
        intent: LifecycleSubmissionIntent,
        job_id: str,
    ) -> LifecycleAllocation:
        document = self._require_document()
        allocation = intent.allocation.model_copy(
            update={
                "job_id": job_id,
                "submitted_at": intent.attempted_at or intent.allocation.submitted_at,
            }
        )
        document.allocation = allocation
        document.submission_intent = None
        self.repository.save(document)
        self._created_job_id = allocation.job_id
        return allocation

    async def _finish_provisioning(
        self,
        allocation: LifecycleAllocation,
        *,
        discovery: AgentDiscovery | None = None,
    ) -> None:
        document = self._require_document()
        job = await self._job_config(allocation)
        discovery = discovery or await self._wait_for_running(allocation.job_id)
        if discovery.state != "RUNNING":
            discovery = await self._wait_for_running(allocation.job_id)
        allocation.node = discovery.node
        allocation.started_at = time.time()
        self.repository.save(document)
        self.operation = self._operation("provision", "Staging verified Agent release", 58)
        self.health_reason = f"节点 {discovery.node} 已分配, 正在传输和校验 Agent 发布包"
        await self.backend.stage(job, discovery)
        allocation.prepared = True
        self.repository.save(document)
        await self._activate(allocation)

    async def _reconcile_submission(self, submission_token: str) -> AgentDiscovery | None:
        for attempt in range(3):
            output = await self.backend.discover(discovery_command(job_name=self.job_name))
            discovery = parse_agent_discovery(
                output,
                job_name=self.job_name,
                profile=self.profile,
                submission_token=submission_token,
            )
            if discovery is not None:
                self._observe_discovery(discovery)
                return discovery
            if attempt < 2:
                await asyncio.sleep(self.query_interval_seconds)
        return None

    async def _attach_allocation(
        self,
        allocation: LifecycleAllocation,
        discovery: AgentDiscovery,
        *,
        expected_health_job_id: str | None = None,
    ) -> None:
        if discovery.state in {"PENDING", "CONFIGURING"}:
            discovery = await self._wait_for_running(discovery.job_id)
        self._observe_discovery(discovery)
        allocation.node = discovery.node
        if discovery.elapsed_seconds is not None:
            allocation.started_at = time.time() - discovery.elapsed_seconds
        elif allocation.started_at is None:
            allocation.started_at = time.time()
        document = self._require_document()
        if not allocation.prepared:
            if self.deployment is None or allocation.release_id != self.deployment.release_id:
                raise LifecycleError(
                    "Pending Agent allocation has no matching local release bundle"
                )
            self.operation = self._operation("connect", "Completing Agent release staging", 55)
            self.health_reason = f"节点 {discovery.node} 已分配, 正在传输和校验 Agent 发布包"
            self._set_phase("provisioning")
            await self.backend.stage(await self._job_config(allocation), discovery)
            allocation.prepared = True
        self.repository.save(document)
        await self._activate(allocation, expected_job_id=expected_health_job_id)

    async def _activate(
        self, allocation: LifecycleAllocation, *, expected_job_id: str | None = None,
    ) -> None:
        self.operation = self._operation("connect", "Starting persistent Agent tunnel", 72)
        self.health_reason = "Agent 发布包已就绪, 正在建立隧道并等待健康检查"
        self._set_phase("connecting")
        self._last_health_succeeded = False
        await self.transport.activate(allocation.node, self._identity(allocation))
        deadline = time.monotonic() + min(self.operation_timeout_seconds, 180.0)
        last_error = "Agent health endpoint is not ready"
        while time.monotonic() < deadline:
            try:
                payload = await self.transport.health_payload()
                if expected_job_id is not None and str(payload.get("job_id")) != expected_job_id:
                    raise LifecycleError(
                        f"Agent health did not identify successor Job {expected_job_id}"
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                last_error = _error_detail(exc)
            else:
                self._last_health_succeeded = True
                self._observe_health(payload)
                allocation.connected_at = allocation.connected_at or time.time()
                self.repository.save(self._require_document())
                await self._start_runtime_data_plane()
                self.operation = None
                degraded_reason = _agent_degraded_reason(payload)
                self.health_reason = degraded_reason
                if allocation.rollover_recovery_detail:
                    self._diagnostics.update(
                        state="healthy" if not degraded_reason else "unhealthy",
                        checked_at=time.time(),
                        scheduler_reachable=True, agent_healthy=not bool(degraded_reason),
                        detail=allocation.rollover_recovery_detail,
                    )
                self._set_phase("degraded" if degraded_reason else "online")
                return
            await asyncio.sleep(self.health_interval_seconds)
        raise LifecycleError(last_error)

    async def _wait_for_running(self, job_id: str) -> AgentDiscovery:
        deadline = time.monotonic() + self.operation_timeout_seconds
        seen = False
        while time.monotonic() < deadline:
            discovery = await self._query_known(job_id)
            if discovery is not None:
                seen = True
                self._observe_discovery(discovery)
                if discovery.state == "RUNNING":
                    self.health_reason = f"节点 {discovery.node} 已分配, 正在准备 Agent"
                    return discovery
                if _job_is_blocked(discovery.state, discovery.reason):
                    raise BackendBlockedError(
                        f"后端作业被挂起或无法启动: {discovery.reason}; 请强制结束后重新启动"
                    )
                reason = f": {discovery.reason}" if discovery.reason else ""
                self.health_reason = f"Agent Job is pending in Slurm{reason}"
                self.operation = self._operation(
                    "provision",
                    f"Agent Job is pending in Slurm{reason}",
                    36,
                )
            elif seen:
                raise LifecycleError("Agent Job disappeared before reaching RUNNING")
            await asyncio.sleep(self.query_interval_seconds)
        raise LifecycleError("Timed out waiting for the Agent Job to start")

    async def _query_known(
        self,
        job_id: str,
        *,
        observe: bool = True,
        all_states: bool = False,
    ) -> AgentDiscovery | None:
        output = await self.backend.discover(
            known_job_command(job_id=job_id, job_name=self.job_name, all_states=all_states)
        )
        self._scheduler_checked_at = time.time()
        discovery = parse_agent_discovery(
            output, job_name=self.job_name, profile=self.profile, expected_job_id=job_id,
            all_states=all_states,
        )
        if discovery is not None and observe:
            self._observe_discovery(discovery)
        return discovery

    async def _stop_runtime(self) -> None:
        async with self._data_plane_lock:
            if self._stop_data_plane is not None and self._data_plane_active:
                await self._stop_data_plane()
            self._data_plane_active = False
            await self.transport.deactivate()
            self._last_health_succeeded = False

    def _observe_health(self, payload: JsonObject) -> None:
        document = self._require_document()
        allocation = document.allocation
        if allocation is None:
            return
        changed = False
        now = time.time()
        job_id = str(payload.get("job_id", ""))
        job_changed = bool(_JOB_ID_RE.fullmatch(job_id) and job_id != allocation.job_id)
        if job_changed:
            allocation.previous_job_id = allocation.job_id
            allocation.handoff_at = _valid_runtime_started_at(
                payload.get("runtime_started_at"), now
            )
            allocation.job_id = job_id
            allocation.started_at = allocation.handoff_at
            allocation.successor_job_id = None
            allocation.successor_pending_since = None
            allocation.deferred_successor = None
            allocation.scheduler_comment = (
                agent_job_comment(self.profile, allocation.successor_hold.token)
                if allocation.successor_hold is not None else None
            )
            allocation.successor_hold = None
            self._renewal_state = "unavailable"
            self._renewal_detail = ""
            self._renewal_dependency = None
            self._renewal_last_checked_at = None
            self._renewal_remaining_seconds = None
            self._manual_successor_supported = False
            self._manual_successor_cancellation_supported = False
            changed = True
        elif allocation.started_at is None:
            started_at = _valid_runtime_started_at(payload.get("runtime_started_at"), now)
            allocation.started_at = started_at
            changed = True
        renewal = payload.get("renewal")
        if isinstance(renewal, dict):
            successor = renewal.get("successor_job_id")
            observed_successor = (
                str(successor)
                if successor is not None and _JOB_ID_RE.fullmatch(str(successor))
                else None
            )
            if allocation.deferred_successor is not None:
                observed_successor = allocation.successor_job_id or observed_successor
            if allocation.successor_job_id != observed_successor:
                allocation.successor_job_id = observed_successor
                allocation.successor_pending_since = None
                changed = True
            self._successor_job_state = "PENDING" if observed_successor else None
            inferred_state = "submitted" if observed_successor is not None else "ready"
            self._renewal_state = str(renewal.get("state", inferred_state))
            self._renewal_detail = str(renewal.get("detail", ""))[:512]
            if allocation.deferred_successor is not None and observed_successor:
                self._renewal_state = "submitted"
                self._renewal_detail = (
                    f"新版 Agent {allocation.deferred_successor.release_id} 等待原作业结束"
                )
            self._manual_successor_supported = bool(
                renewal.get("manual_submission_supported", False)
            )
            self._manual_successor_cancellation_supported = bool(
                renewal.get("manual_cancellation_supported", False)
            )
            dependency = renewal.get("dependency")
            self._renewal_dependency = str(dependency) if isinstance(dependency, str) else None
            checked_at = renewal.get("last_checked_at")
            remaining = renewal.get("remaining_seconds")
            self._renewal_last_checked_at = _optional_nonfuture_timestamp(checked_at, now)
            self._renewal_remaining_seconds = _optional_nonnegative_seconds(remaining)
        else:
            self._renewal_state = "unavailable"
            self._renewal_detail = "Running Agent does not report renewal status"
            self._renewal_dependency = None
            self._renewal_last_checked_at = None
            self._renewal_remaining_seconds = None
            self._manual_successor_supported = False
            self._manual_successor_cancellation_supported = False
        self._observed_job_state = "RUNNING"
        self._observed_job_reason = ""
        degraded_reason = _agent_degraded_reason(payload)
        self._diagnostics.update(
            state="unhealthy" if degraded_reason else "healthy",
            checked_at=now, agent_healthy=not bool(degraded_reason),
            detail=degraded_reason or "Agent 服务正常",
        )
        if changed:
            self.revision += 1
        self.repository.save(document)

    async def _start_runtime_data_plane(self) -> None:
        async with self._data_plane_lock:
            if self._start_data_plane is not None and not self._data_plane_active:
                await self._start_data_plane()
                self._data_plane_active = True

    def _observe_discovery(self, discovery: AgentDiscovery) -> None:
        if discovery.state == "PENDING" and self._observed_job_state != "PENDING":
            self._pending_observed_at = time.monotonic()
        elif discovery.state == "RUNNING":
            self._pending_observed_at = None
        self._observed_job_state = discovery.state
        self._observed_job_reason = discovery.reason
        if discovery.state != "RUNNING":
            self._last_health_succeeded = False
            self._renewal_remaining_seconds = None
            self._renewal_last_checked_at = None
        if _job_is_blocked(discovery.state, discovery.reason):
            self._diagnostics.update(
                state="blocked", checked_at=time.time(), scheduler_reachable=True,
                agent_healthy=False,
                detail=f"后端作业被挂起或无法启动: {discovery.reason}; 可强制结束后重新启动",
            )

    def _clear_observed_job(self) -> None:
        self._observed_job_state = None
        self._observed_job_reason = ""
        self._pending_observed_at = None
        self._renewal_state = "unavailable"
        self._renewal_detail = ""
        self._renewal_dependency = None
        self._renewal_last_checked_at = None
        self._renewal_remaining_seconds = None
        self._manual_successor_supported = False
        self._manual_successor_cancellation_supported = False
        self._successor_job_state = None

    @staticmethod
    def _identity(allocation: LifecycleAllocation) -> AgentIdentityExpectation:
        return AgentIdentityExpectation(
            token=allocation.release_token,
            dataset_id=allocation.dataset_id,
            release_sha256=allocation.release_sha256,
            instance_id=allocation.agent_instance_id,
            job_id=None,
            hostname=allocation.node,
        )

    async def _job_config(
        self,
        allocation: LifecycleAllocation,
        *,
        preferences: LifecyclePreferences | None = None,
        deferred_predecessor: bool = False,
    ) -> AgentJobConfig:
        deployment = self.deployment
        if deployment is None or deployment.release_id != allocation.release_id:
            raise LifecycleError("The allocation release is not available locally")
        preferences = preferences or self._require_document().preferences
        if self._runtime_uid is None:
            runtime_uid = (await self.backend.runtime_uid()).strip()
            if not re.fullmatch(r"[1-9]\d*", runtime_uid):
                raise LifecycleError("Remote runtime UID is not a positive integer")
            self._runtime_uid = runtime_uid
        runtime_root = PurePosixPath("/var/tmp") / self._runtime_uid / self.namespace
        release_dir = runtime_root / "releases" / deployment.release_id
        return AgentJobConfig(
            namespace=self.namespace,
            job_name=self.job_name,
            profile=self.profile,
            release_dir=release_dir,
            state_dir=runtime_root / "streams" / allocation.stream_epoch,
            launcher_script=release_dir / "bin" / "slurm-dashboard-agent",
            dataset_id=allocation.dataset_id,
            release_id=allocation.release_id,
            release_sha256=allocation.release_sha256,
            agent_instance_id=allocation.agent_instance_id,
            stream_epoch=allocation.stream_epoch,
            predecessor_stream_epoch=allocation.predecessor_stream_epoch,
            predecessor_sequence=allocation.predecessor_sequence,
            predecessor_cursor_file=(
                runtime_root / "streams" / allocation.stream_epoch / "predecessor-cursor.json"
                if deferred_predecessor
                else None
            ),
            file_root=self.agent_file_root,
            release_token=allocation.release_token,
            bundle_archive=deployment.archive_path,
            bundle_sha256=deployment.archive_sha256,
            partition=preferences.partition,
            node=None if preferences.node == "auto" else preferences.node,
            time_limit=preferences.walltime,
            memory_limit_gib=self.agent_memory_gib,
            agent_port=self.agent_port,
            renewal_enabled=preferences.auto_renew,
            submission_token=allocation.submission_token or "",
        )

    def _allowed_commands(self) -> list[str]:
        switch_intent = self._require_document().switch_intent
        if (
            switch_intent is not None
            and switch_intent.successor_canceled
            and not switch_intent.cutover_committed
        ):
            return []
        if self._task is not None and not self._task.done():
            if self.operation is not None and self.operation["kind"] == "force_stop":
                return []
            return ["cancel", "force-stop"] if self._can_force_stop() else ["cancel"]
        if self._require_document().submission_intent is not None:
            # Reconnect only reconciles the existing token once attempted_at
            # is durable. It must remain accessible after a lost SSH reply.
            return ["reconnect", "cancel"] if self.deployment is not None else ["cancel"]
        if self._require_document().switch_intent is not None:
            return ["cancel"]
        if self.operation is not None:
            return []
        document = self._require_document()
        if document.forced_stop is not None and document.forced_stop.completed_at is None:
            return ["check", "force-stop"]
        if self.deployment is None:
            return ["check", "force-stop"] if document.allocation is not None else []
        if self.phase in {"online", "degraded", "connecting"}:
            commands = ["check", "disconnect", "reconnect"]
            document = self._require_document()
            allocation = document.allocation
            if (
                self.phase in {"online", "degraded"}
                and self._last_health_succeeded
                and document.preferences.auto_renew
                and allocation is not None
                and allocation.successor_job_id is None
                and self._renewal_state != "uncertain"
                and self._manual_successor_supported
            ):
                commands.append("successor")
            if (
                self.phase in {"online", "degraded"}
                and self._last_health_succeeded
                and allocation is not None
                and allocation.successor_job_id is not None
                and self._manual_successor_cancellation_supported
            ):
                commands.append("cancel_successor")
            if (
                self.phase in {"online", "degraded"}
                and self._last_health_succeeded
                and allocation is not None
            ):
                commands.append("switch")
            commands.append("stop")
            if not self._last_health_succeeded:
                commands.append("force-stop")
            return commands
        if document.allocation is not None:
            return ["check", "connect", "force-stop"]
        return ["connect", "check"]

    def _ensure_idle(self) -> None:
        if self._task is not None and not self._task.done():
            raise LifecycleBusyError("A cluster lifecycle operation is already running")
        if self._require_document().switch_intent is not None:
            raise LifecycleBusyError(
                "A backend switch needs cancellation or cleanup before another command"
            )

    def _require_document(self) -> LifecycleDocument:
        if self.document is None:
            raise LifecycleError("Cluster lifecycle controller has not started")
        return self.document

    def _set_phase(self, phase: str) -> None:
        if self.phase != phase:
            self.phase = phase
            self.revision += 1

    @staticmethod
    def _operation(kind: str, message: str, progress: int) -> dict[str, Any]:
        return {
            "kind": kind,
            "message": message,
            "progress": max(0, min(100, progress)),
            "started_at": time.time(),
        }


def _job_is_blocked(state: str | None, reason: str) -> bool:
    if state not in {"PENDING", "CONFIGURING", "SUSPENDED"}:
        return False
    normalized = re.sub(r"[^A-Z0-9]+", "", reason.upper())
    return any(marker in normalized for marker in (
        "HELD", "JOBHOLD", "JOBLAUNCHFAILURE", "LAUNCHFAILED",
        "DEPENDENCYNEVERSATISFIED", "BADCONSTRAINTS", "INVALIDACCOUNT", "INVALIDQOS",
    ))


def _agent_degraded_reason(payload: JsonObject) -> str:
    capacity = payload.get("capacity")
    if isinstance(capacity, dict):
        state = str(capacity.get("state", ""))
        sampling_allowed = capacity.get("sampling_allowed")
        if state == "CAPACITY_EXHAUSTED" or sampling_allowed is False:
            reason = str(capacity.get("reason", "")).strip()
            return f"Agent sampling is paused: {reason or 'capacity is exhausted'}"
    sampling = payload.get("sampling")
    if isinstance(sampling, dict) and sampling.get("running") is False:
        return "Agent sampler is not running"
    return ""


def walltime_seconds(value: str) -> int:
    match = _WALLTIME_RE.fullmatch(value)
    if match is None:
        raise ValueError("walltime must use Slurm D-HH:MM:SS syntax")
    days, hours, minutes, seconds = (int(item) for item in match.groups())
    if hours > 23 or minutes > 59 or seconds > 59:
        raise ValueError("walltime contains an invalid time component")
    total = days * 86400 + hours * 3600 + minutes * 60 + seconds
    if total <= 0 or total > 10 * 86400:
        raise ValueError("walltime must be between one second and ten days")
    return total


def _optional_nonfuture_timestamp(value: object, now: float) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    timestamp = float(value)
    if not math.isfinite(timestamp) or timestamp <= 0 or timestamp > now + 300:
        return None
    return timestamp


def _optional_nonnegative_seconds(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    seconds = float(value)
    if not math.isfinite(seconds):
        return None
    return max(0, int(seconds))


def _valid_runtime_started_at(value: object, now: float) -> float:
    return _optional_nonfuture_timestamp(value, now) or now


def _error_detail(error: BaseException) -> str:
    if isinstance(error, (subprocess.CalledProcessError, subprocess.TimeoutExpired)):
        output = error.stderr or error.stdout or ""
        if isinstance(output, bytes):
            output = output.decode("utf-8", errors="replace")
        detail = output.strip()[:2048]
        reason = (
            f"command exited {error.returncode}"
            if isinstance(error, subprocess.CalledProcessError)
            else f"command timed out after {error.timeout:g}s"
        )
        return f"{reason}: {detail}" if detail else reason
    detail = str(error).strip()
    return f"{type(error).__name__}: {detail}" if detail else type(error).__name__
