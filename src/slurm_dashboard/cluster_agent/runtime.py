"""Explicit lifecycle owner for all node-local cluster-agent dependencies."""

from __future__ import annotations

import asyncio
import mmap
import shutil
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from slurm_dashboard.shared.protocol import Cursor, EventRecord
from slurm_dashboard.shared.settings import DEFAULT_SETTINGS

from .capacity import CapacityDecision, CapacityManager, CapacitySnapshot
from .checkpoint import (
    CheckpointCapacityExceeded,
    CheckpointDescriptor,
    WarmCheckpointStore,
)
from .config import AgentConfig
from .control import (
    ProcessIdentityController,
    ProcfsProcessIdentityController,
    SlurmControlService,
)
from .file_gateway import FileGateway
from .history import AgentOutbox, LiveHistory, OutboxCapacityExceeded, OutboxError
from .legacy_adapter import LegacyLiveHistory, LegacySlurmProvider
from .legacy_collector import DataCollector
from .local_logs import BoundedJsonlLog
from .renewal import (
    CommandRunnerRenewalExecutor,
    RenewalLedger,
    RenewalPlanner,
    RenewalRequest,
    SuccessorAlreadyReserved,
    parse_slurm_remaining_seconds,
)
from .slurm import (
    ClusterCollector,
    CommandRunner,
    SlurmProvider,
    SubprocessCommandRunner,
)


@dataclass(frozen=True, slots=True)
class RuntimeStatus:
    started: bool
    capacity_state: str
    sampling_allowed: bool
    capacity_reason: str


class RenewalUnavailableError(RuntimeError):
    """The current Agent cannot safely create a successor Job."""


class AgentRuntime:
    """Construct inertly; ``start`` performs all filesystem/lifecycle I/O."""

    def __init__(
        self,
        config: AgentConfig,
        *,
        provider: SlurmProvider | None = None,
        runner: CommandRunner | None = None,
        process_identity: ProcessIdentityController | None = None,
        file_gateway: FileGateway | None = None,
    ) -> None:
        self.config = config
        self.capacity = CapacityManager(config.capacity)
        self.debug_log = BoundedJsonlLog(config.runtime_paths.debug_log, config.debug_log_bytes)
        self.audit_log = BoundedJsonlLog(config.runtime_paths.audit_log, config.audit_log_bytes)
        self.checkpoints = WarmCheckpointStore(
            config.runtime_paths.checkpoints,
            retain_generations=2,
            max_payload_bytes=config.capacity.checkpoint_limit_bytes,
        )
        self.runner = runner or SubprocessCommandRunner(cwd=config.runtime_paths.state)
        selected_provider: SlurmProvider
        legacy_provider: LegacySlurmProvider | None = None
        if provider is None:
            legacy_provider = LegacySlurmProvider(
                DataCollector(runtime_dir=str(config.runtime_paths.state / "legacy-runtime"))
            )
            selected_provider = legacy_provider
        else:
            selected_provider = provider
        self.provider = selected_provider
        self.collector = ClusterCollector(selected_provider, self.capacity, self.audit_log)
        self.outbox = AgentOutbox(
            config.runtime_paths.outbox,
            dataset_id=config.dataset_id,
            stream_epoch=config.stream_epoch,
            producer_instance_id=config.agent_instance_id,
            release_sha256=config.release_sha256,
            max_bytes=config.capacity.outbox_limit_bytes,
        )
        self.history: LiveHistory | LegacyLiveHistory
        if legacy_provider is None:
            self.history = LiveHistory(
                dataset_id=config.dataset_id,
                stream_epoch=config.stream_epoch,
                outbox=self.outbox,
            )
        else:
            self.history = LegacyLiveHistory(
                dataset_id=config.dataset_id,
                stream_epoch=config.stream_epoch,
                outbox=self.outbox,
                provider=legacy_provider,
            )
        identity = process_identity or ProcfsProcessIdentityController(
            self.runner, login_host=config.login_host
        )
        self.control = SlurmControlService(
            self.runner,
            identity,
            login_host=config.login_host,
            local_node=config.node_name,
        )
        self.files = file_gateway or FileGateway(
            file_root=config.file_root,
            staging_root=config.runtime_paths.state / "file-staging",
            audit=self.audit_log,
            snapshot_provider=lambda: self.collector.last_snapshot,
            local_host=config.node_name,
            login_host=config.login_host,
            max_edit_bytes=config.max_edit_file_bytes,
            max_upload_bytes=config.max_upload_bytes,
        )
        self.login_progress: dict[str, dict[str, Any]] = {}
        self._started = False
        self._sampling_task: asyncio.Task[None] | None = None
        self._sampling_stop: asyncio.Event | None = None
        self.last_checkpoint: CheckpointDescriptor | None = None
        self._last_checkpoint_payload_bytes = 0
        self._process_rss_bytes = 0
        self._samples_since_checkpoint = 0
        self._samples_until_renewal_check = 0
        self._renewal_check_due_at: float | None = None
        self.successor_job_id: str | None = None
        self._runtime_started_at: float | None = None
        self._renewal_lock = threading.Lock()
        self._renewal_state = "disabled" if not config.renewal_enabled else "ready"
        self._renewal_detail = ""
        self._renewal_last_checked_at: float | None = None
        self._renewal_remaining_seconds: int | None = None
        self._persistence_available = True
        self.renewal = (
            RenewalPlanner(RenewalLedger(config.runtime_paths.state / "renewal.json"))
            if config.renewal_enabled
            else None
        )

    @property
    def started(self) -> bool:
        return self._started

    def start(self) -> None:
        if self._started:
            return
        self.config.runtime_paths.ensure_layout()
        start_provider = getattr(self.provider, "start", None)
        if callable(start_provider):
            start_provider()
        self.debug_log.start()
        self.audit_log.start()
        self.checkpoints.start()
        self.outbox.start()
        self._ensure_epoch_transition()
        restored = self.checkpoints.restore_latest(self.history)
        self.history.reconcile_sequence()
        self.collector.last_snapshot = _snapshot_from_payload(self.history.snapshot)
        self.files.start()
        self.last_checkpoint = restored
        self._last_checkpoint_payload_bytes = (
            restored.payload_bytes
            if restored is not None
            else len(self.history.create_warm_checkpoint())
        )
        self._started = True
        self._runtime_started_at = time.time()
        self._restore_renewal_state()
        self._refresh_capacity()
        self.audit_log.emit(
            "agent_started",
            {
                "dataset_id": self.config.dataset_id,
                "stream_epoch": self.config.stream_epoch,
                "release_id": self.config.release_id,
                "node_name": self.config.node_name,
                "restored_checkpoint": restored.generation if restored else 0,
                "next_sequence": self.history.next_sequence,
            },
        )

    def _ensure_epoch_transition(self) -> None:
        predecessor = self.config.predecessor_cursor
        if predecessor is None or self.outbox.durable_cursor is not None:
            return
        pending = self.outbox.pending(after_sequence=-1, limit=1)
        if not pending:
            self.outbox.append(
                EventRecord.epoch_transition(
                    Cursor(self.config.dataset_id, self.config.stream_epoch, 0),
                    predecessor,
                    "explicit Windows backend replacement from the durable predecessor cursor",
                )
            )
            return
        first = pending[0]
        transition = first.records[0].transition() if first.first_sequence == 0 else None
        if transition is None or transition.predecessor != predecessor:
            raise OutboxError(
                "successor stream does not begin with the configured epoch transition"
            )

    async def stop(self) -> None:
        await self.stop_sampling()
        await self.files.close()
        if self._started:
            payload = self.history.create_warm_checkpoint()
            self._last_checkpoint_payload_bytes = len(payload)
            try:
                self.last_checkpoint = self.checkpoints.write_next(payload)
                self._persistence_available = True
            except CheckpointCapacityExceeded as error:
                self._persistence_available = False
                self.audit_log.emit("checkpoint_rejected", {"reason": str(error)})
            self.audit_log.emit(
                "agent_stopped",
                {"checkpoint": self.last_checkpoint.generation if self.last_checkpoint else 0},
            )
        close_provider = getattr(self.provider, "close", None)
        if callable(close_provider):
            close_provider()
        self._started = False
        self._runtime_started_at = None

    async def collect_once(self) -> dict[str, Any]:
        if not self._started:
            raise RuntimeError("agent runtime is not started")
        self._refresh_capacity()
        result = await self.collector.collect_once()
        if result.collected and result.snapshot is not None:
            try:
                event = self.history.record(result.snapshot)
            except OutboxCapacityExceeded as error:
                self._refresh_capacity(
                    outbox_bytes=max(
                        self.outbox.pending_bytes(),
                        self.config.capacity.outbox_limit_bytes,
                    )
                )
                self.audit_log.emit("sample_rejected", {"reason": str(error)})
                return {"collected": False, "reason": str(error)}
            self._samples_since_checkpoint += 1
            checkpoint_written = False
            if (
                self.last_checkpoint is None
                or self._samples_since_checkpoint >= self.config.checkpoint_interval_samples
            ):
                payload = self.history.create_warm_checkpoint()
                self._last_checkpoint_payload_bytes = len(payload)
                self._samples_since_checkpoint = 0
                try:
                    self.last_checkpoint = self.checkpoints.write_next(payload)
                    self._persistence_available = True
                    checkpoint_written = True
                except CheckpointCapacityExceeded as error:
                    self._persistence_available = False
                    self.audit_log.emit("checkpoint_rejected", {"reason": str(error)})
            self._refresh_capacity()
            self._maybe_schedule_renewal(checkpoint_current=checkpoint_written)
            return {
                "collected": True,
                "sequence": event.cursor.sequence,
                "timestamp": result.snapshot.collected_at,
                "checkpoint_written": checkpoint_written,
                "checkpoint_generation": (
                    self.last_checkpoint.generation if self.last_checkpoint else 0
                ),
                "successor_job_id": self.successor_job_id,
            }
        # Renewal is a lifecycle responsibility, not a side effect of fresh
        # metrics. A capacity-paused sampler must still protect the allocation.
        self._maybe_schedule_renewal(checkpoint_current=False)
        return {
            "collected": False,
            "reason": result.reason,
            "successor_job_id": self.successor_job_id,
        }

    def update_settings(self, settings: dict[str, Any]) -> dict[str, Any]:
        """Apply the Windows-owned settings to the in-memory Agent collector."""
        unknown = sorted(set(settings) - set(DEFAULT_SETTINGS))
        if unknown:
            raise ValueError(f"unknown Agent settings: {', '.join(unknown)}")
        update = getattr(self.provider, "update_settings", None)
        if callable(update):
            update(settings)
        return {"status": "ok", "settings_applied": sorted(settings)}

    async def login_targets(self) -> dict[str, Any]:
        if isinstance(self.provider, LegacySlurmProvider):
            return await self.provider.collector.get_login_node_targets()
        return await asyncio.to_thread(
            self.control.login_targets,
            self.collector.last_snapshot,
        )

    async def login_info(
        self,
        *,
        sort_by: str,
        limit: int,
        detailed_commands: bool | None,
        exclude_root: bool | None,
        force_refresh: bool,
        target: str,
        progress_callback: Callable[[int, int, str], None] | None = None,
    ) -> dict[str, Any]:
        if isinstance(self.provider, LegacySlurmProvider):
            return await self.provider.collector.get_login_node_info(
                sort_by=sort_by,
                limit=limit,
                detailed_commands=detailed_commands,
                exclude_root=exclude_root,
                force_refresh=force_refresh,
                target=target,
                progress_callback=progress_callback,
            )
        return await asyncio.to_thread(
            self.control.login_info,
            self.collector.last_snapshot,
            sort_by=sort_by,
            limit=limit,
            detailed_commands=bool(detailed_commands),
            exclude_root=exclude_root is not False,
            target=target,
        )

    async def kill_login_process(
        self,
        pid: int,
        start_ticks: int,
        *,
        target: str,
        force: bool = False,
    ) -> dict[str, Any]:
        if isinstance(self.provider, LegacySlurmProvider) and target == "mgmt":
            return await self.provider.collector.kill_process(
                pid,
                start_ticks,
                target=target,
                force=force,
            )
        return await asyncio.to_thread(
            self.control.kill_process,
            pid,
            start_ticks,
            target=target,
            force=force,
        )

    async def start_sampling(self) -> None:
        if not self._started:
            raise RuntimeError("agent runtime is not started")
        if self._sampling_task is not None and not self._sampling_task.done():
            return
        self._sampling_stop = asyncio.Event()
        self._sampling_task = asyncio.create_task(
            self._sampling_loop(), name="slurm-dashboard-agent-sampler"
        )

    async def stop_sampling(self) -> None:
        if self._sampling_stop is not None:
            self._sampling_stop.set()
        if self._sampling_task is not None:
            await self._sampling_task
        self._sampling_task = None
        self._sampling_stop = None

    async def _sampling_loop(self) -> None:
        assert self._sampling_stop is not None
        while not self._sampling_stop.is_set():
            await self.collect_once()
            try:
                await asyncio.wait_for(
                    self._sampling_stop.wait(), timeout=self.config.sample_interval_seconds
                )
            except TimeoutError:
                continue

    def observe_capacity(self, snapshot: CapacitySnapshot) -> None:
        decision = self.capacity.observe(snapshot)
        if self._started:
            self.audit_log.emit(
                "capacity_transition",
                {
                    "previous": decision.previous.value,
                    "current": decision.current.value,
                    "reason": decision.reason,
                },
            )

    def _refresh_capacity(self, *, outbox_bytes: int | None = None) -> CapacityDecision:
        previous_reason = self.capacity.last_reason
        self._process_rss_bytes = _read_process_rss_bytes(
            fallback=self._last_checkpoint_payload_bytes
        )
        try:
            free_bytes = shutil.disk_usage(self.config.runtime_paths.root).free
        except OSError:
            free_bytes = 0
            self._persistence_available = False
        decision = self.capacity.observe(
            CapacitySnapshot(
                free_bytes=free_bytes,
                outbox_bytes=(
                    (
                        self.config.capacity.outbox_limit_bytes
                        if self.outbox.write_blocked
                        else self.outbox.pending_bytes()
                    )
                    if outbox_bytes is None
                    else outbox_bytes
                ),
                ram_bytes=self._process_rss_bytes,
                persistence_available=self._persistence_available,
            )
        )
        if self._started and (
            decision.previous != decision.current or previous_reason != decision.reason
        ):
            self.audit_log.emit(
                "capacity_observed",
                {
                    "previous": decision.previous.value,
                    "current": decision.current.value,
                    "reason": decision.reason,
                    "free_bytes": free_bytes,
                    "outbox_bytes": self.outbox.pending_bytes(),
                    "process_rss_bytes": self._process_rss_bytes,
                },
            )
        return decision

    def submit_successor_now(self) -> dict[str, Any]:
        """Create or reconcile the one same-node successor for this Job."""

        if not self._started:
            raise RenewalUnavailableError("Agent runtime is not started")
        if self.renewal is None:
            raise RenewalUnavailableError("Automatic renewal is disabled for this Agent")
        with self._renewal_lock:
            try:
                return self._run_renewal(checkpoint_current=False, force=True)
            except Exception as error:
                if self._renewal_state != "uncertain":
                    self._renewal_state = "failed"
                self._renewal_detail = str(error)[:512]
                self.audit_log.emit("renewal_failed", {"detail": self._renewal_detail})
                raise

    def cancel_successor_now(self, expected_successor_job_id: str) -> dict[str, Any]:
        """Cancel the exact non-running successor and suppress automatic recreation."""

        if not self._started:
            raise RenewalUnavailableError("Agent runtime is not started")
        if self.renewal is None:
            raise RenewalUnavailableError("Automatic renewal is disabled for this Agent")
        if not expected_successor_job_id.isdigit():
            raise RenewalUnavailableError("A valid successor Job id is required")
        with self._renewal_lock:
            if self.successor_job_id is None:
                if self._renewal_state == "canceled":
                    return self._renewal_result("already_canceled")
                raise RenewalUnavailableError("There is no submitted successor to cancel")
            if self.successor_job_id != expected_successor_job_id:
                raise RenewalUnavailableError(
                    "Successor Job changed; refresh before canceling"
                )
            try:
                status = self.renewal.cancel_submitted(
                    self.config.job_id,
                    expected_successor_job_id,
                    CommandRunnerRenewalExecutor(self.runner),
                )
            except Exception as error:
                self._renewal_state = "cancel_uncertain"
                self._renewal_detail = str(error)[:512]
                self.audit_log.emit(
                    "renewal_cancellation_failed",
                    {
                        "current_job_id": self.config.job_id,
                        "successor_job_id": expected_successor_job_id,
                        "detail": self._renewal_detail,
                    },
                )
                raise
            self.successor_job_id = None
            self._renewal_state = "canceled"
            self._renewal_detail = (
                "Automatic renewal is suppressed for this Job until a successor is "
                "submitted manually"
            )
            self.audit_log.emit(
                "renewal_canceled",
                {
                    "current_job_id": self.config.job_id,
                    "successor_job_id": expected_successor_job_id,
                    "status": status,
                },
            )
            return self._renewal_result(status)

    def _maybe_schedule_renewal(self, *, checkpoint_current: bool) -> None:
        if self.renewal is None:
            return
        if not self._renewal_lock.acquire(blocking=False):
            return
        try:
            self._run_renewal(checkpoint_current=checkpoint_current, force=False)
        except Exception as error:
            if self._renewal_state != "uncertain":
                self._renewal_state = "failed"
            self._renewal_detail = str(error)[:512]
            self.audit_log.emit("renewal_failed", {"detail": self._renewal_detail})
        finally:
            self._renewal_lock.release()

    def _run_renewal(self, *, checkpoint_current: bool, force: bool) -> dict[str, Any]:
        renewal = self.renewal
        if renewal is None:
            raise RenewalUnavailableError("Automatic renewal is disabled for this Agent")
        renewal_executor = CommandRunnerRenewalExecutor(self.runner)
        if self._renewal_state == "canceled" and not force:
            return self._renewal_result("suppressed")
        if self._renewal_state == "uncertain":
            try:
                reconciled = renewal.reconcile_reserved(
                    self.config.job_id,
                    renewal_executor,
                )
            except Exception as error:
                self._renewal_detail = str(error)[:512]
                self.audit_log.emit(
                    "renewal_reconciliation_failed", {"detail": self._renewal_detail}
                )
                return self._renewal_result("uncertain")
            if reconciled is not None:
                self.successor_job_id = reconciled
                self._renewal_state = "submitted"
                self._renewal_detail = ""
                self.audit_log.emit(
                    "renewal_reconciled",
                    {
                        "current_job_id": self.config.job_id,
                        "successor_job_id": reconciled,
                    },
                )
                return self._renewal_result("existing")
            self._renewal_detail = (
                "The prior submission outcome is still unknown; no duplicate was submitted"
            )
            return self._renewal_result("uncertain")
        now = time.monotonic()
        if (
            not force
            and self._samples_until_renewal_check > 0
            and (self._renewal_check_due_at is None or now < self._renewal_check_due_at)
        ):
            self._samples_until_renewal_check -= 1
            return self._renewal_result(
                "existing" if self.successor_job_id is not None else "not_due"
            )
        self._samples_until_renewal_check = self.config.renewal_check_interval_samples - 1
        threshold = self.config.renewal_threshold_seconds
        self._renewal_check_due_at = None
        if self.successor_job_id is not None:
            state = renewal.verify_submitted_successor(self.config.job_id, renewal_executor)
            if state is not None:
                self._renewal_state = "submitted"
                return self._renewal_result("existing")
            self.successor_job_id = None
            self._renewal_state = "canceled"
            self._renewal_detail = (
                "The recorded successor ended or was canceled outside this Agent; "
                "submit a successor manually to resume automatic renewal"
            )
            self.audit_log.emit("renewal_successor_absent", {"detail": self._renewal_detail})
            if not force:
                return self._renewal_result("suppressed")
        remaining_result = self.runner.run(
            (
                "squeue",
                "--noheader",
                f"--jobs={self.config.job_id}",
                "--format=%L",
            ),
            timeout_seconds=10,
        )
        if remaining_result.returncode != 0:
            detail = remaining_result.stderr.strip()[:512]
            raise RuntimeError(
                detail or f"Slurm remaining-time query failed ({remaining_result.returncode})"
            )
        remaining = parse_slurm_remaining_seconds(remaining_result.stdout)
        self._renewal_last_checked_at = time.time()
        self._renewal_remaining_seconds = remaining
        if not force and (remaining is None or remaining > threshold):
            if remaining is not None:
                # Recheck on the first sample at the estimated start of the renewal window.
                self._renewal_check_due_at = now + remaining - threshold
            self._renewal_state = "ready"
            self._renewal_detail = ""
            return self._renewal_result("not_due")
        release_dir = self.config.release_dir
        if release_dir is None:
            raise RenewalUnavailableError("Agent release directory is unavailable")
        if not checkpoint_current:
            payload = self.history.create_warm_checkpoint()
            self._last_checkpoint_payload_bytes = len(payload)
            try:
                self.last_checkpoint = self.checkpoints.write_next(payload)
                self._persistence_available = True
            except CheckpointCapacityExceeded as error:
                self._persistence_available = False
                raise RenewalUnavailableError(str(error)) from error
        request = RenewalRequest(
            current_job_id=self.config.job_id,
            node_name=self.config.node_name,
            release_dir=release_dir,
            runtime_paths=self.config.runtime_paths,
            dataset_id=self.config.dataset_id,
            release_id=self.config.release_id,
            agent_instance_id=self.config.agent_instance_id,
            stream_epoch=self.config.stream_epoch,
            release_sha256=self.config.release_sha256,
            release_token_file=(
                self.config.release_token_file or self.config.runtime_paths.release_token
            ),
            file_root=self.config.file_root,
            job_name=self.config.renewal_job_name,
            profile=self.config.renewal_profile,
            partition=self.config.renewal_partition,
            time_limit=self.config.renewal_time_limit,
            agent_port=self.config.agent_port,
            sample_interval_seconds=self.config.sample_interval_seconds,
            renewal_threshold_seconds=threshold,
        )
        try:
            plan = renewal.reserve_same_node_successor(request)
        except SuccessorAlreadyReserved:
            try:
                self.successor_job_id = renewal.reconcile_reserved(
                    self.config.job_id,
                    renewal_executor,
                )
            except Exception as error:
                self._renewal_state = "uncertain"
                self._renewal_detail = str(error)[:512]
                self.audit_log.emit(
                    "renewal_reconciliation_failed", {"detail": self._renewal_detail}
                )
                return self._renewal_result("uncertain")
            if self.successor_job_id is None:
                self._renewal_state = "uncertain"
                self._renewal_detail = (
                    "A durable successor reservation exists, but Slurm has not confirmed it"
                )
                return self._renewal_result("uncertain")
            self._renewal_state = "submitted"
            self._renewal_detail = ""
            return self._renewal_result("existing")

        self._renewal_state = "submitting"
        self._renewal_detail = ""
        try:
            self.successor_job_id = renewal.submit_reserved(plan, renewal_executor)
        except Exception as error:
            self._renewal_state = "uncertain"
            self._renewal_detail = str(error)[:512]
            self.audit_log.emit(
                "renewal_submission_uncertain",
                {
                    "current_job_id": self.config.job_id,
                    "detail": self._renewal_detail,
                },
            )
            return self._renewal_result("uncertain")
        self._renewal_state = "submitted"
        self._renewal_detail = ""
        self.audit_log.emit(
            "renewal_submitted",
            {
                "current_job_id": self.config.job_id,
                "successor_job_id": self.successor_job_id,
                "remaining_seconds": remaining,
            },
        )
        return self._renewal_result("submitted")

    def _restore_renewal_state(self) -> None:
        if self.renewal is None:
            return
        try:
            state, successor_job_id = self.renewal.recorded_successor(self.config.job_id)
        except Exception as error:
            self._renewal_state = "uncertain"
            self._renewal_detail = str(error)[:512]
            return
        self.successor_job_id = successor_job_id
        self._renewal_state = (
            "submitted"
            if state == "submitted"
            else (
                "uncertain"
                if state == "reserved"
                else ("canceled" if state == "canceled" else "ready")
            )
        )
        self._renewal_detail = (
            "A durable successor reservation is awaiting Slurm reconciliation"
            if state == "reserved"
            else (
                "Automatic renewal is suppressed for this Job until a successor is "
                "submitted manually"
                if state == "canceled"
                else ""
            )
        )

    def _renewal_result(self, status: str) -> dict[str, Any]:
        return {
            "status": status,
            "state": self._renewal_state,
            "current_job_id": self.config.job_id,
            "successor_job_id": self.successor_job_id,
            "dependency": f"afterany:{self.config.job_id}",
            "node_name": self.config.node_name,
            "time_limit": self.config.renewal_time_limit,
            "detail": self._renewal_detail,
        }

    def status(self) -> RuntimeStatus:
        return RuntimeStatus(
            started=self._started,
            capacity_state=self.capacity.state.value,
            sampling_allowed=self.capacity.sampling_allowed,
            capacity_reason=self.capacity.last_reason,
        )

    def health_payload(self) -> dict[str, Any]:
        status = self.status()
        state = "ready" if status.started else "not_started"
        return {
            "state": state,
            "status": "ok" if status.started else "not_started",
            "detail": "" if status.started else "runtime has not been explicitly started",
            "agent_instance_id": self.config.agent_instance_id,
            "dataset_id": self.config.dataset_id,
            "stream_epoch": self.config.stream_epoch,
            "release_id": self.config.release_id,
            "release_sha256": self.config.release_sha256,
            "node_name": self.config.node_name,
            "job_id": self.config.job_id,
            "runtime_started_at": self._runtime_started_at,
            "capacity": {
                "state": status.capacity_state,
                "sampling_allowed": status.sampling_allowed,
                "reason": status.capacity_reason,
            },
            "outbox": {
                "pending_bytes": self.outbox.pending_bytes() if self._started else 0,
                "highest_sequence": self.outbox.highest_sequence() if self._started else 0,
                "limit_bytes": self.config.capacity.outbox_limit_bytes,
            },
            "history": {
                "process_rss_bytes": self._process_rss_bytes,
                "last_checkpoint_payload_bytes": self._last_checkpoint_payload_bytes,
                "soft_watermark_bytes": self.config.capacity.ram_soft_watermark_bytes,
                "hard_watermark_bytes": self.config.capacity.ram_hard_watermark_bytes,
            },
            "sampling": {
                "running": self._sampling_task is not None and not self._sampling_task.done(),
            },
            "renewal": {
                "enabled": self.config.renewal_enabled,
                "successor_job_id": self.successor_job_id,
                "state": self._renewal_state,
                "detail": self._renewal_detail,
                "manual_submission_supported": True,
                "manual_cancellation_supported": True,
                "dependency": f"afterany:{self.config.job_id}",
                "successor_node": self.config.node_name,
                "successor_time_limit": self.config.renewal_time_limit,
                "last_checked_at": self._renewal_last_checked_at,
                "remaining_seconds": self._renewal_remaining_seconds,
            },
            "file_gateway": self.files.breaker_status(),
        }

    def backlog_payload(self) -> dict[str, Any]:
        summary = self.outbox.backlog_summary()
        free_bytes = shutil.disk_usage(self.config.runtime_paths.root).free
        summary.update(
            {
                "node_local_free_bytes": free_bytes,
                "node_local_protected": (
                    self.capacity.state.value == "PROTECTED" and not self.outbox.write_blocked
                ),
                "capacity_state": self.capacity.state.value,
                "capacity_reason": self.capacity.last_reason,
            }
        )
        return summary

    def runtime_payload(self) -> dict[str, Any]:
        return {
            "started": self._started,
            "release_id": self.config.release_id,
            "agent_instance_id": self.config.agent_instance_id,
            "runtime_root": str(self.config.runtime_paths.root),
            "file_root": str(self.config.file_root),
            "mutable_paths": {
                "outbox": str(self.config.runtime_paths.outbox),
                "checkpoints": str(self.config.runtime_paths.checkpoints),
                "logs": str(self.config.runtime_paths.logs),
            },
            "capacity_required_free_bytes": self.config.capacity.required_free_bytes,
            "sampling_task_running": self._sampling_task is not None
            and not self._sampling_task.done(),
        }

    def snapshot_payload(self) -> dict[str, Any]:
        if self.history.snapshot is None:
            return {"error": "No data yet"}
        return dict(self.history.snapshot)


def _snapshot_from_payload(payload: dict[str, Any] | None) -> Any:
    if payload is None:
        return None
    from .slurm import SlurmSnapshot

    nodes = {
        str(item.get("name", "")): dict(item)
        for item in payload.get("nodes", [])
        if isinstance(item, dict) and item.get("name")
    }
    jobs = {
        str(item.get("job_id", "")): dict(item)
        for item in payload.get("jobs", [])
        if isinstance(item, dict) and item.get("job_id")
    }
    partitions = {
        str(item.get("name", "")): dict(item)
        for item in payload.get("partitions", [])
        if isinstance(item, dict) and item.get("name")
    }
    return SlurmSnapshot(
        float(payload.get("timestamp", 0)),
        nodes,
        jobs,
        partitions,
        legacy_payload=payload,
    )


def _read_process_rss_bytes(*, fallback: int) -> int:
    """Read current Linux RSS with one node-local procfs read per capacity tick."""

    try:
        fields = Path("/proc/self/statm").read_text(encoding="ascii").split()
        resident_pages = int(fields[1])
        return max(fallback, resident_pages * mmap.PAGESIZE)
    except (IndexError, OSError, ValueError):
        return fallback
