from __future__ import annotations

import asyncio
import hashlib
import socket
import subprocess
import time
from dataclasses import replace
from pathlib import Path, PurePosixPath

import pytest

from slurm_dashboard.shared.protocol import Cursor
from slurm_dashboard.shared.slurm import renewal_submission_token
from slurm_dashboard.windows_host.client import AgentIdentityExpectation, JsonObject
from slurm_dashboard.windows_host.cluster_lifecycle import (
    ClusterLifecycleController,
    DeploymentBundle,
    LifecycleAllocation,
    LifecycleBusyError,
    LifecycleConflictError,
    LifecycleDocument,
    LifecycleError,
    LifecyclePreferences,
    LifecycleRepository,
    LifecycleSubmissionIntent,
    ManagedAgentTransport,
    SwitchableClusterClient,
    _error_detail,
    _job_is_blocked,
)
from slurm_dashboard.windows_host.submission import SubmissionResult
from slurm_dashboard.windows_host.supervisor import AgentDiscovery, AgentJobConfig


class FakeLifecycleBackend:
    def __init__(self, *, submitted_job_id: str = "9001", submitted_state: str = "RUNNING") -> None:
        self.submitted_job_id = submitted_job_id
        self.submitted_state = submitted_state
        self.active: dict[str, AgentDiscovery] = {}
        self.discover_commands: list[tuple[str, ...]] = []
        self.submit_commands: list[tuple[str, ...]] = []
        self.staged: list[tuple[str, str]] = []
        self.staged_jobs: list[AgentJobConfig] = []
        self.canceled: list[str] = []
        self.runtime_uid_value = "1001"
        self.runtime_uid_calls = 0
        self.capacity_output = ""
        self.accounting: dict[str, str] = {}
        self.held: list[str] = []
        self.released: list[str] = []
        self.record_cancellation = True
        self.receipts: dict[str, SubmissionResult] = {}

    async def runtime_uid(self) -> str:
        self.runtime_uid_calls += 1
        return self.runtime_uid_value

    async def discover(self, command: tuple[str, ...]) -> str:
        self.discover_commands.append(command)
        if command and command[0] == "sinfo":
            return self.capacity_output
        job_option = next((item for item in command if item.startswith("--jobs=")), "")
        job_id = job_option.removeprefix("--jobs=")
        if command and command[0] == "sacct":
            return self.accounting.get(job_id, "")
        discoveries = (
            [self.active[job_id]]
            if job_id in self.active
            else ([] if job_id else list(self.active.values()))
        )
        return "\n".join(
            "|".join(
                (
                    discovery.job_id,
                    discovery.job_name,
                    discovery.profile,
                    discovery.state,
                    discovery.node,
                    discovery.reason,
                    "0:00",
                    "9-23:50:00",
                )
            )
            for discovery in discoveries
        )

    async def stage(self, job: AgentJobConfig, discovery: AgentDiscovery) -> None:
        await self.prepare_release(job, discovery)
        await self.activate_release(job, discovery)

    async def prepare_release(self, job: AgentJobConfig, discovery: AgentDiscovery) -> None:
        pass

    async def activate_release(self, job: AgentJobConfig, discovery: AgentDiscovery) -> None:
        self.staged.append((job.release_id, discovery.job_id))
        self.staged_jobs.append(job)

    async def submit(self, command: tuple[str, ...]) -> str:
        self.submit_commands.append(command)
        node_option = next((item for item in command if item.startswith("--nodelist=")), "")
        node = node_option.removeprefix("--nodelist=") or "svc01"
        comment_option = next(item for item in command if item.startswith("--comment="))
        self.active[self.submitted_job_id] = AgentDiscovery(
            job_id=self.submitted_job_id,
            job_name="slurm-dashboard-local-agent",
            profile=comment_option.removeprefix("--comment="),
            state=self.submitted_state,
            node=node if self.submitted_state == "RUNNING" else "",
        )
        return f"{self.submitted_job_id}\n"

    async def cancel(self, job_id: str) -> str:
        self.canceled.append(job_id)
        discovery = self.active.pop(job_id, None)
        if discovery is not None and discovery.reason == "JobHeldUser" and self.record_cancellation:
            self.accounting[job_id] = accounting_line(
                job_id, discovery.profile, state="CANCELLED by 1001",
                start="None", cpus=0, node="None assigned",
            )
        return ""

    async def mark_rollover_hold(self, job_id: str, comment: str) -> None:
        self.held.append(job_id)
        self.active[job_id] = replace(self.active[job_id], profile=comment, reason="JobHeldUser")

    async def clear_rollover_hold(self, job_id: str, comment: str, *, release: bool) -> None:
        if release:
            self.released.append(job_id)
        self.active[job_id] = replace(self.active[job_id], profile=comment, reason="Resources")

    async def submit_agent(self, job: AgentJobConfig) -> SubmissionResult:
        token = job.submission_token
        if token in self.receipts:
            return self.receipts[token]
        self.receipts[token] = SubmissionResult("submitting")
        result = await self.submit(job.sbatch_command())
        receipt = SubmissionResult("accepted", result.strip())
        self.receipts[token] = receipt
        return receipt

    async def submission_status(
        self, job: AgentJobConfig, *, cancel: bool = False,
    ) -> SubmissionResult:
        token = job.submission_token
        if cancel and token not in self.receipts:
            self.receipts[token] = SubmissionResult("canceled")
        return self.receipts.get(token, SubmissionResult("missing"))

    async def signal_mgmt_process(
        self,
        pid: int,
        start_ticks: int,
        *,
        force: bool,
    ) -> dict[str, object]:
        return {
            "success": True,
            "message": f"simulated {pid}:{start_ticks}",
            "signal": "KILL" if force else "TERM",
        }


class FakeTransport:
    def __init__(self, job_id: str = "9001") -> None:
        self.job_id = job_id
        self.identity: AgentIdentityExpectation | None = None
        self.node = ""
        self.connected = False
        self.activations = 0
        self.deactivations = 0
        self.shutdowns = 0
        self.capacity: dict[str, object] | None = None
        self.health_failures_remaining = 0
        self.successor_job_id: str | None = None
        self.successor_calls = 0
        self.successor_cancel_calls = 0
        self.sampling_paused = False
        self.sampling_requests: list[bool] = []
        self.runtime_started_at: float | None = None
        self.report_renewal = True

    @property
    def active_processes(self) -> int:
        return int(self.connected)

    @property
    def last_error(self) -> str | None:
        return None

    async def activate(self, node: str, identity: AgentIdentityExpectation) -> None:
        self.node = node
        self.identity = identity
        self.connected = True
        self.activations += 1

    async def health_payload(self) -> JsonObject:
        if self.health_failures_remaining:
            self.health_failures_remaining -= 1
            raise ConnectionError("simulated tunnel outage")
        assert self.identity is not None
        payload: JsonObject = {
            "state": "ready",
            "job_id": self.job_id,
            "runtime_started_at": self.runtime_started_at,
            "node_name": self.node,
            "dataset_id": self.identity.dataset_id,
            "release_sha256": self.identity.release_sha256,
            "agent_instance_id": self.identity.instance_id,
        }
        if self.report_renewal:
            payload["renewal"] = {
                "enabled": True,
                "successor_job_id": self.successor_job_id,
                "state": "submitted" if self.successor_job_id else "ready",
                "manual_submission_supported": True,
                "manual_cancellation_supported": True,
                "dependency": f"afterany:{self.job_id}",
                "successor_node": self.node,
                "successor_time_limit": "9-23:50:00",
            }
        if self.capacity is not None:
            payload["capacity"] = self.capacity
        return payload

    async def submit_successor(self) -> JsonObject:
        self.successor_calls += 1
        self.successor_job_id = self.successor_job_id or "9002"
        return {
            "status": "submitted",
            "state": "submitted",
            "current_job_id": self.job_id,
            "successor_job_id": self.successor_job_id,
            "dependency": f"afterany:{self.job_id}",
            "node_name": self.node,
            "time_limit": "9-23:50:00",
            "detail": "",
        }

    async def cancel_successor(self, expected_successor_job_id: str) -> JsonObject:
        self.successor_cancel_calls += 1
        if self.successor_job_id != expected_successor_job_id:
            raise RuntimeError("successor changed")
        self.successor_job_id = None
        return {
            "status": "canceled",
            "state": "canceled",
            "current_job_id": self.job_id,
            "successor_job_id": None,
            "dependency": f"afterany:{self.job_id}",
            "node_name": self.node,
            "time_limit": "9-23:50:00",
            "detail": "suppressed",
        }

    async def set_sampling(self, *, paused: bool) -> JsonObject:
        self.sampling_requests.append(paused)
        self.sampling_paused = paused
        return {"status": "paused" if paused else "running"}

    async def shutdown_agent(self) -> None:
        self.shutdowns += 1

    async def deactivate(self) -> None:
        self.connected = False
        self.deactivations += 1


def make_bundle(tmp_path: Path) -> DeploymentBundle:
    archive = tmp_path / "agent.tar.gz"
    archive.write_bytes(b"cluster-agent-test-bundle")
    return DeploymentBundle(
        metadata_path=tmp_path / "agent.deployment.json",
        release_id="release-test",
        release_sha256="a" * 64,
        archive_sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),
        archive_path=archive,
    )


def make_controller(
    tmp_path: Path,
    *,
    backend: FakeLifecycleBackend | None = None,
    transport: FakeTransport | None = None,
) -> tuple[ClusterLifecycleController, FakeLifecycleBackend, FakeTransport, list[str]]:
    selected_backend = backend or FakeLifecycleBackend()
    selected_transport = transport or FakeTransport(selected_backend.submitted_job_id)
    data_plane_events: list[str] = []

    async def start_data_plane() -> None:
        data_plane_events.append("start")

    async def stop_data_plane() -> None:
        data_plane_events.append("stop")

    async def drain_data_plane() -> None:
        data_plane_events.append("drain")

    controller = ClusterLifecycleController(
        repository=LifecycleRepository(tmp_path / "lifecycle.json"),
        defaults=LifecyclePreferences(),
        deployment=make_bundle(tmp_path),
        backend=selected_backend,
        transport=selected_transport,
        job_name="slurm-dashboard-local-agent",
        profile="slurm-dashboard-local",
        namespace="slurm-dashboard-local",
        agent_port=28765,
        agent_file_root=PurePosixPath("/workspace/sample"),
        operation_timeout_seconds=1.0,
        query_interval_seconds=0.001,
        health_interval_seconds=0.001,
    )
    controller.bind_data_plane(
        start=start_data_plane,
        stop=stop_data_plane,
        drain=drain_data_plane,
    )
    return controller, selected_backend, selected_transport, data_plane_events


async def wait_for_phase(controller: ClusterLifecycleController, phase: str) -> dict[str, object]:
    # Sub-resolution asyncio sleeps can complete early on Windows.
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:
        status = controller.status()
        if status["state"] == phase:
            return status
        await asyncio.sleep(0.02)
    raise AssertionError(f"controller did not reach phase {phase}: {controller.status()}")


def test_launch_preferences_are_finite_linked_choices() -> None:
    legacy = LifecyclePreferences(node="servicelow", partition="servicelow")
    assert legacy.node == "svc01"

    assert (
        LifecyclePreferences(
            node="batch01",
            partition="batchlow",
            walltime="2-23:50:00",
        ).partition
        == "batchlow"
    )
    assert (
        LifecyclePreferences(
            node="auto",
            partition="batchlow",
            walltime="2-23:50:00",
        ).node
        == "auto"
    )
    with pytest.raises(ValueError, match="does not have alternate nodes"):
        LifecyclePreferences(node="auto", partition="servicelow")
    with pytest.raises(ValueError, match="not available in partition"):
        LifecyclePreferences(node="svc01", partition="batchlow")
    with pytest.raises(ValueError, match="not an allowed choice"):
        LifecyclePreferences(node="batch01", partition="batchlow", walltime="9-23:50:00")
    with pytest.raises(ValueError, match="partition unknown is not available"):
        LifecyclePreferences(node="svc01", partition="unknown")


@pytest.mark.asyncio
async def test_managed_transport_avoids_an_occupied_private_port() -> None:
    class Process:
        def poll(self) -> None:
            return None

        def terminate(self) -> None:
            return None

    class Factory:
        command: tuple[str, ...] | None = None

        def launch(self, command: tuple[str, ...]) -> Process:
            self.command = command
            return Process()

    factory = Factory()
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as occupied:
        occupied.bind(("127.0.0.1", 0))
        occupied.listen()
        preferred_port = int(occupied.getsockname()[1])
        transport = ManagedAgentTransport(
            SwitchableClusterClient(),
            ssh_host="mgmt",
            ssh_user="user",
            local_port=preferred_port,
            remote_port=28765,
            process_factory=factory,
        )
        await transport.activate(
            "cpu04",
            AgentIdentityExpectation(
                token="test-release-token",
                dataset_id="dataset",
                release_sha256="a" * 64,
                instance_id="agent-instance",
                job_id="9001",
                hostname="cpu04",
            ),
        )

    try:
        assert transport.local_port is not None
        assert transport.local_port != preferred_port
        assert factory.command is not None
        assert f"127.0.0.1:{transport.local_port}:cpu04:28765" in factory.command
    finally:
        await transport.deactivate()


@pytest.mark.asyncio
async def test_status_reads_never_query_slurm(tmp_path: Path) -> None:
    controller, backend, _, _ = make_controller(tmp_path)
    await controller.start()

    for _ in range(20):
        status = controller.status()
        assert status["state"] == "offline"

    options = status["launch_options"]
    assert [item["partition"] for item in options] == [
        "servicelow",
        "batchlow",
        "cpulow",
        "cpuhigh",
        "debuglow",
        "accelerated",
    ]
    assert options[0]["nodes"] == ["svc01"]
    assert options[0]["max_walltime"] == "10-00:00:00"

    assert backend.discover_commands == []
    assert backend.submit_commands == []
    await controller.close()


@pytest.mark.asyncio
async def test_fresh_connect_provisions_stages_and_attaches_exact_job(tmp_path: Path) -> None:
    controller, backend, transport, data_plane = make_controller(tmp_path)
    controller.bind_durable_cursor_provider(
        lambda dataset_id: Cursor(dataset_id, "epoch-old", 63021)
    )
    await controller.start()

    accepted = await controller.connect(
        LifecyclePreferences(
            node="svc01",
            partition="servicelow",
            walltime="0-08:00:00",
            auto_renew=False,
        )
    )
    assert accepted["allowed_commands"] == ["cancel"]
    status = await wait_for_phase(controller, "online")

    assert status["job_id"] == "9001"
    assert status["compute_node"] == "svc01"
    assert status["auto_renew"] is False
    assert backend.staged == [("release-test", "9001")]
    assert backend.staged_jobs[0].file_root == PurePosixPath("/workspace/sample")
    allocation = controller.repository.load(controller.defaults).allocation
    assert allocation is not None
    assert backend.staged_jobs[0].state_dir == (
        PurePosixPath("/var/tmp/1001/slurm-dashboard-local/streams") / allocation.stream_epoch
    )
    assert backend.staged_jobs[0].predecessor_stream_epoch == "epoch-old"
    assert backend.staged_jobs[0].predecessor_sequence == 63021
    assert len(backend.submit_commands) == 1
    assert "--nodelist=svc01" in backend.submit_commands[0]
    assert "--time=0-08:00:00" in backend.submit_commands[0]
    assert any(
        item.startswith("--comment=slurm-dashboard-local@submit-")
        for item in backend.submit_commands[0]
    )
    assert "/var/tmp/1001/slurm-dashboard-local" in " ".join(backend.submit_commands[0])
    submitted = " ".join(backend.submit_commands[0])
    assert "--predecessor-stream-epoch epoch-old" in submitted
    assert "--predecessor-sequence 63021" in submitted
    assert backend.runtime_uid_calls == 1
    assert all(
        any(item == "--jobs=9001" for item in command) for command in backend.discover_commands
    )
    assert transport.activations == 1
    assert data_plane == ["start"]
    await controller.close()


@pytest.mark.asyncio
async def test_lost_sbatch_reply_reconciles_the_exact_submission(tmp_path: Path) -> None:
    class LostReplyBackend(FakeLifecycleBackend):
        provisional_submitted_at: float | None = None
        attempted_at: float | None = None

        async def submit(self, command: tuple[str, ...]) -> str:
            pending = controller.repository.load(controller.defaults).submission_intent
            assert pending is not None
            self.provisional_submitted_at = pending.allocation.submitted_at
            self.attempted_at = pending.attempted_at
            await super().submit(command)
            raise TimeoutError("SSH reply was lost after sbatch accepted the job")

    backend = LostReplyBackend()
    backend.active["8123"] = AgentDiscovery(
        job_id="8123",
        job_name="slurm-dashboard-local-agent",
        profile="slurm-dashboard-local@submit-another-attempt",
        state="RUNNING",
        node="cpu04",
    )
    controller, _, _, _ = make_controller(tmp_path, backend=backend)
    await controller.start()
    await controller.connect()
    status = await wait_for_phase(controller, "online")

    document = controller.repository.load(controller.defaults)
    assert status["job_id"] == "9001"
    assert len(backend.submit_commands) == 1
    assert document.submission_intent is None
    assert document.allocation is not None
    assert document.allocation.submission_token is not None
    assert backend.attempted_at is not None
    assert backend.provisional_submitted_at is not None
    assert document.allocation.submitted_at == backend.attempted_at
    assert document.allocation.submitted_at >= backend.provisional_submitted_at
    assert any(
        "--name=slurm-dashboard-local-agent" in command for command in backend.discover_commands
    )
    await controller.close()


@pytest.mark.asyncio
async def test_unknown_sbatch_outcome_retains_intent_before_any_retry(tmp_path: Path) -> None:
    class UnknownReplyBackend(FakeLifecycleBackend):
        def __init__(self) -> None:
            super().__init__()
            self.events: list[str] = []

        async def discover(self, command: tuple[str, ...]) -> str:
            self.events.append("discover")
            return await super().discover(command)

        async def submit(self, command: tuple[str, ...]) -> str:
            self.events.append("submit")
            self.submit_commands.append(command)
            raise TimeoutError("SSH reply was lost")

    backend = UnknownReplyBackend()
    controller, _, _, _ = make_controller(tmp_path, backend=backend)
    await controller.start()
    await controller.connect()
    failed = await wait_for_phase(controller, "failed")

    document = controller.repository.load(controller.defaults)
    assert "outcome is unknown" in str(failed["health_reason"])
    assert len(backend.submit_commands) == 1
    assert document.allocation is None
    assert document.submission_intent is not None
    assert document.submission_intent.attempted_at is not None

    backend.events.clear()
    await controller.connect()
    for _ in range(1000):
        if len(backend.events) >= 3:
            break
        await asyncio.sleep(0.001)
    await wait_for_phase(controller, "failed")
    assert backend.events == ["discover", "discover", "discover"]
    assert len(backend.submit_commands) == 1
    assert controller.status()["allowed_commands"] == ["reconnect", "cancel"]

    cancelled = await controller.cancel_operation()
    assert cancelled["state"] == "failed"
    assert "durable intent was retained" in str(cancelled["health_reason"])
    assert controller.repository.load(controller.defaults).submission_intent is not None
    await controller.close()


@pytest.mark.asyncio
async def test_definitive_preflight_rejection_clears_intent_and_allows_retry(
    tmp_path: Path,
) -> None:
    class RejectedBackend(FakeLifecycleBackend):
        async def submit_agent(self, job: AgentJobConfig) -> SubmissionResult:
            return SubmissionResult("rejected", detail="invalid partition")

    controller, backend, _, _ = make_controller(tmp_path, backend=RejectedBackend())
    await controller.start()
    await controller.connect()
    failed = await wait_for_phase(controller, "failed")
    assert "invalid partition" in str(failed["health_reason"])
    assert controller.repository.load(controller.defaults).submission_intent is None
    assert "connect" in failed["allowed_commands"]
    assert backend.submit_commands == []
    await controller.close()


@pytest.mark.asyncio
async def test_ssh_preparation_is_visible_and_cancelable_before_submission(tmp_path: Path) -> None:
    class WaitingForSsh(FakeLifecycleBackend):
        async def runtime_uid(self) -> str:
            await asyncio.Event().wait()
            return "1001"

    controller, backend, _, _ = make_controller(tmp_path, backend=WaitingForSsh())
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "provisioning")
    deadline = time.monotonic() + 2
    while "SSH" not in controller.health_reason:
        assert time.monotonic() < deadline
        await asyncio.sleep(0.01)
    status = controller.status()
    assert "尚未提交" in status["health_reason"]
    assert status["job_id"] is None
    canceled = await controller.cancel_operation()
    assert canceled["state"] == "offline"
    assert backend.submit_commands == []
    assert controller.repository.load(controller.defaults).submission_intent is None
    await controller.close()


@pytest.mark.asyncio
async def test_cancel_unreceived_submission_installs_tombstone_and_unlocks(
    tmp_path: Path,
) -> None:
    class UnreceivedBackend(FakeLifecycleBackend):
        async def submit_agent(self, job: AgentJobConfig) -> SubmissionResult:
            raise TimeoutError("SSH did not deliver the command")

    controller, backend, _, _ = make_controller(tmp_path, backend=UnreceivedBackend())
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "failed")
    canceled = await controller.cancel_operation()
    assert canceled["state"] == "offline"
    assert controller.repository.load(controller.defaults).submission_intent is None
    assert len(backend.receipts) == 1
    assert next(iter(backend.receipts.values())).state == "canceled"
    assert backend.submit_commands == []
    await controller.close()


def test_command_error_reports_original_stderr_without_dumping_arguments() -> None:
    error = subprocess.CalledProcessError(
        255, ("ssh", "private-command-arguments"), stderr="Connection closed before authentication",
    )
    detail = _error_detail(error)
    assert "Connection closed before authentication" in detail
    assert "255" in detail
    assert "private-command-arguments" not in detail


@pytest.mark.asyncio
async def test_receipt_recovers_accepted_submission_after_restart_without_squeue_visibility(
    tmp_path: Path,
) -> None:
    class LostReceiptReply(FakeLifecycleBackend):
        async def submit_agent(self, job: AgentJobConfig) -> SubmissionResult:
            await super().submit_agent(job)
            raise TimeoutError("receipt reply lost")

        async def discover(self, command: tuple[str, ...]) -> str:
            # Simulate discovery visibility delay only for token-wide queries.
            if any(item.startswith("--name=") for item in command):
                return ""
            return await super().discover(command)

    backend = LostReceiptReply()
    controller, _, _, _ = make_controller(tmp_path, backend=backend)
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "failed")
    assert controller.repository.load(controller.defaults).submission_intent is not None
    await controller.close()

    restarted, _, _, _ = make_controller(tmp_path, backend=backend)
    await restarted.start()
    assert "reconnect" in restarted.status()["allowed_commands"]
    await restarted.reconnect()
    online = await wait_for_phase(restarted, "online")
    assert online["job_id"] == "9001"
    assert len(backend.submit_commands) == 1
    assert restarted.repository.load(restarted.defaults).submission_intent is None
    await restarted.close()


@pytest.mark.asyncio
async def test_receipt_failure_does_not_block_exact_token_job_cancellation(tmp_path: Path) -> None:
    class DamagedReceiptBackend(FakeLifecycleBackend):
        async def submission_status(
            self, job: AgentJobConfig, *, cancel: bool = False,
        ) -> SubmissionResult:
            raise ValueError("damaged receipt")

        async def submit_agent(self, job: AgentJobConfig) -> SubmissionResult:
            await super().submit_agent(job)
            # The acceptance reply was lost; token discovery still works.
            raise TimeoutError("acceptance reply lost")

    backend = DamagedReceiptBackend()
    controller, _, _, _ = make_controller(tmp_path, backend=backend)
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "online")
    # Recreate the interrupted pre-acceptance intent using its original identity.
    document = controller.repository.load(controller.defaults)
    assert document.allocation is not None
    document.submission_intent = LifecycleSubmissionIntent(
        allocation=document.allocation.model_copy(update={"job_id": "0"}),
        attempted_at=time.time(), receipt_version=1,
    )
    document.allocation = None
    controller.repository.save(document)
    await controller.close()
    restarted, _, _, _ = make_controller(tmp_path, backend=backend)
    await restarted.start()
    canceled = await restarted.cancel_operation()
    assert canceled["state"] == "offline"
    assert backend.canceled == ["9001"]
    assert restarted.repository.load(restarted.defaults).submission_intent is None
    await restarted.close()


@pytest.mark.asyncio
async def test_cancel_reconciles_and_removes_an_accepted_unknown_submission(
    tmp_path: Path,
) -> None:
    class BlockingAcceptedBackend(FakeLifecycleBackend):
        def __init__(self) -> None:
            super().__init__()
            self.accepted = asyncio.Event()
            self.block = asyncio.Event()

        async def submit(self, command: tuple[str, ...]) -> str:
            await super().submit(command)
            self.accepted.set()
            await self.block.wait()
            return self.submitted_job_id

    backend = BlockingAcceptedBackend()
    controller, _, _, _ = make_controller(tmp_path, backend=backend)
    await controller.start()
    await controller.connect()
    await asyncio.wait_for(backend.accepted.wait(), timeout=1)

    cancelled = await controller.cancel_operation()

    assert cancelled["state"] == "offline"
    assert backend.canceled == ["9001"]
    assert any("--jobs=9001" in command for command in backend.discover_commands)
    assert "9001" not in backend.active
    document = controller.repository.load(controller.defaults)
    assert document.submission_intent is None
    assert document.allocation is None
    await controller.close()


@pytest.mark.asyncio
async def test_concurrent_health_refresh_cannot_double_start_data_plane(tmp_path: Path) -> None:
    controller, _, _, _ = make_controller(tmp_path)
    entered = asyncio.Event()
    release = asyncio.Event()
    starts = 0

    async def start_data_plane() -> None:
        nonlocal starts
        starts += 1
        entered.set()
        await release.wait()

    async def stop_data_plane() -> None:
        return None

    controller.bind_data_plane(start=start_data_plane, stop=stop_data_plane)
    await controller.start()
    await controller.connect()
    await asyncio.wait_for(entered.wait(), timeout=1)

    refresh = asyncio.create_task(controller.refresh_health())
    await asyncio.sleep(0)
    release.set()
    await refresh
    await wait_for_phase(controller, "online")

    assert starts == 1
    await controller.close()


@pytest.mark.parametrize(
    "reason",
    [
        "Nodes required for job are DOWN or DRAINED",
        "ReqNodeNotAvail, UnavailableNodes:svc01",
        "req_node_not_avail: unavailable-nodes=svc01",
    ],
)
def test_unavailable_node_reason_variants_trigger_failover(reason: str) -> None:
    assert ClusterLifecycleController._node_is_unavailable(reason)


@pytest.mark.parametrize(
    "reason",
    [
        "Resources",
        "ReqNodeNotAvail, Reserved for maintenance window",
        "Priority",
    ],
)
def test_non_failure_pending_reasons_do_not_trigger_failover(reason: str) -> None:
    assert not ClusterLifecycleController._node_is_unavailable(reason)


@pytest.mark.asyncio
async def test_capacity_paused_agent_is_connected_but_reported_degraded(tmp_path: Path) -> None:
    controller, _, transport, data_plane = make_controller(tmp_path)
    transport.capacity = {
        "state": "CAPACITY_EXHAUSTED",
        "sampling_allowed": False,
        "reason": "RAM hard watermark reached; new sampling is paused",
    }
    await controller.start()
    await controller.connect()

    degraded = await wait_for_phase(controller, "degraded")
    assert "Agent sampling is paused" in str(degraded["health_reason"])
    assert data_plane == ["start"]

    transport.capacity = {
        "state": "PROTECTED",
        "sampling_allowed": True,
        "reason": "required node-local capacity is available",
    }
    recovered = await controller.refresh_health()
    assert recovered["state"] == "online"
    assert recovered["health_reason"] == ""
    await controller.close()


@pytest.mark.asyncio
async def test_missing_persisted_job_is_replaced_on_explicit_connect(tmp_path: Path) -> None:
    controller, backend, _, _ = make_controller(tmp_path)
    repository = controller.repository
    repository.save(
        LifecycleDocument(
            dataset_id="local-dataset",
            preferences=LifecyclePreferences(),
            allocation=LifecycleAllocation(
                job_id="8000",
                node="svc01",
                submitted_at=time.time() - 3600,
                dataset_id="local-dataset",
                stream_epoch="epoch-old",
                release_id="release-test",
                release_sha256="a" * 64,
                agent_instance_id="agent-old",
                release_token="token-token-token-token",
                prepared=True,
            ),
        )
    )
    await controller.start()

    await controller.connect()
    status = await wait_for_phase(controller, "online")

    assert status["job_id"] == "9001"
    assert any("--jobs=8000" in command for command in backend.discover_commands)
    assert any("--jobs=9001" in command for command in backend.discover_commands)
    assert len(backend.submit_commands) == 1
    await controller.close()


@pytest.mark.asyncio
async def test_disconnect_preserves_job_and_reconnect_reattaches_it(tmp_path: Path) -> None:
    controller, backend, transport, data_plane = make_controller(tmp_path)
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "online")

    disconnected = await controller.disconnect()
    assert disconnected["state"] == "offline"
    assert disconnected["job_id"] == "9001"
    assert backend.canceled == []
    assert transport.deactivations >= 1

    transport.job_id = "9001"
    await controller.connect()
    await wait_for_phase(controller, "online")
    assert len(backend.submit_commands) == 1
    assert data_plane.count("start") == 2
    await controller.close()
    assert transport.sampling_requests == []
    assert backend.canceled == []


@pytest.mark.asyncio
async def test_manual_successor_submission_is_idempotent_and_reported(tmp_path: Path) -> None:
    controller, _, transport, _ = make_controller(tmp_path)
    await controller.start()
    await controller.connect()
    initial = await wait_for_phase(controller, "online")

    assert "successor" in initial["allowed_commands"]
    with pytest.raises(LifecycleError, match="Job changed"):
        await controller.request_successor("9999")

    submitted = await controller.request_successor("9001")
    repeated = await controller.request_successor("9001")

    assert transport.successor_calls == 1
    assert submitted["successor_job_id"] == "9002"
    assert submitted["handoff"]["state"] == "scheduled"
    assert submitted["handoff"]["dependency"] == "afterany:9001"
    assert submitted["handoff"]["successor_node"] == "svc01"
    assert submitted["handoff"]["expected_at"] > time.time()
    assert "successor" not in submitted["allowed_commands"]
    assert repeated["successor_job_id"] == "9002"
    await controller.close()


@pytest.mark.asyncio
async def test_manual_successor_cancellation_is_exact_and_allows_resubmit(
    tmp_path: Path,
) -> None:
    controller, _, transport, _ = make_controller(tmp_path)
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "online")
    await controller.request_successor("9001")

    with pytest.raises(LifecycleError, match="Successor Job changed"):
        await controller.cancel_successor("9001", "9999")
    canceled = await controller.cancel_successor("9001", "9002")

    assert canceled["successor_job_id"] is None
    assert canceled["handoff"]["state"] == "canceled"
    assert "successor" in canceled["allowed_commands"]
    assert "cancel_successor" not in canceled["allowed_commands"]
    assert transport.successor_cancel_calls == 1

    resubmitted = await controller.request_successor("9001")
    assert resubmitted["successor_job_id"] == "9002"
    assert transport.successor_calls == 2
    await controller.close()


@pytest.mark.asyncio
async def test_running_backend_switch_drains_before_cutover_and_retires_old_jobs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    controller, backend, transport, data_plane = make_controller(tmp_path)
    cursor_sequence = [10]
    controller.bind_durable_cursor_provider(
        lambda dataset_id: Cursor(dataset_id, "epoch-old", cursor_sequence[0])
    )
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "online")
    await controller.request_successor("9001")
    backend.active["9002"] = AgentDiscovery(
        job_id="9002",
        job_name="slurm-dashboard-local-agent",
        profile="slurm-dashboard-local@renew-test",
        state="PENDING",
        node="",
    )

    events: list[str] = []
    activate = backend.activate_release

    async def prepare_release(job: AgentJobConfig, discovery: AgentDiscovery) -> None:
        assert not transport.sampling_paused
        assert transport.connected
        assert backend.canceled == []
        assert job.predecessor_sequence == 10
        events.append("prepare")

    async def drain() -> None:
        assert transport.sampling_paused
        events.append("drain")
        data_plane.append("drain")
        cursor_sequence[0] = 63021

    async def activate_release(job: AgentJobConfig, discovery: AgentDiscovery) -> None:
        assert transport.sampling_paused
        assert job.predecessor_sequence == 63021
        assert events == ["prepare", "drain"]
        events.append("activate")
        await activate(job, discovery)

    monkeypatch.setattr(backend, "prepare_release", prepare_release)
    monkeypatch.setattr(backend, "activate_release", activate_release)
    monkeypatch.setattr(controller, "_drain_data_plane", drain)

    backend.submitted_job_id = "9003"
    accepted = await controller.switch_backend(
        "9001",
        LifecyclePreferences(
            node="cpu04",
            partition="cpuhigh",
            walltime="2-23:50:00",
            auto_renew=True,
        ),
    )
    transport.job_id = "9003"
    transport.successor_job_id = None
    assert accepted["allowed_commands"] == ["cancel"]
    switched = await wait_for_phase(controller, "online")

    assert switched["job_id"] == "9003"
    assert switched["compute_node"] == "cpu04"
    assert switched["preferences"]["partition"] == "cpuhigh"
    assert switched["handoff"]["previous_job_id"] == "9001"
    assert data_plane == ["start", "drain", "stop", "start"]
    assert events == ["prepare", "drain", "activate"]
    assert backend.canceled[-2:] == ["9002", "9001"]
    assert "--predecessor-cursor-file" in " ".join(backend.submit_commands[-1])
    assert "--predecessor-stream-epoch" not in " ".join(backend.submit_commands[-1])
    assert backend.staged_jobs[-1].predecessor_cursor_file == (
        PurePosixPath("/var/tmp/1001/slurm-dashboard-local/streams")
        / backend.staged_jobs[-1].stream_epoch
        / "predecessor-cursor.json"
    )
    document = controller.repository.load(controller.defaults)
    assert document.switch_intent is None
    assert document.allocation is not None
    assert document.allocation.job_id == "9003"
    await controller.close()


@pytest.mark.asyncio
async def test_failed_release_preparation_never_pauses_or_stops_source(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    controller, backend, transport, data_plane = make_controller(tmp_path)
    controller.bind_durable_cursor_provider(
        lambda dataset_id: Cursor(dataset_id, "epoch-old", 10)
    )
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "online")
    backend.submitted_job_id = "9003"
    entered, release = asyncio.Event(), asyncio.Event()

    async def prepare_release(job: AgentJobConfig, discovery: AgentDiscovery) -> None:
        entered.set()
        await release.wait()
        raise OSError("bundle verification failed")

    async def unexpected_pause(*, paused: bool) -> JsonObject:
        pytest.fail("Preparation failure must not change source sampling")

    monkeypatch.setattr(backend, "prepare_release", prepare_release)
    monkeypatch.setattr(transport, "set_sampling", unexpected_pause)
    await controller.switch_backend(
        "9001", LifecyclePreferences(node="cpu04", partition="cpuhigh", walltime="2-23:50:00")
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=3)
        assert not transport.sampling_paused
        assert transport.connected
        assert data_plane == ["start"]
        assert backend.canceled == []
    finally:
        release.set()
    status = await wait_for_phase(controller, "degraded")
    assert status["job_id"] == "9001"
    assert "bundle verification failed" in str(status["health_reason"])
    assert backend.canceled == ["9003"]
    assert [discovery.job_id for discovery in backend.active.values()] == ["9001"]
    assert data_plane == ["start"]
    assert controller.repository.load(controller.defaults).switch_intent is None
    await controller.close()


@pytest.mark.asyncio
async def test_failed_target_health_cancels_replacement_and_resumes_old_backend(
    tmp_path: Path,
) -> None:
    class FailingTargetTransport(FakeTransport):
        async def activate(self, node: str, identity: AgentIdentityExpectation) -> None:
            self.job_id = "9003" if node == "cpu04" else "9001"
            await super().activate(node, identity)

        async def health_payload(self) -> JsonObject:
            if self.node == "cpu04":
                raise ConnectionError("replacement health failed")
            return await super().health_payload()

    backend = FakeLifecycleBackend()
    transport = FailingTargetTransport()
    controller, _, _, _ = make_controller(tmp_path, backend=backend, transport=transport)
    controller.bind_durable_cursor_provider(
        lambda dataset_id: Cursor(dataset_id, "epoch-old", 10)
    )
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "online")
    backend.submitted_job_id = "9003"
    transport.job_id = "9003"

    await controller.switch_backend(
        "9001",
        LifecyclePreferences(
            node="cpu04",
            partition="cpuhigh",
            walltime="0-23:50:00",
        ),
    )
    failed = await wait_for_phase(controller, "degraded")

    assert failed["job_id"] == "9001"
    assert failed["compute_node"] == "svc01"
    assert "previous backend resumed" in str(failed["health_reason"])
    assert "9003" in backend.canceled
    assert controller.repository.load(controller.defaults).switch_intent is None

    refreshed = await controller.refresh_health()
    assert refreshed["state"] == "degraded"
    assert "previous backend resumed" in str(refreshed["health_reason"])
    await controller.close()


@pytest.mark.asyncio
async def test_switch_rejects_stale_or_same_node_target(tmp_path: Path) -> None:
    controller, _, _, _ = make_controller(tmp_path)
    controller.bind_durable_cursor_provider(
        lambda dataset_id: Cursor(dataset_id, "epoch-old", 10)
    )
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "online")

    with pytest.raises(LifecycleError, match="Job changed"):
        await controller.switch_backend("9999", LifecyclePreferences())
    with pytest.raises(LifecycleError, match="different compute node"):
        await controller.switch_backend("9001", LifecyclePreferences())
    await controller.close()


@pytest.mark.asyncio
async def test_successor_handoff_reanchors_current_job_and_runtime(tmp_path: Path) -> None:
    controller, _, transport, _ = make_controller(tmp_path)
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "online")
    assert controller.document is not None
    assert controller.document.allocation is not None
    controller.document.allocation.started_at = time.time() - 3_600

    transport.successor_job_id = "9002"
    scheduled = await controller.refresh_health()
    assert scheduled["handoff"]["state"] == "scheduled"

    switched_at = time.time() - 120
    transport.job_id = "9002"
    transport.successor_job_id = None
    transport.runtime_started_at = switched_at
    completed = await controller.refresh_health()

    assert completed["job_id"] == "9002"
    assert completed["handoff"]["state"] == "completed"
    assert completed["handoff"]["previous_job_id"] == "9001"
    assert completed["handoff"]["dependency"] == "afterany:9001"
    assert completed["handoff"]["last_handoff_at"] == pytest.approx(switched_at)
    assert 119 <= completed["backend_runtime_seconds"] <= 121
    persisted = controller.repository.load(controller.defaults).allocation
    assert persisted is not None
    assert persisted.job_id == "9002"
    assert persisted.previous_job_id == "9001"
    assert persisted.started_at == pytest.approx(switched_at)
    await controller.close()


@pytest.mark.asyncio
async def test_missing_renewal_health_preserves_known_successor_but_disables_submit(
    tmp_path: Path,
) -> None:
    controller, _, transport, _ = make_controller(tmp_path)
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "online")

    transport.successor_job_id = "9002"
    scheduled = await controller.refresh_health()
    assert scheduled["successor_job_id"] == "9002"

    transport.report_renewal = False
    stale_compatible = await controller.refresh_health()

    assert stale_compatible["successor_job_id"] == "9002"
    assert stale_compatible["handoff"]["state"] == "scheduled"
    assert stale_compatible["handoff"]["manual_submission_supported"] is False
    assert "successor" not in stale_compatible["allowed_commands"]
    await controller.close()


@pytest.mark.asyncio
async def test_host_restart_restores_only_the_known_tunnel_without_slurm_query(
    tmp_path: Path,
) -> None:
    controller, backend, transport, data_plane = make_controller(tmp_path)
    controller.repository.save(
        LifecycleDocument(
            dataset_id="local-dataset",
            preferences=LifecyclePreferences(),
            allocation=LifecycleAllocation(
                job_id="9001",
                node="svc01",
                submitted_at=time.time() - 3600,
                started_at=time.time() - 1800,
                dataset_id="local-dataset",
                stream_epoch="epoch-old",
                release_id="release-test",
                release_sha256="a" * 64,
                agent_instance_id="agent-old",
                release_token="token-token-token-token",
                prepared=True,
            ),
        )
    )

    await controller.start()
    assert controller.status()["state"] == "connecting"
    assert transport.activations == 1
    assert backend.discover_commands == []

    first = await controller.refresh_health()
    second = await controller.refresh_health()
    assert first["state"] == "online"
    assert second["state"] == "online"
    assert data_plane == ["start"]
    assert backend.discover_commands == []
    await controller.close()


@pytest.mark.asyncio
async def test_explicit_disconnect_disables_tunnel_restore_on_next_start(tmp_path: Path) -> None:
    controller, _, _, _ = make_controller(tmp_path)
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "online")
    await controller.disconnect()
    await controller.close()

    restarted, backend, transport, _ = make_controller(tmp_path)
    await restarted.start()
    assert restarted.status()["state"] == "offline"
    assert transport.activations == 0
    assert backend.discover_commands == []
    await restarted.close()


@pytest.mark.asyncio
async def test_pending_requeued_job_hides_stale_runtime_and_surfaces_reason(tmp_path: Path) -> None:
    backend = FakeLifecycleBackend(submitted_state="PENDING")
    backend.active["9001"] = AgentDiscovery(
        job_id="9001",
        job_name="slurm-dashboard-local-agent",
        profile="slurm-dashboard-local",
        state="PENDING",
        node="",
        reason="Nodes required for job are DOWN or DRAINED",
    )
    controller, _, _, _ = make_controller(tmp_path, backend=backend)
    controller.repository.save(
        LifecycleDocument(
            dataset_id="local-dataset",
            preferences=LifecyclePreferences(),
            restore_tunnel_on_startup=False,
            allocation=LifecycleAllocation(
                job_id="9001",
                node="svc01",
                submitted_at=time.time() - 86_400,
                started_at=time.time() - 43_200,
                dataset_id="local-dataset",
                stream_epoch="epoch-old",
                release_id="release-test",
                release_sha256="a" * 64,
                agent_instance_id="agent-old",
                release_token="token-token-token-token",
                prepared=True,
            ),
        )
    )
    await controller.start()
    unchecked = controller.status()
    assert unchecked["job_state"] is None
    assert unchecked["compute_node"] is None
    assert unchecked["backend_runtime_seconds"] == 0
    assert unchecked["remaining_walltime_seconds"] is None
    await controller.connect()

    for _ in range(1000):
        status = controller.status()
        if status["job_state"] == "PENDING":
            break
        await asyncio.sleep(0.001)
    else:
        raise AssertionError("controller did not expose the pending Job state")

    assert status["job_reason"] == "Nodes required for job are DOWN or DRAINED"
    assert status["compute_node"] is None
    assert status["backend_runtime_seconds"] == 0
    assert status["remaining_walltime_seconds"] is None
    assert "DOWN or DRAINED" in str(status["health_reason"])
    await controller.cancel_operation()
    await controller.close()


async def prepare_failed_allocation(
    tmp_path: Path,
    *,
    backend: FakeLifecycleBackend | None = None,
) -> tuple[ClusterLifecycleController, FakeLifecycleBackend, FakeTransport, list[str]]:
    controller, selected, transport, events = make_controller(tmp_path, backend=backend)
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "online")
    await controller.disconnect()
    assert controller.document is not None and controller.document.allocation is not None
    controller.document.allocation.successor_job_id = "9002"
    controller.repository.save(controller.document)
    selected.active["9001"] = AgentDiscovery(
        job_id="9001", job_name="slurm-dashboard-local-agent", profile="slurm-dashboard-local",
        state="PENDING", node="", reason="launch failed requeued held",
    )
    return controller, selected, transport, events


@pytest.mark.parametrize("reason", [
    "launch failed requeued held", "launch_failed_requeued_held", "JobHeldAdmin",
    "JobHeldUser", "JobHoldMaxRequeue", "JobLaunchFailure", "DependencyNeverSatisfied",
])
def test_failed_pending_reasons_are_not_ordinary_queue_waiting(reason: str) -> None:
    assert _job_is_blocked("PENDING", reason)
    assert not _job_is_blocked("RUNNING", reason)


@pytest.mark.parametrize("reason", ["Resources", "Priority", "Dependency", "BeginTime"])
def test_ordinary_pending_reasons_remain_waitable(reason: str) -> None:
    assert not _job_is_blocked("PENDING", reason)


@pytest.mark.asyncio
async def test_held_reconnect_fails_promptly_and_exposes_recovery(tmp_path: Path) -> None:
    controller, backend, _, _ = await prepare_failed_allocation(tmp_path)
    controller.operation_timeout_seconds = 600
    await controller.connect()
    status = await wait_for_phase(controller, "failed")
    assert status["job_blocked"] is True
    assert status["diagnostics"]["state"] == "blocked"
    assert status["diagnostics"]["scheduler_reachable"] is True
    assert status["operation"] is None
    assert "force-stop" in status["allowed_commands"]
    assert "check" in status["allowed_commands"]
    assert status["successor_job_id"] is None
    assert status["handoff"]["expected_at"] is None
    assert backend.canceled == []
    assert len(backend.submit_commands) == 1
    await controller.close()


@pytest.mark.asyncio
async def test_watchdog_records_blocked_diagnostic_and_reconnect_clears_it(tmp_path: Path) -> None:
    controller, backend, transport, _ = await prepare_failed_allocation(tmp_path)
    assert controller.document is not None
    controller.document.restore_tunnel_on_startup = True
    transport.health_failures_remaining = 1
    await controller._run_recovery_check()
    status = controller.status()
    assert status["state"] == "failed"
    assert status["diagnostics"]["state"] == "blocked"
    assert status["diagnostics"]["agent_healthy"] is False
    assert backend.canceled == []

    backend.active["9001"] = AgentDiscovery(
        job_id="9001", job_name="slurm-dashboard-local-agent", profile="slurm-dashboard-local",
        state="RUNNING", node="svc01",
    )
    await controller.connect()
    status = await wait_for_phase(controller, "online")
    assert status["diagnostics"]["state"] == "healthy"
    assert status["diagnostics"]["agent_healthy"] is True
    assert len(backend.submit_commands) == 1
    await controller.close()


@pytest.mark.asyncio
async def test_check_held_job_reconciles_successor_without_job_mutations(tmp_path: Path) -> None:
    controller, backend, transport, _ = await prepare_failed_allocation(tmp_path)
    assert controller.status()["handoff"]["state"] == "unverified"
    await controller.check_backend()
    status = await wait_for_phase(controller, "failed")
    assert status["diagnostics"]["state"] == "blocked"
    assert status["diagnostics"]["scheduler_reachable"] is True
    assert status["successor_job_id"] is None
    assert status["backend_runtime_seconds"] == 0
    assert status["handoff"]["expected_in_seconds"] is None
    assert controller.repository.load(controller.defaults).allocation.successor_job_id is None
    assert backend.canceled == []
    assert transport.shutdowns == 0
    await controller.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("job_present", [True, False])
async def test_unavailable_agent_remains_force_stoppable(tmp_path: Path, job_present: bool) -> None:
    controller, backend, transport, _ = await prepare_failed_allocation(tmp_path)
    controller.operation_timeout_seconds = 0.02
    if job_present:
        backend.active["9001"] = AgentDiscovery(
            job_id="9001", job_name="slurm-dashboard-local-agent", profile="slurm-dashboard-local",
            state="RUNNING", node="svc01",
        )
    else:
        del backend.active["9001"]
    transport.health_failures_remaining = 10000
    await controller.check_backend()
    status = await wait_for_phase(controller, "failed")
    assert status["diagnostics"]["state"] == ("unreachable" if job_present else "unknown")
    assert status["diagnostics"]["scheduler_reachable"] is True
    assert status["job_id"] == "9001"
    assert "force-stop" in status["allowed_commands"]
    await controller.force_stop_backend("9001")
    status = await wait_for_phase(controller, "offline")
    assert status["job_id"] is None
    assert backend.canceled == (["9001"] if job_present else [])
    assert transport.shutdowns == 0
    await controller.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["stalled", "late_success", "retry_sleep"])
async def test_agent_probe_total_timeout_covers_request_and_retry_sleep(
    tmp_path: Path, mode: str,
) -> None:
    canceled = asyncio.Event()

    class UnavailableTransport(FakeTransport):
        async def health_payload(self) -> JsonObject:
            if mode == "retry_sleep":
                raise ConnectionError("Agent unavailable")
            try:
                if mode == "late_success":
                    await asyncio.sleep(0.3)
                    return {"state": "ready"}
                await asyncio.Event().wait()
            finally:
                canceled.set()
            raise AssertionError("unreachable")

    controller, _, _, _ = make_controller(tmp_path, transport=UnavailableTransport("9001"))
    controller.operation_timeout_seconds = 0.05
    controller.health_interval_seconds = 10.0
    try:
        # The outer guard distinguishes our probe deadline from the test deadline.
        async with asyncio.timeout(0.75) as guard:
            with pytest.raises(TimeoutError, match=r"Agent health probe exceeded 0\.05s") as error:
                await controller._probe_agent()
        assert not guard.expired()
        assert canceled.is_set() == (mode != "retry_sleep")
        if mode == "retry_sleep":
            assert "Agent unavailable" in str(error.value)
    finally:
        await controller.close()


@pytest.mark.asyncio
async def test_agent_probe_external_cancellation_is_not_retried(tmp_path: Path) -> None:
    entered = asyncio.Event()
    canceled = asyncio.Event()
    calls = 0

    class WaitingTransport(FakeTransport):
        async def health_payload(self) -> JsonObject:
            nonlocal calls
            calls += 1
            entered.set()
            try:
                await asyncio.Event().wait()
            finally:
                canceled.set()
            raise AssertionError("unreachable")

    controller, _, _, _ = make_controller(tmp_path, transport=WaitingTransport("9001"))
    task = asyncio.create_task(controller._probe_agent())
    try:
        await asyncio.wait_for(entered.wait(), timeout=1.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=1.0)
        assert canceled.is_set()
        assert calls == 1
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await controller.close()


@pytest.mark.asyncio
async def test_check_adopts_running_successor_instead_of_submitting_duplicate(
    tmp_path: Path,
) -> None:
    controller, backend, transport, _ = await prepare_failed_allocation(tmp_path)
    del backend.active["9001"]
    backend.active["9002"] = AgentDiscovery(
        job_id="9002", job_name="slurm-dashboard-local-agent", profile="slurm-dashboard-local",
        state="RUNNING", node="svc01",
    )
    transport.job_id = "9002"
    await controller.check_backend()
    status = await wait_for_phase(controller, "online")
    assert status["job_id"] == "9002"
    assert status["handoff"]["previous_job_id"] == "9001"
    assert status["diagnostics"]["state"] == "healthy"
    assert len(backend.submit_commands) == 1
    assert backend.canceled == []
    await controller.close()


@pytest.mark.asyncio
async def test_force_stop_held_backend_without_agent_then_launch_new_epoch(tmp_path: Path) -> None:
    controller, backend, transport, _ = await prepare_failed_allocation(tmp_path)
    assert controller.document is not None
    dataset = controller.document.dataset_id
    old_epoch = controller.document.allocation.stream_epoch
    controller.bind_durable_cursor_provider(lambda _dataset: Cursor(
        dataset_id=dataset, stream_epoch=old_epoch, sequence=123,
    ))
    transport.health_failures_remaining = 10000
    accepted = await controller.force_stop_backend("9001")
    assert accepted["operation"]["kind"] == "force_stop"
    with pytest.raises(LifecycleBusyError):
        await controller.force_stop_backend("9001")
    with pytest.raises(LifecycleConflictError):
        await controller.cancel_operation()
    status = await wait_for_phase(controller, "offline")
    assert status["job_id"] is None
    assert status["operation"] is None
    assert status["last_forced_stop"]["completed_at"] is not None
    assert status["last_forced_stop"]["unsynced_data_may_be_lost"]
    assert backend.canceled == ["9001"]
    assert transport.shutdowns == 0
    assert "connect" in status["allowed_commands"]
    backend.submitted_job_id = "9003"
    transport.job_id = "9003"
    transport.health_failures_remaining = 0
    await controller.connect(LifecyclePreferences(
        node="batch01", partition="batchlow", walltime="2-23:50:00",
    ))
    await wait_for_phase(controller, "online")
    assert controller.document.dataset_id == dataset
    assert controller.document.allocation.stream_epoch != old_epoch
    assert backend.staged_jobs[-1].predecessor_stream_epoch == old_epoch
    assert backend.staged_jobs[-1].predecessor_sequence == 123
    assert controller.status()["compute_node"] == "batch01"
    await controller.close()


@pytest.mark.asyncio
async def test_force_stop_current_before_running_successor(tmp_path: Path) -> None:
    controller, backend, _, _ = await prepare_failed_allocation(tmp_path)
    backend.active["9002"] = AgentDiscovery(
        job_id="9002", job_name="slurm-dashboard-local-agent", profile="slurm-dashboard-local",
        state="RUNNING", node="svc01",
    )
    await controller.force_stop_backend("9001")
    await wait_for_phase(controller, "offline")
    assert backend.canceled == ["9001", "9002"]
    await controller.close()


@pytest.mark.asyncio
async def test_query_failure_cannot_discard_or_cancel_backend_identity(tmp_path: Path) -> None:
    class FailedQuery(FakeLifecycleBackend):
        fail = False

        async def discover(self, command: tuple[str, ...]) -> str:
            if self.fail:
                raise ConnectionError("SSH is unavailable")
            return await super().discover(command)

    backend = FailedQuery()
    controller, _, _, _ = await prepare_failed_allocation(tmp_path, backend=backend)
    backend.fail = True
    await controller.check_backend()
    checked = await wait_for_phase(controller, "failed")
    assert checked["diagnostics"]["state"] == "unknown"
    assert checked["job_id"] == "9001"
    assert checked["successor_job_id"] == "9002"
    await controller.force_stop_backend("9001")
    failed = await wait_for_phase(controller, "failed")
    assert failed["operation"] is None
    assert failed["job_id"] == "9001"
    assert backend.canceled == []
    assert not controller.repository.load(controller.defaults).restore_tunnel_on_startup
    with pytest.raises(LifecycleConflictError):
        await controller.connect()
    await controller.close()
    restarted, _, _, _ = make_controller(tmp_path, backend=backend)
    await restarted.start()
    assert restarted.status()["allowed_commands"] == ["check", "force-stop"]
    backend.fail = False
    await restarted.force_stop_backend("9001")
    await wait_for_phase(restarted, "offline")
    await restarted.close()


@pytest.mark.asyncio
async def test_cancellation_must_be_confirmed_before_new_launch(tmp_path: Path) -> None:
    class DelayedCancel(FakeLifecycleBackend):
        async def cancel(self, job_id: str) -> str:
            self.canceled.append(job_id)
            return ""

    controller, backend, _, _ = await prepare_failed_allocation(tmp_path, backend=DelayedCancel())
    await controller.force_stop_backend("9001")
    failed = await wait_for_phase(controller, "failed")
    assert failed["job_id"] == "9001"
    assert failed["last_forced_stop"]["completed_at"] is None
    with pytest.raises(LifecycleConflictError):
        await controller.connect()
    backend.active.clear()
    await controller.force_stop_backend("9001")
    await wait_for_phase(controller, "offline")
    assert backend.canceled == ["9001"]
    await controller.close()


@pytest.mark.asyncio
async def test_foreign_successor_blocks_force_stop_before_any_cancel(tmp_path: Path) -> None:
    controller, backend, _, _ = await prepare_failed_allocation(tmp_path)
    backend.active["9002"] = AgentDiscovery(
        job_id="9002", job_name="other-app", profile="other-profile", state="PENDING", node="",
    )
    await controller.force_stop_backend("9001")
    failed = await wait_for_phase(controller, "failed")
    assert failed["job_id"] == "9001"
    assert backend.canceled == []
    await controller.close()


@pytest.mark.asyncio
async def test_force_stop_can_interrupt_plain_pending_wait(tmp_path: Path) -> None:
    controller, backend, _, _ = await prepare_failed_allocation(tmp_path)
    backend.active["9001"] = AgentDiscovery(
        job_id="9001", job_name="slurm-dashboard-local-agent", profile="slurm-dashboard-local",
        state="PENDING", node="", reason="Resources",
    )
    await controller.connect()
    for _ in range(100):
        if "force-stop" in controller.status()["allowed_commands"]:
            break
        await asyncio.sleep(0.001)
    await controller.force_stop_backend("9001")
    await wait_for_phase(controller, "offline")
    assert backend.canceled == ["9001"]
    await controller.close()


@pytest.mark.asyncio
async def test_check_healthy_backend_does_not_rebuild_healthy_tunnel(tmp_path: Path) -> None:
    controller, backend, transport, _ = make_controller(tmp_path)
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "online")
    activations = transport.activations
    await controller.check_backend()
    status = await wait_for_phase(controller, "online")
    assert status["diagnostics"]["state"] == "healthy"
    assert transport.activations == activations
    assert len(backend.submit_commands) == 1
    assert backend.canceled == []
    await controller.close()


@pytest.mark.asyncio
async def test_normal_stop_failure_clears_operation_and_allows_force_retry(tmp_path: Path) -> None:
    class FailedCancel(FakeLifecycleBackend):
        async def cancel(self, job_id: str) -> str:
            raise ConnectionError("lost cancellation response")

    controller, _, _, _ = await prepare_failed_allocation(tmp_path, backend=FailedCancel())
    with pytest.raises(LifecycleError):
        await controller.stop_backend("9001")
    status = controller.status()
    assert status["operation"] is None
    assert status["job_id"] == "9001"
    assert "force-stop" in status["allowed_commands"]
    await controller.close()


@pytest.mark.asyncio
async def test_watchdog_replaces_long_pending_unavailable_node_on_scheduler_selected_node(
    tmp_path: Path,
) -> None:
    backend = FakeLifecycleBackend()
    backend.active["8000"] = AgentDiscovery(
        job_id="8000",
        job_name="slurm-dashboard-local-agent",
        profile="slurm-dashboard-local",
        state="PENDING",
        node="",
        reason="Nodes required for job are DOWN or DRAINED",
    )
    backend.capacity_output = "\n".join(
        (
            "servicelow|svc01|completing|0/192/0/192|700000|750000",
            "servicelow|n99|idle|0/192/0/192|700000|750000",
            "cpuhigh|cpu03|mixed|180/12/0/192|32000|750000",
            "cpuhigh|cpu04|mixed|180/12/0/192|70000|750000",
            "batchlow|batch03|idle|0/48/0/48|170000|180000",
            "debuglow|debug02|mixed|2/254/0/256|600000|700000",
            "accelerated|accel01|idle|0/48/0/48|900000|1000000",
        )
    )
    transport = FakeTransport("9001")
    transport.health_failures_remaining = 1
    controller, _, _, data_plane = make_controller(
        tmp_path,
        backend=backend,
        transport=transport,
    )
    controller.repository.save(
        LifecycleDocument(
            dataset_id="local-dataset",
            preferences=LifecyclePreferences(),
            allocation=LifecycleAllocation(
                job_id="8000",
                node="svc01",
                submitted_at=time.time() - 3600,
                started_at=time.time() - 1800,
                dataset_id="local-dataset",
                stream_epoch="epoch-old",
                release_id="release-test",
                release_sha256="a" * 64,
                agent_instance_id="agent-old",
                release_token="token-token-token-token",
                prepared=True,
            ),
        )
    )

    await controller.start()
    await controller._run_recovery_check()
    status = await wait_for_phase(controller, "online")

    assert backend.canceled == ["8000"]
    assert status["job_id"] == "9001"
    assert status["preferences"]["partition"] == "cpuhigh"
    assert status["preferences"]["node"] == "cpu04"
    assert "--partition=cpuhigh" in backend.submit_commands[-1]
    assert "--nodelist=cpu04" in backend.submit_commands[-1]
    assert data_plane == ["start"]
    await controller.close()


@pytest.mark.asyncio
async def test_watchdog_preserves_pending_job_when_no_recovery_node_has_capacity(
    tmp_path: Path,
) -> None:
    backend = FakeLifecycleBackend()
    backend.active["8000"] = AgentDiscovery(
        job_id="8000",
        job_name="slurm-dashboard-local-agent",
        profile="slurm-dashboard-local",
        state="PENDING",
        node="",
        reason="Nodes required for job are DOWN or DRAINED",
    )
    backend.capacity_output = "\n".join(
        (
            "servicelow|svc01|completing|0/192/0/192|700000|750000",
            "cpuhigh|cpu04|mixed|180/12/0/192|65000|750000",
            "batchlow|batch03|idle|0/48/0/48|17000|180000",
            "debuglow|debug02|mixed|2/254/0/256|7000|700000",
            "accelerated|accel01|idle|0/48/0/48|900000|1000000",
        )
    )
    transport = FakeTransport("8000")
    transport.health_failures_remaining = 1
    controller, _, _, _ = make_controller(tmp_path, backend=backend, transport=transport)
    controller.repository.save(
        LifecycleDocument(
            dataset_id="local-dataset",
            preferences=LifecyclePreferences(),
            allocation=LifecycleAllocation(
                job_id="8000",
                node="svc01",
                submitted_at=time.time() - 3600,
                started_at=time.time() - 1800,
                dataset_id="local-dataset",
                stream_epoch="epoch-old",
                release_id="release-test",
                release_sha256="a" * 64,
                agent_instance_id="agent-old",
                release_token="token-token-token-token",
                prepared=True,
            ),
        )
    )

    await controller.start()
    await controller._run_recovery_check()
    for _ in range(1000):
        if controller._task is None:
            break
        await asyncio.sleep(0.001)

    status = controller.status()
    assert status["state"] == "degraded"
    assert status["job_id"] == "8000"
    assert "64 GiB" in str(status["health_reason"])
    assert backend.canceled == []
    assert backend.submit_commands == []
    await controller.close()


@pytest.mark.asyncio
async def test_watchdog_rechecks_exact_job_before_canceling_replacement(
    tmp_path: Path,
) -> None:
    class RecoveringBeforeCancelBackend(FakeLifecycleBackend):
        known_queries = 0

        async def discover(self, command: tuple[str, ...]) -> str:
            if "--jobs=8000" in command:
                self.known_queries += 1
                if self.known_queries == 3:
                    self.active["8000"] = AgentDiscovery(
                        job_id="8000",
                        job_name="slurm-dashboard-local-agent",
                        profile="slurm-dashboard-local",
                        state="RUNNING",
                        node="svc01",
                    )
            return await super().discover(command)

    backend = RecoveringBeforeCancelBackend()
    backend.active["8000"] = AgentDiscovery(
        job_id="8000",
        job_name="slurm-dashboard-local-agent",
        profile="slurm-dashboard-local",
        state="PENDING",
        node="",
        reason="Nodes required for job are DOWN or DRAINED",
    )
    backend.capacity_output = "cpuhigh|cpu04|mixed|180/12/0/192|70000|750000"
    transport = FakeTransport("8000")
    transport.health_failures_remaining = 1
    controller, _, _, _ = make_controller(
        tmp_path,
        backend=backend,
        transport=transport,
    )
    controller.repository.save(
        LifecycleDocument(
            dataset_id="local-dataset",
            preferences=LifecyclePreferences(),
            allocation=LifecycleAllocation(
                job_id="8000",
                node="svc01",
                submitted_at=time.time() - 3600,
                started_at=time.time() - 1800,
                dataset_id="local-dataset",
                stream_epoch="epoch-old",
                release_id="release-test",
                release_sha256="a" * 64,
                agent_instance_id="agent-old",
                release_token="token-token-token-token",
                prepared=True,
            ),
        )
    )

    await controller.start()
    await controller._run_recovery_check()
    status = await wait_for_phase(controller, "online")

    assert status["job_id"] == "8000"
    assert backend.known_queries == 3
    assert backend.canceled == []
    assert backend.submit_commands == []
    await controller.close()


@pytest.mark.asyncio
async def test_connect_preserves_completing_exact_job_without_replacement(tmp_path: Path) -> None:
    backend = FakeLifecycleBackend()
    backend.active["8000"] = AgentDiscovery(
        job_id="8000",
        job_name="slurm-dashboard-local-agent",
        profile="slurm-dashboard-local",
        state="COMPLETING",
        node="svc01",
        reason="Completing",
    )
    controller, _, transport, _ = make_controller(tmp_path, backend=backend)
    controller.repository.save(
        LifecycleDocument(
            dataset_id="local-dataset",
            preferences=LifecyclePreferences(),
            restore_tunnel_on_startup=False,
            allocation=LifecycleAllocation(
                job_id="8000",
                node="svc01",
                submitted_at=time.time() - 3600,
                started_at=time.time() - 1800,
                dataset_id="local-dataset",
                stream_epoch="epoch-old",
                release_id="release-test",
                release_sha256="a" * 64,
                agent_instance_id="agent-old",
                release_token="token-token-token-token",
                prepared=True,
            ),
        )
    )

    await controller.start()
    await controller.connect()
    for _ in range(1000):
        if controller._task is None:
            break
        await asyncio.sleep(0.001)

    status = controller.status()
    assert status["state"] == "degraded"
    assert status["job_id"] == "8000"
    assert status["job_state"] == "COMPLETING"
    assert transport.activations == 0
    assert backend.canceled == []
    assert backend.submit_commands == []
    await controller.close()


@pytest.mark.asyncio
async def test_stop_backend_verifies_and_cancels_only_known_job(tmp_path: Path) -> None:
    controller, backend, transport, _ = make_controller(tmp_path)
    await controller.start()
    await controller.connect()
    await wait_for_phase(controller, "online")

    stopped = await controller.stop_backend("9001")

    assert stopped["state"] == "offline"
    assert stopped["job_id"] is None
    assert stopped["job_state"] is None
    assert backend.canceled == ["9001"]
    assert transport.shutdowns == 1
    await controller.close()


@pytest.mark.asyncio
async def test_cancel_operation_cleans_up_just_submitted_pending_job(tmp_path: Path) -> None:
    backend = FakeLifecycleBackend(submitted_state="PENDING")
    controller, backend, _, _ = make_controller(tmp_path, backend=backend)
    await controller.start()
    await controller.connect()

    for _ in range(1000):
        if controller.status()["job_id"] == "9001":
            break
        await asyncio.sleep(0.001)
    canceled = await controller.cancel_operation()

    assert canceled["state"] == "offline"
    assert canceled["job_id"] is None
    assert canceled["job_state"] is None
    assert backend.canceled == ["9001"]
    await controller.close()


@pytest.mark.asyncio
async def test_running_transition_replaces_stale_priority_message(tmp_path: Path) -> None:
    controller, backend, _, _ = make_controller(tmp_path)
    await controller.start()
    backend.active["9001"] = AgentDiscovery(
        "9001", controller.job_name, controller.profile, "PENDING", "", "Priority",
    )
    waiter = asyncio.create_task(controller._wait_for_running("9001"))
    try:
        deadline = time.monotonic() + 1
        while "Priority" not in controller.health_reason:
            assert time.monotonic() < deadline
            await asyncio.sleep(0.001)
        backend.active["9001"] = AgentDiscovery(
            "9001", controller.job_name, controller.profile, "RUNNING", "svc01",
        )
        await waiter
        assert "Priority" not in controller.health_reason
        assert "svc01" in controller.health_reason
        assert controller.status()["job_reason"] == ""
        assert controller.status()["scheduler_checked_at"] is not None
    finally:
        if not waiter.done():
            waiter.cancel()
        await controller.close()


@pytest.mark.asyncio
async def test_reattaching_unprepared_running_job_reports_deployment(tmp_path: Path) -> None:
    controller, backend, _, _ = make_controller(tmp_path)
    await controller.start()
    entered = asyncio.Event()
    release = asyncio.Event()
    try:
        await controller.connect()
        await wait_for_phase(controller, "online")
        await controller.disconnect()
        allocation = controller._require_document().allocation
        allocation.prepared = False
        controller.repository.save(controller._require_document())

        async def prepare(job: AgentJobConfig, discovery: AgentDiscovery) -> None:
            entered.set()
            await release.wait()

        backend.prepare_release = prepare
        controller.health_reason = "Agent Job is pending in Slurm: Priority"
        await controller.connect()
        await asyncio.wait_for(entered.wait(), timeout=1)
        status = controller.status()
        assert status["state"] == "provisioning"
        assert status["job_state"] == "RUNNING"
        assert "Priority" not in status["health_reason"]
        assert "svc01" in status["health_reason"]
        assert len(backend.submit_commands) == 1
        release.set()
        await wait_for_phase(controller, "online")
    finally:
        release.set()
        await controller.close()


@pytest.mark.asyncio
async def test_cancel_retains_allocation_until_scheduler_confirms_exit(tmp_path: Path) -> None:
    class DelayedCancelBackend(FakeLifecycleBackend):
        async def cancel(self, job_id: str) -> str:
            self.canceled.append(job_id)
            return ""

    backend = DelayedCancelBackend(submitted_state="PENDING")
    controller, _, _, _ = make_controller(tmp_path, backend=backend)
    await controller.start()
    try:
        await controller.connect()
        while controller.status()["job_id"] is None:
            await asyncio.sleep(0.001)
        status = await controller.cancel_operation()
        assert status["state"] == "failed"
        assert status["job_id"] == "9001"
        assert controller.repository.load(LifecyclePreferences()).allocation.job_id == "9001"
    finally:
        await controller.close()


@pytest.mark.asyncio
async def test_stranded_successor_reports_failure_without_losing_job_identity(
    tmp_path: Path,
) -> None:
    controller, backend, transport, _ = make_controller(tmp_path)
    await controller.start()
    try:
        await controller.connect()
        await wait_for_phase(controller, "online")
        allocation = controller._require_document().allocation
        allocation.successor_job_id = "9002"
        backend.active.pop("9001")
        backend.active["9002"] = AgentDiscovery(
            "9002", controller.job_name, controller.profile, "PENDING", "", "Dependency",
        )
        transport.health_failures_remaining = 100
        allocation.successor_pending_since = time.time() - controller.failover_after_seconds - 1
        controller.repository.save(controller._require_document())
        restored = controller.repository.load(LifecyclePreferences()).allocation
        assert restored.successor_pending_since == allocation.successor_pending_since
        await controller._run_recovery_check()
        status = controller.status()
        assert status["state"] == "failed"
        assert status["successor_job_id"] == "9002"
        assert status["diagnostics"]["state"] == "blocked"
        assert "9002" in status["health_reason"]
        assert backend.canceled == []
        assert len(backend.submit_commands) == 1
    finally:
        await controller.close()


def accounting_line(
    job_id: str,
    comment: str,
    *,
    state: str,
    exit_code: str = "0:0",
    start: str = "2026-11-30T12:00:00",
    reason: str = "Dependency",
    cpus: int = 1,
    node: str = "svc01",
) -> str:
    return "|".join(
        (
            job_id,
            "slurm-dashboard-local-agent",
            "servicelow",
            state,
            exit_code,
            start,
            "2026-11-30T12:00:02",
            reason,
            comment,
            str(cpus),
            node,
        )
    )


async def prepare_rollover(
    tmp_path: Path,
    *,
    reason: str | None = None,
    old_release: bool = False,
    known_successor: bool = True,
    waited: bool = True,
    backend: FakeLifecycleBackend | None = None,
) -> tuple[ClusterLifecycleController, FakeLifecycleBackend, FakeTransport]:
    transport = FakeTransport("9001")
    transport.health_failures_remaining = 1
    controller, backend, _, _ = make_controller(tmp_path, backend=backend, transport=transport)
    backend.accounting["8000"] = accounting_line(
        "8000",
        controller.profile + "@submit-original",
        state="TIMEOUT",
    )
    if reason is not None:
        backend.active["8001"] = AgentDiscovery(
            "8001",
            controller.job_name,
            f"{controller.profile}@{renewal_submission_token('8000')}",
            "PENDING",
            "",
            reason,
        )
    controller.repository.save(
        LifecycleDocument(
            dataset_id="local-dataset",
            preferences=LifecyclePreferences(),
            allocation=LifecycleAllocation(
                job_id="8000",
                node="svc01",
                submitted_at=time.time() - 3600,
                connected_at=time.time() - 3000,
                dataset_id="local-dataset",
                stream_epoch="epoch-old",
                release_id="legacy-agent-v1" if old_release else "release-test",
                release_sha256=("b" if old_release else "a") * 64,
                agent_instance_id="agent-old",
                release_token="token-token-token-token",
                prepared=True,
                successor_job_id="8001" if known_successor else None,
                successor_pending_since=(
                    time.time() - controller.failover_after_seconds - 1 if waited else None
                ),
                submission_token="submit-original",
            ),
        )
    )
    await controller.start()
    return controller, backend, transport


@pytest.mark.asyncio
@pytest.mark.parametrize("waited,node_state", [(True, "mixed"), (False, "down*")])
async def test_rollover_resource_exhaustion_retires_pending_successor_and_uses_priority(
    tmp_path: Path,
    waited: bool,
    node_state: str,
) -> None:
    controller, backend, _ = await prepare_rollover(tmp_path, reason="Resources", waited=waited)
    backend.capacity_output = "\n".join(
        (
            f"servicelow|svc01|{node_state}|188/4/0/192|1000|750000",
            "servicelow|n99|idle|0/192/0/192|750000|750000",
            "cpuhigh|cpu04|mixed|180/12/0/192|70000|750000",
            "batchlow|batch03|idle|0/48/0/48|170000|180000",
            "debuglow|debug02|mixed|2/254/0/256|600000|700000",
        )
    )
    try:
        await controller._run_recovery_check()
        status = await wait_for_phase(controller, "online")
        assert backend.held == backend.canceled == ["8001"]
        assert len(backend.submit_commands) == 1
        assert "--partition=cpuhigh" in backend.submit_commands[0]
        assert "--nodelist=cpu04" in backend.submit_commands[0]
        assert status["preferences"]["partition"] == "cpuhigh"
        assert "servicelow" in status["diagnostics"]["detail"]
        assert "cpuhigh/cpu04" in status["diagnostics"]["detail"]
    finally:
        await controller.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["Priority", "Dependency", "JobHeldUser", "JobHeldAdmin"])
async def test_rollover_does_not_retire_pending_successor_for_other_reasons(
    tmp_path: Path,
    reason: str,
) -> None:
    controller, backend, _ = await prepare_rollover(tmp_path, reason=reason)
    backend.capacity_output = (
        "servicelow|svc01|down*|0/0/192/192|N/A|750000\ncpuhigh|cpu04|idle|0/192/0/192|70000|750000"
    )
    try:
        await controller._run_recovery_check()
        status = controller.status()
        assert status["successor_job_id"] == "8001"
        assert reason in status["diagnostics"]["detail"]
        assert not any(command[0] == "sinfo" for command in backend.discover_commands)
        assert not backend.held and not backend.canceled and not backend.submit_commands
    finally:
        await controller.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("selected", "alternate", "waited", "predecessor"),
    [
        ("idle", True, True, True),
        ("mixed", True, False, True),
        ("mixed", False, True, True),
        ("unknown", True, True, True),
        ("down", True, True, False),
    ],
)
async def test_rollover_retains_resource_wait_when_failover_is_unproven(
    tmp_path: Path,
    selected: str,
    alternate: bool,
    waited: bool,
    predecessor: bool,
) -> None:
    controller, backend, _ = await prepare_rollover(tmp_path, reason="Resources", waited=waited)
    free_memory = "750000" if selected == "idle" else "1000"
    backend.capacity_output = f"servicelow|svc01|{selected}|0/192/0/192|{free_memory}|750000"
    if alternate:
        backend.capacity_output += "\ncpuhigh|cpu04|idle|0/192/0/192|750000|750000"
    if not predecessor:
        backend.accounting.clear()
    try:
        await controller._run_recovery_check()
        assert controller.status()["successor_job_id"] == "8001"
        assert not backend.held and not backend.canceled and not backend.submit_commands
    finally:
        await controller.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("evidence", ["launch", "missing", "foreign", "duplicate"])
async def test_rollover_diagnoses_missing_successor_from_exact_accounting_only(
    tmp_path: Path,
    evidence: str,
) -> None:
    controller, backend, _ = await prepare_rollover(tmp_path)
    comment = f"{controller.profile}@{renewal_submission_token('8000')}"
    if evidence != "missing":
        line = accounting_line(
            "8001",
            comment if evidence != "foreign" else "other",
            state="FAILED",
            exit_code="70:0",
            reason="Dependency",
        )
        backend.accounting["8001"] = f"{line}\n{line}" if evidence == "duplicate" else line
    try:
        await controller._run_recovery_check()
        status = controller.status()
        assert status["successor_job_id"] == "8001"
        if evidence == "launch":
            assert "70:0" in status["diagnostics"]["detail"]
            assert status["handoff"]["successor_job_state"] == "FAILED"
        else:
            assert status["diagnostics"]["state"] == "unknown"
        assert any(
            command[0] == "sacct" and "--jobs=8001" in command
            for command in backend.discover_commands
        )
        assert not any(command[0] == "sinfo" for command in backend.discover_commands)
        assert not backend.held and not backend.canceled and not backend.submit_commands
    finally:
        await controller.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("known_successor", [True, False])
async def test_expired_legacy_release_starts_patched_bundle_on_same_partition(
    tmp_path: Path,
    known_successor: bool,
) -> None:
    controller, backend, _ = await prepare_rollover(
        tmp_path,
        old_release=True,
        known_successor=known_successor,
    )
    backend.capacity_output = "servicelow|svc01|idle|0/192/0/192|700000|750000"
    if known_successor:
        backend.accounting["8001"] = accounting_line(
            "8001",
            f"{controller.profile}@{renewal_submission_token('8000')}",
            state="FAILED",
            exit_code="70:0",
        )
    try:
        await controller._run_recovery_check()
        status = await wait_for_phase(controller, "online")
        assert "TIMEOUT" in status["diagnostics"]["detail"]
        assert status["release_id"] == "release-test"
        assert len(backend.submit_commands) == 1
        assert "--partition=servicelow" in backend.submit_commands[0]
        assert not backend.held and not backend.canceled
    finally:
        await controller.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("known_successor", [True, False])
async def test_rollover_adopts_running_successor_without_submitting_replacement(
    tmp_path: Path,
    known_successor: bool,
) -> None:
    controller, backend, transport = await prepare_rollover(
        tmp_path,
        reason="Resources",
        known_successor=known_successor,
    )
    backend.active["8001"] = replace(backend.active["8001"], state="RUNNING", node="svc01", reason="")
    transport.job_id = "8001"
    try:
        await controller._run_recovery_check()
        status = controller.status()
        assert status["state"] == "online"
        assert status["job_id"] == "8001"
        assert status["handoff"]["previous_job_id"] == "8000"
        assert not backend.held and not backend.canceled and not backend.submit_commands
    finally:
        await controller.close()


@pytest.mark.asyncio
async def test_rollover_resumes_fenced_cancellation_after_host_restart(tmp_path: Path) -> None:
    controller, backend, _ = await prepare_rollover(tmp_path, reason="Resources")
    backend.capacity_output = (
        "servicelow|svc01|mixed|188/4/0/192|1000|750000\ncpuhigh|cpu04|idle|0/192/0/192|70000|750000"
    )
    backend.record_cancellation = False
    try:
        await controller._run_recovery_check()
        assert controller.status()["diagnostics"]["state"] == "unknown"
        assert backend.canceled == ["8001"]
        assert not backend.submit_commands
        document = controller.repository.load(controller.defaults)
        assert document.allocation is not None and document.allocation.successor_hold is not None
        hold = document.allocation.successor_hold
        assert hold.cancel_requested
    finally:
        await controller.close()

    backend.accounting["8001"] = accounting_line(
        "8001",
        f"{controller.profile}@{hold.token}",
        state="CANCELLED by 1001",
        start="None",
        cpus=0,
        node="None assigned",
    )
    transport = FakeTransport("9001")
    transport.health_failures_remaining = 1
    restarted, _, _, _ = make_controller(tmp_path, backend=backend, transport=transport)
    await restarted.start()
    try:
        await restarted._run_recovery_check()
        await wait_for_phase(restarted, "online")
        assert len(backend.submit_commands) == 1
        assert backend.canceled == ["8001"]
        assert "--partition=cpuhigh" in backend.submit_commands[0]
    finally:
        await restarted.close()


@pytest.mark.asyncio
async def test_rollover_adopts_successor_that_starts_when_host_fences_it(tmp_path: Path) -> None:
    class StartsDuringHold(FakeLifecycleBackend):
        async def mark_rollover_hold(self, job_id: str, comment: str) -> None:
            await super().mark_rollover_hold(job_id, comment)
            self.active[job_id] = replace(self.active[job_id], state="RUNNING", node="svc01")

    backend = StartsDuringHold()
    controller, _, transport = await prepare_rollover(tmp_path, reason="Resources", backend=backend)
    transport.job_id = "8001"
    backend.capacity_output = (
        "servicelow|svc01|mixed|188/4/0/192|1000|750000\ncpuhigh|cpu04|idle|0/192/0/192|70000|750000"
    )
    try:
        await controller._run_recovery_check()
        status = controller.status()
        assert status["state"] == "online" and status["job_id"] == "8001"
        assert backend.held == backend.released == ["8001"]
        assert not backend.canceled and not backend.submit_commands
    finally:
        await controller.close()


@pytest.mark.asyncio
async def test_deferred_upgrade_waits_for_old_job_then_adopts_one_new_release(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    class DeferredBackend(FakeLifecycleBackend):
        def __init__(self) -> None:
            super().__init__()
            self.deferred_calls: list[str] = []

        async def prepare_release(
            self, job: AgentJobConfig, discovery: AgentDiscovery, *, publish_current: bool = True,
        ) -> None:
            assert not publish_current
            assert job.release_id == "release-test" and job.stream_epoch == "epoch-old"
            assert discovery.job_id == "8000" and discovery.node == "svc01"

        async def submit_deferred_successor(
            self, job: AgentJobConfig, discovery: AgentDiscovery, predecessor_release_id: str,
        ) -> str:
            assert predecessor_release_id == "legacy-agent-v1"
            assert job.partition == "servicelow"
            self.deferred_calls.append(discovery.job_id)
            self.active["8001"] = AgentDiscovery(
                "8001", discovery.job_name,
                f"slurm-dashboard-local@{renewal_submission_token('8000')}",
                "PENDING", "", "Dependency",
            )
            return "8001"

    backend = DeferredBackend()
    controller, _, transport = await prepare_rollover(
        tmp_path, old_release=True, known_successor=False, backend=backend,
    )
    backend.active["8000"] = AgentDiscovery(
        "8000", controller.job_name, controller.profile, "RUNNING", "svc01",
    )
    transport.health_failures_remaining = 0
    transport.job_id = "8000"
    original_health = transport.health_payload

    async def health() -> JsonObject:
        assert transport.identity is not None
        if transport.job_id == "8001" and transport.identity.release_sha256 == "b" * 64:
            raise ConnectionError("replacement release requires new identity")
        result = await original_health()
        result["release_id"] = (
            "legacy-agent-v1" if transport.job_id == "8000" else "release-test"
        )
        result["stream_epoch"] = "epoch-old"
        return result

    monkeypatch.setattr(transport, "health_payload", health)
    try:
        await controller.refresh_health()
        queued = await controller.request_successor("8000")
        assert queued["successor_job_id"] == "8001" and queued["job_id"] == "8000"
        await controller.refresh_health()
        await controller.request_successor("8000")
        await controller._run_recovery_check()
        assert controller.status()["job_id"] == "8000"
        assert backend.deferred_calls == ["8000"]
        assert not transport.successor_calls and not transport.sampling_requests
        assert not backend.submit_commands and not backend.canceled

        del backend.active["8000"]
        backend.active["8001"] = replace(backend.active["8001"], state="RUNNING", node="svc01")
        transport.job_id = "8001"
        await controller._run_recovery_check()
        assert controller.status()["state"] == "online"
        restored = controller.repository.load(controller.defaults).allocation
        assert restored is not None
        assert restored.job_id == "8001" and restored.previous_job_id == "8000"
        assert restored.release_id == "release-test" and restored.stream_epoch == "epoch-old"
        assert restored.deferred_successor is None
        assert not backend.submit_commands and not backend.canceled
    finally:
        await controller.close()
