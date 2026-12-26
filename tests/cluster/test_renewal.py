from __future__ import annotations

import hashlib
import os
import shlex
import shutil
import subprocess
import time
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from slurm_dashboard.cluster_agent import runtime as runtime_module
from slurm_dashboard.cluster_agent.capacity import CapacityBudget
from slurm_dashboard.cluster_agent.cli import _parser
from slurm_dashboard.cluster_agent.config import AgentConfig
from slurm_dashboard.cluster_agent.paths import RuntimePaths
from slurm_dashboard.cluster_agent.renewal import (
    RenewalLedger,
    RenewalPlanner,
    RenewalRequest,
    SuccessorAlreadyReserved,
    parse_slurm_remaining_seconds,
)
from slurm_dashboard.cluster_agent.runtime import AgentRuntime
from slurm_dashboard.cluster_agent.slurm import (
    CommandOutput,
    FakeSlurmCommandExecutor,
    FakeSlurmProvider,
    SlurmSnapshot,
)


def request_for(tmp_path: Path) -> RenewalRequest:
    paths = RuntimePaths.from_root(tmp_path / "runtime")
    return RenewalRequest(
        current_job_id="12345",
        node_name="svc01",
        release_dir=tmp_path / "release",
        runtime_paths=paths,
        dataset_id="dataset",
        release_id="release",
        agent_instance_id="renewed-instance",
        stream_epoch="epoch-1",
        release_sha256="a" * 64,
        release_token_file=paths.release_token,
        file_root=tmp_path / "shared-file-root",
    )


def test_same_node_afterany_successor_is_allowlisted_and_unique(tmp_path: Path) -> None:
    request = request_for(tmp_path)
    planner = RenewalPlanner(RenewalLedger(request.runtime_paths.renewal_ledger))

    plan = planner.reserve_same_node_successor(request)

    assert plan.is_allowlisted()
    assert "--dependency=afterany:12345" in plan.argv
    assert "--nodelist=svc01" in plan.argv
    assert "--export=NONE" in plan.argv
    assert "--nodes=1" in plan.argv
    assert "--ntasks=1" in plan.argv
    assert "--cpus-per-task=1" in plan.argv
    assert "--mem=64G" in plan.argv
    assert any(item.startswith("--comment=default@renew-") for item in plan.argv)
    assert "--release-token-file" in plan.argv
    assert str(request.runtime_paths.release_token) in plan.argv
    assert "--release-sha256" in plan.argv
    assert "--file-root" in plan.argv
    assert str(request.launcher) in plan.argv
    with pytest.raises(SuccessorAlreadyReserved):
        planner.reserve_same_node_successor(request)


def test_successor_execution_is_explicit_and_rejects_unallowlisted_argv(tmp_path: Path) -> None:
    request = request_for(tmp_path)
    planner = RenewalPlanner(RenewalLedger(request.runtime_paths.renewal_ledger))
    plan = planner.reserve_same_node_successor(request)
    executor = FakeSlurmCommandExecutor("67890")

    successor = planner.submit_reserved(plan, executor)

    assert successor == "67890"
    assert executor.calls == [plan.submission_argv()]
    command = executor.calls[0]
    assert command[:-1] == plan.argv[:16]
    assert command[-1].startswith("--wrap=exec ")
    assert shlex.split(command[-1].removeprefix("--wrap=exec ")) == list(plan.argv[16:])
    unsafe = plan.__class__(plan.predecessor_job_id, plan.node_name, (*plan.argv, "--evil"))
    assert not unsafe.is_allowlisted()
    with pytest.raises(ValueError, match="allowlist"):
        planner.submit_reserved(unsafe, executor)
    changed_launcher = tmp_path / "other-release" / "bin" / request.launcher.name
    unsafe = replace(plan, argv=(*plan.argv[:16], str(changed_launcher), *plan.argv[17:]))
    with pytest.raises(ValueError, match="allowlist"):
        planner.submit_reserved(unsafe, executor)


def test_wrapped_launcher_finds_bundle_when_batch_script_is_spooled(tmp_path: Path) -> None:
    shell = shutil.which("sh")
    git = shutil.which("git")
    env = {**os.environ, "SLURM_JOB_ID": "67890"}
    if shell is None and os.name == "nt" and git is not None:
        git_root = Path(git).parents[1]
        shell = str(git_root / "bin" / "sh.exe")
        env["PATH"] = str(git_root / "usr" / "bin") + os.pathsep + env["PATH"]
    if shell is None or not Path(shell).is_file():
        pytest.skip("a POSIX shell is required to simulate the Slurm batch script")

    request = replace(request_for(tmp_path), file_root=tmp_path / "files $HOME; 'quoted'")
    source_launcher = (
        Path(__file__).resolve().parents[2] / "packaging" / "cluster" / "slurm-dashboard-agent"
    )
    launcher_content = source_launcher.read_text(encoding="utf-8").encode("utf-8")
    request.launcher.parent.mkdir(parents=True)
    request.launcher.write_bytes(launcher_content)
    request.launcher.chmod(0o700)
    bundled_python = request.release_dir / "runtime" / "bin" / "python3"
    bundled_python.parent.mkdir(parents=True)
    bundled_python.write_bytes(b'#!/bin/sh\nprintf "%s\\n" "$SLURM_JOB_ID" "$@"\n')
    bundled_python.chmod(0o700)

    spool_script = tmp_path / "slurmd" / "job67890" / "slurm_script"
    spool_script.parent.mkdir(parents=True)
    spool_script.write_bytes(launcher_content)
    direct = subprocess.run(
        [shell, str(spool_script)], capture_output=True, text=True, env=env, check=False
    )
    assert direct.returncode == 70
    assert "embedded CPython is missing or not executable" in direct.stderr

    planner = RenewalPlanner(RenewalLedger(request.runtime_paths.renewal_ledger))
    plan = planner.reserve_same_node_successor(request)
    executor = FakeSlurmCommandExecutor("67890")
    assert planner.submit_reserved(plan, executor) == "67890"
    wrapper = executor.calls[0][-1].removeprefix("--wrap=")
    spool_script.write_bytes(f"#!/bin/sh\n{wrapper}\n".encode())
    wrapped = subprocess.run(
        [shell, str(spool_script)], capture_output=True, text=True, env=env, check=True
    )
    arguments = wrapped.stdout.splitlines()
    assert arguments[:4] == ["67890", "-B", "-m", "slurm_dashboard.cluster_agent.cli"]
    assert arguments[arguments.index("--file-root") + 1] == str(request.file_root)
    assert arguments[arguments.index("--renewal-threshold-seconds") + 1] == "3600"


def test_unbounded_old_ledger_is_readable_but_never_resubmitted(tmp_path: Path) -> None:
    request = request_for(tmp_path)
    ledger = RenewalLedger(request.runtime_paths.renewal_ledger)
    planner = RenewalPlanner(ledger)
    current = planner.reserve_same_node_successor(request)
    old = current.__class__(
        current.predecessor_job_id, current.node_name,
        (*current.argv[:12], *current.argv[16:-3], current.argv[-1]),
    )
    assert not old.is_allowlisted()
    assert old.is_allowlisted(allow_legacy=True)
    with pytest.raises(ValueError, match="allowlist"):
        planner.submit_reserved(old, FakeSlurmCommandExecutor("67890"))


def test_external_successor_cancellation_is_recorded_without_duplicate_submit(
    tmp_path: Path,
) -> None:
    request = request_for(tmp_path)
    ledger = RenewalLedger(request.runtime_paths.renewal_ledger)
    planner = RenewalPlanner(ledger)
    plan = planner.reserve_same_node_successor(request)
    planner.submit_reserved(plan, FakeSlurmCommandExecutor("67890"))
    restarted = RenewalPlanner(ledger)
    executor = FakeSlurmCommandExecutor("")
    assert restarted.verify_submitted_successor(request.current_job_id, executor) is None
    assert restarted.recorded_successor(request.current_job_id) == ("canceled", None)
    assert [command[0] for command in executor.calls] == ["squeue"]


def test_lost_renewal_reply_reconciles_the_reserved_successor(tmp_path: Path) -> None:
    request = request_for(tmp_path)
    ledger = RenewalLedger(request.runtime_paths.renewal_ledger)
    planner = RenewalPlanner(ledger)
    plan = planner.reserve_same_node_successor(request)
    job_name = plan.argv[4].removeprefix("--job-name=")
    comment = plan.argv[5].removeprefix("--comment=")

    class LostReplyExecutor:
        def __init__(self) -> None:
            self.calls: list[tuple[str, ...]] = []

        def run(self, argv: tuple[str, ...], *, timeout_seconds: int) -> str:
            del timeout_seconds
            self.calls.append(argv)
            if argv[0] == "sbatch":
                raise TimeoutError("reply lost after Slurm accepted the successor")
            assert argv[0] == "squeue"
            return f"67890|{job_name}|{comment}|PENDING|afterany:12345(unfulfilled)\n"

    executor = LostReplyExecutor()
    successor = planner.submit_reserved(plan, executor)

    assert successor == "67890"
    assert [call[0] for call in executor.calls] == ["sbatch", "squeue"]
    restarted = RenewalPlanner(ledger)
    assert restarted.reconcile_reserved(request.current_job_id, executor) == "67890"
    assert [call[0] for call in executor.calls] == ["sbatch", "squeue"]


def test_unknown_renewal_outcome_remains_reserved_without_resubmission(tmp_path: Path) -> None:
    request = request_for(tmp_path)
    ledger = RenewalLedger(request.runtime_paths.renewal_ledger)
    planner = RenewalPlanner(ledger)
    plan = planner.reserve_same_node_successor(request)

    class UnknownReplyExecutor:
        def __init__(self) -> None:
            self.calls: list[tuple[str, ...]] = []

        def run(self, argv: tuple[str, ...], *, timeout_seconds: int) -> str:
            del timeout_seconds
            self.calls.append(argv)
            if argv[0] == "sbatch":
                raise TimeoutError("reply lost")
            return ""

    executor = UnknownReplyExecutor()
    with pytest.raises(RuntimeError, match="outcome is unknown"):
        planner.submit_reserved(plan, executor)
    with pytest.raises(SuccessorAlreadyReserved):
        planner.reserve_same_node_successor(request)
    assert planner.reconcile_reserved(request.current_job_id, executor) is None
    assert [call[0] for call in executor.calls] == ["sbatch", "squeue", "squeue"]


@pytest.mark.parametrize("legacy_comment", [False, True])
def test_legacy_reserved_plan_is_reconciled_but_cannot_be_resubmitted(
    tmp_path: Path,
    legacy_comment: bool,
) -> None:
    request = request_for(tmp_path)
    ledger_path = request.runtime_paths.renewal_ledger
    ledger = RenewalLedger(ledger_path)
    current = RenewalPlanner(ledger).reserve_same_node_successor(request)
    marker = ledger_path.parent / f"renewal-{request.current_job_id}.reserved"
    ledger_path.unlink()
    marker.unlink()
    legacy_argv = [*current.argv[:-3], current.argv[-1]]
    if legacy_comment:
        legacy_argv[5] = f"--comment={request.profile}"
    legacy = current.__class__(current.predecessor_job_id, current.node_name, tuple(legacy_argv))
    ledger.reserve(legacy)
    comment = legacy.argv[5].removeprefix("--comment=")

    class LegacyDiscoveryExecutor:
        def __init__(self) -> None:
            self.calls: list[tuple[str, ...]] = []

        def run(self, argv: tuple[str, ...], *, timeout_seconds: int) -> str:
            del timeout_seconds
            self.calls.append(argv)
            assert argv[0] == "squeue"
            return (
                f"67890|slurm-dashboard-local-agent|{comment}|PENDING|afterany:12345(unfulfilled)\n"
            )

    executor = LegacyDiscoveryExecutor()
    planner = RenewalPlanner(ledger)

    assert planner.reconcile_reserved(request.current_job_id, executor) == "67890"
    assert planner.verify_submitted_successor(request.current_job_id, executor) == "PENDING"
    assert [call[0] for call in executor.calls] == ["squeue", "squeue"]
    with pytest.raises(ValueError, match="allowlist"):
        planner.submit_reserved(legacy, executor)


def test_marker_only_reservation_survives_ledger_publish_crash(tmp_path: Path) -> None:
    request = request_for(tmp_path)
    ledger_path = request.runtime_paths.renewal_ledger
    ledger = RenewalLedger(ledger_path)
    plan = RenewalPlanner(ledger).reserve_same_node_successor(request)
    ledger_path.unlink()
    job_name = plan.argv[4].removeprefix("--job-name=")
    comment = plan.argv[5].removeprefix("--comment=")

    class DiscoveryExecutor:
        def run(self, argv: tuple[str, ...], *, timeout_seconds: int) -> str:
            del timeout_seconds
            assert argv[0] == "squeue"
            return f"67890|{job_name}|{comment}|PENDING|(null)\n"

    assert (
        RenewalPlanner(ledger).reconcile_reserved(
            request.current_job_id,
            DiscoveryExecutor(),
        )
        == "67890"
    )


def test_exact_pending_successor_can_be_canceled_and_reserved_again(tmp_path: Path) -> None:
    request = request_for(tmp_path)
    ledger = RenewalLedger(request.runtime_paths.renewal_ledger)
    planner = RenewalPlanner(ledger)
    plan = planner.reserve_same_node_successor(request)
    ledger.mark_submitted(plan, "67890")
    job_name = plan.argv[4].removeprefix("--job-name=")
    comment = plan.argv[5].removeprefix("--comment=")

    class Executor:
        def __init__(self) -> None:
            self.present = True
            self.calls: list[tuple[str, ...]] = []

        def run(self, argv: tuple[str, ...], *, timeout_seconds: int) -> str:
            del timeout_seconds
            self.calls.append(argv)
            if argv[0] == "scancel":
                self.present = False
                return ""
            return (
                f"67890|{job_name}|{comment}|PENDING|afterany:12345(unfulfilled)\n"
                if self.present
                else ""
            )

    executor = Executor()
    assert planner.cancel_submitted("12345", "67890", executor) == "canceled"
    assert planner.recorded_successor("12345") == ("canceled", None)
    assert [call[0] for call in executor.calls] == ["squeue", "scancel", "squeue"]

    replacement = planner.reserve_same_node_successor(request)
    assert replacement == plan
    assert planner.recorded_successor("12345") == ("reserved", None)


def test_successor_cancellation_fails_closed_on_identity_or_running_state(
    tmp_path: Path,
) -> None:
    request = request_for(tmp_path)
    ledger = RenewalLedger(request.runtime_paths.renewal_ledger)
    planner = RenewalPlanner(ledger)
    plan = planner.reserve_same_node_successor(request)
    ledger.mark_submitted(plan, "67890")
    job_name = plan.argv[4].removeprefix("--job-name=")
    comment = plan.argv[5].removeprefix("--comment=")

    class Executor:
        def __init__(self, output: str) -> None:
            self.output = output
            self.calls: list[tuple[str, ...]] = []

        def run(self, argv: tuple[str, ...], *, timeout_seconds: int) -> str:
            del timeout_seconds
            self.calls.append(argv)
            return self.output

    mismatch = Executor(
        f"67890|{job_name}|wrong-comment|PENDING|afterany:12345(unfulfilled)\n"
    )
    with pytest.raises(RuntimeError, match="identity"):
        planner.cancel_submitted("12345", "67890", mismatch)
    assert all(call[0] != "scancel" for call in mismatch.calls)
    assert planner.recorded_successor("12345") == ("submitted", "67890")

    running = Executor(
        f"67890|{job_name}|{comment}|RUNNING|afterany:12345\n"
    )
    with pytest.raises(RuntimeError, match="running"):
        planner.cancel_submitted("12345", "67890", running)
    assert all(call[0] != "scancel" for call in running.calls)
    assert planner.recorded_successor("12345") == ("submitted", "67890")


async def test_runtime_submits_one_successor_at_the_one_hour_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert parse_slurm_remaining_seconds("1-02:03:04") == 93_784
    assert parse_slurm_remaining_seconds("03:04") == 184
    assert parse_slurm_remaining_seconds("UNLIMITED") is None
    monotonic_time = 100.0
    monkeypatch.setattr(
        runtime_module, "time", SimpleNamespace(time=time.time, monotonic=lambda: monotonic_time)
    )

    class Runner:
        def __init__(self) -> None:
            self.calls: list[tuple[str, ...]] = []
            self.remaining = "0-01:00:10"

        def run(
            self,
            argv: tuple[str, ...],
            *,
            timeout_seconds: int,
            input_text: str | None = None,
        ) -> CommandOutput:
            del timeout_seconds, input_text
            command = tuple(argv)
            self.calls.append(command)
            if command[0] == "squeue":
                return CommandOutput(command, 0, self.remaining)
            if command[0] == "sbatch":
                return CommandOutput(command, 0, "67890\n")
            raise AssertionError(command)

    runner = Runner()
    runtime_paths = RuntimePaths.from_root(tmp_path / "runtime")
    initial_token_path = runtime_paths.root / "release-token"
    runtime = AgentRuntime(
        AgentConfig(
            dataset_id="dataset",
            release_id="release",
            agent_instance_id="instance",
            runtime_paths=runtime_paths,
            node_name="svc01",
            job_id="12345",
            release_sha256="a" * 64,
            release_token_file=initial_token_path,
            release_dir=Path("/var/tmp/1001/slurm-dashboard-local/releases/release"),
            file_root=tmp_path,
            renewal_enabled=True,
        ),
        provider=FakeSlurmProvider(
            [
                SlurmSnapshot(
                    1.0,
                    nodes={"svc01": {"name": "svc01", "state": "idle"}},
                )
            ]
        ),
        runner=runner,
    )
    assert runtime.config.renewal_threshold_seconds == 3600
    runtime.start()

    assert (await runtime.collect_once())["successor_job_id"] is None
    monotonic_time += 5
    assert (await runtime.collect_once())["successor_job_id"] is None
    assert [command[0] for command in runner.calls] == ["squeue"]

    runner.remaining = "0-01:00:00"
    monotonic_time += 5
    result = await runtime.collect_once()

    assert result["successor_job_id"] == "67890"
    assert runtime.successor_job_id == "67890"
    submitted = next(command for command in runner.calls if command[0] == "sbatch")
    assert "--dependency=afterany:12345" in submitted
    assert "--nodelist=svc01" in submitted
    assert "--partition=servicelow" in submitted
    arguments = shlex.split(submitted[-1].removeprefix("--wrap="))
    assert "--renewal-enabled" in arguments
    assert arguments[arguments.index("--release-token-file") + 1] == str(initial_token_path)


def test_cli_renewal_threshold_defaults_to_one_hour_and_preserves_override() -> None:
    args = (
        "--dataset-id=dataset",
        "--release-id=release",
        "--agent-instance-id=instance",
        "--stream-epoch=epoch-1",
        f"--release-sha256={'a' * 64}",
        "--file-root=/var/tmp",
    )
    assert _parser().parse_args(args).renewal_threshold_seconds == 3600
    override = _parser().parse_args((*args, "--renewal-threshold-seconds=60"))
    assert override.renewal_threshold_seconds == 60


async def test_capacity_paused_sampler_still_submits_the_offline_successor(
    tmp_path: Path,
) -> None:
    class Runner:
        def __init__(self) -> None:
            self.calls: list[tuple[str, ...]] = []

        def run(
            self,
            argv: tuple[str, ...],
            *,
            timeout_seconds: int,
            input_text: str | None = None,
        ) -> CommandOutput:
            del timeout_seconds, input_text
            command = tuple(argv)
            self.calls.append(command)
            if command[0] == "squeue":
                return CommandOutput(command, 0, "0-01:00:00\n")
            if command[0] == "sbatch":
                return CommandOutput(command, 0, "67890\n")
            raise AssertionError(command)

    budget = CapacityBudget(
        protected_root_reserve_bytes=1,
        outbox_limit_bytes=100_000,
        checkpoint_limit_bytes=100_000,
        release_limit_bytes=1,
        raw_log_limit_bytes=1,
        staging_margin_bytes=1,
        ram_soft_watermark_bytes=1,
        ram_hard_watermark_bytes=2,
    )
    runner = Runner()
    provider = FakeSlurmProvider(
        [SlurmSnapshot(1.0, nodes={"svc01": {"name": "svc01", "state": "idle"}})]
    )
    runtime = AgentRuntime(
        AgentConfig(
            dataset_id="dataset",
            release_id="release",
            agent_instance_id="instance",
            runtime_paths=RuntimePaths.from_root(tmp_path / "runtime"),
            node_name="svc01",
            job_id="12345",
            release_sha256="a" * 64,
            release_dir=Path("/var/tmp/1001/slurm-dashboard-local/releases/release"),
            file_root=tmp_path,
            renewal_enabled=True,
            renewal_check_interval_samples=1,
            capacity=budget,
        ),
        provider=provider,
        runner=runner,
    )
    runtime.start()

    result = await runtime.collect_once()

    assert result["collected"] is False
    assert result["successor_job_id"] == "67890"
    assert provider.calls == 0
    submitted = next(command for command in runner.calls if command[0] == "sbatch")
    assert "--dependency=afterany:12345" in submitted


@pytest.mark.asyncio
async def test_manual_successor_bypasses_threshold_and_is_idempotent(tmp_path: Path) -> None:
    class Runner:
        def __init__(self) -> None:
            self.calls: list[tuple[str, ...]] = []

        def run(
            self,
            argv: tuple[str, ...],
            *,
            timeout_seconds: int,
            input_text: str | None = None,
        ) -> CommandOutput:
            del timeout_seconds, input_text
            command = tuple(argv)
            self.calls.append(command)
            if "--format=%i|%j|%k|%T|%E" in command:
                return CommandOutput(
                    command, 0,
                    "67890|slurm-dashboard-local-agent|default@renew-"
                    + hashlib.sha256(b"12345").hexdigest()[:16]
                    + "|PENDING|afterany:12345(unfulfilled)\n",
                )
            if command[0] == "squeue":
                return CommandOutput(command, 0, "2-00:00:00\n")
            if command[0] == "sbatch":
                return CommandOutput(command, 0, "67890\n")
            raise AssertionError(command)

    runner = Runner()
    config = AgentConfig(
        dataset_id="dataset",
        release_id="release",
        agent_instance_id="instance",
        runtime_paths=RuntimePaths.from_root(tmp_path / "runtime"),
        node_name="svc01",
        job_id="12345",
        release_sha256="a" * 64,
        release_dir=Path("/var/tmp/1001/slurm-dashboard-local/releases/release"),
        file_root=tmp_path,
        renewal_enabled=True,
        renewal_threshold_seconds=60,
    )
    runtime = AgentRuntime(
        config,
        provider=FakeSlurmProvider([]),
        runner=runner,
    )
    runtime.start()

    submitted = runtime.submit_successor_now()
    repeated = runtime.submit_successor_now()

    assert submitted["status"] == "submitted"
    assert repeated["status"] == "existing"
    assert submitted["successor_job_id"] == "67890"
    assert submitted["dependency"] == "afterany:12345"
    assert sum(command[0] == "sbatch" for command in runner.calls) == 1
    command = next(command for command in runner.calls if command[0] == "sbatch")
    arguments = shlex.split(command[-1].removeprefix("--wrap="))
    assert arguments[arguments.index("--renewal-threshold-seconds") + 1] == "60"
    health = runtime.health_payload()
    assert health["renewal"]["state"] == "submitted"
    assert health["renewal"]["manual_submission_supported"] is True
    assert health["runtime_started_at"] is not None
    await runtime.stop()

    restarted = AgentRuntime(config, provider=FakeSlurmProvider([]), runner=Runner())
    restarted.start()
    assert restarted.health_payload()["renewal"]["successor_job_id"] == "67890"
    assert restarted.submit_successor_now()["status"] == "existing"
    await restarted.stop()


@pytest.mark.asyncio
async def test_manual_cancellation_suppresses_auto_renewal_until_manual_resubmit(
    tmp_path: Path,
) -> None:
    class Runner:
        def __init__(self) -> None:
            self.calls: list[tuple[str, ...]] = []
            self.successor = "67890"
            self.successor_present = False
            self.comment = ""

        def run(
            self,
            argv: tuple[str, ...],
            *,
            timeout_seconds: int,
            input_text: str | None = None,
        ) -> CommandOutput:
            del timeout_seconds, input_text
            command = tuple(argv)
            self.calls.append(command)
            if command[0] == "sbatch":
                self.comment = command[5].removeprefix("--comment=")
                self.successor_present = True
                return CommandOutput(command, 0, f"{self.successor}\n")
            if command[0] == "scancel":
                self.successor_present = False
                return CommandOutput(command, 0, "")
            if "--format=%L" in command:
                return CommandOutput(command, 0, "2-00:00:00\n")
            if command[0] == "squeue":
                output = (
                    f"{self.successor}|slurm-dashboard-local-agent|{self.comment}|"
                    "PENDING|afterany:12345(unfulfilled)\n"
                    if self.successor_present
                    else ""
                )
                return CommandOutput(command, 0, output)
            raise AssertionError(command)

    runner = Runner()
    config = AgentConfig(
        dataset_id="dataset",
        release_id="release",
        agent_instance_id="instance",
        runtime_paths=RuntimePaths.from_root(tmp_path / "runtime"),
        node_name="svc01",
        job_id="12345",
        release_sha256="a" * 64,
        release_dir=Path("/var/tmp/1001/slurm-dashboard-local/releases/release"),
        file_root=tmp_path,
        renewal_enabled=True,
        renewal_threshold_seconds=60,
    )
    runtime = AgentRuntime(config, provider=FakeSlurmProvider([]), runner=runner)
    runtime.start()
    assert runtime.submit_successor_now()["successor_job_id"] == "67890"

    canceled = runtime.cancel_successor_now("67890")
    assert canceled["state"] == "canceled"
    assert canceled["successor_job_id"] is None
    assert runtime.health_payload()["renewal"]["manual_cancellation_supported"] is True
    sbatch_count = sum(command[0] == "sbatch" for command in runner.calls)

    await runtime.collect_once()
    assert sum(command[0] == "sbatch" for command in runner.calls) == sbatch_count

    runner.successor = "67891"
    resubmitted = runtime.submit_successor_now()
    assert resubmitted["successor_job_id"] == "67891"
    assert sum(command[0] == "sbatch" for command in runner.calls) == sbatch_count + 1
    await runtime.stop()


@pytest.mark.asyncio
async def test_manual_successor_unknown_reply_never_blindly_resubmits(tmp_path: Path) -> None:
    class Runner:
        def __init__(self) -> None:
            self.calls: list[tuple[str, ...]] = []

        def run(
            self,
            argv: tuple[str, ...],
            *,
            timeout_seconds: int,
            input_text: str | None = None,
        ) -> CommandOutput:
            del timeout_seconds, input_text
            command = tuple(argv)
            self.calls.append(command)
            if command[0] == "sbatch":
                raise TimeoutError("reply lost")
            if "--format=%L" in command:
                return CommandOutput(command, 0, "2-00:00:00\n")
            return CommandOutput(command, 0, "")

    runner = Runner()
    config = AgentConfig(
        dataset_id="dataset",
        release_id="release",
        agent_instance_id="instance",
        runtime_paths=RuntimePaths.from_root(tmp_path / "runtime"),
        node_name="svc01",
        job_id="12345",
        release_sha256="a" * 64,
        release_dir=Path("/var/tmp/1001/slurm-dashboard-local/releases/release"),
        file_root=tmp_path,
        renewal_enabled=True,
    )
    runtime = AgentRuntime(
        config,
        provider=FakeSlurmProvider([]),
        runner=runner,
    )
    runtime.start()

    first = runtime.submit_successor_now()
    second = runtime.submit_successor_now()

    assert first["state"] == second["state"] == "uncertain"
    assert first["successor_job_id"] is None
    assert sum(command[0] == "sbatch" for command in runner.calls) == 1
    assert runtime.health_payload()["renewal"]["state"] == "uncertain"
    await runtime.stop()

    restarted = AgentRuntime(config, provider=FakeSlurmProvider([]), runner=Runner())
    restarted.start()
    assert restarted.health_payload()["renewal"]["state"] == "uncertain"
    await restarted.stop()
