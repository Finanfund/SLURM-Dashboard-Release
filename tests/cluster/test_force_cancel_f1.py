from __future__ import annotations

from pathlib import Path

import pytest

from slurm_dashboard.cluster_agent.config import AgentConfig
from slurm_dashboard.cluster_agent.control import (
    FakeProcessIdentityController,
    SlurmControlService,
)
from slurm_dashboard.cluster_agent.paths import RuntimePaths
from slurm_dashboard.cluster_agent.runtime import AgentRuntime
from slurm_dashboard.cluster_agent.slurm import CommandOutput, FakeCommandRunner

JOB_ID = "123"
JOB_NAME = "train-f1"
DETAILS_ARGV = ("scontrol", "show", "job", "-o", JOB_ID)
FORCE_ARGV = ("scancel", "--signal=KILL", "--full", JOB_ID)


def _output(argv: tuple[str, ...], stdout: str = "", *, returncode: int = 0) -> CommandOutput:
    return CommandOutput(argv, returncode, stdout, "runner failure" if returncode else "")


def _service(
    runner: FakeCommandRunner,
    *,
    account_user: str = "alice",
) -> SlurmControlService:
    return SlurmControlService(
        runner,
        FakeProcessIdentityController(),
        login_host="mgmt",
        local_node="svc01",
        account_user=account_user,
    )


def _details(*, user: str = "alice", name: str = JOB_NAME) -> str:
    return f"JobId={JOB_ID} UserId={user}(1000) JobName={name}\n"


def test_force_cancel_requires_a_fresh_live_job() -> None:
    runner = FakeCommandRunner({DETAILS_ARGV: _output(DETAILS_ARGV)})

    result = _service(runner).force_cancel_job(JOB_ID, JOB_NAME)

    assert result == {"success": False, "message": "Job 123 was not found"}
    assert [call[0] for call in runner.calls] == [DETAILS_ARGV]


def test_force_cancel_requires_exact_configured_owner_and_live_name() -> None:
    owner_runner = FakeCommandRunner(
        {DETAILS_ARGV: _output(DETAILS_ARGV, _details(user="alice-extra"))}
    )
    name_runner = FakeCommandRunner(
        {DETAILS_ARGV: _output(DETAILS_ARGV, _details(name="train-f1-renamed"))}
    )

    owner_result = _service(owner_runner).force_cancel_job(JOB_ID, JOB_NAME)
    name_result = _service(name_runner).force_cancel_job(JOB_ID, JOB_NAME)

    assert owner_result["success"] is False
    assert "not owned" in owner_result["message"]
    assert name_result == {
        "success": False,
        "message": "Force-stop confirmation no longer matches the live job",
    }
    assert [call[0] for call in owner_runner.calls] == [DETAILS_ARGV]
    assert [call[0] for call in name_runner.calls] == [DETAILS_ARGV]


def test_force_cancel_uses_only_the_fixed_kill_argv() -> None:
    runner = FakeCommandRunner(
        {
            DETAILS_ARGV: _output(DETAILS_ARGV, _details()),
            FORCE_ARGV: _output(FORCE_ARGV, "signal sent"),
        }
    )

    result = _service(runner).force_cancel_job(JOB_ID, JOB_NAME)

    assert result == {
        "success": True,
        "message": "SIGKILL submitted for job 123. signal sent",
    }
    assert [call[0] for call in runner.calls] == [DETAILS_ARGV, FORCE_ARGV]
    assert runner.calls[-1][0] == ("scancel", "--signal=KILL", "--full", "123")


def test_force_cancel_preserves_runner_failure() -> None:
    runner = FakeCommandRunner(
        {
            DETAILS_ARGV: _output(DETAILS_ARGV, _details()),
            FORCE_ARGV: _output(FORCE_ARGV, "", returncode=17),
        }
    )

    result = _service(runner).force_cancel_job(JOB_ID, JOB_NAME)

    assert result == {"success": False, "message": "runner failure"}
    assert [call[0] for call in runner.calls] == [DETAILS_ARGV, FORCE_ARGV]


@pytest.mark.parametrize(
    ("job", "can_control", "reason"),
    (
        ({"job_id": JOB_ID, "user": "alice", "state": "RUNNING"}, True, "owned_active_job"),
        ({"job_id": JOB_ID, "user": "bob", "state": "RUNNING"}, False, "not_owned"),
        ({"job_id": JOB_ID, "user": "alice", "state": "COMPLETED"}, False, "terminal_state"),
        (
            {"job_id": JOB_ID, "user": "alice", "state": "PENDING", "stale": True},
            True,
            "owned_active_job_metrics_stale",
        ),
    ),
)
def test_job_control_capability_is_backend_authoritative(
    job: dict[str, object],
    can_control: bool,
    reason: str,
) -> None:
    capability = _service(FakeCommandRunner()).job_control_capability(job)

    assert capability == {
        "can_cancel": can_control,
        "can_force_cancel": can_control,
        "control_reason": reason,
    }


def _api_client(tmp_path: Path, runner: FakeCommandRunner):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from slurm_dashboard.cluster_agent.api import create_internal_app

    runtime = AgentRuntime(
        AgentConfig(
            "dataset",
            "release",
            "instance",
            RuntimePaths.from_root(tmp_path / "runtime"),
            "svc01",
            JOB_ID,
        ),
        runner=runner,
    )
    runtime.control = _service(runner)  # type: ignore[assignment]
    return TestClient(create_internal_app(runtime, run_sampler=False))


def test_force_cancel_api_maps_validation_and_control_statuses(tmp_path: Path) -> None:
    runner = FakeCommandRunner(
        {
            DETAILS_ARGV: _output(DETAILS_ARGV, _details()),
            FORCE_ARGV: _output(FORCE_ARGV, "signal sent"),
        }
    )

    with _api_client(tmp_path, runner) as client:
        invalid = client.post(
            f"/api/job/{JOB_ID}/force-cancel",
            json={"confirm_job_id": "124", "confirm_name": JOB_NAME},
        )
        accepted = client.post(
            f"/api/job/{JOB_ID}/force-cancel",
            json={"confirm_job_id": JOB_ID, "confirm_name": JOB_NAME},
        )

    assert invalid.status_code == 422
    assert "does not match" in invalid.json()["error"]
    assert accepted.status_code == 200
    assert accepted.json()["mode"] == "force"
    assert accepted.json()["status"] == "submitted"


def test_force_cancel_api_maps_runner_failure_to_conflict(tmp_path: Path) -> None:
    runner = FakeCommandRunner(
        {
            DETAILS_ARGV: _output(DETAILS_ARGV, _details()),
            FORCE_ARGV: _output(FORCE_ARGV, "", returncode=17),
        }
    )

    with _api_client(tmp_path, runner) as client:
        response = client.post(
            f"/api/job/{JOB_ID}/force-cancel",
            json={"confirm_job_id": JOB_ID, "confirm_name": JOB_NAME},
        )

    assert response.status_code == 409
    assert response.json() == {"error": "runner failure"}
