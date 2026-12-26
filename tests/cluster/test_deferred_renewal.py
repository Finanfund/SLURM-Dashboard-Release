from __future__ import annotations

import hashlib
import json
import runpy
import shlex
import subprocess
import sys
import tarfile
from dataclasses import replace
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from slurm_dashboard.cluster_agent.slurm import CommandOutput

_ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = _ROOT / "packaging" / "cluster" / "deferred-renewal.py"
_OLD_RELEASE = "legacy-agent-v1"
_OLD_SOURCE = "app/slurm_dashboard/cluster_agent/renewal.py"
_PREDECESSOR = "120300"
_SUCCESSOR = "120302"
_JOB_NAME = "slurm-dashboard-local-agent"
_PROFILE = "slurm-dashboard-local"
_COMMENT = f"{_PROFILE}@renew-{hashlib.sha256(_PREDECESSOR.encode()).hexdigest()[:16]}"


@pytest.fixture(scope="module")
def deployed_source() -> bytes:
    archive = (
        _ROOT / f"dist-{_OLD_RELEASE}" / "SLURM-Dashboard-Local" / "_internal"
        / "cluster-agent" / f"{_OLD_RELEASE}.tar.gz"
    )
    if archive.is_file():
        with tarfile.open(archive, "r:gz") as bundle:
            source_file = bundle.extractfile(_OLD_SOURCE)
            assert source_file is not None
            with source_file:
                return source_file.read()
    pytest.skip("requires an optional legacy Agent archive")


@pytest.fixture
def helper(deployed_source: bytes, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    name = "slurm_dashboard.cluster_agent._deployed_renewal_fixture"
    deployed_renewal = ModuleType(name)
    monkeypatch.setitem(sys.modules, name, deployed_renewal)
    exec(compile(deployed_source, _OLD_SOURCE, "exec"), deployed_renewal.__dict__)
    monkeypatch.setitem(sys.modules, "slurm_dashboard.cluster_agent.renewal", deployed_renewal)
    return runpy.run_path(str(_SCRIPT))


@pytest.fixture
def request_document(tmp_path: Path) -> tuple[Path, dict[str, object]]:
    base = tmp_path.resolve() / "slurm-dashboard-local"
    stream = base / "streams" / "epoch-1"
    release = base / "releases" / "rollover-r2"
    (stream / "state").mkdir(parents=True)
    token = stream / "release-token"
    token.write_text("private-fixture-token\n", encoding="utf-8")
    token.chmod(0o600)
    manifest = b'{"format":"slurm-dashboard-local-manifest-v1","files":[]}\n'
    for executable in (release / "bin" / "slurm-dashboard-agent", release / "runtime/bin/python3"):
        executable.parent.mkdir(parents=True)
        executable.write_bytes(b"#!/bin/sh\n")
        executable.chmod(0o700)
    (release / "manifest.json").write_bytes(manifest)
    (release / "RELEASE.json").write_text(
        '{"format":"slurm-dashboard-local-release-v1","release_id":"rollover-r2"}\n',
        encoding="utf-8",
    )
    return base, {
        "predecessor_job_id": _PREDECESSOR,
        "node_name": "svc01",
        "release_dir": str(release),
        "runtime_root": str(stream),
        "dataset_id": "dataset",
        "release_id": "rollover-r2",
        "agent_instance_id": "existing-instance",
        "stream_epoch": "epoch-1",
        "release_sha256": hashlib.sha256(manifest).hexdigest(),
        "release_token_file": str(token),
        "file_root": str(tmp_path / "files 'quoted'; $HOME"),
        "job_name": _JOB_NAME,
        "profile": _PROFILE,
        "partition": "servicelow",
        "time_limit": "9-23:50:00",
        "agent_port": 28765,
        "sample_interval_seconds": 5.0,
    }


class FakeScheduler:
    def __init__(self, uid: int, *, reply_mode: str = "accepted") -> None:
        self.uid = uid
        self.reply_mode = reply_mode
        self.pending: str = ""
        self.terminal: str = ""
        self.calls: list[tuple[str, ...]] = []

    def successor_row(self, *, dependency: str = f"afterany:{_PREDECESSOR}(unfulfilled)") -> str:
        return (
            f"{_SUCCESSOR}|{_JOB_NAME}|{_COMMENT}|PENDING|{dependency}|servicelow|{self.uid}|svc01|\n"
        )

    def run(self, argv: tuple[str, ...], *, timeout_seconds: int) -> CommandOutput:
        command = tuple(argv)
        self.calls.append(command)
        if command[0] == "sbatch":
            assert timeout_seconds == 15
            if self.reply_mode != "unknown":
                self.pending = self.successor_row()
            if self.reply_mode != "accepted":
                raise subprocess.TimeoutExpired(command, timeout_seconds)
            return CommandOutput(command, 0, f"{_SUCCESSOR}\n")
        assert command[0] == "squeue" and timeout_seconds == 10
        if f"--jobs={_PREDECESSOR}" in command:
            predecessor = (
                f"{_PREDECESSOR}|{_JOB_NAME}|profile@submit-id|RUNNING|(null)|servicelow|"
                f"{self.uid}|svc01|svc01\n"
            )
            return CommandOutput(command, 0, predecessor)
        assert f"--user={self.uid}" in command and f"--name={_JOB_NAME}" in command
        history = self.terminal if "--states=all" in command else ""
        return CommandOutput(command, 0, self.pending + history)


@pytest.mark.parametrize("reply_mode", ["accepted", "lost"])
def test_deferred_renewal_reuses_the_old_ledger_and_executes_the_target_in_place(
    helper: dict[str, Any], request_document: tuple[Path, dict[str, object]], reply_mode: str,
) -> None:
    base, document = request_document
    uid = base.stat().st_uid
    runner = FakeScheduler(uid, reply_mode=reply_mode)
    submit = helper["submit_deferred_renewal"]
    args = dict(base=base, uid=uid, actual_node="svc01", runner=runner)

    assert submit(document, **args) == {"status": "submitted", "successor_job_id": _SUCCESSOR}
    assert submit(document, **args) == {"status": "existing", "successor_job_id": _SUCCESSOR}
    (submission,) = [command for command in runner.calls if command[0] == "sbatch"]
    assert len(submission) == 17
    assert submission[2:8] == (
        f"--dependency=afterany:{_PREDECESSOR}", "--nodelist=svc01", f"--job-name={_JOB_NAME}",
        f"--comment={_COMMENT}", "--partition=servicelow", "--time=9-23:50:00",
    )
    assert submission[12:16] == ("--nodes=1", "--ntasks=1", "--cpus-per-task=1", "--mem=64G")
    arguments = shlex.split(submission[-1].removeprefix("--wrap="))
    assert arguments[:2] == [
        "exec", str(Path(str(document["release_dir"])) / "bin" / "slurm-dashboard-agent")
    ]
    for flag, field in (
        ("--runtime-root", "runtime_root"), ("--file-root", "file_root"),
        ("--release-token-file", "release_token_file"), ("--release-id", "release_id"),
        ("--agent-instance-id", "agent_instance_id"), ("--stream-epoch", "stream_epoch"),
    ):
        assert arguments[arguments.index(flag) + 1] == document[field]
    assert "private-fixture-token" not in submission[-1]
    ledger_path = Path(str(document["runtime_root"])) / "state" / "renewal.json"
    assert (ledger_path.parent / f"renewal-{_PREDECESSOR}.reserved").is_file()
    ledger = helper["RenewalLedger"](ledger_path)
    plan, job_id = ledger.submitted_plan(_PREDECESSOR)
    assert len(plan.argv) == 50 and plan.is_allowlisted()
    assert job_id == _SUCCESSOR


def test_unknown_submission_preserves_reservation_and_only_reconciles(
    helper: dict[str, Any], request_document: tuple[Path, dict[str, object]],
) -> None:
    base, document = request_document
    uid = base.stat().st_uid
    runner = FakeScheduler(uid, reply_mode="unknown")
    submit = helper["submit_deferred_renewal"]
    args = dict(base=base, uid=uid, actual_node="svc01", runner=runner)

    for _ in range(2):
        with pytest.raises(helper["Rejected"], match="submission_unconfirmed"):
            submit(document, **args)
    runner.pending = runner.successor_row()
    assert submit(document, **args) == {"status": "existing", "successor_job_id": _SUCCESSOR}
    assert sum(command[0] == "sbatch" for command in runner.calls) == 1


def test_old_target_reservation_fails_closed(
    helper: dict[str, Any], request_document: tuple[Path, dict[str, object]],
) -> None:
    base, document = request_document
    uid = base.stat().st_uid
    runner = FakeScheduler(uid)
    request = helper["_checked_request"](document, base=base, uid=uid, actual_node="svc01")
    ledger = helper["RenewalLedger"](request.runtime_paths.state / "renewal.json")
    helper["RenewalPlanner"](ledger).reserve_same_node_successor(replace(
        request, release_dir=base / "releases" / _OLD_RELEASE,
        release_id=_OLD_RELEASE, release_sha256="a" * 64,
    ))
    with pytest.raises(helper["Rejected"], match="reservation_conflict"):
        helper["submit_deferred_renewal"](
            document, base=base, uid=uid, actual_node="svc01", runner=runner
        )
    assert runner.calls == []


@pytest.mark.parametrize("still_queued", [False, True])
def test_explicit_replacement_requires_previous_successor_to_leave_the_queue(
    helper: dict[str, Any], request_document: tuple[Path, dict[str, object]], still_queued: bool,
) -> None:
    base, document = request_document
    uid = base.stat().st_uid
    runner = FakeScheduler(uid)
    request = helper["_checked_request"](document, base=base, uid=uid, actual_node="svc01")
    ledger = helper["RenewalLedger"](request.runtime_paths.state / "renewal.json")
    old_plan = helper["RenewalPlanner"](ledger).reserve_same_node_successor(replace(
        request, release_dir=base / "releases" / _OLD_RELEASE,
        release_id=_OLD_RELEASE, release_sha256="a" * 64,
    ))
    previous_id = "120301"
    ledger.mark_submitted(old_plan, previous_id)
    ledger.mark_canceled(old_plan, previous_id)
    runner.terminal = runner.successor_row().replace(_SUCCESSOR, previous_id, 1).replace(
        "|PENDING|", "|CANCELLED|",
    )
    submit = helper["submit_deferred_renewal"]
    args = dict(base=base, uid=uid, actual_node="svc01", runner=runner)

    if still_queued:
        runner.pending = runner.successor_row().replace(_SUCCESSOR, previous_id, 1)
        with pytest.raises(helper["Rejected"], match="reservation_conflict"):
            submit(document, **args)
        assert all(command[0] != "sbatch" for command in runner.calls)
    else:
        assert submit(document, **args) == {"status": "submitted", "successor_job_id": _SUCCESSOR}
        assert submit(document, **args) == {"status": "existing", "successor_job_id": _SUCCESSOR}
        assert sum(command[0] == "sbatch" for command in runner.calls) == 1


@pytest.mark.parametrize("dependency", ["afterany:100001(unfulfilled)", f"afterok:{_PREDECESSOR}"])
def test_existing_scheduler_token_with_foreign_dependency_is_not_reused(
    helper: dict[str, Any], request_document: tuple[Path, dict[str, object]], dependency: str,
) -> None:
    base, document = request_document
    uid = base.stat().st_uid
    runner = FakeScheduler(uid)
    runner.pending = runner.successor_row(dependency=dependency)
    with pytest.raises(helper["Rejected"], match="successor_identity_conflict"):
        helper["submit_deferred_renewal"](
            document, base=base, uid=uid, actual_node="svc01", runner=runner
        )
    assert all(command[0] != "sbatch" for command in runner.calls)


def test_release_hash_is_checked_before_scheduler_or_ledger(
    helper: dict[str, Any], request_document: tuple[Path, dict[str, object]],
) -> None:
    base, document = request_document
    uid = base.stat().st_uid
    runner = FakeScheduler(uid)
    (Path(str(document["release_dir"])) / "manifest.json").write_bytes(b"different manifest")
    with pytest.raises(helper["Rejected"], match="target_release_unavailable"):
        helper["submit_deferred_renewal"](
            document, base=base, uid=uid, actual_node="svc01", runner=runner
        )
    assert runner.calls == []


def test_bad_input_receipt_does_not_echo_request(
    helper: dict[str, Any], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    from io import StringIO

    monkeypatch.setattr(sys, "stdin", StringIO("not-json-with-private-fixture-token"))
    assert helper["main"]() == 1
    captured = capsys.readouterr()
    assert json.loads(captured.out) == {"status": "error", "error": "deferred_renewal_unavailable"}
    assert captured.err == ""
