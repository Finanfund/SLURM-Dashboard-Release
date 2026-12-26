"""Queue a wrapped successor using the deployed Agent's node-local renewal fence.

Run with the old bundle's Python and app/vendor paths. Read one request from
stdin and emit only a JSON receipt on stdout. The target bundle is staged and
fully verified by the caller before this operation.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import shlex
import socket
import stat
import sys
from pathlib import Path
from subprocess import TimeoutExpired
from typing import Any

from slurm_dashboard.cluster_agent.paths import RuntimePaths, assert_node_local_mount
from slurm_dashboard.cluster_agent.renewal import (
    RenewalLedger,
    RenewalPlan,
    RenewalPlanner,
    RenewalRequest,
    SuccessorAlreadyReserved,
)
from slurm_dashboard.cluster_agent.slurm import CommandRunner, SubprocessCommandRunner

_SOURCE_RELEASE = "legacy-agent-v1"
_STRING_FIELDS = {
    "predecessor_job_id", "node_name", "release_dir", "runtime_root", "dataset_id",
    "release_id", "agent_instance_id", "stream_epoch", "release_sha256", "release_token_file",
    "file_root", "job_name", "profile", "partition", "time_limit",
}
_JOB_ID = re.compile(r"[1-9][0-9]*")
_QUERY_FORMAT = "--format=%i|%j|%k|%T|%E|%P|%U|%n|%N"
_ACTIVE_JOB_STATES = "--states=PENDING,RUNNING,CONFIGURING,COMPLETING,SUSPENDED"


class Rejected(RuntimeError):
    """A fixed receipt code safe to return across the transport."""


class _PlanOnlyLedger(RenewalLedger):
    def reserve(self, plan: RenewalPlan) -> None:
        """Let the deployed Planner construct its exact plan without writing it yet."""


def _checked_request(
    document: Any, *, base: Path, uid: int, actual_node: str
) -> RenewalRequest:
    if not isinstance(document, dict) or set(document) != _STRING_FIELDS | {
        "agent_port", "sample_interval_seconds",
    }:
        raise Rejected("invalid_request")
    for name in _STRING_FIELDS:
        value = document[name]
        if not isinstance(value, str) or not value or len(value) > 2048:
            raise Rejected("invalid_request")
        if any(character in value for character in "\x00\r\n"):
            raise Rejected("invalid_request")
    interval = document["sample_interval_seconds"]
    if (
        not _JOB_ID.fullmatch(document["predecessor_job_id"])
        or document["partition"] != "servicelow"
        or document["node_name"] != actual_node
        or type(document["agent_port"]) is not int
        or type(interval) not in {int, float}
        or not math.isfinite(interval)
    ):
        raise Rejected("invalid_request")

    stream_root = Path(document["runtime_root"])
    release_dir = Path(document["release_dir"])
    token_path = Path(document["release_token_file"])
    file_root = Path(document["file_root"])
    request = RenewalRequest(
        current_job_id=document["predecessor_job_id"],
        node_name=document["node_name"],
        release_dir=release_dir,
        runtime_paths=RuntimePaths.from_root(stream_root),
        dataset_id=document["dataset_id"],
        release_id=document["release_id"],
        agent_instance_id=document["agent_instance_id"],
        stream_epoch=document["stream_epoch"],
        release_sha256=document["release_sha256"],
        release_token_file=token_path,
        file_root=file_root,
        job_name=document["job_name"],
        profile=document["profile"],
        partition=document["partition"],
        time_limit=document["time_limit"],
        agent_port=document["agent_port"],
        sample_interval_seconds=float(interval),
    )
    if (
        stream_root != base / "streams" / request.stream_epoch
        or release_dir != base / "releases" / request.release_id
        or request.release_id == _SOURCE_RELEASE
        or token_path != stream_root / "release-token"
        or not file_root.anchor
        or ".." in file_root.parts
    ):
        raise Rejected("path_or_release_conflict")

    for path in (stream_root, request.runtime_paths.state, release_dir):
        assert_node_local_mount(path)
        if path.resolve(strict=True) != path or not path.is_dir() or path.stat().st_uid != uid:
            raise Rejected("path_or_release_conflict")
    token_stat = token_path.lstat()
    if (
        not stat.S_ISREG(token_stat.st_mode)
        or token_stat.st_uid != uid
        or (os.name != "nt" and token_stat.st_mode & 0o077)
        or not 16 <= token_stat.st_size <= 4096
    ):
        raise Rejected("token_file_invalid")
    return request


def _check_release(request: RenewalRequest) -> None:
    manifest_path = request.release_dir / "manifest.json"
    release_info = request.release_dir / "RELEASE.json"
    interpreter = request.release_dir / "runtime" / "bin" / "python3"
    if (
        manifest_path.resolve(strict=True) != manifest_path
        or not manifest_path.is_file()
        or manifest_path.stat().st_size > 16 * 1024 * 1024
        or release_info.resolve(strict=True) != release_info
        or not release_info.is_file()
        or release_info.stat().st_size > 4096
        or request.launcher.resolve(strict=True) != request.launcher
        or not request.launcher.is_file()
        or not os.access(request.launcher, os.X_OK)
        or not interpreter.resolve(strict=True).is_relative_to(request.release_dir)
        or not interpreter.is_file()
        or not os.access(interpreter, os.X_OK)
    ):
        raise Rejected("target_release_unavailable")
    with manifest_path.open("rb") as handle:
        digest = hashlib.file_digest(handle, "sha256").hexdigest()
    info = json.loads(release_info.read_text(encoding="utf-8"))
    if (
        digest != request.release_sha256
        or not isinstance(info, dict)
        or info.get("format") != "slurm-dashboard-local-release-v1"
        or info.get("release_id") != request.release_id
    ):
        raise Rejected("target_release_unavailable")


def _rows(runner: CommandRunner, *filters: str) -> list[list[str]]:
    command = ("squeue", "--noheader", *filters, _QUERY_FORMAT)
    try:
        result = runner.run(command, timeout_seconds=10)
    except (OSError, TimeoutError, TimeoutExpired) as error:
        raise Rejected("scheduler_query_failed") from error
    if result.returncode != 0:
        raise Rejected("scheduler_query_failed")
    rows = [[field.strip() for field in line.split("|")] for line in result.stdout.splitlines()]
    if any(len(row) != 9 for row in rows):
        raise Rejected("scheduler_query_failed")
    return rows


def _check_predecessor(request: RenewalRequest, runner: CommandRunner, uid: int) -> None:
    rows = _rows(runner, f"--jobs={request.current_job_id}")
    if len(rows) != 1:
        raise Rejected("predecessor_identity_changed")
    job_id, name, _, state, _, partition, owner, _, allocated_node = rows[0]
    if (job_id, name, state, partition, owner, allocated_node) != (
        request.current_job_id, request.job_name, "RUNNING", request.partition,
        str(uid), request.node_name,
    ):
        raise Rejected("predecessor_identity_changed")


def _find_successor(
    request: RenewalRequest, plan: RenewalPlan, runner: CommandRunner, uid: int
) -> str | None:
    comment = plan.argv[5].removeprefix("--comment=")
    rows = _rows(runner, f"--user={uid}", f"--name={request.job_name}", _ACTIVE_JOB_STATES)
    matches = [row for row in rows if row[2] == comment]
    if not matches:
        return None
    if len(matches) != 1:
        raise Rejected("successor_identity_conflict")
    job_id, name, _, state, dependency, partition, owner, requested_node, _ = matches[0]
    if (
        not _JOB_ID.fullmatch(job_id)
        or job_id == request.current_job_id
        or name != request.job_name
        or state != "PENDING"
        or not re.fullmatch(rf"afterany:{request.current_job_id}(?:\(unfulfilled\))?", dependency)
        or partition != request.partition
        or owner != str(uid)
        or requested_node != request.node_name
    ):
        raise Rejected("successor_identity_conflict")
    return job_id


def _existing(
    request: RenewalRequest, plan: RenewalPlan, ledger: RenewalLedger,
    runner: CommandRunner, uid: int,
) -> str | None:
    predecessor = request.current_job_id
    submitted = ledger.submitted_plan(predecessor)
    stored = ledger.reserved_plan(predecessor) if submitted is None else submitted[0]
    if stored is None:
        # An explicit new request can replace a canceled reservation. The
        # caller still checks Slurm for the previous job before reserving again.
        return None
    if stored != plan:
        raise Rejected("reservation_conflict")
    confirmed = _find_successor(request, plan, runner, uid)
    if confirmed is None:
        raise Rejected("submission_unconfirmed")
    if submitted is None:
        ledger.mark_submitted(plan, confirmed)
    elif confirmed != submitted[1]:
        raise Rejected("successor_identity_conflict")
    return confirmed


def submit_deferred_renewal(
    document: Any, *, base: Path, uid: int, actual_node: str, runner: CommandRunner
) -> dict[str, str]:
    request = _checked_request(document, base=base, uid=uid, actual_node=actual_node)
    _check_release(request)
    ledger_path = request.runtime_paths.state / "renewal.json"
    marker_path = ledger_path.parent / f"renewal-{request.current_job_id}.reserved"
    for path in (ledger_path, marker_path, ledger_path.with_suffix(".json.partial")):
        if path.is_symlink() or (
            path.exists() and (not path.is_file() or path.stat().st_uid != uid)
        ):
            raise Rejected("reservation_conflict")
    ledger = RenewalLedger(ledger_path)
    planner = RenewalPlanner(_PlanOnlyLedger(ledger_path))
    plan = planner.reserve_same_node_successor(request)
    if len(plan.argv) != 50 or Path(plan.argv[16]) != request.launcher or not plan.is_allowlisted():
        raise Rejected("incompatible_renewal_planner")

    successor = _existing(request, plan, ledger, runner, uid)
    if successor is not None:
        return {"status": "existing", "successor_job_id": successor}
    _check_predecessor(request, runner, uid)
    if _find_successor(request, plan, runner, uid) is not None:
        raise Rejected("reservation_conflict")
    try:
        ledger.reserve(plan)
    except SuccessorAlreadyReserved:
        successor = _existing(request, plan, ledger, runner, uid)
        if successor is None:
            raise Rejected("submission_unconfirmed") from None
        return {"status": "existing", "successor_job_id": successor}

    # The original argv stays in the shared ledger. Slurm spools only this
    # wrapper, so the target launcher gets an absolute $0 inside the bundle.
    command = (*plan.argv[:16], f"--wrap=exec {shlex.join(plan.argv[16:])}")
    accepted = None
    try:
        reply = runner.run(command, timeout_seconds=15)
        if reply.returncode == 0 and _JOB_ID.fullmatch(reply.stdout.strip()):
            accepted = reply.stdout.strip()
    except (OSError, TimeoutError, TimeoutExpired):
        pass  # A lost reply does not give permission to submit again.
    confirmed = _find_successor(request, plan, runner, uid)
    if confirmed is None:
        raise Rejected("submission_unconfirmed")
    if accepted is not None and accepted != confirmed:
        raise Rejected("successor_identity_conflict")
    ledger.mark_submitted(plan, confirmed)
    return {"status": "submitted", "successor_job_id": confirmed}


def main() -> int:
    try:
        raw = sys.stdin.read(16_385)
        if len(raw) > 16_384:
            raise Rejected("invalid_request")
        request = json.loads(raw)
        uid = os.getuid()
        base = Path("/var/tmp") / str(uid) / "slurm-dashboard-local"
        for name in tuple(os.environ):
            if name.startswith(("SBATCH_", "SQUEUE_")) or name == "SLURM_CLUSTERS":
                del os.environ[name]
        result = submit_deferred_renewal(
            request, base=base, uid=uid, actual_node=socket.gethostname().split(".", 1)[0],
            runner=SubprocessCommandRunner(cwd=base),
        )
    except Rejected as error:
        result = {"status": "error", "error": str(error)}
    except Exception:
        result = {"status": "error", "error": "deferred_renewal_unavailable"}
    print(json.dumps(result, separators=(",", ":")), flush=True)
    return int(result["status"] == "error")


if __name__ == "__main__":
    raise SystemExit(main())
