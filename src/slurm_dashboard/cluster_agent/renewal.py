"""Same-node autonomous-renewal planning with an explicit execution seam."""

from __future__ import annotations

import json
import os
import re
import shlex
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from slurm_dashboard.shared.slurm import renewal_submission_token

from .config import DEFAULT_RENEWAL_THRESHOLD_SECONDS
from .local_logs import _fsync_parent
from .paths import RuntimePaths, ensure_no_shared_paths
from .slurm import CommandRunner, SlurmCommandExecutor

_JOB_ID_RE = re.compile(r"^\d+(?:_[\d,\-\[\]]+)?(?:\+\d+)?$")
_NODE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_JOB_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_ACTIVE_STATES = {"RUNNING", "PENDING", "CONFIGURING", "COMPLETING", "SUSPENDED"}
_CANCELABLE_SUCCESSOR_STATES = {"PENDING", "CONFIGURING", "SUSPENDED"}
_RESOURCE_FLAGS = ("--nodes=1", "--ntasks=1", "--cpus-per-task=1", "--mem=64G")
_LAUNCHER_ARGV_INDEX = 12 + len(_RESOURCE_FLAGS)


class SuccessorAlreadyReserved(RuntimeError):
    """A current job already has a same-node successor reservation."""


@dataclass(frozen=True)
class RenewalRequest:
    current_job_id: str
    node_name: str
    release_dir: Path
    runtime_paths: RuntimePaths
    dataset_id: str
    release_id: str
    agent_instance_id: str
    stream_epoch: str
    release_sha256: str
    release_token_file: Path
    file_root: Path
    job_name: str = "slurm-dashboard-local-agent"
    profile: str = "default"
    partition: str = "servicelow"
    time_limit: str = "9-23:50:00"
    agent_port: int = 28765
    sample_interval_seconds: float = 5.0
    renewal_threshold_seconds: int = DEFAULT_RENEWAL_THRESHOLD_SECONDS

    def __post_init__(self) -> None:
        if not _JOB_ID_RE.fullmatch(self.current_job_id):
            raise ValueError("invalid Slurm job id")
        if not _NODE_RE.fullmatch(self.node_name):
            raise ValueError("invalid Slurm node name")
        for name, value in (
            ("job_name", self.job_name),
            ("profile", self.profile),
            ("partition", self.partition),
        ):
            if not _JOB_NAME_RE.fullmatch(value):
                raise ValueError(f"invalid renewal {name}")
        for name, value in (
            ("dataset_id", self.dataset_id),
            ("release_id", self.release_id),
            ("agent_instance_id", self.agent_instance_id),
            ("stream_epoch", self.stream_epoch),
        ):
            if not _JOB_NAME_RE.fullmatch(value):
                raise ValueError(f"invalid {name}")
        if not re.fullmatch(r"[0-9a-f]{64}", self.release_sha256):
            raise ValueError("invalid release_sha256")
        if not re.fullmatch(r"\d+-\d{2}:\d{2}:\d{2}", self.time_limit):
            raise ValueError("invalid renewal time_limit")
        if not 1 <= self.agent_port <= 65_535 or self.sample_interval_seconds <= 0:
            raise ValueError("invalid renewal port or sample interval")
        if self.renewal_threshold_seconds < 1:
            raise ValueError("invalid renewal threshold")
        if not self.runtime_paths.contains(self.release_token_file):
            raise ValueError("release_token_file must be inside the node-local runtime root")
        ensure_no_shared_paths((self.release_dir, self.runtime_paths.root, self.release_token_file))

    @property
    def launcher(self) -> Path:
        return self.release_dir / "bin" / "slurm-dashboard-agent"


@dataclass(frozen=True)
class RenewalPlan:
    predecessor_job_id: str
    node_name: str
    argv: tuple[str, ...]

    def is_allowlisted(self, *, allow_legacy: bool = False) -> bool:
        """Validate the scheduler options and the launcher argv stored in the ledger."""

        # Old records (with or without resource bounds and a comment token) are
        # kept for reconciliation and cancellation only.
        argv = self.argv
        current = len(argv) == 52
        if len(argv) in {50, 52}:
            if argv[12:_LAUNCHER_ARGV_INDEX] != _RESOURCE_FLAGS:
                return False
            argv = (*argv[:12], *argv[_LAUNCHER_ARGV_INDEX:])
        if not current and not allow_legacy:
            return False
        if current:
            launcher = Path(argv[12])
            if (
                argv[45] != "--renewal-threshold-seconds"
                or not re.fullmatch(r"[1-9][0-9]*", argv[46])
                or not launcher.anchor
                or ".." in launcher.parts
                or launcher != Path(argv[36]) / "bin" / "slurm-dashboard-agent"
            ):
                return False

        if (
            not _JOB_ID_RE.fullmatch(self.predecessor_job_id)
            or not _NODE_RE.fullmatch(self.node_name)
            or len(argv) != (48 if current else 46)
            or self.argv[0] != "sbatch"
        ):
            return False
        if any("\n" in part or "\r" in part or "\x00" in part for part in self.argv):
            return False
        expected_dependency = f"--dependency=afterany:{self.predecessor_job_id}"
        expected_node = f"--nodelist={self.node_name}"
        expected_flags = (
            "--runtime-root",
            "--dataset-id",
            "--release-id",
            "--agent-instance-id",
            "--node-name",
            "--stream-epoch",
            "--release-sha256",
            "--release-token-file",
            "--file-root",
            "--port",
            "--sample-interval",
            "--release-dir",
            "--job-name",
            "--profile",
            "--partition",
            "--time-limit",
        )
        expected_comment = (
            f"--comment={argv[40]}@{renewal_submission_token(self.predecessor_job_id)}"
        )
        legacy_comment = f"--comment={argv[40]}"
        return (
            self.argv[1] == "--parsable"
            and self.argv[2] == expected_dependency
            and self.argv[3] == expected_node
            and self.argv[4].startswith("--job-name=")
            and (
                self.argv[5] == expected_comment
                or (not current and allow_legacy and self.argv[5] == legacy_comment)
            )
            and self.argv[6].startswith("--partition=")
            and self.argv[7].startswith("--time=")
            and self.argv[8].startswith("--chdir=")
            and self.argv[9] == "--output=/dev/null"
            and self.argv[10] == "--error=/dev/null"
            and self.argv[11] == "--export=NONE"
            and Path(argv[12]).name == "slurm-dashboard-agent"
            and tuple(
                argv[index]
                for index in (13, 15, 17, 19, 21, 23, 25, 27, 29, 31, 33, 35, 37, 39, 41, 43)
            )
            == expected_flags
            and argv[14] == self.argv[8].removeprefix("--chdir=")
            and argv[22] == self.node_name
            and argv[-1] == "--renewal-enabled"
        )

    def submission_argv(self) -> tuple[str, ...]:
        if not self.is_allowlisted():
            raise ValueError("refusing a renewal command outside the allowlist")
        # Slurm spools a directly submitted script, changing its $0. Run the
        # immutable launcher in place so it finds the bundled Python beside it.
        launcher = shlex.join(self.argv[_LAUNCHER_ARGV_INDEX:])
        return (*self.argv[:_LAUNCHER_ARGV_INDEX], f"--wrap=exec {launcher}")


class RenewalLedger:
    """Atomic node-local reservation ledger; it never submits a job itself."""

    def __init__(self, path: Path) -> None:
        self._path = path

    def reserve(self, plan: RenewalPlan) -> None:
        """Durably reserve a predecessor before any caller may submit it.

        ``O_EXCL`` makes the one-successor rule hold across simultaneous agent
        processes on the same node.  A failed/corrupt ledger intentionally
        leaves the reservation marker behind (fail closed) rather than risking
        a duplicate ``afterany`` successor.
        """

        marker = self._reservation_marker(plan.predecessor_job_id)
        self._path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        records = self._read_records()
        prior = records.get(plan.predecessor_job_id)
        if prior is not None and prior.get("status") == "canceled":
            marker.unlink(missing_ok=True)
            _fsync_parent(marker)
        try:
            descriptor = os.open(str(marker), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError as error:
            raise SuccessorAlreadyReserved(
                f"successor already reserved for Slurm job {plan.predecessor_job_id}"
            ) from error
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            json.dump(
                {"node_name": plan.node_name, "argv": list(plan.argv)}, handle, sort_keys=True
            )
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        _fsync_parent(marker)
        records = self._read_records()
        existing = records.get(plan.predecessor_job_id)
        if existing is not None and existing.get("status") != "canceled":
            raise SuccessorAlreadyReserved(
                f"successor already reserved for Slurm job {plan.predecessor_job_id}"
            )
        records[plan.predecessor_job_id] = {
            "node_name": plan.node_name,
            "argv": list(plan.argv),
            "status": "reserved",
        }
        self._write_records(records)

    def mark_submitted(self, plan: RenewalPlan, successor_job_id: str) -> None:
        records = self._read_records()
        record = records.get(plan.predecessor_job_id)
        if record is None:
            recovered = self.reserved_plan(plan.predecessor_job_id)
            if recovered != plan:
                raise KeyError("cannot submit a renewal plan that was not reserved")
            record = {
                "node_name": plan.node_name,
                "argv": list(plan.argv),
                "status": "reserved",
            }
            records[plan.predecessor_job_id] = record
        record["status"] = "submitted"
        record["successor_job_id"] = successor_job_id
        self._write_records(records)

    def submitted_job_id(self, predecessor_job_id: str) -> str | None:
        record = self._read_records().get(predecessor_job_id)
        if record is None or record.get("status") != "submitted":
            return None
        job_id = record.get("successor_job_id")
        if not isinstance(job_id, str) or not job_id.isdigit():
            raise RuntimeError("renewal ledger contains an invalid successor job id")
        return job_id

    def submitted_plan(self, predecessor_job_id: str) -> tuple[RenewalPlan, str] | None:
        record = self._read_records().get(predecessor_job_id)
        if record is None or record.get("status") != "submitted":
            return None
        job_id = record.get("successor_job_id")
        if not isinstance(job_id, str) or not job_id.isdigit():
            raise RuntimeError("renewal ledger contains an invalid successor job id")
        return self._plan_from_record(predecessor_job_id, record), job_id

    def mark_canceled(
        self,
        plan: RenewalPlan,
        successor_job_id: str,
    ) -> None:
        records = self._read_records()
        record = records.get(plan.predecessor_job_id)
        if (
            record is None
            or record.get("status") != "submitted"
            or record.get("successor_job_id") != successor_job_id
            or self._plan_from_record(plan.predecessor_job_id, record) != plan
        ):
            raise KeyError("cannot cancel a successor that is not the submitted renewal")
        record["status"] = "canceled"
        self._write_records(records)

    def is_canceled(self, predecessor_job_id: str) -> bool:
        record = self._read_records().get(predecessor_job_id)
        return record is not None and record.get("status") == "canceled"

    def reserved_plan(self, predecessor_job_id: str) -> RenewalPlan | None:
        record = self._read_records().get(predecessor_job_id)
        if record is not None and record.get("status") != "reserved":
            return None
        if record is None:
            marker = self._reservation_marker(predecessor_job_id)
            if not marker.exists():
                return None
            try:
                loaded = json.loads(marker.read_text(encoding="utf-8"))
            except (OSError, ValueError, json.JSONDecodeError) as error:
                raise RuntimeError(
                    f"cannot safely read renewal reservation marker: {error}"
                ) from error
            if not isinstance(loaded, dict):
                raise RuntimeError("renewal reservation marker is not a mapping")
            record = loaded
        return self._plan_from_record(predecessor_job_id, record)

    @staticmethod
    def _plan_from_record(
        predecessor_job_id: str,
        record: Mapping[str, object],
    ) -> RenewalPlan:
        node_name = record.get("node_name")
        argv = record.get("argv")
        if (
            not isinstance(node_name, str)
            or not isinstance(argv, list)
            or not all(isinstance(item, str) for item in argv)
        ):
            raise RuntimeError("renewal ledger contains an invalid reserved plan")
        plan = RenewalPlan(predecessor_job_id, node_name, tuple(argv))
        if not plan.is_allowlisted(allow_legacy=True):
            raise RuntimeError("renewal ledger reserved plan is outside the allowlist")
        return plan

    def _read_records(self) -> dict[str, dict[str, object]]:
        if not self._path.exists():
            return {}
        try:
            loaded = json.loads(self._path.read_text(encoding="utf-8"))
            if not isinstance(loaded, dict):
                raise ValueError("renewal ledger is not a mapping")
            return loaded
        except (OSError, ValueError, json.JSONDecodeError) as error:
            raise RuntimeError(f"cannot safely read renewal ledger: {error}") from error

    def _write_records(self, records: Mapping[str, object]) -> None:
        self._path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        temporary = self._path.with_suffix(".json.partial")
        with temporary.open("w", encoding="utf-8", newline="\n") as handle:
            json.dump(records, handle, sort_keys=True, separators=(",", ":"))
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, self._path)
        _fsync_parent(self._path)

    def _reservation_marker(self, predecessor_job_id: str) -> Path:
        return self._path.parent / f"renewal-{predecessor_job_id}.reserved"


class RenewalPlanner:
    """Build/reserve exactly one safe successor; execution is opt-in elsewhere."""

    def __init__(self, ledger: RenewalLedger) -> None:
        self._ledger = ledger

    def recorded_successor(self, predecessor_job_id: str) -> tuple[str, str | None]:
        """Read durable renewal state without contacting Slurm or submitting work."""

        submitted = self._ledger.submitted_job_id(predecessor_job_id)
        if submitted is not None:
            return "submitted", submitted
        if self._ledger.is_canceled(predecessor_job_id):
            return "canceled", None
        reserved = self._ledger.reserved_plan(predecessor_job_id)
        return ("reserved", None) if reserved is not None else ("none", None)

    def verify_submitted_successor(
        self, predecessor_job_id: str, executor: SlurmCommandExecutor
    ) -> str | None:
        """Reconcile the exact durable successor without blindly submitting another."""
        submitted = self._ledger.submitted_plan(predecessor_job_id)
        if submitted is None:
            return None
        plan, successor_job_id = submitted
        state = self._query_exact_successor(plan, successor_job_id, executor)
        if state is None:
            # Respect an external cancellation just like an explicit UI cancel.
            # A manual submit can reopen this reservation through the normal path.
            self._ledger.mark_canceled(plan, successor_job_id)
        return state

    def reserve_same_node_successor(self, request: RenewalRequest) -> RenewalPlan:
        submission_token = renewal_submission_token(request.current_job_id)
        argv = (
            "sbatch",
            "--parsable",
            f"--dependency=afterany:{request.current_job_id}",
            f"--nodelist={request.node_name}",
            f"--job-name={request.job_name}",
            f"--comment={request.profile}@{submission_token}",
            f"--partition={request.partition}",
            f"--time={request.time_limit}",
            f"--chdir={request.runtime_paths.root}",
            "--output=/dev/null",
            "--error=/dev/null",
            "--export=NONE",
            *_RESOURCE_FLAGS,
            str(request.launcher),
            "--runtime-root",
            str(request.runtime_paths.root),
            "--dataset-id",
            request.dataset_id,
            "--release-id",
            request.release_id,
            "--agent-instance-id",
            request.agent_instance_id,
            "--node-name",
            request.node_name,
            "--stream-epoch",
            request.stream_epoch,
            "--release-sha256",
            request.release_sha256,
            "--release-token-file",
            str(request.release_token_file),
            "--file-root",
            str(request.file_root),
            "--port",
            str(request.agent_port),
            "--sample-interval",
            str(request.sample_interval_seconds),
            "--release-dir",
            str(request.release_dir),
            "--job-name",
            request.job_name,
            "--profile",
            request.profile,
            "--partition",
            request.partition,
            "--time-limit",
            request.time_limit,
            "--renewal-threshold-seconds",
            str(request.renewal_threshold_seconds),
            "--renewal-enabled",
        )
        plan = RenewalPlan(request.current_job_id, request.node_name, argv)
        if not plan.is_allowlisted():
            raise ValueError("renewal plan did not satisfy the command allowlist")
        self._ledger.reserve(plan)
        return plan

    def submit_reserved(self, plan: RenewalPlan, executor: SlurmCommandExecutor) -> str:
        """Explicitly execute a reserved plan; never called during import/startup."""

        argv = plan.submission_argv()
        try:
            successor_job_id = executor.run(argv, timeout_seconds=15).strip()
        except Exception as error:
            reconciled = self._reconcile_plan(plan, executor)
            if reconciled is not None:
                return reconciled
            raise RuntimeError(
                "renewal submission outcome is unknown; reservation was retained"
            ) from error
        if not successor_job_id.isdigit():
            reconciled = self._reconcile_plan(plan, executor)
            if reconciled is not None:
                return reconciled
            raise RuntimeError(
                "sbatch did not return a parsable successor job id; reservation was retained"
            )
        self._ledger.mark_submitted(plan, successor_job_id)
        return successor_job_id

    def reconcile_reserved(
        self,
        predecessor_job_id: str,
        executor: SlurmCommandExecutor,
    ) -> str | None:
        submitted = self._ledger.submitted_job_id(predecessor_job_id)
        if submitted is not None:
            return submitted
        plan = self._ledger.reserved_plan(predecessor_job_id)
        if plan is None:
            return None
        return self._reconcile_plan(plan, executor)

    def cancel_submitted(
        self,
        predecessor_job_id: str,
        expected_successor_job_id: str,
        executor: SlurmCommandExecutor,
    ) -> str:
        submitted = self._ledger.submitted_plan(predecessor_job_id)
        if submitted is None:
            if self._ledger.is_canceled(predecessor_job_id):
                return "already_canceled"
            raise RuntimeError("there is no submitted successor to cancel")
        plan, successor_job_id = submitted
        if successor_job_id != expected_successor_job_id:
            raise RuntimeError("successor Job changed; refresh before canceling")

        state = self._query_exact_successor(plan, successor_job_id, executor)
        if state is not None and state not in _CANCELABLE_SUCCESSOR_STATES:
            raise RuntimeError(
                f"successor Job {successor_job_id} is {state.lower()} and cannot be canceled safely"
            )
        if state is not None:
            executor.run(("scancel", successor_job_id), timeout_seconds=15)
            for attempt in range(3):
                if self._query_exact_successor(plan, successor_job_id, executor) is None:
                    break
                if attempt < 2:
                    time.sleep(0.25)
            else:
                raise RuntimeError(
                    "successor cancellation is not yet confirmed; the renewal ledger was preserved"
                )
        self._ledger.mark_canceled(plan, successor_job_id)
        return "canceled" if state is not None else "already_absent"

    @staticmethod
    def _query_exact_successor(
        plan: RenewalPlan,
        successor_job_id: str,
        executor: SlurmCommandExecutor,
    ) -> str | None:
        output = executor.run(
            (
                "squeue",
                "--noheader",
                f"--jobs={successor_job_id}",
                "--format=%i|%j|%k|%T|%E",
            ),
            timeout_seconds=10,
        )
        if not output.strip():
            return None
        lines = [line for line in output.splitlines() if line.strip()]
        if len(lines) != 1:
            raise RuntimeError("successor verification returned multiple scheduler records")
        fields = [field.strip() for field in lines[0].split("|")]
        if len(fields) != 5:
            raise RuntimeError("unexpected successor verification record format")
        job_id, job_name, comment, state, dependency = fields
        expected_name = plan.argv[4].removeprefix("--job-name=")
        expected_comment = plan.argv[5].removeprefix("--comment=")
        if (
            job_id != successor_job_id
            or job_name != expected_name
            or comment != expected_comment
            or state not in _ACTIVE_STATES
            or not re.search(
                rf"(?:^|,)afterany:{re.escape(plan.predecessor_job_id)}(?:\([^)]*\))?(?:,|$)",
                dependency,
            )
        ):
            raise RuntimeError("successor scheduler identity does not match the renewal ledger")
        return state

    def _reconcile_plan(
        self,
        plan: RenewalPlan,
        executor: SlurmCommandExecutor,
    ) -> str | None:
        job_name = plan.argv[4].removeprefix("--job-name=")
        comment = plan.argv[5].removeprefix("--comment=")
        legacy_comment = comment == plan.argv[plan.argv.index("--profile") + 1]
        output = executor.run(
            (
                "squeue",
                "--noheader",
                f"--name={job_name}",
                "--states=RUNNING,PENDING,CONFIGURING,COMPLETING,SUSPENDED",
                "--format=%i|%j|%k|%T|%E",
            ),
            timeout_seconds=10,
        )
        matches: list[str] = []
        for raw_line in output.splitlines():
            fields = [field.strip() for field in raw_line.split("|")]
            if len(fields) != 5:
                raise RuntimeError("unexpected renewal discovery record format")
            job_id, record_name, record_comment, state, dependency = fields
            if record_name != job_name or record_comment != comment:
                continue
            if not job_id.isdigit() or state not in _ACTIVE_STATES:
                raise RuntimeError("renewal discovery returned an invalid matching job")
            if legacy_comment and not re.search(
                rf"(?:^|,)afterany:{re.escape(plan.predecessor_job_id)}(?:\([^)]*\))?(?:,|$)",
                dependency,
            ):
                continue
            matches.append(job_id)
        if len(matches) > 1:
            raise RuntimeError("multiple matching renewal successors were discovered")
        if not matches:
            return None
        self._ledger.mark_submitted(plan, matches[0])
        return matches[0]


class CommandRunnerRenewalExecutor:
    """Adapt the runtime's bounded argv runner to the renewal executor contract."""

    def __init__(self, runner: CommandRunner) -> None:
        self._runner = runner

    def run(self, argv: Sequence[str], *, timeout_seconds: int) -> str:
        result = self._runner.run(argv, timeout_seconds=timeout_seconds)
        if result.returncode != 0:
            detail = result.stderr.strip() or result.stdout.strip()
            if argv[0] == "squeue" and "invalid job id specified" in detail.lower():
                return ""
            raise RuntimeError(detail or f"{argv[0]} renewal command failed")
        return result.stdout.strip()


def parse_slurm_remaining_seconds(value: str) -> int | None:
    """Parse `%L` output (`D-HH:MM:SS`, `HH:MM:SS`, or `MM:SS`)."""

    value = value.strip()
    if value in {"", "UNLIMITED", "NOT_SET", "N/A"}:
        return None
    days = 0
    clock = value
    if "-" in value:
        day_text, clock = value.split("-", 1)
        if not day_text.isdigit():
            raise ValueError("invalid Slurm remaining-time day")
        days = int(day_text)
    parts = clock.split(":")
    if len(parts) == 3:
        hours, minutes, seconds = parts
    elif len(parts) == 2:
        hours, minutes, seconds = "0", *parts
    else:
        raise ValueError("invalid Slurm remaining-time value")
    if not all(part.isdigit() for part in (hours, minutes, seconds)):
        raise ValueError("invalid Slurm remaining-time digits")
    if int(minutes) >= 60 or int(seconds) >= 60:
        raise ValueError("invalid Slurm remaining-time clock")
    return days * 86_400 + int(hours) * 3_600 + int(minutes) * 60 + int(seconds)
