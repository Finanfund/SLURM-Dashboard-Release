"""One bounded, persistent OpenSSH tunnel owned by the Windows Host."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import shlex
import socket
import subprocess
import threading
import time
from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path, PurePath
from typing import Any, Protocol, TypeVar

from .submission import (
    SUBMISSION_SCRIPT,
    SubmissionResult,
    parse_submission_result,
    request_digest,
)

_LOGGER = logging.getLogger("slurm_dashboard.windows_host.tunnel")
_T = TypeVar("_T")
_ACTIVE_AGENT_STATES = {
    "RUNNING",
    "PENDING",
    "CONFIGURING",
    "COMPLETING",
    "SUSPENDED",
}
_AGENT_DISCOVERY_STATE_FILTER = "--states=RUNNING,PENDING,CONFIGURING,COMPLETING,SUSPENDED"

_MGMT_IDENTITY_SIGNAL_SCRIPT = r"""
pid=$1
expected=$2
expected_user=$3
signal_name=$4
[ "$signal_name" = "TERM" ] || [ "$signal_name" = "KILL" ] ||
  { printf 'invalid\t不支持的进程控制方式\n'; exit 5; }
[ -r "/proc/$pid/stat" ] || { printf 'stale\t进程已退出或PID已被复用, 请刷新后重试\n'; exit 3; }
stat_line=$(cat "/proc/$pid/stat" 2>/dev/null) || exit 3
rest=${stat_line##*) }
set -- $rest
shift 19 || exit 3
actual=$1
[ "$actual" = "$expected" ] || { printf 'stale\t进程已退出或PID已被复用, 请刷新后重试\n'; exit 3; }
actual_user=$(stat -c %U "/proc/$pid" 2>/dev/null) ||
  { printf 'stale\t进程已退出或PID已被复用, 请刷新后重试\n'; exit 3; }
[ "$actual_user" = "$expected_user" ] ||
  { printf 'denied\t进程所有者已变化, 请刷新后重试\n'; exit 4; }
if kill -"$signal_name" "$pid" 2>/dev/null; then
  printf 'ok\t已发送 %s 到进程 %s\n' "$signal_name" "$pid"
else
  printf 'denied\t无法控制进程 %s (可能无权限)\n' "$pid"
  exit 4
fi
"""


class DiscoveryError(RuntimeError):
    """A one-shot deployment discovery response was unsafe or unusable."""


class AmbiguousAgentError(DiscoveryError):
    pass


def _preauth_handshake_failure(completed: subprocess.CompletedProcess[Any]) -> bool:
    """Only banner exchange errors prove the remote command never started."""
    if completed.returncode != 255 or completed.stdout:
        return False
    detail = completed.stderr or ""
    if isinstance(detail, bytes):
        detail = detail.decode("utf-8", errors="replace")
    return any(
        re.match(r"^(?:kex|ssh)_exchange_identification:", line.strip())
        and any(word in line.lower() for word in ("reset", "closed", "timed out"))
        for line in detail.splitlines()
    )


@dataclass(frozen=True, slots=True)
class AgentDiscovery:
    job_id: str
    job_name: str
    profile: str
    state: str
    node: str
    reason: str = ""
    elapsed_seconds: int | None = None
    remaining_seconds: int | None = None


def _slurm_duration_seconds(value: str) -> int | None:
    text = value.strip()
    if not text or text.upper() in {"N/A", "UNLIMITED", "NOT_SET"}:
        return None
    day_text, separator, clock_text = text.rpartition("-")
    if not separator:
        day_text = "0"
        clock_text = text
    parts = clock_text.split(":")
    if len(parts) == 2:
        parts.insert(0, "0")
    if len(parts) != 3 or not day_text.isdigit() or not all(part.isdigit() for part in parts):
        return None
    hours, minutes, seconds = (int(part) for part in parts)
    if minutes >= 60 or seconds >= 60:
        return None
    return int(day_text) * 86_400 + hours * 3_600 + minutes * 60 + seconds


def agent_job_comment(profile: str, submission_token: str = "") -> str:
    return profile if not submission_token else f"{profile}@{submission_token}"


def parse_agent_discovery(
    output: str,
    *,
    job_name: str,
    profile: str,
    submission_token: str | None = None,
    expected_job_id: str | None = None,
    all_states: bool = False,
) -> AgentDiscovery | None:
    """Parse a one-shot deployment query; never used by runtime supervision."""
    matches: list[AgentDiscovery] = []
    for raw_line in output.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        fields = [field.strip() for field in line.split("|")]
        if len(fields) not in {5, 8}:
            raise DiscoveryError("unexpected agent discovery record format")
        if len(fields) == 5:
            job_id, record_name, record_profile, state, node = fields
            record = AgentDiscovery(
                job_id=job_id,
                job_name=record_name,
                profile=record_profile,
                state=state,
                node=node,
            )
        else:
            job_id, record_name, record_profile, state, node, reason, elapsed, remaining = fields
            record = AgentDiscovery(
                job_id=job_id,
                job_name=record_name,
                profile=record_profile,
                state=state,
                node=node,
                reason=reason,
                elapsed_seconds=_slurm_duration_seconds(elapsed),
                remaining_seconds=_slurm_duration_seconds(remaining),
            )
        expected_comment = agent_job_comment(profile, submission_token or "")
        comment_matches = (
            record.profile == expected_comment
            if submission_token is not None
            else record.profile == profile or record.profile.startswith(f"{profile}@")
        )
        if submission_token is not None and (
            record.job_name != job_name or not comment_matches
        ):
            continue
        if record.job_name != job_name or not comment_matches:
            raise DiscoveryError("agent discovery record does not match exact job name/profile")
        if (
            not record.job_id.isdigit()
            or (expected_job_id is not None and record.job_id != expected_job_id)
            or (not all_states and record.state not in _ACTIVE_AGENT_STATES)
            or not re.fullmatch(r"[A-Z_]+", record.state)
        ):
            raise DiscoveryError("agent discovery record has an invalid job id or state")
        if record.state == "RUNNING" and not record.node:
            raise DiscoveryError("running agent discovery record lacks a node")
        matches.append(record)
    if submission_token is not None or expected_job_id is not None:
        if len(matches) > 1:
            identity = "submission token" if submission_token is not None else "Job ID"
            raise AmbiguousAgentError(f"multiple agents match the exact {identity}")
        return matches[0] if matches else None
    by_state = {
        state: [record for record in matches if record.state == state]
        for state in _ACTIVE_AGENT_STATES
    }
    if any(len(records) > 1 for records in by_state.values()):
        raise AmbiguousAgentError("multiple matching dashboard agents discovered")
    for state in ("RUNNING", "CONFIGURING", "PENDING", "SUSPENDED", "COMPLETING"):
        if by_state[state]:
            return by_state[state][0]
    return None


def discovery_command(*, job_name: str, all_states: bool = False) -> tuple[str, ...]:
    """Build a one-shot deployment query, not a Host runtime health check."""
    return (
        "squeue",
        "--noheader",
        f"--name={job_name}",
        "--states=all" if all_states else _AGENT_DISCOVERY_STATE_FILTER,
        "--format=%i|%j|%k|%T|%N|%r|%M|%L",
    )


def known_job_command(*, job_id: str, job_name: str, all_states: bool = False) -> tuple[str, ...]:
    """Build one exact, user-triggered Job query for lifecycle control."""

    if not job_id.isdigit():
        raise ValueError("job_id must contain only decimal digits")
    return (
        "squeue",
        "--noheader",
        f"--jobs={job_id}",
        "--states=all" if all_states else _AGENT_DISCOVERY_STATE_FILTER,
        "--format=%i|%j|%k|%T|%N|%r|%M|%L",
    )


@dataclass(frozen=True, slots=True)
class TunnelConfig:
    ssh_executable: Path
    ssh_host: str
    ssh_user: str
    local_port: int
    remote_port: int
    remote_host: str = "127.0.0.1"
    loopback_host: str = "127.0.0.1"

    @classmethod
    def system_default(
        cls,
        *,
        ssh_host: str,
        ssh_user: str,
        local_port: int,
        remote_host: str,
        remote_port: int,
    ) -> TunnelConfig:
        system_root = Path(os.environ.get("SYSTEMROOT", r"C:\Windows"))
        return cls(
            ssh_executable=system_root / "System32" / "OpenSSH" / "ssh.exe",
            ssh_host=ssh_host,
            ssh_user=ssh_user,
            local_port=local_port,
            remote_host=remote_host,
            remote_port=remote_port,
        )

    def command(self) -> tuple[str, ...]:
        forward = f"{self.loopback_host}:{self.local_port}:{self.remote_host}:{self.remote_port}"
        return (
            str(self.ssh_executable),
            "-N",
            "-L",
            forward,
            "-o",
            "BatchMode=yes",
            "-o",
            "ExitOnForwardFailure=yes",
            "-o",
            "ServerAliveInterval=15",
            "-o",
            "ServerAliveCountMax=3",
            "-o",
            "ConnectTimeout=10",
            f"{self.ssh_user}@{self.ssh_host}",
        )


def select_available_loopback_port(preferred_port: int) -> int:
    """Use the configured private port when free, otherwise choose an ephemeral one."""

    if not 1 <= preferred_port <= 65_535:
        raise ValueError("preferred loopback port must be between 1 and 65535")
    for candidate in (preferred_port, 0):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            try:
                probe.bind(("127.0.0.1", candidate))
            except OSError:
                if candidate == preferred_port:
                    continue
                raise
            return int(probe.getsockname()[1])
    raise RuntimeError("no loopback port is available for the Agent tunnel")


class ManagedProcess(Protocol):
    def poll(self) -> int | None: ...

    def terminate(self) -> None: ...


class ProcessFactory(Protocol):
    def launch(self, command: Sequence[str]) -> ManagedProcess: ...


def _create_kill_on_close_job() -> int | None:
    if os.name != "nt":
        return None

    import ctypes
    from ctypes import wintypes

    class BasicLimitInformation(ctypes.Structure):
        _fields_ = (
            ("PerProcessUserTimeLimit", ctypes.c_longlong),
            ("PerJobUserTimeLimit", ctypes.c_longlong),
            ("LimitFlags", wintypes.DWORD),
            ("MinimumWorkingSetSize", ctypes.c_size_t),
            ("MaximumWorkingSetSize", ctypes.c_size_t),
            ("ActiveProcessLimit", wintypes.DWORD),
            ("Affinity", ctypes.c_size_t),
            ("PriorityClass", wintypes.DWORD),
            ("SchedulingClass", wintypes.DWORD),
        )

    class IoCounters(ctypes.Structure):
        _fields_ = tuple(
            (name, ctypes.c_ulonglong)
            for name in (
                "ReadOperationCount",
                "WriteOperationCount",
                "OtherOperationCount",
                "ReadTransferCount",
                "WriteTransferCount",
                "OtherTransferCount",
            )
        )

    class ExtendedLimitInformation(ctypes.Structure):
        _fields_ = (
            ("BasicLimitInformation", BasicLimitInformation),
            ("IoInfo", IoCounters),
            ("ProcessMemoryLimit", ctypes.c_size_t),
            ("JobMemoryLimit", ctypes.c_size_t),
            ("PeakProcessMemoryUsed", ctypes.c_size_t),
            ("PeakJobMemoryUsed", ctypes.c_size_t),
        )

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.CreateJobObjectW.argtypes = (wintypes.LPVOID, wintypes.LPCWSTR)
    kernel32.CreateJobObjectW.restype = wintypes.HANDLE
    kernel32.SetInformationJobObject.argtypes = (
        wintypes.HANDLE,
        ctypes.c_int,
        wintypes.LPVOID,
        wintypes.DWORD,
    )
    kernel32.SetInformationJobObject.restype = wintypes.BOOL
    handle = kernel32.CreateJobObjectW(None, None)
    if not handle:
        raise ctypes.WinError(ctypes.get_last_error())
    information = ExtendedLimitInformation()
    information.BasicLimitInformation.LimitFlags = 0x00002000
    if not kernel32.SetInformationJobObject(
        handle,
        9,
        ctypes.byref(information),
        ctypes.sizeof(information),
    ):
        error = ctypes.get_last_error()
        kernel32.CloseHandle(handle)
        raise ctypes.WinError(error)
    return int(handle)


def _assign_process_to_job(handle: int | None, process: subprocess.Popen[bytes]) -> None:
    if handle is None:
        return

    import ctypes
    from ctypes import wintypes

    process_handle = getattr(process, "_handle", None)
    if not isinstance(process_handle, int):
        raise RuntimeError("Windows process handle is unavailable")
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.AssignProcessToJobObject.argtypes = (wintypes.HANDLE, wintypes.HANDLE)
    kernel32.AssignProcessToJobObject.restype = wintypes.BOOL
    if not kernel32.AssignProcessToJobObject(handle, process_handle):
        raise ctypes.WinError(ctypes.get_last_error())


def _close_job_handle(handle: int | None) -> None:
    if handle is None:
        return

    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
    kernel32.CloseHandle.restype = wintypes.BOOL
    kernel32.CloseHandle(handle)


class _OwnedSubprocess:
    """Own one tunnel and its Windows kill-on-close job handle."""

    def __init__(self, process: subprocess.Popen[bytes], job_handle: int | None) -> None:
        self._process = process
        self._job_handle = job_handle

    def poll(self) -> int | None:
        result = self._process.poll()
        if result is not None:
            self._close_job()
        return result

    def terminate(self) -> None:
        try:
            if self._process.poll() is None:
                try:
                    self._process.terminate()
                except OSError:
                    if self._process.poll() is None:
                        raise
        finally:
            self._close_job()
        try:
            self._process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self._process.kill()
            self._process.wait(timeout=5)

    def _close_job(self) -> None:
        handle, self._job_handle = self._job_handle, None
        _close_job_handle(handle)

    def __del__(self) -> None:
        self._close_job()


class SubprocessFactory:
    """Hidden-window process launcher used by the standard Windows CLI."""

    def launch(self, command: Sequence[str]) -> ManagedProcess:
        creation_flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        job_handle = _create_kill_on_close_job()
        try:
            process = subprocess.Popen(
                tuple(command),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                creationflags=creation_flags,
            )
            try:
                _assign_process_to_job(job_handle, process)
            except Exception:
                process.terminate()
                raise
        except Exception:
            _close_job_handle(job_handle)
            raise
        return _OwnedSubprocess(process, job_handle)


@dataclass(slots=True)
class RestartBackoff:
    initial_seconds: float = 1.0
    max_seconds: float = 30.0
    failures: int = 0
    retry_after: float = 0.0

    def record_failure(self, now: float) -> None:
        delay = min(self.max_seconds, self.initial_seconds * (2**self.failures))
        self.failures += 1
        self.retry_after = now + delay

    def record_success(self) -> None:
        self.failures = 0
        self.retry_after = 0.0

    def ready(self, now: float) -> bool:
        return now >= self.retry_after


class RuntimeSupervisor:
    """Maintain one fixed loopback tunnel without remote discovery or polling."""

    def __init__(
        self,
        config: TunnelConfig,
        launcher: ProcessFactory,
        *,
        interval_seconds: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if interval_seconds <= 0:
            raise ValueError("tunnel supervision interval must be positive")
        self._config = config
        self._launcher = launcher
        self._interval_seconds = interval_seconds
        self._clock = clock
        self._process: ManagedProcess | None = None
        self._task: asyncio.Task[None] | None = None
        self._launched_at: float | None = None
        self._launch_stable = False
        self.backoff = RestartBackoff(initial_seconds=15.0, max_seconds=300.0)
        self.last_error: str | None = None

    @property
    def active_processes(self) -> int:
        return int(self._process is not None and self._process.poll() is None)

    def ensure_tunnel(self) -> bool:
        """Observe the local child and relaunch only after that child exits."""
        now = self._clock()
        if self._process is not None:
            exit_code = self._process.poll()
            if exit_code is None:
                if (
                    not self._launch_stable
                    and self._launched_at is not None
                    and now - self._launched_at >= 60.0
                ):
                    self.backoff.record_success()
                    self._launch_stable = True
                return True
            self.last_error = f"persistent SSH tunnel exited with status {exit_code}"
            self._process = None
            self._launched_at = None
            self._launch_stable = False
            self.backoff.record_failure(now)
            return False
        if not self.backoff.ready(now):
            return False
        try:
            self._process = self._launcher.launch(self._config.command())
        except Exception as exc:
            self._process = None
            self.last_error = f"{type(exc).__name__}: {exc}"
            _LOGGER.exception("persistent SSH tunnel launch failed")
            self.backoff.record_failure(now)
            return False
        self._launched_at = now
        self._launch_stable = False
        self.last_error = None
        return True

    async def start(self) -> None:
        """Start one local process-observation loop.

        The loop performs no network probe while the child is alive. End-to-end
        Agent health is owned by the existing sync and snapshot data paths.
        """
        if self._task is not None:
            return
        self.ensure_tunnel()
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        if self._process is not None and self._process.poll() is None:
            self._process.terminate()
        self._process = None
        self._launched_at = None
        self._launch_stable = False

    async def _run(self) -> None:
        while True:
            self.ensure_tunnel()
            await asyncio.sleep(self._interval_seconds)


@dataclass(frozen=True, slots=True)
class AgentJobConfig:
    namespace: str
    job_name: str
    profile: str
    release_dir: PurePath
    state_dir: PurePath
    launcher_script: PurePath
    dataset_id: str = "dataset"
    release_id: str = "release"
    release_sha256: str = "0000000000000000000000000000000000000000000000000000000000000000"
    agent_instance_id: str = "instance"
    stream_epoch: str = "epoch-1"
    file_root: PurePath = field(default_factory=lambda: PurePath("/home/example"))
    release_token: str = ""
    bundle_archive: Path | None = None
    bundle_sha256: str = ""
    partition: str = "servicelow"
    node: str | None = None
    time_limit: str = "9-23:50:00"
    memory_limit_gib: int = 64
    agent_port: int = 28765
    renewal_enabled: bool = True
    predecessor_stream_epoch: str | None = None
    predecessor_sequence: int | None = None
    predecessor_cursor_file: PurePath | None = None
    submission_token: str = ""

    @property
    def runtime_root(self) -> PurePath:
        return self.state_dir

    @property
    def ready_marker(self) -> PurePath:
        return self.state_dir / "deployments" / f"{self.release_id}.ready"

    def _validate(self) -> None:
        identifier = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
        for name, value in (
            ("namespace", self.namespace),
            ("job_name", self.job_name),
            ("profile", self.profile),
            ("dataset_id", self.dataset_id),
            ("release_id", self.release_id),
            ("agent_instance_id", self.agent_instance_id),
            ("stream_epoch", self.stream_epoch),
            ("partition", self.partition),
        ):
            if not identifier.fullmatch(value):
                raise ValueError(f"invalid {name}")
        if self.submission_token and not identifier.fullmatch(self.submission_token):
            raise ValueError("invalid submission_token")
        if not re.fullmatch(r"[0-9a-f]{64}", self.release_sha256):
            raise ValueError("release_sha256 must be a lower-case SHA-256")
        if self.bundle_sha256 and not re.fullmatch(r"[0-9a-f]{64}", self.bundle_sha256):
            raise ValueError("bundle_sha256 must be empty or a lower-case SHA-256")
        if not re.fullmatch(r"\d+-\d{2}:\d{2}:\d{2}", self.time_limit):
            raise ValueError("time_limit must use Slurm D-HH:MM:SS syntax")
        if not 1 <= self.agent_port <= 65_535:
            raise ValueError("agent_port must be between 1 and 65535")
        if self.memory_limit_gib <= 0:
            raise ValueError("memory_limit_gib must be positive")
        if self.node is not None and not identifier.fullmatch(self.node):
            raise ValueError("invalid node")
        if (self.predecessor_stream_epoch is None) != (self.predecessor_sequence is None):
            raise ValueError("predecessor epoch and sequence must be supplied together")
        if self.predecessor_cursor_file is not None:
            if self.predecessor_stream_epoch is None:
                raise ValueError("deferred predecessor cursor content is missing")
            if self.predecessor_cursor_file.parent != self.state_dir:
                raise ValueError("predecessor_cursor_file must belong to the stream state dir")
        if self.predecessor_stream_epoch is not None:
            if not identifier.fullmatch(self.predecessor_stream_epoch):
                raise ValueError("invalid predecessor_stream_epoch")
            if self.predecessor_stream_epoch == self.stream_epoch:
                raise ValueError("predecessor_stream_epoch must differ from stream_epoch")
            if self.predecessor_sequence is None or self.predecessor_sequence < 0:
                raise ValueError("predecessor_sequence must be non-negative")
        if not str(self.release_dir).startswith("/var/tmp/"):
            raise ValueError("release_dir must be node-local below /var/tmp")
        if not str(self.state_dir).startswith("/var/tmp/"):
            raise ValueError("state_dir must be node-local below /var/tmp")
        if self.launcher_script.parent.parent != self.release_dir:
            raise ValueError("launcher_script must belong to the immutable release")

    def sbatch_command(self) -> tuple[str, ...]:
        self._validate()
        launcher: tuple[str, ...] = (
            str(self.launcher_script),
            "--runtime-root",
            str(self.runtime_root),
            "--dataset-id",
            self.dataset_id,
            "--release-id",
            self.release_id,
            "--agent-instance-id",
            self.agent_instance_id,
            "--stream-epoch",
            self.stream_epoch,
            "--release-sha256",
            self.release_sha256,
            "--release-token-file",
            str(self.state_dir / "release-token"),
            "--file-root",
            str(self.file_root),
            "--port",
            str(self.agent_port),
            "--release-dir",
            str(self.release_dir),
            "--job-name",
            self.job_name,
            "--profile",
            self.profile,
            "--partition",
            self.partition,
            "--time-limit",
            self.time_limit,
        )
        if self.predecessor_cursor_file is not None:
            launcher += (
                "--predecessor-cursor-file",
                str(self.predecessor_cursor_file),
            )
        elif self.predecessor_stream_epoch is not None:
            assert self.predecessor_sequence is not None
            launcher += (
                "--predecessor-stream-epoch",
                self.predecessor_stream_epoch,
                "--predecessor-sequence",
                str(self.predecessor_sequence),
            )
        if self.renewal_enabled:
            launcher += ("--renewal-enabled",)
        marker = shlex.quote(str(self.ready_marker))
        launch = shlex.join(launcher)
        bootstrap = (
            "set -eu; "
            "attempt=0; "
            f"while [ ! -f {marker} ]; do "
            "attempt=$((attempt + 1)); "
            '[ "$attempt" -lt 1800 ] || exit 75; '
            "sleep 1; "
            "done; "
            f"exec {launch}"
        )
        command: tuple[str, ...] = (
            "sbatch",
            "--parsable",
            f"--job-name={self.job_name}",
            f"--comment={agent_job_comment(self.profile, self.submission_token)}",
            f"--partition={self.partition}",
            "--nodes=1",
            "--ntasks=1",
            "--cpus-per-task=1",
            f"--mem={self.memory_limit_gib}G",
            f"--time={self.time_limit}",
            "--chdir=/var/tmp",
            "--output=/dev/null",
            "--error=/dev/null",
            "--export=NONE",
            f"--wrap={bootstrap}",
        )
        if self.node is not None:
            command = (*command[:9], f"--nodelist={self.node}", *command[9:])
        return command


class LifecycleBackend(Protocol):
    async def runtime_uid(self) -> str: ...

    async def discover(self, command: Sequence[str]) -> str: ...

    async def stage(self, job: AgentJobConfig, discovery: AgentDiscovery) -> None: ...

    async def prepare_release(
        self, job: AgentJobConfig, discovery: AgentDiscovery, *, publish_current: bool = True,
    ) -> None: ...

    async def submit_deferred_successor(
        self, job: AgentJobConfig, discovery: AgentDiscovery, predecessor_release_id: str,
    ) -> str: ...

    async def activate_release(self, job: AgentJobConfig, discovery: AgentDiscovery) -> None: ...

    async def submit(self, command: Sequence[str]) -> str: ...

    async def submit_agent(self, job: AgentJobConfig) -> SubmissionResult: ...

    async def submission_status(
        self, job: AgentJobConfig, *, cancel: bool = False,
    ) -> SubmissionResult: ...

    async def cancel(self, job_id: str) -> str: ...

    async def mark_rollover_hold(self, job_id: str, comment: str) -> None: ...

    async def clear_rollover_hold(self, job_id: str, comment: str, *, release: bool) -> None: ...

    async def signal_mgmt_process(
        self,
        pid: int,
        start_ticks: int,
        *,
        force: bool,
    ) -> dict[str, object]: ...


class OpenSshLifecycleBackend:
    """Stage immutable releases through ProxyJump and submit through mgmt."""

    def __init__(
        self,
        tunnel: TunnelConfig,
        *,
        timeout_seconds: float = 30.0,
        discovery_retry_seconds: float = 1.0,
        preauth_retry_delays: tuple[float, ...] = (2.0, 6.0),
    ) -> None:
        if timeout_seconds <= 0 or discovery_retry_seconds < 0:
            raise ValueError("SSH lifecycle timeouts must be non-negative")
        self._tunnel = tunnel
        self._timeout_seconds = timeout_seconds
        self._discovery_retry_seconds = discovery_retry_seconds
        if len(preauth_retry_delays) > 2 or any(
            not 0 <= delay <= 30 for delay in preauth_retry_delays
        ):
            raise ValueError("pre-authentication retry is limited to two bounded delays")
        self._preauth_retry_delays = preauth_retry_delays
        self._command_context = threading.local()

    async def _owned_thread(self, function: Callable[..., _T], *args: Any) -> _T:
        """Do not abandon an SSH/SCP worker when its lifecycle task is canceled."""
        cancel = threading.Event()

        def invoke() -> _T:
            self._command_context.cancel = cancel
            try:
                return function(*args)
            finally:
                del self._command_context.cancel

        task = asyncio.create_task(asyncio.to_thread(invoke))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            cancel.set()
            with suppress(Exception, asyncio.CancelledError):
                await task
            raise

    def _run_owned_process(
        self, command: Sequence[str], *, check: bool, timeout: float,
        capture_output: bool = True, text: bool = False, input: str | None = None,
        creationflags: int = 0,
    ) -> subprocess.CompletedProcess[Any]:
        cancel = getattr(self._command_context, "cancel", None)
        if cancel is not None and cancel.is_set():
            raise RuntimeError("lifecycle command was canceled before launch")
        handle = _create_kill_on_close_job()
        try:
            with subprocess.Popen(
                tuple(command), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=text, creationflags=creationflags,
            ) as process:
                try:
                    _assign_process_to_job(handle, process)
                    deadline = time.monotonic() + timeout
                    pending_input = input
                    while True:
                        if cancel is not None and cancel.is_set():
                            raise RuntimeError("lifecycle command was canceled")
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise subprocess.TimeoutExpired(tuple(command), timeout)
                        try:
                            stdout, stderr = process.communicate(
                                pending_input, timeout=min(0.1, remaining)
                            )
                            break
                        except subprocess.TimeoutExpired:
                            pending_input = None
                except BaseException as exc:
                    _close_job_handle(handle)
                    handle = None
                    with suppress(OSError):
                        process.kill()
                    stdout, stderr = process.communicate()
                    if isinstance(exc, subprocess.TimeoutExpired):
                        exc.stdout, exc.stderr = stdout, stderr
                    raise
                result = subprocess.CompletedProcess(command, process.returncode, stdout, stderr)
                if check:
                    result.check_returncode()
                return result
        finally:
            _close_job_handle(handle)

    def _run_ssh_process(
        self, command: Sequence[str], *, check: bool, timeout: float,
        capture_output: bool = True, text: bool = False, input: str | None = None,
        creationflags: int = 0,
    ) -> subprocess.CompletedProcess[Any]:
        deadline = time.monotonic() + timeout
        cancel = getattr(self._command_context, "cancel", None) or threading.Event()
        completed: subprocess.CompletedProcess[Any] | None = None
        for attempt in range(len(self._preauth_retry_delays) + 1):
            if attempt:
                delay = self._preauth_retry_delays[attempt - 1]
                if time.monotonic() + delay >= deadline:
                    break
                _LOGGER.warning(
                    "SSH handshake rejected before authentication; retry %s/2 after %.1fs",
                    attempt, delay,
                )
                if cancel.wait(delay):
                    raise RuntimeError("lifecycle command was canceled during SSH backoff")
            remaining = timeout if attempt == 0 else deadline - time.monotonic()
            if remaining <= 0:
                break
            completed = self._run_owned_process(
                command, check=False, timeout=remaining, capture_output=capture_output,
                text=text, input=input, creationflags=creationflags,
            )
            if not _preauth_handshake_failure(completed):
                break
        assert completed is not None
        if check and completed.returncode:
            raise subprocess.CalledProcessError(
                completed.returncode, tuple(command), output=completed.stdout,
                stderr=completed.stderr,
            )
        return completed

    async def runtime_uid(self) -> str:
        value = (await self._remote(("id", "-u"))).strip()
        if not re.fullmatch(r"[1-9]\d*", value):
            raise DiscoveryError("remote runtime UID is not a positive integer")
        return value

    async def discover(self, command: Sequence[str]) -> str:
        completed: subprocess.CompletedProcess[str] | None = None
        last_error: subprocess.TimeoutExpired | OSError | None = None
        discovery_timeout = min(self._timeout_seconds, 12.0)
        for attempt in range(2):
            try:
                completed = await self._owned_thread(
                    self._run_remote,
                    command,
                    None,
                    False,
                    discovery_timeout,
                )
            except (subprocess.TimeoutExpired, OSError) as exc:
                last_error = exc
                if attempt == 0:
                    await asyncio.sleep(self._discovery_retry_seconds)
                    continue
            if (completed is not None and completed.returncode == 255 and attempt == 0
                    and not _preauth_handshake_failure(completed)):
                await asyncio.sleep(self._discovery_retry_seconds)
                continue
            break
        if completed is None:
            raise DiscoveryError(
                "Login-node SSH query failed after one bounded retry"
            ) from last_error
        if completed.returncode == 0:
            return completed.stdout
        detail = f"{completed.stdout}\n{completed.stderr}".lower()
        if (
            completed.returncode != 255
            and command and command[0] == "squeue"
            and "invalid job id specified" in detail
        ):
            return ""
        raise subprocess.CalledProcessError(
            completed.returncode,
            tuple(command),
            output=completed.stdout,
            stderr=completed.stderr,
        )

    async def stage(self, job: AgentJobConfig, discovery: AgentDiscovery) -> None:
        """Transfer, verify and atomically activate one release on its allocated node."""

        await self.prepare_release(job, discovery)
        await self.activate_release(job, discovery)

    async def prepare_release(
        self, job: AgentJobConfig, discovery: AgentDiscovery, *, publish_current: bool = True,
    ) -> None:
        """Install and verify without releasing the allocation's waiting launcher."""

        job._validate()
        if discovery.state != "RUNNING" or not discovery.node:
            raise DiscoveryError("a release can only be staged to one running allocation")
        archive = job.bundle_archive
        if archive is None or not archive.is_file():
            raise DiscoveryError("the local cluster bundle archive is missing")
        if not job.bundle_sha256:
            raise DiscoveryError("the cluster bundle transport digest is missing")
        local_digest = await asyncio.to_thread(_sha256_file, archive)
        if local_digest != job.bundle_sha256:
            raise DiscoveryError("the local cluster bundle digest does not match configuration")
        if len(job.release_token) < 16:
            raise DiscoveryError("the release token is missing or too short")

        release_marker = (
            job.ready_marker if publish_current else job.release_dir / "manifest.json"
        )
        if await self._compute_exists(discovery.node, release_marker):
            release_q = shlex.quote(str(job.release_dir))
            existing_release_check = (
                "set -eu; "
                f"test ! -L {release_q}; "
                f"printf '%s  %s/manifest.json\\n' {shlex.quote(job.release_sha256)} "
                f"{release_q} | sha256sum -c -; "
                f"{release_q}/runtime/bin/python3 -B "
                f"{release_q}/bin/verify-bundle.py --root {release_q}; "
                f"test -x {shlex.quote(str(job.launcher_script))}"
            )
            await self._compute(discovery.node, ("sh", "-lc", existing_release_check))
            return

        deployments = job.state_dir / "deployments"
        staging = job.state_dir / "staging"
        await self._compute(
            discovery.node,
            (
                "install",
                "-d",
                "-m",
                "700",
                str(job.runtime_root),
                str(job.state_dir),
                str(deployments),
                str(staging),
                str(job.release_dir.parent),
            ),
        )
        remote_archive = staging / f"{job.release_id}-{discovery.job_id}.tar.gz"
        await self._copy_to_compute(discovery.node, archive, remote_archive)

        archive_q = shlex.quote(str(remote_archive))
        release_q = shlex.quote(str(job.release_dir))
        partial_q = shlex.quote(f"{job.release_dir}.partial-{discovery.job_id}")
        parent_q = shlex.quote(str(job.release_dir.parent))
        current_q = shlex.quote(str(job.runtime_root / "current"))
        link_q = shlex.quote(str(job.runtime_root / f".current-{discovery.job_id}"))
        publish = (
            f"rm -f -- {link_q}; "
            f"ln -s -- {release_q} {link_q}; "
            f"mv -Tf -- {link_q} {current_q}; "
            if publish_current else ""
        )
        verify_script = (
            "set -eu; "
            f"printf '%s  %s\\n' {shlex.quote(job.bundle_sha256)} {archive_q} "
            "| sha256sum -c -; "
            f"rm -rf -- {partial_q}; "
            f"install -d -m 700 -- {partial_q}; "
            f"tar -xzf {archive_q} -C {partial_q}; "
            f"printf '%s  %s/manifest.json\\n' {shlex.quote(job.release_sha256)} {partial_q} "
            "| sha256sum -c -; "
            f"{partial_q}/runtime/bin/python3 -B {partial_q}/bin/verify-bundle.py "
            f"--root {partial_q}; "
            f"test ! -L {release_q}; "
            f"if [ -e {release_q} ]; then "
            f"printf '%s  %s/manifest.json\\n' {shlex.quote(job.release_sha256)} "
            f"{release_q} | sha256sum -c -; "
            f"{release_q}/runtime/bin/python3 -B {release_q}/bin/verify-bundle.py "
            f"--root {release_q}; "
            f"rm -rf -- {partial_q}; "
            f"else mv -- {partial_q} {release_q}; fi; "
            f"{publish}"
            f"rm -f -- {archive_q}; "
            f"test -x {shlex.quote(str(job.launcher_script))}; "
            f"test -d {parent_q}"
        )
        await self._compute(discovery.node, ("sh", "-lc", verify_script))

    async def submit_deferred_successor(
        self, job: AgentJobConfig, discovery: AgentDiscovery, predecessor_release_id: str,
    ) -> str:
        job._validate()
        if (
            discovery.state != "RUNNING" or not discovery.node
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", predecessor_release_id)
        ):
            raise DiscoveryError("a deferred successor requires an exact running predecessor")
        script = Path(__file__).with_name("deferred-renewal.py")
        if not script.is_file():
            script = Path(__file__).resolve().parents[3] / "packaging/cluster/deferred-renewal.py"
        old_release = job.release_dir.parent / predecessor_release_id
        python_path = f"{old_release / 'app'}:{old_release / 'vendor'}"
        payload = json.dumps({
            "predecessor_job_id": discovery.job_id,
            "node_name": discovery.node,
            "release_dir": str(job.release_dir),
            "runtime_root": str(job.runtime_root),
            "dataset_id": job.dataset_id,
            "release_id": job.release_id,
            "agent_instance_id": job.agent_instance_id,
            "stream_epoch": job.stream_epoch,
            "release_sha256": job.release_sha256,
            "release_token_file": str(job.runtime_root / "release-token"),
            "file_root": str(job.file_root),
            "job_name": job.job_name,
            "profile": job.profile,
            "partition": job.partition,
            "time_limit": job.time_limit,
            "agent_port": job.agent_port,
            "sample_interval_seconds": 5.0,
        })
        try:
            response = await self._compute(
                discovery.node,
                (
                    "env", "PYTHONNOUSERSITE=1", f"PYTHONPATH={python_path}",
                    str(old_release / "runtime/bin/python3"), "-B", "-c",
                    script.read_text(encoding="utf-8"),
                ),
                input_text=payload,
            )
        except subprocess.CalledProcessError as error:
            code = ""
            with suppress(ValueError):
                failure = json.loads(error.stdout or "")
                if isinstance(failure, dict) and failure.get("status") == "error":
                    candidate = failure.get("error")
                    if isinstance(candidate, str) and re.fullmatch(r"[a-z_]{1,64}", candidate):
                        code = f" ({candidate})"
            raise DiscoveryError(f"新版续接提交未确认{code}") from error
        except (OSError, subprocess.SubprocessError) as error:
            raise DiscoveryError("无法确认新版续接提交结果, 请先核对原续接记录") from error
        try:
            result = json.loads(response)
        except ValueError as error:
            raise DiscoveryError("新版续接返回了无法确认的结果") from error
        successor_id = result.get("successor_job_id") if isinstance(result, dict) else None
        if (
            not isinstance(successor_id, str) or not successor_id.isdigit()
            or result.get("status") not in ("submitted", "existing")
        ):
            raise DiscoveryError("新版续接未返回可确认的 Slurm 作业号")
        return successor_id

    async def activate_release(
        self,
        job: AgentJobConfig,
        discovery: AgentDiscovery,
    ) -> None:
        """Release a prepared allocation using its final durable predecessor cursor."""

        job._validate()
        if discovery.state != "RUNNING" or not discovery.node:
            raise DiscoveryError("a release can only be activated on one running allocation")
        if len(job.release_token) < 16:
            raise DiscoveryError("the release token is missing or too short")

        deployments = job.state_dir / "deployments"
        token_path = job.state_dir / "release-token"
        token_tmp = job.state_dir / f".release-token-{discovery.job_id}.partial"
        marker_tmp = deployments / f".{job.release_id}-{discovery.job_id}.partial"
        cursor_path = job.predecessor_cursor_file
        cursor_tmp = (
            job.state_dir / f".predecessor-cursor-{discovery.job_id}.partial"
            if cursor_path is not None
            else None
        )
        cursor_document = ""
        cursor_script = ""
        if cursor_path is not None:
            assert job.predecessor_stream_epoch is not None
            assert job.predecessor_sequence is not None
            cursor_document = json.dumps(
                {
                    "dataset_id": job.dataset_id,
                    "stream_epoch": job.predecessor_stream_epoch,
                    "sequence": job.predecessor_sequence,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            assert cursor_tmp is not None
            cursor_script = (
                "IFS= read -r predecessor_cursor; "
                '[ -n "$predecessor_cursor" ]; '
                f"printf '%s\\n' \"$predecessor_cursor\" > "
                f"{shlex.quote(str(cursor_tmp))}; "
                f"chmod 600 {shlex.quote(str(cursor_tmp))}; "
                f"mv -f -- {shlex.quote(str(cursor_tmp))} "
                f"{shlex.quote(str(cursor_path))}; "
            )
        token_script = (
            "set -eu; umask 077; "
            "IFS= read -r token; "
            '[ "${#token}" -ge 16 ]; '
            f"printf '%s\\n' \"$token\" > {shlex.quote(str(token_tmp))}; "
            f"chmod 600 {shlex.quote(str(token_tmp))}; "
            f"mv -f -- {shlex.quote(str(token_tmp))} {shlex.quote(str(token_path))}; "
            f"{cursor_script}"
            f"printf '%s\\n' {shlex.quote(discovery.job_id)} > "
            f"{shlex.quote(str(marker_tmp))}; "
            f"mv -f -- {shlex.quote(str(marker_tmp))} "
            f"{shlex.quote(str(job.ready_marker))}"
        )
        await self._compute(
            discovery.node,
            ("sh", "-lc", token_script),
            input_text=(
                f"{job.release_token}\n{cursor_document}\n"
                if cursor_path is not None
                else f"{job.release_token}\n"
            ),
        )

    async def submit(self, command: Sequence[str]) -> str:
        return await self._remote(command)

    async def submit_agent(self, job: AgentJobConfig) -> SubmissionResult:
        return await self._submission_request(job, "submit")

    async def submission_status(
        self, job: AgentJobConfig, *, cancel: bool = False,
    ) -> SubmissionResult:
        return await self._submission_request(job, "cancel" if cancel else "inspect")

    async def _submission_request(self, job: AgentJobConfig, operation: str) -> SubmissionResult:
        command = job.sbatch_command()
        digest = request_digest(command)
        request = json.dumps({
            "operation": operation, "namespace": job.namespace, "token": job.submission_token,
            "command": command, "request_sha256": digest,
        })
        completed = await self._owned_thread(
            self._run_remote, ("python3", "-c", SUBMISSION_SCRIPT), request, True,
            max(90.0, self._timeout_seconds),
        )
        return parse_submission_result(completed.stdout, digest)

    async def cancel(self, job_id: str) -> str:
        if not job_id.isdigit():
            raise ValueError("job_id must contain only decimal digits")
        return await self._remote(("scancel", job_id))

    async def mark_rollover_hold(self, job_id: str, comment: str) -> None:
        if not job_id.isdigit() or not re.fullmatch(r"[\w.@-]+", comment, re.ASCII):
            raise ValueError("invalid rollover hold identity")
        command = ("scontrol", "update", f"JobId={job_id}", "Priority=0", f"Comment={comment}")
        await self._remote(command)

    async def clear_rollover_hold(self, job_id: str, comment: str, *, release: bool) -> None:
        if not job_id.isdigit() or not re.fullmatch(r"[\w.@-]+", comment, re.ASCII):
            raise ValueError("invalid rollover hold identity")
        if release:
            await self._remote(("scontrol", "release", job_id))
        await self._remote(("scontrol", "update", f"JobId={job_id}", f"Comment={comment}"))

    async def signal_mgmt_process(
        self,
        pid: int,
        start_ticks: int,
        *,
        force: bool,
    ) -> dict[str, object]:
        if (
            not isinstance(pid, int)
            or isinstance(pid, bool)
            or pid <= 1
            or not isinstance(start_ticks, int)
            or isinstance(start_ticks, bool)
            or start_ticks <= 0
        ):
            raise ValueError("invalid or stale process identity")
        account_user = self._tunnel.ssh_user
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.-]{0,63}", account_user):
            raise ValueError("invalid SSH account user")
        signal_name = "KILL" if force else "TERM"
        completed = await self._owned_thread(
            self._run_remote,
            ("bash", "-s", "--", str(pid), str(start_ticks), account_user, signal_name),
            _MGMT_IDENTITY_SIGNAL_SCRIPT,
            False,
        )
        output = (completed.stdout or completed.stderr or "").strip()
        status, separator, message = output.partition("\t")
        success = completed.returncode == 0 and status == "ok"
        if not separator:
            message = output or "mgmt process controller returned no result"
        return {
            "success": success,
            "message": message,
            "signal": signal_name,
        }

    async def _remote(self, command: Sequence[str]) -> str:
        completed = await self._owned_thread(self._run_remote, command, None, True)
        return completed.stdout

    def _run_remote(
        self,
        command: Sequence[str],
        input_text: str | None,
        check: bool,
        timeout_seconds: float | None = None,
    ) -> subprocess.CompletedProcess[str]:
        target = f"{self._tunnel.ssh_user}@{self._tunnel.ssh_host}"
        ssh_command = (
            str(self._tunnel.ssh_executable),
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=10",
            "-o",
            "ConnectionAttempts=1",
            "-o",
            "ServerAliveInterval=5",
            "-o",
            "ServerAliveCountMax=2",
            target,
            "--",
            shlex.join(command),
        )
        return self._run_ssh_process(
            ssh_command,
            check=check,
            capture_output=True,
            text=True,
            input=input_text,
            timeout=self._timeout_seconds if timeout_seconds is None else timeout_seconds,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )

    async def _compute(
        self,
        node: str,
        command: Sequence[str],
        *,
        input_text: str | None = None,
    ) -> str:
        completed = await self._owned_thread(
            self._run_compute,
            node,
            command,
            input_text,
            True,
        )
        return completed.stdout

    async def _compute_exists(self, node: str, path: PurePath) -> bool:
        completed = await self._owned_thread(
            self._run_compute,
            node,
            ("test", "-f", str(path)),
            None,
            False,
        )
        return completed.returncode == 0

    def _run_compute(
        self,
        node: str,
        command: Sequence[str],
        input_text: str | None,
        check: bool,
    ) -> subprocess.CompletedProcess[str]:
        proxy = f"{self._tunnel.ssh_user}@{self._tunnel.ssh_host}"
        target = f"{self._tunnel.ssh_user}@{node}"
        return self._run_ssh_process(
            (
                str(self._tunnel.ssh_executable),
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=10",
                "-o",
                "StrictHostKeyChecking=accept-new",
                "-J",
                proxy,
                target,
                "--",
                shlex.join(command),
            ),
            check=check,
            capture_output=True,
            text=True,
            input=input_text,
            timeout=self._timeout_seconds,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )

    async def _copy_to_compute(
        self,
        node: str,
        source: Path,
        destination: PurePath,
    ) -> None:
        executable = self._tunnel.ssh_executable.with_name("scp.exe")
        proxy = f"{self._tunnel.ssh_user}@{self._tunnel.ssh_host}"
        target = f"{self._tunnel.ssh_user}@{node}:{destination}"

        def copy() -> None:
            self._run_ssh_process(
                (
                    str(executable),
                    "-q",
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "ConnectTimeout=10",
                    "-o",
                    "StrictHostKeyChecking=accept-new",
                    "-o",
                    f"ProxyJump={proxy}",
                    str(source),
                    target,
                ),
                check=True,
                capture_output=True,
                timeout=max(self._timeout_seconds, 600.0),
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )

        await self._owned_thread(copy)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()
