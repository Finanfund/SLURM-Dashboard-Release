"""Runtime paths for the Linux agent.

Path construction is intentionally lexical: importing this module and
constructing ``RuntimePaths`` never reads mounts or creates directories.
"""

from __future__ import annotations

import os
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path


class UnsafeRuntimeRoot(ValueError):
    """Raised when normal agent state would be rooted on shared storage."""


_SHARED_PATH_PREFIXES = (
    "/share",
    "/nfs",
    "/net",
    "/mnt/nfs",
    "/mnt/share",
    "/afs",
)
_SHARED_FILESYSTEM_TYPES = {
    "nfs",
    "nfs4",
    "cifs",
    "smbfs",
    "sshfs",
    "fuse.sshfs",
    "lustre",
    "ceph",
    "glusterfs",
    "afs",
}


def _normalise_for_policy(path: str | Path) -> str:
    return str(path).replace("\\", "/").rstrip("/") or "/"


def is_shared_runtime_root(path: str | Path) -> bool:
    """Return whether a path is clearly a shared/NFS-style runtime root.

    This deliberately catches unambiguous shared prefixes without attempting
    to guess every site's mount topology.  ``assert_node_local_mount`` adds
    the runtime mount-table check when Linux starts the process.
    """

    value = _normalise_for_policy(path)
    if value.startswith("//"):
        return True
    return any(
        value == prefix or value.startswith(f"{prefix}/") for prefix in _SHARED_PATH_PREFIXES
    )


def assert_node_local_mount(path: str | Path, *, mounts_path: Path = Path("/proc/mounts")) -> None:
    """Reject a runtime root mounted on a known shared filesystem type.

    The check is best-effort on non-Linux development hosts where
    ``/proc/mounts`` is absent.  It is invoked only during explicit startup,
    never while importing or constructing configuration.
    """

    if is_shared_runtime_root(path):
        raise UnsafeRuntimeRoot(f"runtime root must be node-local, not shared: {path}")
    try:
        lines = mounts_path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return

    candidate = _normalise_for_policy(path)
    mounted: list[tuple[int, str]] = []
    for line in lines:
        fields = line.split()
        if len(fields) < 3:
            continue
        mountpoint = fields[1].replace("\\040", " ")
        fs_type = fields[2].lower()
        mountpoint_policy = _normalise_for_policy(mountpoint)
        if candidate == mountpoint_policy or candidate.startswith(f"{mountpoint_policy}/"):
            mounted.append((len(mountpoint_policy), fs_type))
    if mounted and max(mounted)[1] in _SHARED_FILESYSTEM_TYPES:
        raise UnsafeRuntimeRoot(
            f"runtime root is mounted on shared filesystem {max(mounted)[1]}: {path}"
        )


@dataclass(frozen=True)
class RuntimePaths:
    """All mutable agent paths below one node-local root."""

    root: Path

    @classmethod
    def default_for_uid(cls, uid: int | str | None = None) -> RuntimePaths:
        """Return the required node-local default without touching the disk."""

        resolved_uid = os.getuid() if uid is None and hasattr(os, "getuid") else uid
        if resolved_uid is None:
            raise ValueError("uid is required on platforms without os.getuid")
        return cls.from_root(Path("/var/tmp") / str(resolved_uid) / "slurm-dashboard-local")

    @classmethod
    def from_root(cls, root: str | Path) -> RuntimePaths:
        path = Path(root)
        if is_shared_runtime_root(path):
            raise UnsafeRuntimeRoot(f"runtime root must be node-local, not shared: {path}")
        return cls(root=path)

    @property
    def state(self) -> Path:
        return self.root / "state"

    @property
    def outbox(self) -> Path:
        return self.root / "outbox"

    @property
    def checkpoints(self) -> Path:
        return self.root / "checkpoints"

    @property
    def logs(self) -> Path:
        return self.root / "logs"

    @property
    def releases(self) -> Path:
        return self.root / "releases"

    @property
    def renewal_ledger(self) -> Path:
        return self.state / "renewal-ledger.json"

    @property
    def release_token(self) -> Path:
        return self.state / "release-token"

    @property
    def debug_log(self) -> Path:
        return self.logs / "debug.jsonl"

    @property
    def audit_log(self) -> Path:
        return self.logs / "audit.jsonl"

    def mutable_directories(self) -> tuple[Path, ...]:
        return (self.root, self.state, self.outbox, self.checkpoints, self.logs, self.releases)

    def ensure_layout(self) -> None:
        """Create mutable directories after configuration has been validated.

        The agent calls this only from ``AgentRuntime.start``.  Keeping it
        separate prevents accidental NFS access from imports or test discovery.
        """

        assert_node_local_mount(self.root)
        for directory in self.mutable_directories():
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)

    def contains(self, child: str | Path) -> bool:
        """Lexically test whether a path is below the runtime root."""

        try:
            Path(child).relative_to(self.root)
        except ValueError:
            return False
        return True


def ensure_no_shared_paths(paths: Iterable[str | Path]) -> None:
    """Validate a small explicit set of paths used by an operation."""

    for path in paths:
        if is_shared_runtime_root(path):
            raise UnsafeRuntimeRoot(f"shared path is not valid for agent runtime: {path}")
