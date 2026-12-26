"""Immutable configuration for a cluster-agent process."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from slurm_dashboard.shared.protocol import Cursor

from .capacity import CapacityBudget
from .paths import RuntimePaths

_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
DEFAULT_RENEWAL_THRESHOLD_SECONDS = 60 * 60


def _safe_identifier(name: str, value: str) -> str:
    if not _IDENTIFIER_RE.fullmatch(value):
        raise ValueError(f"{name} must contain only letters, numbers, dot, underscore, or hyphen")
    return value


@dataclass(frozen=True)
class AgentConfig:
    """Pure configuration; no environment or filesystem reads are implicit."""

    dataset_id: str
    release_id: str
    agent_instance_id: str
    runtime_paths: RuntimePaths
    node_name: str
    job_id: str
    stream_epoch: str = "epoch-1"
    release_token: str = ""
    release_sha256: str = ""
    release_dir: Path | None = None
    file_root: Path = Path("/var/tmp")
    login_host: str = "mgmt"
    sample_interval_seconds: float = 5.0
    # At the default five-second sampler this is one full checkpoint every six hours.
    checkpoint_interval_samples: int = 4_320
    renewal_enabled: bool = False
    renewal_check_interval_samples: int = 360
    renewal_threshold_seconds: int = DEFAULT_RENEWAL_THRESHOLD_SECONDS
    renewal_job_name: str = "slurm-dashboard-local-agent"
    renewal_profile: str = "default"
    renewal_partition: str = "servicelow"
    renewal_time_limit: str = "9-23:50:00"
    agent_port: int = 28765
    max_edit_file_bytes: int = 4 * 1024 * 1024
    max_upload_bytes: int = 4 * 1024 * 1024 * 1024
    capacity: CapacityBudget = field(default_factory=CapacityBudget)
    debug_log_bytes: int = 1 * 1024 * 1024
    audit_log_bytes: int = 4 * 1024 * 1024
    predecessor_cursor: Cursor | None = None
    release_token_file: Path | None = None

    def __post_init__(self) -> None:
        _safe_identifier("dataset_id", self.dataset_id)
        _safe_identifier("release_id", self.release_id)
        _safe_identifier("agent_instance_id", self.agent_instance_id)
        _safe_identifier("node_name", self.node_name)
        if not re.fullmatch(r"[0-9]+", self.job_id):
            raise ValueError("job_id must contain only decimal digits")
        _safe_identifier("stream_epoch", self.stream_epoch)
        if self.predecessor_cursor is not None:
            if self.predecessor_cursor.dataset_id != self.dataset_id:
                raise ValueError("predecessor_cursor must belong to the configured dataset")
            if self.predecessor_cursor.stream_epoch == self.stream_epoch:
                raise ValueError("predecessor_cursor must belong to a different stream epoch")
        _safe_identifier("login_host", self.login_host)
        if self.release_token and len(self.release_token) < 16:
            raise ValueError("release_token must contain at least 16 characters")
        if self.release_token_file is not None and (
            ".." in self.release_token_file.parts
            or not self.runtime_paths.contains(self.release_token_file)
        ):
            raise ValueError("release token file must be inside the node-local runtime root")
        if self.release_sha256 and not re.fullmatch(r"[0-9a-f]{64}", self.release_sha256):
            raise ValueError("release_sha256 must be empty or lower-case SHA-256")
        if self.renewal_enabled:
            if self.release_dir is None:
                raise ValueError("release_dir is required when renewal is enabled")
            if not self.release_dir.as_posix().startswith("/var/tmp/"):
                raise ValueError("renewal release_dir must be node-local below /var/tmp")
        if self.sample_interval_seconds <= 0:
            raise ValueError("sample_interval_seconds must be positive")
        if self.checkpoint_interval_samples < 1:
            raise ValueError("checkpoint_interval_samples must be positive")
        if self.renewal_check_interval_samples < 1 or self.renewal_threshold_seconds < 1:
            raise ValueError("renewal intervals must be positive")
        for name, value in (
            ("renewal_job_name", self.renewal_job_name),
            ("renewal_profile", self.renewal_profile),
            ("renewal_partition", self.renewal_partition),
        ):
            _safe_identifier(name, value)
        if not re.fullmatch(r"\d+-\d{2}:\d{2}:\d{2}", self.renewal_time_limit):
            raise ValueError("renewal_time_limit must use Slurm D-HH:MM:SS syntax")
        if not 1 <= self.agent_port <= 65_535:
            raise ValueError("agent_port must be between 1 and 65535")
        if self.max_edit_file_bytes <= 0 or self.max_upload_bytes <= 0:
            raise ValueError("file byte limits must be positive")
        if self.debug_log_bytes <= 0 or self.audit_log_bytes <= 0:
            raise ValueError("local log budgets must be positive")

    @classmethod
    def from_mapping(
        cls,
        values: Mapping[str, str],
        *,
        runtime_paths: RuntimePaths,
        capacity: CapacityBudget | None = None,
    ) -> AgentConfig:
        """Build config from an already-supplied mapping without reading os.environ."""

        required = ("dataset_id", "release_id", "agent_instance_id", "node_name", "job_id")
        missing = [name for name in required if not values.get(name)]
        if missing:
            raise ValueError(f"missing agent configuration: {', '.join(missing)}")
        return cls(
            dataset_id=values["dataset_id"],
            release_id=values["release_id"],
            agent_instance_id=values["agent_instance_id"],
            runtime_paths=runtime_paths,
            node_name=values["node_name"],
            job_id=values["job_id"],
            capacity=capacity or CapacityBudget(),
        )
