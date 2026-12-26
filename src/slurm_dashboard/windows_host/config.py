"""Typed, side-effect-free configuration for the Windows host."""

from __future__ import annotations

import ipaddress
import os
import sys
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit


@dataclass(frozen=True, slots=True)
class RuntimePaths:
    """All mutable host paths.

    Constructing this value deliberately does not create any directory.  The
    application lifespan owns that transition via :meth:`ensure_runtime_dirs`.
    """

    data_root: Path
    settings_file: Path
    credentials_file: Path
    remote_credentials_file: Path
    log_dir: Path
    cache_dir: Path
    history_dir: Path
    render_dir: Path
    file_operations_db: Path
    trash_dir: Path
    audit_log_file: Path
    application_log_file: Path
    cluster_lifecycle_file: Path
    template_dir: Path
    static_dir: Path

    @classmethod
    def for_data_root(cls, data_root: Path, asset_root: Path) -> RuntimePaths:
        return cls(
            data_root=data_root,
            settings_file=data_root / "settings.json",
            credentials_file=data_root / "credentials.json",
            remote_credentials_file=data_root / "remote-credentials.json",
            log_dir=data_root / "logs",
            cache_dir=data_root / "cache",
            history_dir=data_root / "history",
            render_dir=data_root / "rendered",
            file_operations_db=data_root / "file_operations.sqlite3",
            trash_dir=data_root / "trash",
            audit_log_file=data_root / "logs" / "audit.jsonl",
            application_log_file=data_root / "logs" / "dashboard.jsonl",
            cluster_lifecycle_file=data_root / "cluster-lifecycle.json",
            template_dir=asset_root / "templates",
            static_dir=asset_root / "static",
        )

    def ensure_runtime_dirs(self) -> None:
        """Create mutable runtime locations after application startup begins."""
        for path in (
            self.data_root,
            self.log_dir,
            self.cache_dir,
            self.history_dir,
            self.render_dir,
            self.trash_dir,
        ):
            path.mkdir(parents=True, exist_ok=True)


@dataclass(frozen=True, slots=True)
class RuntimeConfig:
    paths: RuntimePaths
    cluster_name: str = "科研资源管理器"
    access_password: str | None = None
    session_secret: str | None = None
    refresh_interval_seconds: int = 10
    cache_high_watermark_bytes: int = 128 * 1024 * 1024
    cache_low_watermark_bytes: int = 96 * 1024 * 1024
    durable_flush_seconds: float = 300.0
    durable_flush_bytes: int = 128 * 1024 * 1024
    durable_flush_records: int = 4_096
    durable_source_envelope_max_bytes: int = 32 * 1024 * 1024
    agent_enabled: bool = False
    sync_enabled: bool = False
    supervisor_enabled: bool = False
    cluster_lifecycle_enabled: bool = False
    web_port: int = 8080
    remote_access_enabled: bool = False
    remote_bind_host: str = "0.0.0.0"
    remote_web_port: int = 8081
    tunnel_port: int = 8765
    agent_remote_port: int = 28765
    agent_base_url: str = "http://127.0.0.1:8765"
    agent_token: str | None = None
    expected_job_id: str | None = None
    expected_hostname: str | None = None
    expected_dataset_id: str | None = None
    expected_release_sha256: str | None = None
    expected_instance_id: str | None = None
    ssh_host: str | None = None
    ssh_user: str | None = None
    mgmt_reverse_enabled: bool = False
    mgmt_reverse_bind_host: str = "127.0.0.1"
    mgmt_reverse_port: int = 38102
    agent_file_root: PurePosixPath = field(default_factory=lambda: PurePosixPath("/home/example"))
    tunnel_check_interval_seconds: float = 5.0
    lifecycle_ssh_host: str = "login.example.invalid"
    lifecycle_ssh_user: str = "example"
    lifecycle_job_name: str = "slurm-dashboard-local-agent"
    lifecycle_profile: str = "slurm-dashboard-local"
    lifecycle_namespace: str = "slurm-dashboard-local"
    lifecycle_default_node: str = "svc01"
    lifecycle_default_partition: str = "servicelow"
    lifecycle_default_walltime: str = "9-23:50:00"
    lifecycle_deployment_file: Path | None = None
    lifecycle_operation_timeout_seconds: float = 900.0
    legacy_settings_file: Path | None = None
    rendered_pdf_max_bytes: int = 100 * 1024 * 1024
    rendered_pdf_max_entries: int = 128

    def __post_init__(self) -> None:
        for name, value in (
            ("web_port", self.web_port),
            ("remote_web_port", self.remote_web_port),
            ("tunnel_port", self.tunnel_port),
            ("agent_remote_port", self.agent_remote_port),
            ("mgmt_reverse_port", self.mgmt_reverse_port),
        ):
            if not 1 <= value <= 65_535:
                raise ValueError(f"{name} must be between 1 and 65535")
        if self.web_port == self.tunnel_port:
            raise ValueError("web_port and tunnel_port must be different")
        if self.remote_access_enabled:
            if self.remote_web_port in {self.web_port, self.tunnel_port}:
                raise ValueError("remote_web_port must differ from local and tunnel ports")
            try:
                remote_address = ipaddress.ip_address(self.remote_bind_host)
            except ValueError as exc:
                raise ValueError("remote_bind_host must be an IPv4 address") from exc
            if remote_address.version != 4 or remote_address.is_loopback:
                raise ValueError("remote_bind_host must expose a non-loopback IPv4 listener")
        if self.mgmt_reverse_bind_host != "127.0.0.1":
            raise ValueError("mgmt_reverse_bind_host must be exactly 127.0.0.1")
        parsed = urlsplit(self.agent_base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("agent_base_url must be an absolute HTTP(S) URL")
        if self.rendered_pdf_max_bytes <= 0 or self.rendered_pdf_max_entries <= 0:
            raise ValueError("rendered PDF quotas must be positive")
        if (
            self.cache_low_watermark_bytes <= 0
            or self.cache_high_watermark_bytes <= self.cache_low_watermark_bytes
        ):
            raise ValueError("cache watermarks must be positive and low < high")
        if self.durable_flush_seconds <= 0:
            raise ValueError("durable_flush_seconds must be positive")
        if self.tunnel_check_interval_seconds <= 0:
            raise ValueError("tunnel_check_interval_seconds must be positive")
        if self.lifecycle_operation_timeout_seconds <= 0:
            raise ValueError("lifecycle operation timeout must be positive")
        if (
            self.durable_source_envelope_max_bytes <= 0
            or self.durable_flush_bytes < self.durable_source_envelope_max_bytes
            or self.durable_flush_records <= 0
        ):
            raise ValueError("durable flush bounds must be positive and cover one source envelope")

    def validate_standard_runtime(self) -> None:
        """Reject unsafe partial configuration used by the normal CLI."""
        if self.supervisor_enabled and not self.agent_enabled:
            raise ValueError("tunnel supervision requires the Agent data plane")
        if self.mgmt_reverse_enabled and not self.supervisor_enabled:
            raise ValueError("mgmt reverse forwarding requires tunnel supervision")
        if not self.agent_enabled:
            if self.cluster_lifecycle_enabled:
                if (
                    not self.lifecycle_ssh_host.strip()
                    or self.lifecycle_ssh_host.endswith(".invalid")
                    or not self.lifecycle_ssh_user.strip()
                    or self.lifecycle_ssh_user == "example"
                ):
                    raise ValueError("configure DASHBOARD_LIFECYCLE_SSH_HOST and SSH_USER")
                if (
                    not self.agent_file_root.is_absolute()
                    or self.agent_file_root == PurePosixPath("/home/example")
                    or self.agent_file_root == PurePosixPath(self.agent_file_root.anchor)
                    or ".." in self.agent_file_root.parts
                ):
                    raise ValueError("set DASHBOARD_AGENT_FILE_ROOT to a dedicated absolute path")
            return
        required = {
            "agent_token": self.agent_token,
            "expected_dataset_id": self.expected_dataset_id,
            "expected_release_sha256": self.expected_release_sha256,
            "expected_instance_id": self.expected_instance_id,
        }
        if not self.supervisor_enabled:
            required.update(
                {
                    "expected_job_id": self.expected_job_id,
                    "expected_hostname": self.expected_hostname,
                }
            )
        missing = sorted(name for name, value in required.items() if not value)
        if missing:
            raise ValueError(f"agent identity fence is incomplete: {', '.join(missing)}")
        if self.supervisor_enabled:
            tunnel = {
                "ssh_host": self.ssh_host,
                "ssh_user": self.ssh_user,
                "expected_hostname": self.expected_hostname,
            }
            missing_tunnel = sorted(name for name, value in tunnel.items() if not value)
            if missing_tunnel:
                raise ValueError(
                    f"agent tunnel configuration is incomplete: {', '.join(missing_tunnel)}"
                )

    @classmethod
    def from_environment(cls) -> RuntimeConfig:
        package_root = Path(__file__).resolve().parent / "web"
        default_root = Path(os.environ.get("LOCALAPPDATA", Path.home() / "AppData" / "Local"))
        data_root = Path(
            os.environ.get("DASHBOARD_DATA_DIR", default_root / "SLURM-Dashboard-Local")
        )
        password = os.environ.get("DASHBOARD_PASSWORD")
        web_port = int(os.environ.get("DASHBOARD_WEB_PORT", "8080"))
        remote_web_port = int(os.environ.get("DASHBOARD_REMOTE_WEB_PORT", "8081"))
        tunnel_port = int(os.environ.get("DASHBOARD_TUNNEL_PORT", "8765"))
        remote_port = int(os.environ.get("DASHBOARD_AGENT_REMOTE_PORT", "28765"))
        legacy_settings = _optional_path(os.environ.get("DASHBOARD_LEGACY_SETTINGS_FILE"))
        return cls(
            paths=RuntimePaths.for_data_root(data_root, package_root),
            cluster_name=os.environ.get("DASHBOARD_CLUSTER_NAME", "科研资源管理器"),
            access_password=password,
            session_secret=os.environ.get("DASHBOARD_SESSION_SECRET"),
            refresh_interval_seconds=int(
                os.environ.get("DASHBOARD_REFRESH_INTERVAL_SECONDS", "10")
            ),
            cache_high_watermark_bytes=int(
                os.environ.get("DASHBOARD_CACHE_HIGH_WATERMARK_BYTES", str(128 * 1024 * 1024))
            ),
            cache_low_watermark_bytes=int(
                os.environ.get("DASHBOARD_CACHE_LOW_WATERMARK_BYTES", str(96 * 1024 * 1024))
            ),
            durable_flush_seconds=float(os.environ.get("DASHBOARD_DURABLE_FLUSH_SECONDS", "300")),
            durable_flush_bytes=int(
                os.environ.get(
                    "DASHBOARD_DURABLE_FLUSH_BYTES",
                    str(128 * 1024 * 1024),
                )
            ),
            durable_flush_records=int(os.environ.get("DASHBOARD_DURABLE_FLUSH_RECORDS", "4096")),
            durable_source_envelope_max_bytes=int(
                os.environ.get(
                    "DASHBOARD_DURABLE_SOURCE_ENVELOPE_MAX_BYTES",
                    str(32 * 1024 * 1024),
                )
            ),
            agent_enabled=os.environ.get("DASHBOARD_AGENT_ENABLED", "0") == "1",
            sync_enabled=os.environ.get("DASHBOARD_SYNC_ENABLED", "0") == "1",
            supervisor_enabled=os.environ.get("DASHBOARD_SUPERVISOR_ENABLED", "0") == "1",
            cluster_lifecycle_enabled=(
                os.environ.get("DASHBOARD_CLUSTER_LIFECYCLE_ENABLED", "0") == "1"
            ),
            web_port=web_port,
            remote_access_enabled=(os.environ.get("DASHBOARD_REMOTE_ACCESS_ENABLED", "0") == "1"),
            remote_bind_host=os.environ.get("DASHBOARD_REMOTE_BIND_HOST", "0.0.0.0"),
            remote_web_port=remote_web_port,
            tunnel_port=tunnel_port,
            agent_remote_port=remote_port,
            agent_base_url=os.environ.get(
                "DASHBOARD_AGENT_BASE_URL", f"http://127.0.0.1:{tunnel_port}"
            ),
            agent_token=os.environ.get("DASHBOARD_AGENT_TOKEN"),
            expected_job_id=os.environ.get("DASHBOARD_EXPECTED_JOB_ID"),
            expected_hostname=os.environ.get("DASHBOARD_EXPECTED_HOSTNAME"),
            expected_dataset_id=os.environ.get("DASHBOARD_EXPECTED_DATASET_ID"),
            expected_release_sha256=os.environ.get("DASHBOARD_EXPECTED_RELEASE_SHA256"),
            expected_instance_id=os.environ.get("DASHBOARD_EXPECTED_INSTANCE_ID"),
            ssh_host=os.environ.get("DASHBOARD_SSH_HOST"),
            ssh_user=os.environ.get("DASHBOARD_SSH_USER"),
            mgmt_reverse_enabled=(os.environ.get("DASHBOARD_MGMT_REVERSE_ENABLED", "0") == "1"),
            mgmt_reverse_bind_host=os.environ.get("DASHBOARD_MGMT_REVERSE_BIND_HOST", "127.0.0.1"),
            mgmt_reverse_port=int(os.environ.get("DASHBOARD_MGMT_REVERSE_PORT", "38102")),
            agent_file_root=PurePosixPath(
                os.environ.get("DASHBOARD_AGENT_FILE_ROOT", "/home/example")
            ),
            tunnel_check_interval_seconds=float(
                os.environ.get("DASHBOARD_TUNNEL_CHECK_INTERVAL_SECONDS", "5")
            ),
            lifecycle_ssh_host=os.environ.get(
                "DASHBOARD_LIFECYCLE_SSH_HOST", "login.example.invalid"
            ),
            lifecycle_ssh_user=os.environ.get("DASHBOARD_LIFECYCLE_SSH_USER", "example"),
            lifecycle_job_name=os.environ.get(
                "DASHBOARD_LIFECYCLE_JOB_NAME", "slurm-dashboard-local-agent"
            ),
            lifecycle_profile=os.environ.get(
                "DASHBOARD_LIFECYCLE_PROFILE", "slurm-dashboard-local"
            ),
            lifecycle_namespace=os.environ.get(
                "DASHBOARD_LIFECYCLE_NAMESPACE", "slurm-dashboard-local"
            ),
            lifecycle_default_node=os.environ.get("DASHBOARD_LIFECYCLE_DEFAULT_NODE", "svc01"),
            lifecycle_default_partition=os.environ.get(
                "DASHBOARD_LIFECYCLE_DEFAULT_PARTITION", "servicelow"
            ),
            lifecycle_default_walltime=os.environ.get(
                "DASHBOARD_LIFECYCLE_DEFAULT_WALLTIME", "9-23:50:00"
            ),
            lifecycle_deployment_file=_optional_path(
                os.environ.get("DASHBOARD_AGENT_DEPLOYMENT_FILE")
            ),
            lifecycle_operation_timeout_seconds=float(
                os.environ.get("DASHBOARD_LIFECYCLE_OPERATION_TIMEOUT_SECONDS", "900")
            ),
            legacy_settings_file=legacy_settings,
            rendered_pdf_max_bytes=int(
                os.environ.get("DASHBOARD_RENDERED_PDF_MAX_BYTES", str(100 * 1024 * 1024))
            ),
            rendered_pdf_max_entries=int(
                os.environ.get("DASHBOARD_RENDERED_PDF_MAX_ENTRIES", "128")
            ),
        )


def _optional_path(value: str | None) -> Path | None:
    return Path(value).expanduser().resolve() if value else None


def packaged_asset_root() -> Path:
    """Return the PyInstaller extraction root or the repository root."""

    frozen_root = getattr(sys, "_MEIPASS", None)
    if frozen_root:
        return Path(str(frozen_root)).resolve()
    return Path(__file__).resolve().parents[3]
