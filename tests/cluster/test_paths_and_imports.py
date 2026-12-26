from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from slurm_dashboard.cluster_agent.config import AgentConfig
from slurm_dashboard.cluster_agent.paths import (
    RuntimePaths,
    UnsafeRuntimeRoot,
    assert_node_local_mount,
    is_shared_runtime_root,
)


def test_cluster_agent_import_cannot_create_runtime_directories() -> None:
    source_root = Path(__file__).resolve().parents[2] / "src"
    code = """
from pathlib import Path
def forbidden(*args, **kwargs):
    raise RuntimeError('Path.mkdir must not run during import')
Path.mkdir = forbidden
import slurm_dashboard.cluster_agent
print('import-pure')
"""
    environment = dict(os.environ, PYTHONPATH=str(source_root), PYTHONDONTWRITEBYTECODE="1")
    result = subprocess.run(
        [sys.executable, "-B", "-c", code],
        capture_output=True,
        text=True,
        env=environment,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "import-pure"


def test_constructing_runtime_paths_and_config_is_import_pure(tmp_path: Path) -> None:
    root = tmp_path / "runtime-not-created"
    paths = RuntimePaths.from_root(root)
    AgentConfig("dataset", "release", "instance", paths, "svc01", "123")

    assert not root.exists()


@pytest.mark.parametrize(
    "root", ["/share/home/alex/runtime", "/nfs/runtime", "//server/share/runtime"]
)
def test_shared_style_runtime_roots_are_rejected(root: str) -> None:
    with pytest.raises(UnsafeRuntimeRoot):
        RuntimePaths.from_root(root)
    assert is_shared_runtime_root(root)


def test_mount_table_rejects_nfs_even_when_path_is_not_a_known_prefix(tmp_path: Path) -> None:
    mounts = tmp_path / "mounts"
    mounts.write_text("node:/export /var/tmp nfs4 rw 0 0\n", encoding="utf-8")

    with pytest.raises(UnsafeRuntimeRoot, match="nfs4"):
        assert_node_local_mount("/var/tmp/123/slurm-dashboard-local", mounts_path=mounts)


def test_explicit_start_creates_layout_and_not_construction(tmp_path: Path) -> None:
    paths = RuntimePaths.from_root(tmp_path / "runtime")
    assert not paths.logs.exists()

    paths.ensure_layout()

    assert paths.outbox.is_dir()
    assert paths.checkpoints.is_dir()
    assert paths.logs.is_dir()


def test_bundle_launcher_accepts_only_uid_scoped_namespaced_runtime_roots() -> None:
    launcher = (
        Path(__file__).resolve().parents[2]
        / "packaging"
        / "cluster"
        / "slurm-dashboard-agent"
    ).read_text(encoding="utf-8")

    assert '"/var/tmp/${PROCESS_UID}/slurm-dashboard-local/"*' in launcher
    assert "/var/tmp/*/slurm-dashboard-local)" not in launcher
