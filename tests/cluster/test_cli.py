from __future__ import annotations

from pathlib import Path

import pytest

from slurm_dashboard.cluster_agent.cli import (
    _parser,
    _read_predecessor_cursor,
    _read_release_token,
)
from slurm_dashboard.cluster_agent.paths import RuntimePaths
from slurm_dashboard.shared.protocol import Cursor


def test_production_cli_defaults_match_proven_compute_listener_topology() -> None:
    arguments = _parser().parse_args(
        [
            "--dataset-id",
            "dataset",
            "--release-id",
            "release",
            "--agent-instance-id",
            "instance",
            "--stream-epoch",
            "epoch-1",
            "--release-sha256",
            "a" * 64,
            "--job-id",
            "123",
            "--file-root",
            "/share/home/alex",
        ]
    )

    assert arguments.host == "0.0.0.0"
    assert arguments.port == 28765
    assert arguments.release_token_file is None
    assert arguments.sample_interval == 5.0
    assert arguments.job_id == "123"


def test_release_token_must_be_node_local_small_and_secret(tmp_path: Path) -> None:
    paths = RuntimePaths.from_root(tmp_path / "runtime")
    paths.state.mkdir(parents=True)
    paths.release_token.write_text("capability-token-at-least-16\n", encoding="utf-8")
    paths.release_token.chmod(0o600)

    assert _read_release_token(paths.release_token, paths) == (
        "capability-token-at-least-16", paths.release_token.resolve(strict=True)
    )

    outside = tmp_path / "outside-token"
    outside.write_text("capability-token-at-least-16", encoding="utf-8")
    with pytest.raises(ValueError, match="inside the node-local runtime root"):
        _read_release_token(outside, paths)

    paths.release_token.write_bytes(b"x" * 4097)
    with pytest.raises(ValueError, match="small regular file"):
        _read_release_token(paths.release_token, paths)


def test_deferred_predecessor_cursor_is_read_from_private_node_local_file(
    tmp_path: Path,
) -> None:
    paths = RuntimePaths.from_root(tmp_path / "runtime")
    paths.state.mkdir(parents=True)
    cursor_file = paths.state / "predecessor-cursor.json"
    cursor_file.write_text(
        '{"dataset_id":"dataset","sequence":42,"stream_epoch":"epoch-old"}\n',
        encoding="utf-8",
    )
    cursor_file.chmod(0o600)

    assert _read_predecessor_cursor(cursor_file, paths) == Cursor(
        "dataset", "epoch-old", 42
    )

    outside = tmp_path / "cursor.json"
    outside.write_text(cursor_file.read_text(encoding="utf-8"), encoding="utf-8")
    with pytest.raises(ValueError, match="inside the node-local runtime root"):
        _read_predecessor_cursor(outside, paths)
