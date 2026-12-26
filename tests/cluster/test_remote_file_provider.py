from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import time
import zipfile
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

from slurm_dashboard.cluster_agent.file_access import (
    REMOTE_HELPER_BOOTSTRAP,
    RemoteFileProvider,
    TargetTimeoutError,
    _RemoteDirectorySizeUncertainError,
)


def test_remote_helper_is_inlined_and_runs_without_a_shared_source_path(tmp_path: Path) -> None:
    browsed = tmp_path / "browsed"
    browsed.mkdir()
    (browsed / "sample.txt").write_text("sample", encoding="utf-8")
    provider = RemoteFileProvider()
    with zipfile.ZipFile(io.BytesIO(provider.helper_archive)) as archive:
        assert archive.infolist()
        assert {entry.date_time for entry in archive.infolist()} == {
            (1980, 1, 1, 0, 0, 0)
        }
    request = json.dumps(
        {
            "path": str(browsed),
            "write_roots": [],
            "limit": 100,
            "directories_only": False,
        },
        separators=(",", ":"),
    ).encode("utf-8")
    wire_payload = (
        f"{len(provider.helper_archive)}\n".encode("ascii")
        + provider.helper_archive
        + request
        + b"\n"
    )
    environment = dict(os.environ)
    environment.pop("PYTHONPATH", None)

    completed = subprocess.run(
        [sys.executable, "-B", "-c", REMOTE_HELPER_BOOTSTRAP, "list"],
        input=wire_payload,
        capture_output=True,
        cwd=tmp_path,
        env=environment,
        check=False,
        timeout=15,
    )

    assert completed.returncode == 0, completed.stderr.decode("utf-8", errors="replace")
    payload = json.loads(completed.stdout)
    assert payload["ok"] is True
    assert [entry["name"] for entry in payload["result"]["entries"]] == ["sample.txt"]
    assert str(Path(__file__).parents[2]) not in REMOTE_HELPER_BOOTSTRAP


def test_remote_sftp_read_timeout_invalidates_the_client() -> None:
    class Channel:
        timeout: float | None = None

        def settimeout(self, timeout: float) -> None:
            self.timeout = timeout

    class Handle:
        def __enter__(self) -> Handle:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def seek(self, offset: int) -> None:
            del offset

        def read(self, size: int) -> bytes:
            del size
            raise TimeoutError("stalled SFTP read")

    class Sftp:
        def __init__(self) -> None:
            self.channel = Channel()
            self.closed = False

        def get_channel(self) -> Channel:
            return self.channel

        def open(self, path: str, mode: str) -> Handle:
            del path, mode
            return Handle()

        def close(self) -> None:
            self.closed = True

    class Client:
        def __init__(self) -> None:
            self.sftp = Sftp()

        def open_sftp(self) -> Sftp:
            return self.sftp

    class Pool:
        def __init__(self) -> None:
            self.client = Client()
            self.invalidated: list[str] = []

        @contextmanager
        def channel_slot(self, host: str):
            del host
            yield self.client

        def invalidate(self, host: str) -> None:
            self.invalidated.append(host)

    pool = Pool()
    provider = RemoteFileProvider(pool=pool, timeout=0.01)  # type: ignore[arg-type]

    with pytest.raises(TargetTimeoutError, match="read timed out"):
        list(provider.iter_file("cpu04", "/tmp/data.bin", 0, 1))

    assert pool.client.sftp.channel.timeout == 0.01
    assert pool.client.sftp.closed
    assert pool.invalidated == ["cpu04"]


@pytest.mark.parametrize("failure", ["open", "read", "missing-status"])
def test_remote_size_ambiguity_requires_possible_request_delivery(failure: str) -> None:
    dispatched: list[bytes] = []
    channel_timeouts: list[float] = []

    def read() -> bytes:
        if failure == "read":
            raise TimeoutError("SSH dropped after sending the request")
        return b""

    def open_session(*, timeout: float) -> SimpleNamespace:
        assert timeout == 15
        if failure == "open":
            raise TimeoutError("SSH could not start a channel")
        return SimpleNamespace(
            settimeout=channel_timeouts.append,
            exec_command=lambda _cmd: None,
            sendall=dispatched.append,
            shutdown_write=lambda: None,
            makefile=lambda _mode: SimpleNamespace(read=read),
            makefile_stderr=lambda _mode: io.BytesIO(),
            recv_exit_status=lambda: -1,
            close=lambda: None,
        )

    @contextmanager
    def channel_slot(_host: str):
        yield SimpleNamespace(get_transport=lambda: SimpleNamespace(open_session=open_session))

    pool = SimpleNamespace(channel_slot=channel_slot)
    provider = RemoteFileProvider(pool=pool)  # type: ignore[arg-type]
    request = {"paths": ["/tmp/data"], "timeout": 45}
    if failure == "open":
        with pytest.raises(TargetTimeoutError):
            provider._call_sync("cpu04", "sizes", request)
        assert dispatched == []
        return

    start = time.monotonic()
    with pytest.raises(_RemoteDirectorySizeUncertainError) as caught:
        provider._call_sync("cpu04", "sizes", request)
    assert channel_timeouts == [55.0]
    assert json.loads(dispatched[-1]) == request
    assert caught.value.state == ("timeout" if failure == "read" else "error")
    assert start + 55 <= caught.value.retry_at <= time.monotonic() + 55
