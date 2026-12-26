from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import threading
from pathlib import Path

import psutil
import pytest

from slurm_dashboard.windows_host.supervisor import OpenSshLifecycleBackend, TunnelConfig

HANDSHAKE_RESET = (
    "kex_exchange_identification: read: Connection reset\n"
    "Connection reset by 192.0.2.10 port 22\n"
)


@pytest.mark.asyncio
async def test_preauth_reset_retries_before_runtime_uid_is_known(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = OpenSshLifecycleBackend(
        TunnelConfig(Path("ssh.exe"), "unused", "unused", 18765, 28766),
        preauth_retry_delays=(0, 0),
    )
    timeouts: list[float] = []

    def run(command: tuple[str, ...], **kwargs: object) -> subprocess.CompletedProcess[str]:
        timeouts.append(float(kwargs["timeout"]))  # type: ignore[arg-type]
        return subprocess.CompletedProcess(
            command, 255 if len(timeouts) < 3 else 0,
            "" if len(timeouts) < 3 else "1001\n", HANDSHAKE_RESET if len(timeouts) < 3 else "",
        )

    monkeypatch.setattr(backend, "_run_owned_process", run)
    assert await backend.runtime_uid() == "1001"
    assert len(timeouts) == 3
    assert all(0 < timeout <= 30 for timeout in timeouts)
    assert timeouts == sorted(timeouts, reverse=True)


@pytest.mark.asyncio
async def test_discovery_does_not_multiply_exhausted_preauth_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = OpenSshLifecycleBackend(
        TunnelConfig(Path("ssh.exe"), "unused", "unused", 18765, 28766),
        preauth_retry_delays=(0, 0), discovery_retry_seconds=0,
    )
    calls: list[tuple[str, ...]] = []

    def run(command: tuple[str, ...], **kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append(command)
        return subprocess.CompletedProcess(command, 255, "", HANDSHAKE_RESET)

    monkeypatch.setattr(backend, "_run_owned_process", run)
    with pytest.raises(subprocess.CalledProcessError):
        await backend.discover(("squeue", "--noheader"))
    assert len(calls) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("stderr,stdout", [
    ("Connection reset by peer", ""),
    ("Connection closed", ""),
    ("Permission denied (publickey)", ""),
    (HANDSHAKE_RESET, "120200\n"),
])
async def test_ambiguous_post_auth_failures_never_replay_submission(
    monkeypatch: pytest.MonkeyPatch, stderr: str, stdout: str,
) -> None:
    backend = OpenSshLifecycleBackend(
        TunnelConfig(Path("ssh.exe"), "unused", "unused", 18765, 28766),
        preauth_retry_delays=(0, 0),
    )
    calls: list[tuple[str, ...]] = []

    def run(command: tuple[str, ...], **kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append(command)
        return subprocess.CompletedProcess(command, 255, stdout, stderr)

    monkeypatch.setattr(backend, "_run_owned_process", run)
    with pytest.raises(subprocess.CalledProcessError):
        await backend.submit(("sbatch", "--parsable", "--wrap=true"))
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_cancel_interrupts_preauth_backoff_without_another_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = OpenSshLifecycleBackend(
        TunnelConfig(Path("ssh.exe"), "unused", "unused", 18765, 28766),
        preauth_retry_delays=(30,),
    )
    started = threading.Event()
    calls: list[tuple[str, ...]] = []

    def run(command: tuple[str, ...], **kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append(command)
        started.set()
        return subprocess.CompletedProcess(command, 255, "", HANDSHAKE_RESET)

    monkeypatch.setattr(backend, "_run_owned_process", run)
    task = asyncio.create_task(backend.runtime_uid())
    assert await asyncio.wait_for(asyncio.to_thread(started.wait), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=1)
    assert len(calls) == 1


def test_timed_out_owned_command_retains_stderr() -> None:
    backend = OpenSshLifecycleBackend(TunnelConfig(
        Path(sys.executable), "unused", "unused", 18765, 28766,
    ))
    with pytest.raises(subprocess.TimeoutExpired) as caught:
        backend._run_owned_process(
            (sys.executable, "-c",
             "import sys,time; "
             "print('original failure', file=sys.stderr, flush=True); time.sleep(5)"),
            text=True, check=True, timeout=0.4,
        )
    assert "original failure" in caught.value.stderr


@pytest.mark.asyncio
async def test_cancel_reaps_owned_command_before_returning(tmp_path: Path) -> None:
    backend = OpenSshLifecycleBackend(TunnelConfig(
        Path(sys.executable), "unused", "unused", 18765, 28766,
    ))
    marker = tmp_path / "started"
    script = (
        "import os,time; from pathlib import Path; "
        f"Path({str(marker)!r}).write_text(str(os.getpid())); time.sleep(30)"
    )

    def run() -> object:
        return backend._run_owned_process((sys.executable, "-c", script), check=True, timeout=40)

    task = asyncio.create_task(backend._owned_thread(run))
    deadline = asyncio.get_running_loop().time() + 5
    try:
        while not marker.exists():
            assert asyncio.get_running_loop().time() < deadline
            await asyncio.sleep(0.01)
        pid = int(marker.read_text())
        assert pid != os.getpid() and psutil.pid_exists(pid)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=3)
        assert not psutil.pid_exists(pid)
        # A later independent command does not inherit the cancellation flag.
        result = await backend._owned_thread(lambda: backend._run_owned_process(
            (sys.executable, "-c", "print('ok')"), text=True, check=True, timeout=5,
        ))
        assert result.stdout.strip() == "ok"
    finally:
        if not task.done():
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
