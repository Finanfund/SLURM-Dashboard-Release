"""Explicit command-line lifecycle entrypoint for the private agent."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import socket
from collections.abc import Sequence
from pathlib import Path

from slurm_dashboard.shared.protocol import Cursor

from .api import create_internal_app
from .config import DEFAULT_RENEWAL_THRESHOLD_SECONDS, AgentConfig
from .paths import RuntimePaths
from .runtime import AgentRuntime


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="slurm-dashboard-agent")
    parser.add_argument("--runtime-root", default=None)
    parser.add_argument("--dataset-id", required=True)
    parser.add_argument("--release-id", required=True)
    parser.add_argument("--agent-instance-id", required=True)
    parser.add_argument("--stream-epoch", required=True)
    parser.add_argument("--predecessor-stream-epoch", default=None)
    parser.add_argument("--predecessor-sequence", type=int, default=None)
    parser.add_argument("--predecessor-cursor-file", default=None)
    parser.add_argument("--release-sha256", required=True)
    parser.add_argument(
        "--job-id",
        default=os.environ.get("SLURM_JOB_ID"),
        help="Slurm allocation identity; defaults to SLURM_JOB_ID inside sbatch",
    )
    parser.add_argument(
        "--release-token-file",
        default=None,
        help="node-local mode-0600 file containing the release capability token",
    )
    parser.add_argument("--file-root", type=Path, required=True)
    parser.add_argument("--release-dir", type=Path, default=None)
    parser.add_argument("--login-host", default="mgmt")
    parser.add_argument("--node-name", default=socket.gethostname().split(".", 1)[0])
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=28765)
    parser.add_argument("--sample-interval", type=float, default=5.0)
    parser.add_argument("--job-name", default="slurm-dashboard-local-agent")
    parser.add_argument("--profile", default="default")
    parser.add_argument("--partition", default="servicelow")
    parser.add_argument("--time-limit", default="9-23:50:00")
    parser.add_argument("--renewal-enabled", action="store_true")
    parser.add_argument(
        "--renewal-threshold-seconds", type=int, default=DEFAULT_RENEWAL_THRESHOLD_SECONDS
    )
    parser.add_argument("--print-health", action="store_true")
    return parser


def _read_release_token(path: Path, runtime_paths: RuntimePaths) -> tuple[str, Path]:
    resolved = path.resolve(strict=True)
    if not runtime_paths.contains(resolved):
        raise ValueError("release token file must be inside the node-local runtime root")
    metadata = resolved.stat()
    if not resolved.is_file() or metadata.st_size > 4096:
        raise ValueError("release token file must be a small regular file")
    if os.name != "nt" and metadata.st_mode & 0o077:
        raise ValueError("release token file must not be accessible by group or other users")
    token = resolved.read_text(encoding="utf-8").strip()
    if "\n" in token or "\r" in token:
        raise ValueError("release token file must contain exactly one token")
    return token, resolved


def _read_predecessor_cursor(path: Path, runtime_paths: RuntimePaths) -> Cursor:
    resolved = path.resolve(strict=True)
    if not runtime_paths.contains(resolved):
        raise ValueError("predecessor cursor file must be inside the node-local runtime root")
    metadata = resolved.stat()
    if not resolved.is_file() or metadata.st_size > 4096:
        raise ValueError("predecessor cursor file must be a small regular file")
    if os.name != "nt" and metadata.st_mode & 0o077:
        raise ValueError("predecessor cursor file must not be accessible by group or other users")
    return Cursor.from_wire(json.loads(resolved.read_text(encoding="utf-8")))


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if not args.job_id:
        parser.error("--job-id is required outside a Slurm allocation")
    if (args.predecessor_stream_epoch is None) != (args.predecessor_sequence is None):
        parser.error(
            "--predecessor-stream-epoch and --predecessor-sequence must be supplied together"
        )
    if args.predecessor_sequence is not None and args.predecessor_sequence < 0:
        parser.error("--predecessor-sequence must be non-negative")
    if args.predecessor_cursor_file is not None and args.predecessor_stream_epoch is not None:
        parser.error("predecessor cursor must be supplied inline or by file, not both")
    paths = (
        RuntimePaths.from_root(args.runtime_root)
        if args.runtime_root
        else RuntimePaths.default_for_uid()
    )
    token_path = Path(args.release_token_file) if args.release_token_file else paths.release_token
    predecessor_cursor = (
        _read_predecessor_cursor(Path(args.predecessor_cursor_file), paths)
        if args.predecessor_cursor_file is not None
        else (
            Cursor(args.dataset_id, args.predecessor_stream_epoch, args.predecessor_sequence)
            if args.predecessor_stream_epoch is not None
            and args.predecessor_sequence is not None
            else None
        )
    )
    if predecessor_cursor is not None and predecessor_cursor.dataset_id != args.dataset_id:
        parser.error("predecessor cursor dataset does not match --dataset-id")
    release_token, verified_token_path = _read_release_token(token_path, paths)
    config = AgentConfig(
        dataset_id=args.dataset_id,
        release_id=args.release_id,
        agent_instance_id=args.agent_instance_id,
        runtime_paths=paths,
        node_name=args.node_name,
        job_id=args.job_id,
        stream_epoch=args.stream_epoch,
        predecessor_cursor=predecessor_cursor,
        release_token=release_token,
        release_token_file=verified_token_path,
        release_sha256=args.release_sha256,
        release_dir=args.release_dir,
        file_root=args.file_root,
        login_host=args.login_host,
        sample_interval_seconds=args.sample_interval,
        renewal_enabled=args.renewal_enabled,
        renewal_threshold_seconds=args.renewal_threshold_seconds,
        renewal_job_name=args.job_name,
        renewal_profile=args.profile,
        renewal_partition=args.partition,
        renewal_time_limit=args.time_limit,
        agent_port=args.port,
    )
    runtime = AgentRuntime(config)
    runtime.start()
    if args.print_health:
        print(runtime.health_payload())
        asyncio.run(runtime.stop())
        return 0
    try:
        import uvicorn
    except ImportError as error:
        raise RuntimeError("cluster runtime requires the 'cluster' dependency extra") from error
    try:
        uvicorn.run(
            create_internal_app(
                runtime,
                shutdown_callback=lambda: os.kill(os.getpid(), signal.SIGTERM),
            ),
            host=args.host,
            port=args.port,
        )
    finally:
        asyncio.run(runtime.stop())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
