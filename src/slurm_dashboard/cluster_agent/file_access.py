"""Target-aware local/SSH file access service for the dashboard."""

from __future__ import annotations

import asyncio
import io
import json
import logging
import mimetypes
import os
import re
import shlex
import socket
import threading
import time
import zipfile
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, BinaryIO, Callable, Iterator, Sequence

from . import legacy_file_config as config
from .file_metadata_cache import (
    AsyncSingleFlight,
    FileMetadataCache,
    cache_path_within,
    cache_paths_related,
    normalize_cache_path,
)
from .file_ops import (
    cleanup_archive,
    create_archive,
    delete_path,
    directory_sizes,
    disk_info,
    list_directory_snapshot,
    mkdir_path,
    path_manifest,
    path_snapshot,
    purge_trash_path,
    read_text,
    rename_path,
    restore_trash_path,
    run_script,
    save_binary_stream,
    save_text,
    transfer_paths,
    trash_path,
    upload_stream,
)

logger = logging.getLogger("dashboard.file_access")
TARGET_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
MAX_CACHED_DIRECTORY_SIZE_PATHS = 32
MAX_DIRECTORY_SIZE_PATH_LENGTH = 4096
MAX_DIRECTORY_SIZE_WAITERS = 32
MAX_DIRECTORY_SIZE_FAILURES = 4096
HELPER_OPERATIONS = {
    "list", "tree", "stat", "read_text", "save_text", "save_binary", "upload", "delete",
    "rename", "mkdir", "transfer", "manifest", "trash", "restore", "purge",
    "disk", "sizes", "archive", "cleanup_archive", "bash", "sbatch",
}
REMOTE_HELPER_MODULES = ("remote_file_helper.py", "file_ops.py", "file_safety.py")
REMOTE_HELPER_BOOTSTRAP = (
    "import os,runpy,sys,tempfile\n"
    "size=int(sys.stdin.buffer.readline())\n"
    "payload=sys.stdin.buffer.read(size)\n"
    "fd,path=tempfile.mkstemp(prefix='slurm-dashboard-file-',suffix='.zip')\n"
    "try:\n"
    " os.close(fd)\n"
    " fd=-1\n"
    " with open(path,'wb') as stream: stream.write(payload)\n"
    " sys.path.insert(0,path)\n"
    " sys.argv=['remote_file_helper.py',sys.argv[1]]\n"
    " runpy.run_module('slurm_dashboard.cluster_agent.remote_file_helper',run_name='__main__')\n"
    "finally:\n"
    " if fd>=0: os.close(fd)\n"
    " os.unlink(path)\n"
)


def _build_remote_helper_archive() -> bytes:
    package_dir = Path(__file__).resolve().parent
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        members = {
            "slurm_dashboard/__init__.py": b"",
            "slurm_dashboard/cluster_agent/__init__.py": b"",
        }
        for filename in REMOTE_HELPER_MODULES:
            members[f"slurm_dashboard/cluster_agent/{filename}"] = (
                package_dir / filename
            ).read_bytes()
        for name, payload in members.items():
            info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o100644 << 16
            archive.writestr(info, payload)
    return buffer.getvalue()


class FileAccessError(Exception):
    status_code = 500


class InvalidTargetError(FileAccessError):
    status_code = 400


class AccessDeniedError(FileAccessError):
    status_code = 403


class MissingPathError(FileAccessError):
    status_code = 404


class TargetUnavailableError(FileAccessError):
    status_code = 503


class TargetTimeoutError(FileAccessError):
    status_code = 504


class _RemoteDirectorySizeUncertainError(FileAccessError):
    def __init__(self, state: str, retry_at: float):
        super().__init__("remote directory size process completion is uncertain")
        self.state = state
        self.retry_at = retry_at


class PayloadTooLargeError(FileAccessError):
    status_code = 413


class AlreadyExistsError(FileAccessError):
    status_code = 409


@dataclass(frozen=True)
class ResolvedTarget:
    target: str
    host: str
    kind: str
    is_local: bool
    write_roots: tuple[str, ...]
    label: str
    state: str = ""
    partition: str = ""


@dataclass
class _DirectorySizeFlight:
    key: tuple
    timeout: int
    task: asyncio.Task
    waiters: int = 0
    invalidated: bool = False


class FileTargetRegistry:
    def __init__(
        self,
        inventory_provider: Callable[[], Awaitable[dict]],
        login_host: str,
        file_root: str,
        *,
        local_host: str | None = None,
        inventory_ttl: float = 5.0,
        initial_nodes: tuple[str, ...] = (),
    ):
        self.inventory_provider = inventory_provider
        self.login_host = self._hostname(login_host)
        self.file_root = os.path.realpath(file_root)
        self.local_host = self._hostname(local_host or socket.gethostname())
        self.inventory_ttl = inventory_ttl
        self._static_nodes = tuple(
            sorted({self._hostname(node) for node in initial_nodes}, key=_natural_key)
        )
        self._nodes: dict[str, dict] = {
            node: {"target": f"node:{node}", "node": node, "label": node}
            for node in self._static_nodes
        }
        self._loaded_at = time.monotonic() if self._nodes else 0.0
        self._lock = None
        self._lock_loop = None

    def _active_lock(self):
        loop = asyncio.get_running_loop()
        if self._lock is None or self._lock_loop is not loop:
            self._lock = asyncio.Lock()
            self._lock_loop = loop
        return self._lock

    @staticmethod
    def _hostname(value: str) -> str:
        value = str(value or "").strip().split(".", 1)[0]
        if not TARGET_RE.fullmatch(value):
            raise InvalidTargetError("invalid target hostname")
        return value

    async def _load_nodes(self, force: bool = False) -> dict[str, dict]:
        if not force and self._nodes and time.monotonic() - self._loaded_at < self.inventory_ttl:
            return self._nodes
        async with self._active_lock():
            if not force and self._nodes and time.monotonic() - self._loaded_at < self.inventory_ttl:
                return self._nodes
            payload = await self.inventory_provider()
            nodes = {
                node: {"target": f"node:{node}", "node": node, "label": node}
                for node in self._static_nodes
            }
            for item in payload.get("targets", []) if isinstance(payload, dict) else []:
                raw_target = str(item.get("target", ""))
                if not raw_target.startswith("node:"):
                    continue
                node = raw_target.split(":", 1)[1]
                if TARGET_RE.fullmatch(node):
                    if self._static_nodes and node not in self._static_nodes:
                        continue
                    nodes[node] = dict(item)
            self._nodes = nodes
            self._loaded_at = time.monotonic()
            return nodes

    async def resolve(self, target: str | None) -> ResolvedTarget:
        target = str(target or "backend").strip()
        if target == "backend":
            return ResolvedTarget(
                "backend", self.local_host, "backend", True, (self.file_root,),
                f"{self.local_host} 当前后端",
            )
        if target == "mgmt":
            return ResolvedTarget(
                "mgmt", self.login_host, "login", self.login_host == self.local_host,
                (self.file_root,), "mgmt 登录节点",
            )
        if not target.startswith("node:"):
            raise InvalidTargetError("unknown file target")
        node = target.split(":", 1)[1]
        if not TARGET_RE.fullmatch(node):
            raise InvalidTargetError("invalid node target")
        if self._static_nodes and node in self._static_nodes:
            nodes = self._nodes
        else:
            nodes = await self._load_nodes()
        if node not in nodes:
            raise InvalidTargetError("node is not in the current Slurm inventory")
        item = nodes[node]
        return ResolvedTarget(
            target, node, "node", node == self.local_host,
            (self.file_root, "/tmp"),
            str(item.get("label") or node),
            str(item.get("state") or ""),
            str(item.get("partition") or ""),
        )

    def cached_directory_size_host(self, target: str) -> str | None:
        """Use only known targets and the host that actually measures their sizes."""
        if target in ("backend", "mgmt"):
            return self.local_host
        if not target.startswith("node:"):
            raise InvalidTargetError("unknown file target")
        node = target.split(":", 1)[1]
        if not TARGET_RE.fullmatch(node):
            raise InvalidTargetError("invalid node target")
        return node if node in self._nodes else None

    async def list_targets(self) -> dict:
        nodes = await self._load_nodes()
        return self._target_payload(nodes)

    def initial_targets(self) -> dict:
        """Return the configured allowlist synchronously for first-paint navigation."""
        return self._target_payload(self._nodes)

    def _target_payload(self, nodes: dict[str, dict]) -> dict:
        targets = [
            {
                "target": "mgmt", "kind": "login", "host": self.login_host,
                "label": "mgmt 登录节点", "default_path": self.file_root,
                "home_path": self.file_root, "is_local": self.login_host == self.local_host,
            },
            {
                "target": "backend", "kind": "backend", "host": self.local_host,
                "label": f"{self.local_host} 当前后端", "default_path": self.file_root,
                "home_path": self.file_root, "is_local": True,
            },
        ]
        for node, item in sorted(nodes.items(), key=lambda pair: _natural_key(pair[0])):
            targets.append({
                **item,
                "target": f"node:{node}",
                "kind": "node",
                "host": node,
                "node": node,
                "label": str(item.get("label") or node),
                "default_path": "/",
                "home_path": self.file_root,
                "is_local": node == self.local_host,
            })
        return {"targets": targets, "default_target": "mgmt"}


def _natural_key(value: str):
    return [int(part) if part.isdigit() else part.lower() for part in re.split(r"(\d+)", value)]


def _map_exception(exc: Exception) -> FileAccessError:
    from .file_safety import FileSafetyError, FileSizeLimitError, ZipLimitError

    if isinstance(exc, FileAccessError):
        return exc
    if isinstance(exc, (FileSizeLimitError, ZipLimitError)):
        return PayloadTooLargeError(str(exc))
    if isinstance(exc, (PermissionError, FileSafetyError)):
        return AccessDeniedError(str(exc) or "access denied")
    if isinstance(exc, FileExistsError):
        return AlreadyExistsError(str(exc) or "target already exists")
    if isinstance(exc, FileNotFoundError):
        return MissingPathError(str(exc) or "not found")
    if isinstance(exc, (TimeoutError, socket.timeout)):
        return TargetTimeoutError(str(exc) or "target timeout")
    if isinstance(exc, (ValueError, KeyError, TypeError)):
        return InvalidTargetError(str(exc) or "invalid request")
    return FileAccessError(str(exc))


class LocalFileProvider:
    async def call(self, operation: str, request: dict, stream: BinaryIO | None = None) -> dict:
        roots = tuple(request.get("write_roots") or ())

        def invoke():
            if operation == "list":
                return list_directory_snapshot(request["path"], write_roots=roots)
            if operation == "tree":
                return list_directory_snapshot(
                    request["path"], write_roots=roots,
                    limit=int(request.get("limit", 500)), directories_only=True,
                )
            if operation == "stat":
                return path_snapshot(request["path"], roots)
            if operation == "read_text":
                return read_text(request["path"], int(request["max_size"]))
            if operation == "save_text":
                return save_text(request["path"], request["content"], roots, int(request["max_size"]))
            if operation == "save_binary":
                if stream is None:
                    raise ValueError("missing binary stream")
                return save_binary_stream(
                    request["path"], stream, roots, int(request["max_size"]),
                    request.get("declared_size"), bool(request.get("overwrite", False)),
                )
            if operation == "upload":
                if stream is None:
                    raise ValueError("missing upload stream")
                return upload_stream(
                    request["dest"], request["name"], stream, roots,
                    int(request["max_size"]), request.get("declared_size"),
                )
            if operation == "delete":
                delete_path(request["path"], roots)
                return {"status": "ok"}
            if operation == "manifest":
                return path_manifest(request["path"], roots)
            if operation == "trash":
                return trash_path(request["path"], request["trash_id"], roots)
            if operation == "restore":
                return restore_trash_path(
                    request["original_path"],
                    request["trash_path"],
                    roots,
                )
            if operation == "purge":
                return purge_trash_path(request["trash_path"], roots)
            if operation == "rename":
                return {"status": "ok", "path": rename_path(request["path"], request["name"], roots)}
            if operation == "mkdir":
                return {"status": "ok", "path": mkdir_path(request["path"], roots)}
            if operation == "transfer":
                return transfer_paths(
                    request["sources"], request["destination"], request["operation"], roots,
                )
            if operation == "disk":
                return disk_info(request["path"])
            if operation == "sizes":
                return directory_sizes(
                    request.get("paths") or (),
                    int(request.get("max_paths", 8)),
                    int(request.get("timeout", 30)),
                )
            if operation == "archive":
                return create_archive(
                    request["path"], max_files=int(request["max_files"]),
                    max_input_bytes=int(request["max_input_bytes"]),
                    max_output_bytes=int(request["max_output_bytes"]),
                    max_depth=int(request["max_depth"]),
                )
            if operation == "cleanup_archive":
                return cleanup_archive(request["path"])
            if operation in ("bash", "sbatch"):
                return run_script(request["path"], operation, roots, int(request.get("timeout", 60)))
            raise ValueError("unsupported operation")

        try:
            return await asyncio.to_thread(invoke)
        except Exception as exc:
            raise _map_exception(exc) from exc

    def iter_file(self, path: str, start: int, length: int, chunk_size: int = 256 * 1024) -> Iterator[bytes]:
        with open(path, "rb") as handle:
            handle.seek(start)
            remaining = length
            while remaining > 0:
                chunk = handle.read(min(chunk_size, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
                yield chunk


class SSHClientPool:
    def __init__(self, *, max_channels_per_host: int = 4, timeout: float = 8.0):
        self.max_channels_per_host = max(1, max_channels_per_host)
        self.timeout = timeout
        self._clients: dict[str, Any] = {}
        self._semaphores: dict[str, threading.BoundedSemaphore] = {}
        self._lock = threading.RLock()

    def _connect(self, host: str):
        try:
            import paramiko
        except ImportError as exc:
            raise TargetUnavailableError("Paramiko is required for remote file targets") from exc
        client = paramiko.SSHClient()
        client.load_system_host_keys()
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        client.connect(
            host,
            timeout=self.timeout,
            banner_timeout=self.timeout,
            auth_timeout=self.timeout,
            allow_agent=True,
            look_for_keys=True,
        )
        return client

    def _client(self, host: str):
        with self._lock:
            client = self._clients.get(host)
            transport = client.get_transport() if client else None
            if transport is None or not transport.is_active():
                if client:
                    try:
                        client.close()
                    except Exception:
                        pass
                client = self._connect(host)
                self._clients[host] = client
            self._semaphores.setdefault(host, threading.BoundedSemaphore(self.max_channels_per_host))
            return client, self._semaphores[host]

    @contextmanager
    def channel_slot(self, host: str):
        client, semaphore = self._client(host)
        if not semaphore.acquire(timeout=self.timeout):
            raise TargetTimeoutError("remote file channel pool is busy")
        try:
            yield client
        finally:
            semaphore.release()

    def invalidate(self, host: str):
        with self._lock:
            client = self._clients.pop(host, None)
        if client:
            try:
                client.close()
            except Exception:
                pass

    def close(self):
        with self._lock:
            clients = list(self._clients.values())
            self._clients.clear()
        for client in clients:
            try:
                client.close()
            except Exception:
                pass


class RemoteFileProvider:
    def __init__(
        self,
        pool: SSHClientPool | None = None,
        timeout: float = 15.0,
    ):
        self.helper_archive = _build_remote_helper_archive()
        self.pool = pool or SSHClientPool()
        self.timeout = timeout
        self._metrics_lock = threading.Lock()
        self.command_count = 0
        self.command_failures = 0
        self.command_elapsed_ms = 0.0

    def _channel_timeout(self, operation: str, request: dict) -> float:
        if operation != "sizes":
            return self.timeout
        directory_budget = max(1, min(int(request.get("timeout", 30)), 600))
        return max(self.timeout, float(directory_budget + 10))

    def _record_command(self, started: float, failed: bool = False):
        with self._metrics_lock:
            self.command_count += 1
            self.command_elapsed_ms += (time.perf_counter() - started) * 1000
            if failed:
                self.command_failures += 1

    def _call_sync(self, host: str, operation: str, request: dict, stream: BinaryIO | None = None) -> dict:
        started = time.perf_counter()
        if operation not in HELPER_OPERATIONS:
            raise InvalidTargetError("unsupported remote operation")
        size_dispatch_attempted = False
        size_dispatched_at = None

        def uncertain_size(state: str) -> _RemoteDirectorySizeUncertainError:
            # A disconnected client cannot observe the helper's subprocess exit.
            return _RemoteDirectorySizeUncertainError(
                state, (size_dispatched_at or time.monotonic()) + self._channel_timeout(operation, request),
            )

        command = (
            "/usr/bin/python3 -B -c "
            + shlex.quote(REMOTE_HELPER_BOOTSTRAP)
            + " "
            + shlex.quote(operation)
        )
        try:
            with self.pool.channel_slot(host) as client:
                transport = client.get_transport()
                channel = transport.open_session(timeout=self.timeout)
                try:
                    channel.settimeout(self._channel_timeout(operation, request))
                    channel.exec_command(command)
                    channel.sendall(f"{len(self.helper_archive)}\n".encode("ascii"))
                    channel.sendall(self.helper_archive)
                    encoded = json.dumps(request, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
                    if operation == "sizes":
                        size_dispatch_attempted = True
                    channel.sendall(encoded)
                    if size_dispatch_attempted:
                        size_dispatched_at = time.monotonic()
                    if stream is not None:
                        while True:
                            chunk = stream.read(256 * 1024)
                            if not chunk:
                                break
                            channel.sendall(chunk)
                    channel.shutdown_write()
                    stdout = channel.makefile("rb").read()
                    stderr = channel.makefile_stderr("rb").read()
                    status = channel.recv_exit_status()
                finally:
                    channel.close()
        except FileAccessError:
            self._record_command(started, True)
            raise
        except socket.timeout as exc:
            self._record_command(started, True)
            if size_dispatch_attempted:
                raise uncertain_size("timeout") from exc
            raise TargetTimeoutError(f"{host}: remote helper timed out") from exc
        except Exception as exc:
            self.pool.invalidate(host)
            self._record_command(started, True)
            if size_dispatch_attempted:
                raise uncertain_size("error") from exc
            raise TargetUnavailableError(f"{host}: {exc}") from exc
        if size_dispatch_attempted and status == -1:
            self._record_command(started, True)
            raise uncertain_size("error")
        try:
            payload = json.loads(stdout.decode("utf-8"))
        except Exception as exc:
            detail = stderr.decode("utf-8", errors="replace")[-500:]
            self._record_command(started, True)
            raise TargetUnavailableError(f"{host}: invalid helper response {detail}") from exc
        if status != 0 or not payload.get("ok"):
            kind = payload.get("kind")
            message = str(payload.get("error") or "remote file operation failed")
            error_class = {
                "permission": AccessDeniedError,
                "not_found": MissingPathError,
                "too_large": PayloadTooLargeError,
                "exists": AlreadyExistsError,
                "invalid": InvalidTargetError,
            }.get(kind, FileAccessError)
            self._record_command(started, True)
            raise error_class(message)
        self._record_command(started, False)
        return payload["result"]

    def stats(self) -> dict:
        with self._metrics_lock:
            count = self.command_count
            return {
                "commands": count,
                "failures": self.command_failures,
                "elapsed_ms": round(self.command_elapsed_ms, 1),
                "average_ms": round(self.command_elapsed_ms / count, 1) if count else 0,
            }

    async def call(self, host: str, operation: str, request: dict, stream: BinaryIO | None = None) -> dict:
        return await asyncio.to_thread(self._call_sync, host, operation, request, stream)

    def iter_file(self, host: str, path: str, start: int, length: int, chunk_size: int = 256 * 1024) -> Iterator[bytes]:
        try:
            with self.pool.channel_slot(host) as client:
                sftp = client.open_sftp()
                try:
                    sftp.get_channel().settimeout(self.timeout)
                    with sftp.open(path, "rb") as handle:
                        handle.seek(start)
                        remaining = length
                        while remaining > 0:
                            chunk = handle.read(min(chunk_size, remaining))
                            if not chunk:
                                break
                            remaining -= len(chunk)
                            yield bytes(chunk)
                finally:
                    sftp.close()
        except FileAccessError:
            raise
        except socket.timeout as exc:
            self.pool.invalidate(host)
            raise TargetTimeoutError(f"{host}: remote file read timed out") from exc
        except Exception as exc:
            self.pool.invalidate(host)
            raise TargetUnavailableError(f"{host}: {exc}") from exc


@dataclass
class BinarySource:
    target: str
    path: str
    filename: str
    size: int
    mtime: float
    media_type: str
    iterator_factory: Callable[[int, int], Iterator[bytes]]
    cleanup: Callable[[], Awaitable[None]] | None = None

    def iter_range(self, start: int = 0, end: int | None = None) -> Iterator[bytes]:
        if end is None:
            end = self.size - 1
        return self.iterator_factory(start, max(0, end - start + 1))


class FileAccessService:
    def __init__(
        self,
        registry: FileTargetRegistry,
        *,
        checkpoint_path: str | Path,
        max_cache_bytes: int = 512 * 1024 * 1024,
        max_cache_entries: int = 4096,
        checkpoint_interval: float = 1800.0,
    ):
        self.registry = registry
        self.local = LocalFileProvider()
        self.remote = RemoteFileProvider()
        self.cache = FileMetadataCache(
            checkpoint_path, max_bytes=max_cache_bytes, max_entries=max_cache_entries
        )
        self.checkpoint_interval = max(10.0, checkpoint_interval)
        self.singleflight = AsyncSingleFlight()
        self._periodic_task: asyncio.Task | None = None
        self._refresh_tasks: set[asyncio.Task] = set()
        self._started = False
        self._directory_size_flight: _DirectorySizeFlight | None = None
        self._directory_size_uncertain_until = 0.0
        self._directory_size_failures: dict[tuple, tuple[float, str]] = {}
        self.directory_size_timeout = max(
            config.MIN_DIRECTORY_SIZE_TIMEOUT_SEC,
            min(config.FILE_DIRECTORY_SIZE_TIMEOUT_SEC, config.MAX_DIRECTORY_SIZE_TIMEOUT_SEC),
        )
        self.directory_size_cache_ttl = max(30, config.FILE_DIRECTORY_SIZE_CACHE_TTL_SEC)
        self.directory_size_failure_ttl = max(5, config.FILE_DIRECTORY_SIZE_FAILURE_TTL_SEC)
        self.metrics = {
            "cache_hits": 0,
            "cache_stale_hits": 0,
            "live_lists": 0,
            "directory_size_runs": 0,
            "directory_size_cache_hits": 0,
            "directory_size_timeouts": 0,
            "directory_size_errors": 0,
        }

    @staticmethod
    def _uses_local_provider(resolved: ResolvedTarget, operation: str) -> bool:
        del operation
        if resolved.is_local:
            return True
        # The configured file root is the same NFS mount on the Agent and mgmt.
        # All backend work stays on the allocated Agent; mgmt is transport only.
        return resolved.target == "mgmt"

    async def start(self):
        if self._started:
            return
        await asyncio.to_thread(self.cache.load)
        self._periodic_task = asyncio.create_task(self._checkpoint_loop())
        self._started = True

    async def _checkpoint_loop(self):
        try:
            while True:
                await asyncio.sleep(self.checkpoint_interval)
                started = time.perf_counter()
                saved = await asyncio.to_thread(self.cache.checkpoint)
                if saved:
                    logger.info("file metadata checkpoint saved in %.1f ms", (time.perf_counter() - started) * 1000)
        except asyncio.CancelledError:
            raise

    async def shutdown(self, *, force_checkpoint: bool = True):
        if self._directory_size_flight is not None:
            self._directory_size_flight.invalidated = True
        if self._periodic_task:
            self._periodic_task.cancel()
            try:
                await self._periodic_task
            except asyncio.CancelledError:
                pass
            self._periodic_task = None
        if self._refresh_tasks:
            for task in list(self._refresh_tasks):
                task.cancel()
            await asyncio.gather(*self._refresh_tasks, return_exceptions=True)
        await asyncio.to_thread(self.cache.checkpoint, force=force_checkpoint)
        await asyncio.to_thread(self.remote.pool.close)
        self._started = False

    async def _call(self, resolved: ResolvedTarget, operation: str, request: dict, stream: BinaryIO | None = None):
        request = dict(request)
        request["write_roots"] = list(resolved.write_roots)
        if self._uses_local_provider(resolved, operation):
            return await self.local.call(operation, request, stream)
        return await self.remote.call(resolved.host, operation, request, stream)

    async def _load_listing(self, resolved: ResolvedTarget, path: str, operation: str, limit: int | None = None) -> dict:
        started = time.perf_counter()
        request = {"path": path}
        if limit is not None:
            request["limit"] = limit
        result = await self._call(resolved, operation, request)
        result.update({"target": resolved.target, "cache_state": "live", "restored": False})
        key = (
            resolved.target,
            normalize_cache_path(result["path"]),
            operation,
            limit or 0,
        )
        self.cache.set(key, result)
        self.metrics["live_lists"] += 1
        elapsed = (time.perf_counter() - started) * 1000
        logger.info(
            "file list target=%s path=%s op=%s entries=%d elapsed_ms=%.1f",
            resolved.target, result["path"], operation, len(result.get("entries", [])), elapsed,
        )
        return result

    def _track_refresh(self, coroutine):
        task = asyncio.create_task(coroutine)
        self._refresh_tasks.add(task)
        task.add_done_callback(self._refresh_tasks.discard)

    async def list_directory(self, target: str, path: str, *, force: bool = False) -> dict:
        resolved = await self.registry.resolve(target)
        path = path or resolved.write_roots[0]
        canonical = normalize_cache_path(path)
        key = (resolved.target, canonical, "list", 0)
        if not force:
            hit = self.cache.get(key, allow_stale=True)
            if hit:
                self.metrics["cache_hits"] += 1
                if hit.stale:
                    self.metrics["cache_stale_hits"] += 1
                value = hit.value
                value["cache_state"] = "restored" if hit.restored else ("stale" if hit.stale else "hit")
                value["restored"] = hit.restored
                if hit.stale:
                    self._track_refresh(self.singleflight.run(key, lambda: self._load_listing(resolved, path, "list")))
                return value
        return await self.singleflight.run(key, lambda: self._load_listing(resolved, path, "list"))

    async def tree(self, target: str, path: str, limit: int = 500, *, force: bool = False) -> dict:
        resolved = await self.registry.resolve(target)
        canonical = normalize_cache_path(path or "/")
        key = (resolved.target, canonical, "tree", limit)
        if not force:
            hit = self.cache.get(key, allow_stale=True)
            if hit:
                self.metrics["cache_hits"] += 1
                if hit.stale:
                    self.metrics["cache_stale_hits"] += 1
                value = hit.value
                value["cache_state"] = "restored" if hit.restored else ("stale" if hit.stale else "hit")
                if hit.stale:
                    self._track_refresh(self.singleflight.run(key, lambda: self._load_listing(resolved, path, "tree", limit)))
                return value
        return await self.singleflight.run(key, lambda: self._load_listing(resolved, path, "tree", limit))

    async def read_text(self, target: str, path: str, max_size: int) -> dict:
        resolved = await self.registry.resolve(target)
        result = await self._call(resolved, "read_text", {"path": path, "max_size": max_size})
        result["target"] = resolved.target
        stat_result = await self._call(resolved, "stat", {"path": path})
        result.update({key: stat_result[key] for key in ("can_read", "can_edit", "can_mutate")})
        return result

    async def stat(self, target: str, path: str) -> dict:
        """Return lightweight path metadata without reading file contents."""
        resolved = await self.registry.resolve(target)
        result = await self._call(resolved, "stat", {"path": path})
        result["target"] = resolved.target
        return result

    async def mutate(self, target: str, operation: str, request: dict, stream: BinaryIO | None = None) -> dict:
        resolved = await self.registry.resolve(target)
        result = await self._call(resolved, operation, request, stream)
        changed_paths = [request.get("dest") or request.get("path") or result.get("path", "")]
        if operation == "transfer":
            changed_paths = [request.get("destination", "")] + list(request.get("sources") or ())
        for changed in changed_paths:
            parent = changed if operation in ("upload", "transfer") and changed == request.get("destination") else os.path.dirname(changed)
            self.cache.invalidate(resolved.target, parent)
            parent = normalize_cache_path(parent) if parent else ""
            size_target = resolved.target
            if parent and cache_paths_related(parent, normalize_cache_path(self.registry.file_root)):
                # The file root is shared across cluster targets. Preserve the
                # existing listing scope, but invalidate measurements on every alias.
                self.cache.invalidate(None, parent, kind="size")
                size_target = None
            self._invalidate_directory_size(size_target, parent)
        result["target"] = resolved.target
        return result

    async def disk(self, target: str, path: str) -> dict:
        resolved = await self.registry.resolve(target)
        result = await self._call(resolved, "disk", {"path": path or resolved.write_roots[0]})
        result["target"] = resolved.target
        return result

    def clear_cache(self) -> int:
        cleared = self.cache.clear()
        self._directory_size_failures.clear()
        if self._directory_size_flight is not None:
            self._directory_size_flight.invalidated = True
        return cleared

    @staticmethod
    def _directory_size_key(target: str, path: str, provider_host: str) -> tuple:
        # The previous key could contain a partial result from a failed du.
        return (target, normalize_cache_path(path), "size", 1, provider_host)

    def _invalidate_directory_size(self, target: str | None, path: str) -> None:
        def matches(key: tuple) -> bool:
            return (target is None or key[0] == target) and cache_paths_related(path, key[1])

        for key in list(self._directory_size_failures):
            if matches(key):
                self._directory_size_failures.pop(key, None)
        flight = self._directory_size_flight
        if flight is not None and matches(flight.key):
            flight.invalidated = True

    def _remember_directory_size_failure(self, key: tuple, state: str) -> None:
        failures = self._directory_size_failures
        now = time.monotonic()
        failures.pop(key, None)
        while failures:
            oldest = next(iter(failures))
            if len(failures) < MAX_DIRECTORY_SIZE_FAILURES and failures[oldest][0] > now:
                break
            failures.pop(oldest)
        failures[key] = (now + self.directory_size_failure_ttl, state)

    def _cached_directory_size(self, key: tuple) -> tuple[int, str] | None:
        hit = self.cache.get(key, allow_stale=True)
        if hit is None or not isinstance(hit.value, dict):
            return None
        size = hit.value.get("size")
        if type(size) is not int or size < 0:
            return None
        age = max(0.0, self.cache.clock() - hit.created_at)
        self.metrics["directory_size_cache_hits"] += 1
        return size, "cached" if age <= self.directory_size_cache_ttl else "stale"

    def cached_sizes(self, target: str, paths: Sequence[str]) -> dict:
        host = self.registry.cached_directory_size_host(target)
        unique_paths = {}
        for path in paths:
            if len(path) > MAX_DIRECTORY_SIZE_PATH_LENGTH or not os.path.isabs(path) or "\x00" in path:
                raise InvalidTargetError("invalid directory size path")
            if ".." in path.replace(os.sep, "/").split("/"):
                raise InvalidTargetError("invalid directory size path")
            unique_paths[path] = None
            if len(unique_paths) > MAX_CACHED_DIRECTORY_SIZE_PATHS:
                raise InvalidTargetError("too many directory size paths")

        response = {"sizes": {}, "states": {}, "target": target}
        if host is None:
            return response
        roots = (normalize_cache_path(self.registry.file_root),)
        if target.startswith("node:"):
            roots += (normalize_cache_path("/tmp"),)
        for path in unique_paths:
            key = self._directory_size_key(target, path, host)
            if not any(cache_path_within(key[1], root) for root in roots):
                continue
            hit = self._cached_directory_size(key)
            if hit is not None:
                response["sizes"][path], response["states"][path] = hit
        return response

    async def _measure_directory_size(
        self, resolved: ResolvedTarget, path: str, timeout: int, key: tuple
    ) -> dict:
        started = time.perf_counter()
        try:
            result = await self._call(
                resolved,
                "sizes",
                {"paths": [path], "max_paths": 1, "timeout": timeout},
            )
        except _RemoteDirectorySizeUncertainError as error:
            self._directory_size_uncertain_until = error.retry_at
            result = {"sizes": {}, "states": {path: error.state}}
        except TargetTimeoutError:
            result = {"sizes": {}, "states": {path: "timeout"}}
        except FileAccessError:
            result = {"sizes": {}, "states": {path: "error"}}

        elapsed = (time.perf_counter() - started) * 1000
        self.metrics["directory_size_runs"] += 1
        flight = self._directory_size_flight
        if flight is not None and flight.invalidated:
            return {"state": "busy"}

        state = str((result.get("states") or {}).get(path) or "error")
        measured = (result.get("sizes") or {}).get(path)
        if state == "ready" and type(measured) is int and measured >= 0:
            self.cache.set(key, {"size": measured})
            self._directory_size_failures.pop(key, None)
            logger.info(
                "directory size target=%s path=%s bytes=%d elapsed_ms=%.1f",
                resolved.target, path, measured, elapsed,
            )
            return {"state": "ready", "size": measured}

        if state == "timeout":
            self.metrics["directory_size_timeouts"] += 1
        else:
            state = "error"
            self.metrics["directory_size_errors"] += 1
        self._remember_directory_size_failure(key, state)
        logger.info(
            "directory size target=%s path=%s state=%s elapsed_ms=%.1f",
            resolved.target, path, state, elapsed,
        )
        return {"state": state}

    def _finish_directory_size(self, task: asyncio.Task) -> None:
        flight = self._directory_size_flight
        if flight is not None and flight.task is task:
            self._directory_size_flight = None
        if not task.cancelled() and (error := task.exception()) is not None:
            logger.error("directory size worker failed", exc_info=error)

    async def _admit_directory_size(
        self, resolved: ResolvedTarget, path: str, timeout: int, key: tuple
    ) -> dict:
        flight = self._directory_size_flight
        if flight is None or flight.task.done():
            if time.monotonic() < self._directory_size_uncertain_until:
                return {"state": "busy"}
            task = asyncio.create_task(self._measure_directory_size(resolved, path, timeout, key))
            task.add_done_callback(self._finish_directory_size)
            flight = _DirectorySizeFlight(key, timeout, task)
            self._directory_size_flight = flight
        elif flight.key != key or flight.timeout != timeout or flight.invalidated:
            return {"state": "busy"}
        if flight.waiters >= MAX_DIRECTORY_SIZE_WAITERS:
            return {"state": "busy"}

        flight.waiters += 1
        try:
            # A cancelled HTTP request cannot stop a running du or free its slot.
            return await asyncio.shield(flight.task)
        finally:
            flight.waiters -= 1

    async def sizes(
        self,
        target: str,
        paths: Sequence[str],
        force: bool = False,
        timeout: int | None = None,
    ) -> dict:
        resolved = await self.registry.resolve(target)
        timeout = self.directory_size_timeout if timeout is None else int(timeout)
        timeout = max(
            config.MIN_DIRECTORY_SIZE_TIMEOUT_SEC,
            min(timeout, config.MAX_DIRECTORY_SIZE_TIMEOUT_SEC),
        )
        normalized = []
        for path in list(paths)[:8]:
            canonical = os.path.abspath(path)
            if canonical not in normalized:
                normalized.append(canonical)

        response = {"sizes": {}, "states": {}, "target": resolved.target}
        provider_host = self.registry.local_host if self._uses_local_provider(resolved, "sizes") else resolved.host
        for path in normalized:
            key = self._directory_size_key(resolved.target, path, provider_host)
            if not force:
                hit = self._cached_directory_size(key)
                if hit is not None:
                    response["sizes"][path], response["states"][path] = hit
                    continue
                failure = self._directory_size_failures.get(key)
                if failure and failure[0] > time.monotonic():
                    response["states"][path] = failure[1]
                    continue
                self._directory_size_failures.pop(key, None)

            measured = await self._admit_directory_size(resolved, path, timeout, key)
            response["states"][path] = measured["state"]
            if "size" in measured:
                response["sizes"][path] = measured["size"]
        return response

    async def binary_source(self, target: str, path: str) -> BinarySource:
        resolved = await self.registry.resolve(target)
        info = await self._call(resolved, "stat", {"path": path})
        if info["type"] != "file":
            raise MissingPathError(path)
        if not info.get("can_read"):
            raise AccessDeniedError(path)
        if self._uses_local_provider(resolved, "read_binary"):
            factory = lambda start, length: self.local.iter_file(info["path"], start, length)
        else:
            factory = lambda start, length: self.remote.iter_file(resolved.host, info["path"], start, length)
        return BinarySource(
            resolved.target, info["path"], info["name"], int(info["size"]),
            float(info["mtime"]), mimetypes.guess_type(info["path"])[0] or "application/octet-stream",
            factory,
        )

    async def archive_source(self, target: str, path: str, limits: dict) -> BinarySource:
        resolved = await self.registry.resolve(target)
        info = await self._call(resolved, "archive", {"path": path, **limits})
        archive_path = info["path"]
        if self._uses_local_provider(resolved, "read_archive"):
            factory = lambda start, length: self.local.iter_file(archive_path, start, length)
        else:
            factory = lambda start, length: self.remote.iter_file(resolved.host, archive_path, start, length)

        async def cleanup():
            try:
                await self._call(resolved, "cleanup_archive", {"path": archive_path})
            except Exception:
                logger.warning("failed to clean archive %s on %s", archive_path, resolved.host, exc_info=True)

        return BinarySource(
            resolved.target, archive_path, info.get("source_name", "folder") + ".zip",
            int(info["size"]), float(info["mtime"]), "application/zip", factory, cleanup,
        )

    def stats(self) -> dict:
        return {
            **self.cache.stats(),
            **self.metrics,
            "checkpoint_interval_seconds": self.checkpoint_interval,
            "remote": self.remote.stats(),
        }
