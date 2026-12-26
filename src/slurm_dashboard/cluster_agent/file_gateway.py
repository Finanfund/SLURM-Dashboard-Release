"""Thin Agent contract over the migrated v3 target-aware file service."""

from __future__ import annotations

import asyncio
import os
import posixpath
import queue
import time
import uuid
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import Any, BinaryIO, Protocol, cast

from .file_access import (
    AccessDeniedError,
    AlreadyExistsError,
    BinarySource,
    FileAccessError,
    FileAccessService,
    FileTargetRegistry,
    InvalidTargetError,
    MissingPathError,
    PayloadTooLargeError,
    TargetTimeoutError,
    TargetUnavailableError,
)
from .slurm import SlurmSnapshot


class AuditSink(Protocol):
    def emit(self, kind: str, fields: Mapping[str, Any]) -> None: ...


class _BoundedUploadPipe:
    """Small RAM pipe between ASGI chunks and sync local/SSH copy engines."""

    def __init__(self, slots: int = 8) -> None:
        self.queue: queue.Queue[bytes | BaseException | None] = queue.Queue(slots)
        self.pending = b""

    def read(self, size: int = -1) -> bytes:
        if size == 0:
            return b""
        while not self.pending:
            item = self.queue.get()
            if item is None:
                return b""
            if isinstance(item, BaseException):
                raise item
            self.pending = item
        if size < 0 or size >= len(self.pending):
            chunk, self.pending = self.pending, b""
            return chunk
        chunk, self.pending = self.pending[:size], self.pending[size:]
        return chunk


FileGatewayError = FileAccessError
InvalidFileRequest = InvalidTargetError
FileAccessDenied = AccessDeniedError
FileMissing = MissingPathError
FileAlreadyExists = AlreadyExistsError
FilePayloadTooLarge = PayloadTooLargeError
FileWorkerUnavailable = TargetUnavailableError
FileWorkerTimeout = TargetTimeoutError


class GatewayBinarySource:
    """Expose the legacy binary source through the Agent response contract."""

    def __init__(self, source: BinarySource) -> None:
        self._source = source
        self.target = source.target
        self.path = source.path
        self.filename = source.filename
        self.size = source.size
        self.mtime = source.mtime
        self.media_type = source.media_type

    def iter_range(self, start: int = 0, end: int | None = None) -> Iterator[bytes]:
        return self._source.iter_range(start, end)

    async def cleanup(self) -> None:
        if self._source.cleanup is not None:
            await self._source.cleanup()


class FileGateway:
    """Adapt v3 file access without another cache, worker protocol, or data model."""

    def __init__(
        self,
        *,
        file_root: Path,
        staging_root: Path,
        audit: AuditSink,
        snapshot_provider: Callable[[], SlurmSnapshot | None],
        local_host: str,
        login_host: str = "mgmt",
        max_edit_bytes: int = 4 * 1024 * 1024,
        max_upload_bytes: int = 4 * 1024 * 1024 * 1024,
        service: FileAccessService | None = None,
    ) -> None:
        self.file_root = file_root
        self.staging_root = staging_root
        self.audit = audit
        self.snapshot_provider = snapshot_provider
        self.max_edit_bytes = max_edit_bytes
        self.max_upload_bytes = max_upload_bytes
        self.registry = (
            service.registry
            if service is not None
            else FileTargetRegistry(
                self._inventory,
                login_host,
                str(file_root),
                local_host=local_host,
            )
        )
        self.service = service or FileAccessService(
            self.registry,
            checkpoint_path=staging_root / "file-metadata-cache.json.gz",
        )
        self._started = False
        self._capacity_cache: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
        self._capacity_lock: asyncio.Lock | None = None
        self._capacity_lock_loop: asyncio.AbstractEventLoop | None = None
        self._capacity_ttl_seconds = 60.0
        self._capacity_error_ttl_seconds = 15.0
        self._capacity_concurrency = 4

    def start(self) -> None:
        if self._started:
            return
        self.staging_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.service.cache.load()
        self._started = True

    async def close(self) -> None:
        if not self._started:
            return
        await self.service.shutdown(force_checkpoint=False)
        self._started = False

    async def _inventory(self) -> dict[str, Any]:
        snapshot = self.snapshot_provider()
        nodes = snapshot.nodes if snapshot is not None else {}
        targets: list[dict[str, Any]] = []
        for node_name, raw in nodes.items():
            item = dict(raw)
            partitions = _partitions(item.get("partitions", ""))
            preferred = (
                sorted(
                    partitions,
                    key=lambda value: (0 if "high" in value.lower() else 1, value.lower()),
                )[0]
                if partitions
                else ""
            )
            targets.append(
                {
                    "target": f"node:{node_name}",
                    "node": node_name,
                    "label": f"{preferred}-{node_name}" if preferred else node_name,
                    "partition": preferred,
                    "partitions": partitions,
                    "state": str(item.get("state", "")),
                }
            )
        return {"targets": targets}

    def _ensure_started(self) -> None:
        if not self._started:
            raise TargetUnavailableError("file service is not started")

    def _audit(self, operation: str, path: str, target: str) -> None:
        self.audit.emit(
            "explicit_file_operation",
            {
                "operation": operation,
                "path": path,
                "target": target,
                "nfs_boundary": True,
                "isolated_process": False,
            },
        )

    def _active_capacity_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        if self._capacity_lock is None or self._capacity_lock_loop is not loop:
            self._capacity_lock = asyncio.Lock()
            self._capacity_lock_loop = loop
        return self._capacity_lock

    async def target_payload(
        self,
        *,
        include_capacity: bool = False,
    ) -> dict[str, Any]:
        self._ensure_started()
        payload = await self.registry.list_targets()
        if not include_capacity:
            return payload
        targets = [dict(item) for item in payload.get("targets", [])[:128]]
        async with self._active_capacity_lock():
            semaphore = asyncio.Semaphore(self._capacity_concurrency)

            async def attach(item: dict[str, Any]) -> None:
                target = str(item.get("target") or "")
                path = str(item.get("default_path") or item.get("home_path") or "/")
                key = (target, path)
                now = time.monotonic()
                cached = self._capacity_cache.get(key)
                if cached is not None and cached[0] > now:
                    item.update(cached[1])
                    return
                capacity: dict[str, Any]
                state = str(item.get("state") or "").lower()
                if item.get("kind") == "node" and any(
                    marker in state
                    for marker in ("down", "drain", "fail", "maint", "unknown")
                ):
                    capacity = {
                        "capacity_state": "unavailable",
                        "capacity_reason": f"节点状态 {state or 'unknown'} 不可访问",
                    }
                    self._capacity_cache[key] = (
                        time.monotonic() + self._capacity_error_ttl_seconds,
                        capacity,
                    )
                    item.update(capacity)
                    return
                async with semaphore:
                    try:
                        disk = await self.service.disk(target, path)
                    except FileAccessError as error:
                        capacity = {
                            "capacity_state": "unavailable",
                            "capacity_reason": str(error)[:240] or "capacity unavailable",
                        }
                        ttl = self._capacity_error_ttl_seconds
                    else:
                        capacity = {
                            "capacity_state": "ready",
                            "capacity_mount": str(disk.get("mount") or ""),
                            "capacity_total": int(disk.get("total") or 0),
                            "capacity_used": int(disk.get("used") or 0),
                            "capacity_free": int(disk.get("free") or 0),
                            "capacity_percent": float(disk.get("percent") or 0),
                        }
                        ttl = self._capacity_ttl_seconds
                    self._capacity_cache[key] = (time.monotonic() + ttl, capacity)
                    item.update(capacity)

            await asyncio.gather(*(attach(item) for item in targets))
            if len(self._capacity_cache) > 128:
                newest = sorted(
                    self._capacity_cache.items(),
                    key=lambda entry: entry[1][0],
                    reverse=True,
                )[:128]
                self._capacity_cache = dict(newest)
        return {
            **payload,
            "targets": targets,
            "capacity_ttl_seconds": self._capacity_ttl_seconds,
        }

    async def list_directory(
        self,
        path: str,
        *,
        target: str = "backend",
        force: bool = False,
    ) -> dict[str, Any]:
        self._ensure_started()
        self._audit("list", path, target)
        return await self.service.list_directory(target, path, force=force)

    async def tree(
        self,
        path: str,
        *,
        target: str = "backend",
        limit: int = 500,
        force: bool = False,
    ) -> dict[str, Any]:
        self._ensure_started()
        self._audit("tree", path, target)
        return await self.service.tree(target, path, limit, force=force)

    async def stat(self, path: str, *, target: str = "backend") -> dict[str, Any]:
        self._ensure_started()
        self._audit("stat", path, target)
        return await self.service.stat(target, path)

    async def read_text(self, path: str, *, target: str = "backend") -> dict[str, Any]:
        self._ensure_started()
        self._audit("read_text", path, target)
        return await self.service.read_text(target, path, self.max_edit_bytes)

    async def save_text(
        self,
        path: str,
        content: str,
        *,
        target: str = "backend",
    ) -> dict[str, Any]:
        if len(content.encode("utf-8")) > self.max_edit_bytes:
            raise PayloadTooLargeError("File too large")
        return await self.call(
            "save_text",
            {"path": path, "content": content, "max_size": self.max_edit_bytes},
            target=target,
            audit_path=path,
        )

    async def binary_source(
        self,
        path: str,
        *,
        target: str = "backend",
    ) -> GatewayBinarySource:
        self._ensure_started()
        self._audit("binary_source", path, target)
        return GatewayBinarySource(await self.service.binary_source(target, path))

    async def archive_source(
        self,
        path: str,
        *,
        target: str = "backend",
    ) -> GatewayBinarySource:
        self._ensure_started()
        self._audit("archive", path, target)
        source = await self.service.archive_source(
            target,
            path,
            {
                "max_files": 50_000,
                "max_input_bytes": 20 * 1024 * 1024 * 1024,
                "max_output_bytes": 8 * 1024 * 1024 * 1024,
                "max_depth": 64,
            },
        )
        return GatewayBinarySource(source)

    async def begin_upload(
        self,
        destination: str,
        filename: str,
        *,
        target: str = "backend",
        declared_size: int | None = None,
        overwrite: bool = False,
    ) -> dict[str, Any]:
        self._ensure_started()
        if declared_size is not None and declared_size > self.max_upload_bytes:
            raise PayloadTooLargeError("upload exceeds configured byte limit")
        if not filename or "/" in filename or "\\" in filename or "\x00" in filename:
            raise InvalidTargetError("invalid upload filename")
        temporary = self.staging_root / f"upload-{uuid.uuid4().hex}.part"
        await asyncio.to_thread(temporary.touch, mode=0o600, exist_ok=False)
        return {
            "temporary": str(temporary),
            "target": target,
            "destination": destination,
            "filename": filename,
            "path": posixpath.join(destination.rstrip("/") or "/", filename),
            "size": 0,
            "declared_size": declared_size,
            "overwrite": overwrite,
        }

    async def write_upload_chunk(self, session: Mapping[str, Any], chunk: bytes) -> int:
        current = int(session.get("size", 0))
        next_size = current + len(chunk)
        if next_size > self.max_upload_bytes:
            raise PayloadTooLargeError("upload exceeds configured byte limit")

        def append() -> None:
            with open(str(session["temporary"]), "ab") as stream:
                stream.write(chunk)

        await asyncio.to_thread(append)
        return next_size

    async def finish_upload(self, session: Mapping[str, Any]) -> dict[str, Any]:
        declared = session.get("declared_size")
        size = int(session.get("size", 0))
        if declared is not None and int(declared) != size:
            raise InvalidTargetError("upload length does not match Content-Length")
        temporary = str(session["temporary"])
        try:
            with open(temporary, "rb") as stream:
                result = await self.call(
                    "save_binary",
                    {
                        "path": str(session["path"]),
                        "max_size": self.max_upload_bytes,
                        "declared_size": size,
                        "overwrite": bool(session.get("overwrite", False)),
                    },
                    target=str(session["target"]),
                    stream=stream,
                    audit_path=str(session["path"]),
                )
        finally:
            await _unlink(temporary)
        result["overwritten"] = bool(session.get("overwrite", False))
        return result

    async def abort_upload(self, session: Mapping[str, Any]) -> None:
        await _unlink(str(session["temporary"]))

    async def stream_upload(
        self,
        destination: str,
        filename: str,
        chunks: AsyncIterator[bytes],
        *,
        target: str = "backend",
        declared_size: int | None = None,
        overwrite: bool = False,
    ) -> dict[str, Any]:
        """Stream through bounded RAM directly to the selected provider."""
        self._ensure_started()
        if declared_size is not None and declared_size > self.max_upload_bytes:
            raise PayloadTooLargeError("upload exceeds configured byte limit")
        if not filename or "/" in filename or "\\" in filename or "\x00" in filename:
            raise InvalidTargetError("invalid upload filename")
        path = posixpath.join(destination.rstrip("/") or "/", filename)
        pipe = _BoundedUploadPipe()
        transfer = asyncio.create_task(
            self.call(
                "save_binary",
                {
                    "path": path,
                    "max_size": self.max_upload_bytes,
                    "declared_size": declared_size,
                    "overwrite": overwrite,
                },
                target=target,
                stream=cast(BinaryIO, pipe),
                audit_path=path,
            )
        )

        async def push(item: bytes | BaseException | None) -> None:
            while True:
                if transfer.done():
                    await transfer
                    raise FileAccessError(
                        "upload provider completed before the request body"
                    )
                try:
                    pipe.queue.put_nowait(item)
                    return
                except queue.Full:
                    await asyncio.sleep(0.005)

        size = 0
        try:
            async for chunk in chunks:
                if not chunk:
                    continue
                size += len(chunk)
                if size > self.max_upload_bytes:
                    raise PayloadTooLargeError("upload exceeds configured byte limit")
                await push(bytes(chunk))
            if declared_size is not None and size != declared_size:
                raise InvalidTargetError("upload length does not match Content-Length")
            await push(None)
            result = await transfer
        except BaseException as exc:
            if not transfer.done():
                await push(exc)
            with suppress(BaseException):
                await transfer
            raise
        result["overwritten"] = overwrite
        return result

    async def directory_sizes(
        self,
        paths: Sequence[str],
        *,
        target: str = "backend",
        force: bool = False,
        timeout: int = 30,
    ) -> dict[str, Any]:
        self._ensure_started()
        self._audit("sizes", paths[0] if paths else "", target)
        return await self.service.sizes(target, paths, force=force, timeout=timeout)

    def cached_directory_sizes(
        self, paths: Sequence[str], *, target: str = "backend"
    ) -> dict[str, Any]:
        self._ensure_started()
        return self.service.cached_sizes(target, paths)

    async def job_log_tail(
        self,
        path: str,
        *,
        lines: int,
        target: str = "backend",
    ) -> str:
        source = await self.service.binary_source(target, path)
        start = max(0, source.size - 4 * 1024 * 1024)

        def read() -> bytes:
            return b"".join(source.iter_range(start, max(-1, source.size - 1)))

        payload = await asyncio.to_thread(read)
        return "\n".join(payload.decode("utf-8", errors="replace").splitlines()[-lines:])

    async def job_log_chunk(
        self,
        path: str,
        *,
        before: int | None = None,
        after: int | None = None,
        max_bytes: int = 128 * 1024,
        target: str = "backend",
    ) -> dict[str, Any]:
        """Read one bounded UTF-8 log slice without loading the whole file."""
        if before is not None and after is not None:
            raise ValueError("before and after are mutually exclusive")
        source = await self.service.binary_source(target, path)
        size = source.size
        truncated = after is not None and after > size

        try:
            if after is not None:
                start = min(max(0, after), size)
                target_end = min(size, start + max_bytes)
                read_end = min(size, target_end + 3)

                def read_forward() -> bytes:
                    return b"".join(source.iter_range(start, max(-1, read_end - 1)))

                payload = await asyncio.to_thread(read_forward)
                end = target_end
                while end < read_end and payload[end - start] & 0xC0 == 0x80:
                    end += 1
                payload = payload[: end - start]
            else:
                end = min(size, size if before is None else max(0, before))
                target_start = max(0, end - max_bytes)
                read_start = max(0, target_start - 3)

                def read_backward() -> bytes:
                    return b"".join(source.iter_range(read_start, max(-1, end - 1)))

                payload = await asyncio.to_thread(read_backward)
                offset = target_start - read_start
                while offset > 0 and offset < len(payload) and payload[offset] & 0xC0 == 0x80:
                    offset -= 1
                start = read_start + offset
                payload = payload[offset:]
        finally:
            if source.cleanup is not None:
                await source.cleanup()

        return {
            "content": payload.decode("utf-8", errors="replace"),
            "start": start,
            "end": end,
            "file_size": size,
            "has_more_before": start > 0,
            "has_more_after": end < size,
            "truncated": truncated,
        }

    async def call(
        self,
        operation: str,
        request: Mapping[str, Any],
        *,
        target: str = "backend",
        stream: BinaryIO | None = None,
        timeout: float | None = None,
        audit_path: str = "",
        directory_size: bool = False,
    ) -> dict[str, Any]:
        del timeout, directory_size
        self._ensure_started()
        payload = dict(request)
        self._audit(operation, audit_path, target)
        if operation == "disk":
            return await self.service.disk(target, str(payload.get("path", "")))
        if operation == "sizes":
            return await self.service.sizes(
                target,
                payload.get("paths") or (),
                timeout=int(payload.get("timeout", 30)),
            )
        if operation == "transfer":
            payload["operation"] = payload.pop("mode", payload.get("operation", ""))
        return await self.service.mutate(target, operation, payload, stream)

    def clear_cache(self) -> int:
        return self.service.clear_cache()

    def breaker_status(self) -> dict[str, Any]:
        return {
            "state": "ready" if self._started else "stopped",
            "cache": self.service.cache.stats(),
            "remote": self.service.remote.stats(),
        }


async def _unlink(path: str) -> None:
    def remove() -> None:
        with suppress(FileNotFoundError):
            os.unlink(path)

    await asyncio.to_thread(remove)


def _partitions(value: object) -> list[str]:
    raw = value if isinstance(value, list) else str(value or "").split(",")
    return sorted(
        {
            str(item).strip().rstrip("*")
            for item in raw
            if str(item).strip().rstrip("*")
        }
    )
