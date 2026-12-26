"""Host-owned Windows file provider and native copy/size primitives."""

from __future__ import annotations

import asyncio
import ctypes
import getpass
import mimetypes
import os
import shutil
import stat
import threading
import time
import uuid
import zipfile
from collections.abc import Callable, Iterator, Sequence
from ctypes import wintypes
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO

_FILE_ATTRIBUTE_DIRECTORY = 0x10
_FILE_ATTRIBUTE_HIDDEN = 0x2
_FILE_ATTRIBUTE_REPARSE_POINT = 0x400
_FIND_FIRST_EX_LARGE_FETCH = 0x2
_COPY_FILE_FAIL_IF_EXISTS = 0x1
_COPY_FILE_NO_BUFFERING = 0x1000
_PROGRESS_CONTINUE = 0
_PROGRESS_CANCEL = 1
_CALLBACK_CHUNK_FINISHED = 0
_INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value
_LARGE_FILE_BYTES = 1024 * 1024 * 1024
_APP_TRASH_NAME = ".SLURM-Dashboard-Trash"
_PROTECTED_VOLUME_ROOT_NAMES = {
    "$recycle.bin",
    "config.msi",
    "documents and settings",
    "hiberfil.sys",
    "pagefile.sys",
    "program files",
    "program files (x86)",
    "programdata",
    "recovery",
    "swapfile.sys",
    "system volume information",
    "windows",
    "windowsapps",
}


class LocalFileError(RuntimeError):
    """Base error exposed by the Host local file contract."""


class LocalTargetError(LocalFileError):
    pass


class LocalAccessDenied(LocalFileError):
    pass


class LocalMissingPath(LocalFileError):
    pass


class LocalAlreadyExists(LocalFileError):
    pass


class LocalPayloadTooLarge(LocalFileError):
    pass


@dataclass(frozen=True, slots=True)
class LocalVolume:
    target: str
    root: Path
    label: str
    volume_name: str
    filesystem: str
    home: Path
    serial: int = 0

    def payload(self) -> dict[str, Any]:
        return {
            "target": self.target,
            "kind": "windows",
            "host": os.environ.get("COMPUTERNAME", "Windows"),
            "label": self.label,
            "volume": self.volume_name,
            "filesystem": self.filesystem,
            "default_path": external_path(self.root),
            "home_path": external_path(self.home),
            "is_local": True,
            "path_style": "windows",
        }


@dataclass(frozen=True, slots=True)
class LocalBinarySource:
    path: Path
    filename: str
    size: int
    mtime: float
    media_type: str
    identity: os.stat_result
    cleanup_path: Path | None = None

    def iter_range(
        self,
        start: int = 0,
        end: int | None = None,
        *,
        chunk_size: int = 1024 * 1024,
    ) -> Iterator[bytes]:
        stop = self.size if end is None else min(self.size, end + 1)
        offset = max(0, start)
        while offset < stop:
            # Never hold the volume open across HTTP backpressure or a paused player.
            with self.path.open("rb", buffering=0) as stream:
                current = os.fstat(stream.fileno())
                if (
                    not os.path.samestat(current, self.identity)
                    or current.st_size != self.size
                    or current.st_mtime_ns != self.identity.st_mtime_ns
                ):
                    raise OSError("Local file changed during streaming")
                stream.seek(offset)
                chunk = stream.read(min(chunk_size, stop - offset))
            if not chunk:
                raise OSError("Unexpected end of local file")
            offset += len(chunk)
            yield chunk

    def cleanup(self) -> None:
        if self.cleanup_path is not None:
            self.cleanup_path.unlink(missing_ok=True)


@dataclass(frozen=True, slots=True)
class ScanResult:
    bytes: int
    files: int
    directories: int
    errors: int
    elapsed_ms: float


@dataclass(slots=True)
class _SizeCacheEntry:
    result: ScanResult
    expires_at: float


class LocalFileService:
    """Filesystem contract for mounted Windows volumes, with no Agent dependency."""

    def __init__(
        self,
        volumes: Sequence[LocalVolume] | None = None,
        *,
        archive_root: Path,
        max_edit_bytes: int = 4 * 1024 * 1024,
        max_archive_input_bytes: int = 20 * 1024 * 1024 * 1024,
        size_cache_ttl_seconds: float = 600.0,
        size_cache_entries: int = 512,
    ) -> None:
        self._dynamic = volumes is None
        self._discovery_lock = threading.Lock()
        selected_volumes = discover_local_volumes() if volumes is None else volumes
        self._volumes = {volume.target: volume for volume in selected_volumes}
        self.archive_root = archive_root
        self.max_edit_bytes = max_edit_bytes
        self.max_archive_input_bytes = max_archive_input_bytes
        self.size_cache_ttl_seconds = max(1.0, size_cache_ttl_seconds)
        self.size_cache_entries = max(1, size_cache_entries)
        self._size_cache: dict[tuple[str, str], _SizeCacheEntry] = {}
        self._size_cache_lock = threading.RLock()
        self._size_cache_revision = 0
        self._size_scan: asyncio.Task[ScanResult] | None = None

    @property
    def enabled(self) -> bool:
        return bool(self._volumes)

    def targets(self) -> list[dict[str, Any]]:
        return [volume.payload() for volume in self._volumes.values()]

    def refresh_targets(self) -> list[dict[str, Any]]:
        if self._dynamic:
            with self._discovery_lock:
                volumes = {v.target: v for v in discover_local_volumes()}
                if volumes != self._volumes:
                    self._volumes = volumes
                    self.clear_cache()
        return self.targets()

    def owns_target(self, target: str | None) -> bool:
        return str(target or "").startswith("local:")

    def volume(self, target: str) -> LocalVolume:
        try:
            return self._volumes[target]
        except KeyError as exc:
            raise LocalTargetError(f"unknown Windows file target: {target}") from exc

    def resolve(
        self,
        target: str,
        path: str | None,
        *,
        require_exists: bool = True,
        allow_internal: bool = False,
    ) -> Path:
        volume = self.volume(target)
        raw = str(path or "").strip()
        candidate = volume.root if not raw else Path(raw.replace("/", os.sep))
        if not candidate.is_absolute():
            candidate = volume.root / candidate
        try:
            resolved = candidate.resolve(strict=require_exists)
        except FileNotFoundError as exc:
            raise LocalMissingPath(raw or external_path(volume.root)) from exc
        except PermissionError as exc:
            raise LocalAccessDenied(raw or external_path(volume.root)) from exc
        try:
            if os.path.commonpath((os.path.normcase(volume.root), os.path.normcase(resolved))) != (
                os.path.normcase(volume.root)
            ):
                raise LocalAccessDenied("path escapes the selected Windows volume")
        except ValueError as exc:
            raise LocalAccessDenied("path is on a different Windows volume") from exc
        internal_trash = volume.root / _APP_TRASH_NAME
        try:
            inside_internal_trash = os.path.commonpath(
                (os.path.normcase(internal_trash), os.path.normcase(resolved))
            ) == os.path.normcase(internal_trash)
        except ValueError:
            inside_internal_trash = False
        if inside_internal_trash and not allow_internal:
            raise LocalAccessDenied("APP trash is managed through the trash view")
        return resolved

    async def list_directory(
        self,
        target: str,
        path: str | None,
        *,
        limit: int | None = None,
        directories_only: bool = False,
    ) -> dict[str, Any]:
        return await asyncio.to_thread(
            self._list_directory_sync,
            target,
            path,
            limit,
            directories_only,
        )

    def _list_directory_sync(
        self,
        target: str,
        path: str | None,
        limit: int | None,
        directories_only: bool,
    ) -> dict[str, Any]:
        selected = self.resolve(target, path)
        if not selected.is_dir():
            raise LocalMissingPath(external_path(selected))
        if not os.access(selected, os.R_OK):
            raise LocalAccessDenied(external_path(selected))
        entries: list[dict[str, Any]] = []
        try:
            with os.scandir(selected) as iterator:
                for entry in iterator:
                    if (
                        selected == self.volume(target).root
                        and entry.name.casefold() == _APP_TRASH_NAME.casefold()
                    ):
                        continue
                    try:
                        payload = self._entry_payload(target, entry)
                    except OSError:
                        payload = {
                            "name": entry.name,
                            "path": external_path(Path(entry.path)),
                            "type": "file",
                            "size": 0,
                            "mtime": 0.0,
                            "owner": "",
                            "perm": "---------",
                            "ext": Path(entry.name).suffix.lower().lstrip("."),
                            "is_symlink": True,
                            "is_reparse": True,
                            "hidden": entry.name.startswith("."),
                            "can_read": False,
                            "can_edit": False,
                            "can_mutate": False,
                        }
                    if not directories_only or payload["type"] == "dir":
                        entries.append(payload)
        except PermissionError as exc:
            raise LocalAccessDenied(external_path(selected)) from exc
        entries.sort(key=lambda item: (item["type"] != "dir", str(item["name"]).casefold()))
        truncated = limit is not None and len(entries) > limit
        if limit is not None:
            entries = entries[:limit]
        return {
            "path": external_path(selected),
            "target": target,
            "entries": entries,
            "truncated": truncated,
            "allow_write": os.access(selected, os.W_OK),
            "can_read": True,
            "can_mutate": os.access(selected, os.W_OK),
            "cache_state": "live",
            "restored": False,
        }

    def _entry_payload(self, target: str, entry: os.DirEntry[str]) -> dict[str, Any]:
        info = entry.stat(follow_symlinks=False)
        is_reparse = bool(getattr(info, "st_file_attributes", 0) & _FILE_ATTRIBUTE_REPARSE_POINT)
        is_dir = stat.S_ISDIR(info.st_mode)
        readable = (
            _directory_is_readable(Path(entry.path))
            if is_dir and not is_reparse
            else os.access(entry.path, os.R_OK)
        )
        protected = (
            Path(entry.path).parent == self.volume(target).root
            and entry.name.casefold() in _PROTECTED_VOLUME_ROOT_NAMES
        )
        if protected:
            readable = False
        parent_writable = os.access(Path(entry.path).parent, os.W_OK)
        attrs = getattr(info, "st_file_attributes", 0)
        return {
            "name": entry.name,
            "path": external_path(Path(entry.path)),
            "type": "dir" if is_dir else "file",
            "size": 0 if is_dir else int(info.st_size),
            "mtime": float(info.st_mtime),
            "owner": getpass.getuser(),
            "perm": _permission_text(readable, os.access(entry.path, os.W_OK), is_dir),
            "ext": "" if is_dir else Path(entry.name).suffix.lower().lstrip("."),
            "is_symlink": entry.is_symlink(),
            "is_reparse": is_reparse,
            "hidden": bool(attrs & _FILE_ATTRIBUTE_HIDDEN) or entry.name.startswith("."),
            "can_read": readable and not (is_dir and is_reparse),
            "can_edit": (
                not is_dir
                and readable
                and not protected
                and os.access(entry.path, os.W_OK)
            ),
            "can_mutate": (
                readable
                and not protected
                and parent_writable
                and os.path.normcase(os.path.abspath(entry.path))
                != os.path.normcase(os.path.abspath(self.volume(target).root))
            ),
        }

    async def stat(self, target: str, path: str) -> dict[str, Any]:
        return await asyncio.to_thread(self._stat_sync, target, path)

    def _stat_sync(self, target: str, path: str) -> dict[str, Any]:
        selected = self.resolve(target, path)
        info = selected.stat(follow_symlinks=False)
        is_dir = stat.S_ISDIR(info.st_mode)
        is_reparse = bool(getattr(info, "st_file_attributes", 0) & _FILE_ATTRIBUTE_REPARSE_POINT)
        readable = os.access(selected, os.R_OK)
        return {
            "path": external_path(selected),
            "name": selected.name or external_path(selected),
            "type": "dir" if is_dir else "file",
            "size": 0 if is_dir else int(info.st_size),
            "mtime": float(info.st_mtime),
            "owner": getpass.getuser(),
            "perm": _permission_text(readable, os.access(selected, os.W_OK), is_dir),
            "is_symlink": selected.is_symlink(),
            "is_reparse": is_reparse,
            "can_read": readable and not (is_dir and is_reparse),
            "can_edit": not is_dir and readable and os.access(selected, os.W_OK),
            "can_mutate": selected != self.volume(target).root
            and os.access(selected.parent, os.W_OK),
            "target": target,
        }

    async def read_text(self, target: str, path: str) -> dict[str, Any]:
        def read() -> dict[str, Any]:
            selected = self.resolve(target, path)
            info = selected.stat()
            if not selected.is_file():
                raise LocalMissingPath(path)
            if info.st_size > self.max_edit_bytes:
                raise LocalPayloadTooLarge("File too large")
            try:
                content = selected.read_text(encoding="utf-8", errors="replace")
            except PermissionError as exc:
                raise LocalAccessDenied(path) from exc
            return {
                "path": external_path(selected),
                "content": content,
                "size": int(info.st_size),
                "target": target,
            }

        return await asyncio.to_thread(read)

    async def save_text(self, target: str, path: str, content: str) -> dict[str, Any]:
        encoded = content.encode("utf-8")
        if len(encoded) > self.max_edit_bytes:
            raise LocalPayloadTooLarge("File too large")

        def save() -> dict[str, Any]:
            selected = self.resolve(target, path)
            if not selected.is_file() or not os.access(selected, os.W_OK):
                raise LocalAccessDenied(path)
            temporary = selected.parent / f".{selected.name}.dashboard-{uuid.uuid4().hex}.tmp"
            try:
                with temporary.open("xb") as stream:
                    stream.write(encoded)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary, selected)
            finally:
                temporary.unlink(missing_ok=True)
            self.invalidate(target, selected)
            return {"status": "ok", "path": external_path(selected), "size": len(encoded)}

        return await asyncio.to_thread(save)

    async def save_binary(
        self,
        target: str,
        path: str,
        content: bytes,
        *,
        overwrite: bool = False,
    ) -> dict[str, Any]:
        """Atomically publish a bounded generated artifact on a local volume."""
        if len(content) > self.max_archive_input_bytes:
            raise LocalPayloadTooLarge("Generated artifact is too large")

        def save() -> dict[str, Any]:
            selected = self.resolve(target, path, require_exists=False)
            if not selected.parent.is_dir() or not os.access(selected.parent, os.W_OK):
                raise LocalAccessDenied(external_path(selected.parent))
            existed = selected.exists()
            if existed and not overwrite:
                raise LocalAlreadyExists(external_path(selected))
            if existed and not selected.is_file():
                raise LocalAccessDenied(external_path(selected))
            temporary = selected.parent / f".{selected.name}.dashboard-{uuid.uuid4().hex}.tmp"
            try:
                with temporary.open("xb", buffering=0) as stream:
                    stream.write(content)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary, selected)
            finally:
                temporary.unlink(missing_ok=True)
            self.invalidate(target, selected.parent)
            return {
                "status": "ok",
                "path": external_path(selected),
                "size": len(content),
                "overwritten": existed,
            }

        return await asyncio.to_thread(save)

    async def mkdir(self, target: str, path: str) -> dict[str, Any]:
        def create() -> dict[str, Any]:
            selected = self.resolve(target, path, require_exists=False)
            if selected.exists():
                raise LocalAlreadyExists(path)
            if not os.access(selected.parent, os.W_OK):
                raise LocalAccessDenied(external_path(selected.parent))
            selected.mkdir()
            self.invalidate(target, selected.parent)
            return {"status": "ok", "path": external_path(selected)}

        return await asyncio.to_thread(create)

    async def rename(self, target: str, path: str, name: str) -> dict[str, Any]:
        if not name or name in {".", ".."} or any(char in name for char in '<>:"/\\|?*\x00'):
            raise LocalTargetError("invalid Windows file name")

        def rename_entry() -> dict[str, Any]:
            selected = self.resolve(target, path)
            destination = selected.with_name(name)
            self.resolve(target, str(destination), require_exists=False)
            if destination.exists():
                raise LocalAlreadyExists(external_path(destination))
            if selected == self.volume(target).root or not os.access(selected.parent, os.W_OK):
                raise LocalAccessDenied(path)
            os.replace(selected, destination)
            self.invalidate(target, selected.parent)
            return {"status": "ok", "path": external_path(destination)}

        return await asyncio.to_thread(rename_entry)

    async def binary_source(self, target: str, path: str) -> LocalBinarySource:
        selected = await asyncio.to_thread(self.resolve, target, path)
        try:
            info = await asyncio.to_thread(selected.stat)
        except PermissionError as exc:
            raise LocalAccessDenied(path) from exc
        if not selected.is_file():
            raise LocalMissingPath(path)
        if not os.access(selected, os.R_OK):
            raise LocalAccessDenied(path)
        return LocalBinarySource(
            path=selected,
            filename=selected.name,
            size=int(info.st_size),
            mtime=float(info.st_mtime),
            media_type=mimetypes.guess_type(selected.name)[0] or "application/octet-stream",
            identity=info,
        )

    async def archive_source(self, target: str, path: str) -> LocalBinarySource:
        selected = await asyncio.to_thread(self.resolve, target, path)
        if not selected.is_dir():
            raise LocalMissingPath(path)
        self.archive_root.mkdir(parents=True, exist_ok=True)
        archive = self.archive_root / f"local-folder-{uuid.uuid4().hex}.zip"

        def build() -> LocalBinarySource:
            total = 0
            files = 0
            with zipfile.ZipFile(
                archive,
                "x",
                compression=zipfile.ZIP_DEFLATED,
                compresslevel=1,
                allowZip64=True,
            ) as bundle:
                stack = [(selected, Path(selected.name or "root"))]
                while stack:
                    current, relative = stack.pop()
                    bundle.writestr(relative.as_posix().rstrip("/") + "/", b"")
                    with os.scandir(current) as iterator:
                        for entry in iterator:
                            info = entry.stat(follow_symlinks=False)
                            if (
                                getattr(info, "st_file_attributes", 0)
                                & _FILE_ATTRIBUTE_REPARSE_POINT
                            ):
                                continue
                            child = Path(entry.path)
                            child_relative = relative / entry.name
                            if entry.is_dir(follow_symlinks=False):
                                stack.append((child, child_relative))
                            elif entry.is_file(follow_symlinks=False):
                                files += 1
                                total += int(info.st_size)
                                if total > self.max_archive_input_bytes or files > 200_000:
                                    raise LocalPayloadTooLarge("Folder exceeds archive limit")
                                bundle.write(child, child_relative.as_posix())
            info = archive.stat()
            return LocalBinarySource(
                path=archive,
                filename=f"{selected.name or 'root'}.zip",
                size=int(info.st_size),
                mtime=float(info.st_mtime),
                media_type="application/zip",
                identity=info,
                cleanup_path=archive,
            )

        try:
            return await asyncio.to_thread(build)
        except Exception:
            archive.unlink(missing_ok=True)
            raise

    async def disk_info(self, target: str, path: str | None) -> dict[str, Any]:
        selected = await asyncio.to_thread(self.resolve, target, path)
        usage = await asyncio.to_thread(shutil.disk_usage, selected)
        return {
            "path": external_path(selected),
            "mount": external_path(self.volume(target).root),
            "total": int(usage.total),
            "used": int(usage.used),
            "free": int(usage.free),
            "avail": int(usage.free),
            "percent": round(usage.used / usage.total * 100, 1) if usage.total else 0,
        }

    async def directory_sizes(
        self,
        target: str,
        paths: Sequence[str],
        *,
        force: bool,
        timeout: int,
    ) -> dict[str, Any]:
        sizes: dict[str, int] = {}
        states: dict[str, str] = {}
        elapsed_ms: dict[str, float] = {}
        details: dict[str, dict[str, int | float]] = {}
        for raw in list(dict.fromkeys(paths))[:8]:
            started = time.perf_counter()
            try:
                selected = await asyncio.to_thread(self.resolve, target, raw)
            except (OSError, LocalFileError, ValueError):
                states[raw] = "error"
                elapsed_ms[raw] = round((time.perf_counter() - started) * 1000, 1)
                continue
            key = (target, external_path(os.path.normcase(selected)))
            cached = None if force else self._size_cache_get(key)
            if cached is not None:
                result = cached
                state = "cached"
            else:
                if self._size_scan is not None and not self._size_scan.done():
                    states[raw] = "busy"
                    elapsed_ms[raw] = round((time.perf_counter() - started) * 1000, 1)
                    continue
                cancel = threading.Event()
                with self._size_cache_lock:
                    revision = self._size_cache_revision
                worker = asyncio.create_task(asyncio.to_thread(scan_directory, selected, cancel))
                self._size_scan = worker
                worker.add_done_callback(self._finish_size_scan)
                try:
                    result = await asyncio.wait_for(
                        asyncio.shield(worker),
                        timeout=max(1, min(timeout, 600)),
                    )
                    state = "ready" if result.errors == 0 else "partial"
                    if result.errors == 0:
                        self._size_cache_put(key, result, revision)
                except asyncio.CancelledError:
                    cancel.set()
                    raise
                except TimeoutError:
                    cancel.set()
                    states[raw] = "timeout"
                    elapsed_ms[raw] = round((time.perf_counter() - started) * 1000, 1)
                    continue
                except (OSError, LocalFileError):
                    states[raw] = "error"
                    elapsed_ms[raw] = round((time.perf_counter() - started) * 1000, 1)
                    continue
            sizes[raw] = result.bytes
            states[raw] = state
            elapsed_ms[raw] = round((time.perf_counter() - started) * 1000, 1)
            details[raw] = {
                "files": result.files,
                "directories": result.directories,
                "errors": result.errors,
                "scan_elapsed_ms": result.elapsed_ms,
            }
        return {
            "sizes": sizes,
            "states": states,
            "elapsed_ms": elapsed_ms,
            "details": details,
        }

    def _finish_size_scan(self, worker: asyncio.Task[ScanResult]) -> None:
        # A timed-out caller can leave a Wibatch03 enumeration blocked. Keep the
        # slot until the thread exits, and consume late failures.
        if self._size_scan is worker:
            self._size_scan = None
        if not worker.cancelled():
            worker.exception()

    def cached_directory_sizes(self, target: str, paths: Sequence[str]) -> dict[str, Any]:
        root = os.path.normcase(self.volume(target).root)
        sizes: dict[str, int] = {}
        for raw in dict.fromkeys(paths[:32]):
            if not raw or len(raw) > 4096 or "\0" in raw:
                continue
            candidate = Path(raw.replace("/", os.sep))
            if not candidate.is_absolute() or ".." in candidate.parts:
                continue
            canonical = os.path.normcase(candidate)
            try:
                if os.path.commonpath((root, canonical)) != root:
                    continue
            except ValueError:
                continue
            hit = self._size_cache_get((target, external_path(canonical)))
            if hit is not None:
                sizes[raw] = hit.bytes
        return {"sizes": sizes, "states": dict.fromkeys(sizes, "cached")}

    def invalidate(self, target: str, path: Path | str) -> None:
        selected = Path(path)
        volume = self.volume(target)
        with self._size_cache_lock:
            self._size_cache_revision += 1
            stale = []
            for key in self._size_cache:
                if key[0] != target:
                    continue
                candidate = Path(key[1].replace("/", os.sep))
                try:
                    if (
                        os.path.commonpath(
                            (os.path.normcase(candidate), os.path.normcase(selected))
                        )
                        in {os.path.normcase(candidate), os.path.normcase(selected)}
                    ):
                        stale.append(key)
                except ValueError:
                    continue
            for key in stale:
                self._size_cache.pop(key, None)
            if selected == volume.root:
                for key in [key for key in self._size_cache if key[0] == target]:
                    self._size_cache.pop(key, None)

    def clear_cache(self) -> int:
        with self._size_cache_lock:
            self._size_cache_revision += 1
            count = len(self._size_cache)
            self._size_cache.clear()
            return count

    def cache_stats(self) -> dict[str, int]:
        with self._size_cache_lock:
            return {"entries": len(self._size_cache), "bytes": 0}

    def _size_cache_get(self, key: tuple[str, str]) -> ScanResult | None:
        with self._size_cache_lock:
            entry = self._size_cache.get(key)
            if entry is None:
                return None
            if entry.expires_at <= time.monotonic():
                self._size_cache.pop(key, None)
                return None
            return entry.result

    def _size_cache_put(self, key: tuple[str, str], result: ScanResult, revision: int) -> None:
        with self._size_cache_lock:
            if self._size_cache_revision != revision:
                return
            if len(self._size_cache) >= self.size_cache_entries:
                oldest = next(iter(self._size_cache))
                self._size_cache.pop(oldest, None)
            self._size_cache[key] = _SizeCacheEntry(
                result=result,
                expires_at=time.monotonic() + self.size_cache_ttl_seconds,
            )


def discover_local_volumes() -> tuple[LocalVolume, ...]:
    """Enumerate ready local drive letters without opening persistent handles."""
    if os.name != "nt":
        return ()
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    mask = int(kernel32.GetLogicalDrives())
    if not mask:
        return ()
    get_drive_type = kernel32.GetDriveTypeW
    get_drive_type.argtypes = [wintypes.LPCWSTR]
    get_drive_type.restype = wintypes.UINT
    volumes: list[LocalVolume] = []
    user_home = Path.home().resolve()
    for index in range(26):
        if not mask & (1 << index):
            continue
        letter = chr(ord("A") + index)
        root = Path(f"{letter}:\\")
        if get_drive_type(str(root)) not in (2, 3, 5, 6):  # removable, fixed, optical, RAM
            continue
        name, filesystem, serial = _volume_info(root)
        if not filesystem:
            continue
        home = user_home if user_home.drive.casefold() == root.drive.casefold() else root
        volumes.append(
            LocalVolume(
                target=f"local:{letter}",
                root=root,
                label=f"Windows {letter}: · {name or '本地磁盘'}",
                volume_name=name,
                filesystem=filesystem,
                home=home,
                serial=serial,
            )
        )
    return tuple(volumes)


def _volume_info(root: Path) -> tuple[str, str, int]:
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    volume_name = ctypes.create_unicode_buffer(261)
    filesystem = ctypes.create_unicode_buffer(261)
    serial = wintypes.DWORD()
    ok = kernel32.GetVolumeInformationW(
        str(root),
        volume_name,
        len(volume_name),
        ctypes.byref(serial),
        None,
        None,
        filesystem,
        len(filesystem),
    )
    return (volume_name.value, filesystem.value, serial.value) if ok else ("", "", 0)


def external_path(path: Path | str) -> str:
    return str(path).replace("\\", "/")


def _directory_is_readable(path: Path) -> bool:
    """Probe directory enumeration because os.access() ignores Windows ACLs."""
    try:
        with os.scandir(path) as iterator:
            next(iterator, None)
        return True
    except OSError:
        return False


def scan_directory(path: Path, cancel: threading.Event | None = None) -> ScanResult:
    """Return an exact logical-byte total without following reparse points."""
    started = time.perf_counter()
    cancel = cancel or threading.Event()
    if os.name == "nt":
        total, files, directories, errors = _scan_directory_wibatch03(path, cancel)
    else:
        total, files, directories, errors = _scan_directory_scandir(path, cancel)
    return ScanResult(
        bytes=total,
        files=files,
        directories=directories,
        errors=errors,
        elapsed_ms=round((time.perf_counter() - started) * 1000, 1),
    )


def _scan_directory_scandir(
    path: Path, cancel: threading.Event
) -> tuple[int, int, int, int]:
    total = files = errors = 0
    directories = 1
    stack = [path]
    while stack:
        if cancel.is_set():
            raise TimeoutError("directory scan cancelled")
        current = stack.pop()
        try:
            with os.scandir(current) as iterator:
                for entry in iterator:
                    if cancel.is_set():
                        raise TimeoutError("directory scan cancelled")
                    try:
                        info = entry.stat(follow_symlinks=False)
                        if entry.is_symlink():
                            continue
                        if entry.is_dir(follow_symlinks=False):
                            directories += 1
                            stack.append(Path(entry.path))
                        elif entry.is_file(follow_symlinks=False):
                            files += 1
                            total += int(info.st_size)
                    except OSError:
                        errors += 1
        except OSError:
            errors += 1
    return total, files, directories, errors


def _scan_directory_wibatch03(
    path: Path, cancel: threading.Event
) -> tuple[int, int, int, int]:
    class FileTime(ctypes.Structure):
        _fields_ = [("low", wintypes.DWORD), ("high", wintypes.DWORD)]

    class FindData(ctypes.Structure):
        _fields_ = [
            ("attributes", wintypes.DWORD),
            ("creation_time", FileTime),
            ("last_access_time", FileTime),
            ("last_write_time", FileTime),
            ("size_high", wintypes.DWORD),
            ("size_low", wintypes.DWORD),
            ("reserved0", wintypes.DWORD),
            ("reserved1", wintypes.DWORD),
            ("file_name", wintypes.WCHAR * 260),
            ("alternate_file_name", wintypes.WCHAR * 14),
        ]

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    find_first = kernel32.FindFirstFileExW
    find_first.argtypes = [
        wintypes.LPCWSTR,
        ctypes.c_int,
        ctypes.POINTER(FindData),
        ctypes.c_int,
        wintypes.LPVOID,
        wintypes.DWORD,
    ]
    find_first.restype = wintypes.HANDLE
    find_next = kernel32.FindNextFileW
    find_next.argtypes = [wintypes.HANDLE, ctypes.POINTER(FindData)]
    find_next.restype = wintypes.BOOL
    find_close = kernel32.FindClose
    find_close.argtypes = [wintypes.HANDLE]
    find_close.restype = wintypes.BOOL
    total = files = errors = 0
    directories = 1
    stack = [path]
    while stack:
        if cancel.is_set():
            raise TimeoutError("directory scan cancelled")
        current = stack.pop()
        data = FindData()
        pattern = _extended_windows_path(current / "*")
        handle = find_first(pattern, 1, ctypes.byref(data), 0, None, _FIND_FIRST_EX_LARGE_FETCH)
        if handle == _INVALID_HANDLE_VALUE:
            errors += 1
            continue
        try:
            while True:
                if cancel.is_set():
                    raise TimeoutError("directory scan cancelled")
                name = data.file_name
                if name not in {".", ".."}:
                    attributes = int(data.attributes)
                    child = current / name
                    if attributes & _FILE_ATTRIBUTE_REPARSE_POINT:
                        pass
                    elif attributes & _FILE_ATTRIBUTE_DIRECTORY:
                        directories += 1
                        stack.append(child)
                    else:
                        files += 1
                        total += (int(data.size_high) << 32) | int(data.size_low)
                if not find_next(handle, ctypes.byref(data)):
                    error = ctypes.get_last_error()
                    if error != 18:  # ERROR_NO_MORE_FILES
                        errors += 1
                    break
        finally:
            find_close(handle)
    return total, files, directories, errors


def copy_file_native(
    source: Path,
    destination: Path,
    *,
    progress: Callable[[int, int], None] | None = None,
    cancel: threading.Event | None = None,
) -> int:
    """Copy one file through CopyFileExW, retaining OS copy optimizations."""
    if destination.exists():
        raise LocalAlreadyExists(external_path(destination))
    destination.parent.mkdir(parents=True, exist_ok=True)
    total = int(source.stat().st_size)
    if os.name != "nt":
        copied = 0
        with source.open("rb") as reader, destination.open("xb") as writer:
            while chunk := reader.read(4 * 1024 * 1024):
                if cancel is not None and cancel.is_set():
                    raise InterruptedError("copy cancelled")
                writer.write(chunk)
                copied += len(chunk)
                if progress is not None:
                    progress(copied, total)
        shutil.copystat(source, destination, follow_symlinks=False)
        return copied

    callback_type = ctypes.WINFUNCTYPE(
        wintypes.DWORD,
        ctypes.c_longlong,
        ctypes.c_longlong,
        ctypes.c_longlong,
        ctypes.c_longlong,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.HANDLE,
        wintypes.HANDLE,
        wintypes.LPVOID,
    )

    def callback(
        total_size: int,
        transferred: int,
        _stream_size: int,
        _stream_transferred: int,
        _stream_number: int,
        reason: int,
        _source: int,
        _destination: int,
        _data: int,
    ) -> int:
        if cancel is not None and cancel.is_set():
            return _PROGRESS_CANCEL
        if progress is not None and reason == _CALLBACK_CHUNK_FINISHED:
            progress(int(transferred), int(total_size))
        return _PROGRESS_CONTINUE

    callback_ref = callback_type(callback)
    cancel_flag = wintypes.BOOL(False)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    copy_file = kernel32.CopyFileExW
    copy_file.argtypes = [
        wintypes.LPCWSTR,
        wintypes.LPCWSTR,
        callback_type,
        wintypes.LPVOID,
        ctypes.POINTER(wintypes.BOOL),
        wintypes.DWORD,
    ]
    copy_file.restype = wintypes.BOOL
    flags = _COPY_FILE_FAIL_IF_EXISTS
    if total >= _LARGE_FILE_BYTES:
        flags |= _COPY_FILE_NO_BUFFERING
    ok = copy_file(
        _extended_windows_path(source),
        _extended_windows_path(destination),
        callback_ref,
        None,
        ctypes.byref(cancel_flag),
        flags,
    )
    if not ok:
        error = ctypes.get_last_error()
        destination.unlink(missing_ok=True)
        if error in {80, 183}:
            raise LocalAlreadyExists(external_path(destination))
        if error == 1235:
            raise InterruptedError("copy cancelled")
        if error in {5, 32}:
            raise LocalAccessDenied(ctypes.FormatError(error))
        raise OSError(error, ctypes.FormatError(error), external_path(source))
    if progress is not None:
        progress(total, total)
    return total


def copy_stream_atomic(
    stream: BinaryIO,
    destination: Path,
    *,
    declared_size: int | None = None,
    overwrite: bool = False,
    progress: Callable[[int, int | None], None] | None = None,
    cancel: threading.Event | None = None,
) -> int:
    """Write a stream into destination-local staging and atomically publish it."""
    if destination.exists() and not overwrite:
        raise LocalAlreadyExists(external_path(destination))
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.parent / f".{destination.name}.dashboard-{uuid.uuid4().hex}.part"
    copied = 0
    try:
        with temporary.open("xb", buffering=0) as writer:
            while True:
                if cancel is not None and cancel.is_set():
                    raise InterruptedError("copy cancelled")
                chunk = stream.read(4 * 1024 * 1024)
                if not chunk:
                    break
                writer.write(chunk)
                copied += len(chunk)
                if declared_size is not None and copied > declared_size:
                    raise LocalPayloadTooLarge("stream exceeds declared size")
                if progress is not None:
                    progress(copied, declared_size)
            os.fsync(writer.fileno())
        if declared_size is not None and copied != declared_size:
            raise LocalFileError("stream length does not match declared size")
        os.replace(temporary, destination)
        return copied
    finally:
        temporary.unlink(missing_ok=True)


def _extended_windows_path(path: Path | str) -> str:
    value = os.path.abspath(str(path))
    if value.startswith("\\\\?\\"):
        return value
    if value.startswith("\\\\"):
        return "\\\\?\\UNC\\" + value[2:]
    return "\\\\?\\" + value


def _permission_text(readable: bool, writable: bool, directory: bool) -> str:
    return (
        ("r" if readable else "-")
        + ("w" if writable else "-")
        + ("x" if directory and readable else "-")
        + "------"
    )


__all__ = [
    "LocalAccessDenied",
    "LocalAlreadyExists",
    "LocalBinarySource",
    "LocalFileError",
    "LocalFileService",
    "LocalMissingPath",
    "LocalPayloadTooLarge",
    "LocalTargetError",
    "LocalVolume",
    "ScanResult",
    "copy_file_native",
    "copy_stream_atomic",
    "discover_local_volumes",
    "external_path",
    "scan_directory",
]
