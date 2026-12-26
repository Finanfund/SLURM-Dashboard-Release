"""Bounded file transaction coordinator, persistent history, trash, and undo."""

from __future__ import annotations

import asyncio
import builtins
import hashlib
import json
import os
import posixpath
import shutil
import sqlite3
import threading
import time
import uuid
from collections.abc import AsyncIterator, Callable, Iterable, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .client import ClusterClient, ProxyRequest, ProxyResponse
from .local_files import (
    LocalAlreadyExists,
    LocalFileService,
    copy_file_native,
    external_path,
)

_CONFIRM_BYTES = 10 * 1024 * 1024 * 1024
_CONFIRM_ENTRIES = 10_000
_MAX_ACTIVE_OPERATIONS = 2
_LOCAL_COPY_WORKERS = 4
_HISTORY_LIMIT = 10


class FileOperationError(RuntimeError):
    pass


class FileOperationBusy(FileOperationError):
    pass


class FileOperationConflict(FileOperationError):
    pass


@dataclass(frozen=True, slots=True)
class ManifestEntry:
    relative: str
    kind: str
    size: int
    mtime_ns: int


@dataclass(frozen=True, slots=True)
class SourceManifest:
    target: str
    path: str
    name: str
    kind: str
    entries: tuple[ManifestEntry, ...]
    total_bytes: int
    digest: str

    @property
    def total_entries(self) -> int:
        return len(self.entries)


class FileOperationStore:
    """One small WAL database; operations and trash have separate retention."""

    def __init__(self, path: Path, *, history_limit: int = _HISTORY_LIMIT) -> None:
        self.path = path
        self.history_limit = max(1, history_limit)
        self._connection: sqlite3.Connection | None = None
        self._lock = threading.RLock()

    def open(self) -> None:
        with self._lock:
            if self._connection is not None:
                return
            self.path.parent.mkdir(parents=True, exist_ok=True)
            connection = sqlite3.connect(self.path, check_same_thread=False)
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("PRAGMA synchronous=FULL")
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS operations (
                    id TEXT PRIMARY KEY,
                    kind TEXT NOT NULL,
                    state TEXT NOT NULL,
                    sources_json TEXT NOT NULL,
                    destination_json TEXT,
                    total_bytes INTEGER NOT NULL,
                    total_entries INTEGER NOT NULL,
                    completed_bytes INTEGER NOT NULL,
                    completed_entries INTEGER NOT NULL,
                    strategy TEXT NOT NULL,
                    confirmation_json TEXT NOT NULL,
                    confirmation_token TEXT NOT NULL,
                    manifest_digest TEXT NOT NULL,
                    undo_json TEXT,
                    recovery_json TEXT,
                    error TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    completed_at REAL
                );
                CREATE INDEX IF NOT EXISTS operations_recent
                    ON operations(created_at DESC);
                CREATE TABLE IF NOT EXISTS trash (
                    id TEXT PRIMARY KEY,
                    operation_id TEXT,
                    target TEXT NOT NULL,
                    original_path TEXT NOT NULL,
                    trash_path TEXT NOT NULL,
                    name TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    size INTEGER NOT NULL,
                    state TEXT NOT NULL,
                    deleted_at REAL NOT NULL,
                    restored_at REAL,
                    purged_at REAL
                );
                CREATE INDEX IF NOT EXISTS trash_active
                    ON trash(state, deleted_at DESC);
                """
            )
            connection.execute(
                """
                UPDATE operations
                SET state = 'interrupted',
                    error = CASE
                        WHEN error = '' THEN 'Host restarted during operation'
                        ELSE error
                    END,
                    updated_at = ?
                WHERE state IN ('running', 'undoing')
                """,
                (time.time(),),
            )
            connection.execute(
                """
                UPDATE operations
                SET undo_json = NULL,
                    updated_at = ?
                WHERE state = 'committed'
                  AND EXISTS (
                      SELECT 1
                      FROM trash
                      WHERE trash.operation_id = operations.id
                        AND trash.state <> 'trashed'
                  )
                """,
                (time.time(),),
            )
            connection.commit()
            self._connection = connection

    def close(self) -> None:
        with self._lock:
            if self._connection is not None:
                self._connection.close()
                self._connection = None

    def create_plan(
        self,
        *,
        operation_id: str,
        kind: str,
        sources: Sequence[Mapping[str, Any]],
        destination: Mapping[str, Any] | None,
        total_bytes: int,
        total_entries: int,
        strategy: str,
        confirmation: Sequence[str],
        confirmation_token: str,
        manifest_digest: str,
    ) -> dict[str, Any]:
        now = time.time()
        with self._lock:
            connection = self._require()
            connection.execute(
                """
                INSERT INTO operations (
                    id, kind, state, sources_json, destination_json,
                    total_bytes, total_entries, completed_bytes, completed_entries,
                    strategy, confirmation_json, confirmation_token, manifest_digest,
                    undo_json, recovery_json, error, created_at, updated_at, completed_at
                ) VALUES (?, ?, 'planned', ?, ?, ?, ?, 0, 0, ?, ?, ?, ?, NULL, NULL, '', ?, ?, NULL)
                """,
                (
                    operation_id,
                    kind,
                    _dump(list(sources)),
                    _dump(dict(destination)) if destination is not None else None,
                    total_bytes,
                    total_entries,
                    strategy,
                    _dump(list(confirmation)),
                    confirmation_token,
                    manifest_digest,
                    now,
                    now,
                ),
            )
            connection.commit()
        return self.get(operation_id)

    def update(
        self,
        operation_id: str,
        *,
        state: str | None = None,
        completed_bytes: int | None = None,
        completed_entries: int | None = None,
        undo: Mapping[str, Any] | None = None,
        recovery: Mapping[str, Any] | None = None,
        error: str | None = None,
        complete: bool = False,
    ) -> dict[str, Any]:
        assignments = ["updated_at = ?"]
        values: list[Any] = [time.time()]
        for column, value in (
            ("state", state),
            ("completed_bytes", completed_bytes),
            ("completed_entries", completed_entries),
            ("undo_json", _dump(dict(undo)) if undo is not None else None),
            ("recovery_json", _dump(dict(recovery)) if recovery is not None else None),
            ("error", error),
        ):
            if value is not None:
                assignments.append(f"{column} = ?")
                values.append(value)
        if complete:
            assignments.append("completed_at = ?")
            values.append(time.time())
        values.append(operation_id)
        with self._lock:
            connection = self._require()
            connection.execute(
                f"UPDATE operations SET {', '.join(assignments)} WHERE id = ?",
                values,
            )
            connection.commit()
            if complete:
                self._trim_history(connection)
        return self.get(operation_id)

    def get(self, operation_id: str) -> dict[str, Any]:
        with self._lock:
            row = self._require().execute(
                "SELECT * FROM operations WHERE id = ?",
                (operation_id,),
            ).fetchone()
        if row is None:
            raise KeyError(operation_id)
        return _operation_payload(row)

    def list_operations(
        self,
        *,
        limit: int = _HISTORY_LIMIT,
    ) -> builtins.list[dict[str, Any]]:
        with self._lock:
            rows = self._require().execute(
                "SELECT * FROM operations ORDER BY created_at DESC LIMIT ?",
                (max(1, min(limit, self.history_limit)),),
            ).fetchall()
        return [_operation_payload(row) for row in rows]

    def add_trash(
        self,
        *,
        trash_id: str,
        operation_id: str | None,
        target: str,
        original_path: str,
        trash_path: str,
        name: str,
        kind: str,
        size: int,
    ) -> dict[str, Any]:
        with self._lock:
            connection = self._require()
            connection.execute(
                """
                INSERT INTO trash (
                    id, operation_id, target, original_path, trash_path,
                    name, kind, size, state, deleted_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'trashed', ?)
                """,
                (
                    trash_id,
                    operation_id,
                    target,
                    original_path,
                    trash_path,
                    name,
                    kind,
                    size,
                    time.time(),
                ),
            )
            connection.commit()
        return self.get_trash(trash_id)

    def get_trash(self, trash_id: str) -> dict[str, Any]:
        with self._lock:
            row = self._require().execute(
                "SELECT * FROM trash WHERE id = ?",
                (trash_id,),
            ).fetchone()
        if row is None:
            raise KeyError(trash_id)
        return dict(row)

    def list_trash(
        self,
        *,
        target: str | None = None,
    ) -> builtins.list[dict[str, Any]]:
        query = "SELECT * FROM trash WHERE state = 'trashed'"
        params: tuple[Any, ...] = ()
        if target:
            query += " AND target = ?"
            params = (target,)
        query += " ORDER BY deleted_at DESC"
        with self._lock:
            rows = self._require().execute(query, params).fetchall()
        return [dict(row) for row in rows]

    def set_trash_state(self, trash_id: str, state: str) -> dict[str, Any]:
        timestamp_column = "restored_at" if state == "restored" else "purged_at"
        with self._lock:
            connection = self._require()
            trash = connection.execute(
                "SELECT operation_id FROM trash WHERE id = ?",
                (trash_id,),
            ).fetchone()
            connection.execute(
                f"UPDATE trash SET state = ?, {timestamp_column} = ? WHERE id = ?",
                (state, time.time(), trash_id),
            )
            if trash is not None and trash["operation_id"]:
                connection.execute(
                    """
                    UPDATE operations
                    SET undo_json = NULL,
                        updated_at = ?
                    WHERE id = ?
                      AND state = 'committed'
                    """,
                    (time.time(), trash["operation_id"]),
                )
            connection.commit()
        return self.get_trash(trash_id)

    def _trim_history(self, connection: sqlite3.Connection) -> None:
        connection.execute(
            """
            DELETE FROM operations
            WHERE state NOT IN ('planned', 'running', 'undoing')
              AND id NOT IN (
                  SELECT id FROM operations
                  WHERE state NOT IN ('planned', 'running', 'undoing')
                  ORDER BY created_at DESC
                  LIMIT ?
              )
            """,
            (self.history_limit,),
        )
        connection.commit()

    def _require(self) -> sqlite3.Connection:
        if self._connection is None:
            raise RuntimeError("file operation store is not open")
        return self._connection


class FileOperationManager:
    """Plan, execute, cancel, trash, and undo without another process."""

    def __init__(
        self,
        *,
        store: FileOperationStore,
        local_files: LocalFileService,
        cluster_client: ClusterClient,
        fallback_trash_root: Path,
        max_active: int = _MAX_ACTIVE_OPERATIONS,
        local_copy_workers: int = _LOCAL_COPY_WORKERS,
    ) -> None:
        self.store = store
        self.local_files = local_files
        self.cluster_client = cluster_client
        self.fallback_trash_root = fallback_trash_root
        self.max_active = max(1, max_active)
        self.local_copy_workers = max(1, local_copy_workers)
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._cancel: dict[str, threading.Event] = {}
        self._task_lock = asyncio.Lock()

    async def start(self) -> None:
        await asyncio.to_thread(self.store.open)

    async def close(self) -> None:
        async with self._task_lock:
            for event in self._cancel.values():
                event.set()
            tasks = list(self._tasks.values())
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.to_thread(self.store.close)

    async def plan(self, request: Mapping[str, Any]) -> dict[str, Any]:
        kind = str(request.get("kind", ""))
        if kind not in {"copy", "move", "delete"}:
            raise FileOperationError("kind must be copy, move, or delete")
        raw_sources = request.get("sources")
        if not isinstance(raw_sources, list) or not raw_sources or len(raw_sources) > 100:
            raise FileOperationError("sources must contain between 1 and 100 items")
        sources = [_location(value) for value in raw_sources]
        destination = None
        if kind in {"copy", "move"}:
            raw_destination = request.get("destination")
            if not isinstance(raw_destination, Mapping):
                raise FileOperationError("copy and move require a destination")
            destination = _location(raw_destination)
        manifests = await asyncio.gather(*(self._manifest(item) for item in sources))
        source_keys = {(item.target, item.path) for item in manifests}
        if len(source_keys) != len(manifests):
            raise FileOperationConflict("the same source cannot appear more than once")
        if kind in {"copy", "move"} and len({item.name.casefold() for item in manifests}) != len(
            manifests
        ):
            raise FileOperationConflict("source names collide at the destination")
        self._validate_destination_relationship(kind, manifests, destination)
        total_bytes = sum(manifest.total_bytes for manifest in manifests)
        total_entries = sum(manifest.total_entries for manifest in manifests)
        digest = _manifest_group_digest(manifests)
        source_targets = {source["target"] for source in sources}
        if len(source_targets) != 1:
            raise FileOperationError("one operation cannot mix source targets")
        destination_target = destination["target"] if destination is not None else None
        cross_target = destination_target is not None and (
            len(source_targets) != 1 or destination_target not in source_targets
        )
        reasons: list[str] = []
        if total_bytes >= _CONFIRM_BYTES:
            reasons.append(f"总数据量 {total_bytes} bytes 超过 10 GiB")
        if total_entries >= _CONFIRM_ENTRIES:
            reasons.append(f"总条目数 {total_entries} 超过 10,000")
        if kind == "delete":
            reasons.append("删除项将进入目标文件系统的 APP 回收站")
        if kind == "move" and cross_target:
            reasons.append("跨目标移动将在目的提交后把来源移入回收站")
        strategy = _strategy(kind, sources, destination)
        operation_id = uuid.uuid4().hex
        token = hashlib.sha256(
            f"{operation_id}\0{kind}\0{digest}\0{_dump(destination)}".encode()
        ).hexdigest()
        return await asyncio.to_thread(
            self.store.create_plan,
            operation_id=operation_id,
            kind=kind,
            sources=sources,
            destination=destination,
            total_bytes=total_bytes,
            total_entries=total_entries,
            strategy=strategy,
            confirmation=reasons,
            confirmation_token=token,
            manifest_digest=digest,
        )

    async def run(self, operation_id: str, confirmation_token: str | None) -> dict[str, Any]:
        operation = await asyncio.to_thread(self.store.get, operation_id)
        if operation["state"] != "planned":
            raise FileOperationConflict("operation is not in planned state")
        if (
            operation["confirmation_reasons"]
            and confirmation_token != operation["confirmation_token"]
        ):
            raise FileOperationConflict("operation confirmation is missing or stale")
        async with self._task_lock:
            active = sum(not task.done() for task in self._tasks.values())
            if active >= self.max_active:
                raise FileOperationBusy("file operation capacity is full")
            cancel = threading.Event()
            self._cancel[operation_id] = cancel
            task = asyncio.create_task(self._execute(operation_id, cancel))
            self._tasks[operation_id] = task
            task.add_done_callback(lambda _task: asyncio.create_task(self._forget(operation_id)))
        return await asyncio.to_thread(self.store.get, operation_id)

    async def cancel(self, operation_id: str) -> dict[str, Any]:
        operation = await asyncio.to_thread(self.store.get, operation_id)
        if operation["state"] == "planned":
            return await asyncio.to_thread(
                self.store.update,
                operation_id,
                state="cancelled",
                error="cancelled before start",
                complete=True,
            )
        async with self._task_lock:
            event = self._cancel.get(operation_id)
            if event is None:
                raise FileOperationConflict("operation is not running")
            event.set()
        return await asyncio.to_thread(self.store.get, operation_id)

    async def undo(self, operation_id: str) -> dict[str, Any]:
        operation = await asyncio.to_thread(self.store.get, operation_id)
        if operation["state"] != "committed" or not operation.get("undo"):
            raise FileOperationConflict("operation is not undoable")
        await asyncio.to_thread(
            self.store.update,
            operation_id,
            state="undoing",
            error="",
        )
        try:
            await self._apply_undo(operation_id, operation["undo"])
        except Exception as exc:
            return await asyncio.to_thread(
                self.store.update,
                operation_id,
                state="undo_failed",
                error=str(exc),
                complete=True,
            )
        return await asyncio.to_thread(
            self.store.update,
            operation_id,
            state="undone",
            error="",
            complete=True,
        )

    async def list_operations(self, limit: int = _HISTORY_LIMIT) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self.store.list_operations, limit=limit)

    async def get_operation(self, operation_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(self.store.get, operation_id)

    async def list_trash(self, target: str | None = None) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self.store.list_trash, target=target)

    async def prepare_pdf(
        self,
        target: str,
        path: str,
        *,
        overwrite: bool,
    ) -> dict[str, Any]:
        operation_id = uuid.uuid4().hex
        replaced_trash_id = None
        if overwrite:
            manifest = await self._manifest({"target": target, "path": path})
            item = await self._trash_source(operation_id, manifest)
            replaced_trash_id = str(item["id"])
        return {
            "operation_id": operation_id,
            "target": target,
            "path": path,
            "replaced_trash_id": replaced_trash_id,
        }

    async def commit_pdf(
        self,
        reservation: Mapping[str, Any],
        *,
        size: int,
    ) -> dict[str, Any]:
        operation_id = str(reservation["operation_id"])
        target = str(reservation["target"])
        path = str(reservation["path"])
        replaced_trash_id = reservation.get("replaced_trash_id")
        await asyncio.to_thread(
            self.store.create_plan,
            operation_id=operation_id,
            kind="pdf",
            sources=[{"target": target, "path": path}],
            destination=None,
            total_bytes=size,
            total_entries=1,
            strategy="windows-playwright-pdf",
            confirmation=[],
            confirmation_token="",
            manifest_digest=hashlib.sha256(
                f"{target}\0{path}\0{size}".encode()
            ).hexdigest(),
        )
        undo = (
            {
                "kind": "pdf_replace",
                "target": target,
                "path": path,
                "replaced_trash_id": str(replaced_trash_id),
            }
            if replaced_trash_id
            else {
                "kind": "trash_destinations",
                "items": [{"target": target, "path": path}],
            }
        )
        return await asyncio.to_thread(
            self.store.update,
            operation_id,
            state="committed",
            completed_bytes=size,
            completed_entries=1,
            undo=undo,
            complete=True,
        )

    async def abort_pdf(self, reservation: Mapping[str, Any]) -> None:
        replaced_trash_id = reservation.get("replaced_trash_id")
        if replaced_trash_id:
            await self.restore_trash(str(replaced_trash_id))

    async def restore_trash(self, trash_id: str) -> dict[str, Any]:
        item = await asyncio.to_thread(self.store.get_trash, trash_id)
        if item["state"] != "trashed":
            raise FileOperationConflict("trash item is not restorable")
        if self.local_files.owns_target(item["target"]):
            await asyncio.to_thread(self._restore_local_trash, item)
        else:
            await self._cluster_json(
                "POST",
                "/internal/files/restore",
                json_body={
                    "target": item["target"],
                    "original_path": item["original_path"],
                    "trash_path": item["trash_path"],
                },
            )
        return await asyncio.to_thread(self.store.set_trash_state, trash_id, "restored")

    async def purge_trash(self, trash_id: str) -> dict[str, Any]:
        item = await asyncio.to_thread(self.store.get_trash, trash_id)
        if item["state"] != "trashed":
            raise FileOperationConflict("trash item is not purgeable")
        if self.local_files.owns_target(item["target"]):
            await asyncio.to_thread(self._purge_local_trash, item)
        else:
            await self._cluster_json(
                "POST",
                "/internal/files/purge",
                json_body={"target": item["target"], "trash_path": item["trash_path"]},
            )
        return await asyncio.to_thread(self.store.set_trash_state, trash_id, "purged")

    async def _execute(self, operation_id: str, cancel: threading.Event) -> None:
        operation = await asyncio.to_thread(self.store.get, operation_id)
        await asyncio.to_thread(
            self.store.update,
            operation_id,
            state="running",
            error="",
        )
        try:
            manifests = await asyncio.gather(
                *(self._manifest(source) for source in operation["sources"])
            )
            if _manifest_group_digest(manifests) != operation["manifest_digest"]:
                raise FileOperationConflict("source changed after confirmation; create a new plan")
            if cancel.is_set():
                raise InterruptedError("operation cancelled")
            if operation["kind"] == "delete":
                undo = await self._execute_delete(operation_id, manifests)
            elif operation["strategy"] in {"local-native-copy", "local-atomic-move"}:
                undo = await self._execute_local_transfer(
                    operation_id,
                    operation,
                    manifests,
                    cancel,
                )
            else:
                undo = await self._execute_cross_transfer(
                    operation_id,
                    operation,
                    manifests,
                    cancel,
                )
            await asyncio.to_thread(
                self.store.update,
                operation_id,
                state="committed",
                completed_bytes=operation["total_bytes"],
                completed_entries=operation["total_entries"],
                undo=undo,
                error="",
                complete=True,
            )
        except InterruptedError as exc:
            await asyncio.to_thread(
                self.store.update,
                operation_id,
                state="cancelled",
                error=str(exc),
                complete=True,
            )
        except Exception as exc:
            await asyncio.to_thread(
                self.store.update,
                operation_id,
                state="failed",
                error=str(exc),
                complete=True,
            )

    async def _forget(self, operation_id: str) -> None:
        async with self._task_lock:
            self._tasks.pop(operation_id, None)
            self._cancel.pop(operation_id, None)

    async def _manifest(self, source: Mapping[str, Any]) -> SourceManifest:
        target = str(source["target"])
        path = str(source["path"])
        if self.local_files.owns_target(target):
            return await asyncio.to_thread(self._local_manifest, target, path)
        payload = await self._cluster_json(
            "GET",
            "/internal/files/manifest",
            query=(("target", target), ("path", path)),
        )
        entries = tuple(
            ManifestEntry(
                relative=str(item["relative"]),
                kind=str(item["kind"]),
                size=int(item.get("size", 0)),
                mtime_ns=int(item.get("mtime_ns", 0)),
            )
            for item in payload.get("entries", [])
        )
        return SourceManifest(
            target=target,
            path=str(payload["path"]),
            name=str(payload["name"]),
            kind=str(payload["kind"]),
            entries=entries,
            total_bytes=int(payload["total_bytes"]),
            digest=str(payload["digest"]),
        )

    def _validate_destination_relationship(
        self,
        kind: str,
        manifests: Sequence[SourceManifest],
        destination: Mapping[str, str] | None,
    ) -> None:
        if kind == "delete" or destination is None:
            return
        destination_target = destination["target"]
        if not self.local_files.owns_target(destination_target):
            return
        destination_path = self.local_files.resolve(
            destination_target,
            destination["path"],
        )
        for manifest in manifests:
            if manifest.target != destination_target:
                continue
            source = self.local_files.resolve(manifest.target, manifest.path)
            final = destination_path / manifest.name
            if final == source:
                raise FileOperationConflict("source and destination are identical")
            if manifest.kind == "dir" and source in final.parents:
                raise FileOperationConflict("a directory cannot be copied inside itself")

    def _local_manifest(self, target: str, raw_path: str) -> SourceManifest:
        source = self.local_files.resolve(target, raw_path)
        info = source.stat(follow_symlinks=False)
        if source.is_symlink() or _is_reparse(info):
            raise FileOperationError("reparse points cannot be transferred")
        entries: list[ManifestEntry] = []
        if source.is_file():
            entries.append(ManifestEntry("", "file", int(info.st_size), int(info.st_mtime_ns)))
            kind = "file"
        elif source.is_dir():
            kind = "dir"
            entries.append(ManifestEntry("", "dir", 0, 0))
            stack = [(source, Path())]
            while stack:
                current, relative = stack.pop()
                with os.scandir(current) as iterator:
                    for item in iterator:
                        item_info = item.stat(follow_symlinks=False)
                        if item.is_symlink() or _is_reparse(item_info):
                            raise FileOperationError(
                                f"reparse point requires separate handling: {item.path}"
                            )
                        child_relative = relative / item.name
                        if item.is_dir(follow_symlinks=False):
                            entries.append(
                                ManifestEntry(
                                    child_relative.as_posix(),
                                    "dir",
                                    0,
                                    0,
                                )
                            )
                            stack.append((Path(item.path), child_relative))
                        elif item.is_file(follow_symlinks=False):
                            entries.append(
                                ManifestEntry(
                                    child_relative.as_posix(),
                                    "file",
                                    int(item_info.st_size),
                                    int(item_info.st_mtime_ns),
                                )
                            )
                        else:
                            raise FileOperationError(f"special file is not supported: {item.path}")
                        if len(entries) > 200_000:
                            raise FileOperationError("source contains more than 200,000 entries")
        else:
            raise FileOperationError("special files cannot be transferred")
        entries.sort(key=lambda item: item.relative)
        digest = _entries_digest(entries)
        return SourceManifest(
            target=target,
            path=external_path(source),
            name=source.name,
            kind=kind,
            entries=tuple(entries),
            total_bytes=sum(entry.size for entry in entries),
            digest=digest,
        )

    async def _execute_delete(
        self,
        operation_id: str,
        manifests: Sequence[SourceManifest],
    ) -> dict[str, Any]:
        trash_ids = await self._trash_manifests(operation_id, manifests)
        return {"kind": "restore_trash", "trash_ids": trash_ids}

    async def _execute_local_transfer(
        self,
        operation_id: str,
        operation: Mapping[str, Any],
        manifests: Sequence[SourceManifest],
        cancel: threading.Event,
    ) -> dict[str, Any]:
        destination = operation["destination"]
        if not isinstance(destination, Mapping):
            raise FileOperationError("missing destination")
        target = str(destination["target"])
        destination_path = self.local_files.resolve(target, str(destination["path"]))
        if not destination_path.is_dir() or not os.access(destination_path, os.W_OK):
            raise FileOperationError("destination directory is not writable")
        final_paths = [destination_path / manifest.name for manifest in manifests]
        if any(path.exists() for path in final_paths):
            raise LocalAlreadyExists("destination already contains a source name")
        if operation["strategy"] == "local-atomic-move":
            committed: list[dict[str, str]] = []
            try:
                for manifest, final in zip(manifests, final_paths, strict=True):
                    source = self.local_files.resolve(manifest.target, manifest.path)
                    if cancel.is_set():
                        raise InterruptedError("operation cancelled")
                    os.replace(source, final)
                    committed.append(
                        {
                            "target": target,
                            "source": external_path(source),
                            "destination": external_path(final),
                        }
                    )
                    await asyncio.to_thread(
                        self.store.update,
                        operation_id,
                        completed_bytes=sum(
                            item.total_bytes
                            for item in manifests[: len(committed)]
                        ),
                        completed_entries=sum(
                            item.total_entries
                            for item in manifests[: len(committed)]
                        ),
                    )
            except Exception:
                recovery_errors = await asyncio.to_thread(
                    self._rollback_local_moves,
                    committed,
                )
                if recovery_errors:
                    await asyncio.to_thread(
                        self.store.update,
                        operation_id,
                        recovery={
                            "published": committed,
                            "rollback_errors": recovery_errors,
                        },
                    )
                raise
            self.local_files.invalidate(target, destination_path)
            return {"kind": "move_back", "items": committed}
        self._ensure_local_space(destination_path, int(operation["total_bytes"]))
        stage = destination_path / f".dashboard-transfer-{operation_id}"
        stage.mkdir()
        progress = _ProgressRecorder(
            operation_id,
            self.store,
            operation["total_bytes"],
            operation["total_entries"],
        )
        try:
            await asyncio.to_thread(
                self._copy_local_manifests,
                manifests,
                stage,
                progress,
                cancel,
            )
            committed_paths: list[dict[str, str]] = []
            try:
                for manifest in manifests:
                    staged = stage / manifest.name
                    final = destination_path / manifest.name
                    os.replace(staged, final)
                    committed_paths.append({"target": target, "path": external_path(final)})
            except Exception:
                rollback_errors = await asyncio.to_thread(
                    self._rollback_local_commits,
                    committed_paths,
                    stage,
                )
                await asyncio.to_thread(
                    self.store.update,
                    operation_id,
                    recovery={
                        "staging_path": external_path(stage),
                        "published": committed_paths,
                        "rollback_errors": rollback_errors,
                    },
                )
                raise
            stage.rmdir()
            self.local_files.invalidate(target, destination_path)
            if operation["kind"] == "move":
                return {
                    "kind": "cross_move",
                    "source_trash_ids": await self._trash_manifests(
                        operation_id,
                        manifests,
                    ),
                    "destinations": committed_paths,
                }
            return {"kind": "trash_destinations", "items": committed_paths}
        except Exception:
            await asyncio.to_thread(
                self.store.update,
                operation_id,
                recovery={"staging_path": external_path(stage)},
            )
            raise

    def _copy_local_manifests(
        self,
        manifests: Sequence[SourceManifest],
        stage: Path,
        progress: _ProgressRecorder,
        cancel: threading.Event,
    ) -> None:
        files: list[tuple[Path, Path, int]] = []
        for manifest in manifests:
            source_root = self.local_files.resolve(manifest.target, manifest.path)
            target_root = stage / manifest.name
            if manifest.kind == "dir":
                target_root.mkdir()
                progress.entry_complete()
            for entry in manifest.entries:
                if not entry.relative:
                    if entry.kind == "file":
                        files.append((source_root, target_root, entry.size))
                    continue
                source = source_root / Path(entry.relative)
                destination = target_root / Path(entry.relative)
                if entry.kind == "dir":
                    destination.mkdir(parents=True, exist_ok=False)
                    progress.entry_complete()
                else:
                    files.append((source, destination, entry.size))
        workers = min(self.local_copy_workers, max(1, len(files)))
        with ThreadPoolExecutor(
            max_workers=workers,
            thread_name_prefix="dashboard-copy",
        ) as pool:
            pending: dict[Future[int], tuple[Path, int]] = {}
            iterator = iter(files)

            def submit_next() -> bool:
                try:
                    source, destination, size = next(iterator)
                except StopIteration:
                    return False
                future = pool.submit(
                    copy_file_native,
                    source,
                    destination,
                    progress=progress.file_callback(str(source)),
                    cancel=cancel,
                )
                pending[future] = (source, size)
                return True

            for _ in range(min(len(files), workers * 2)):
                submit_next()
            while pending:
                completed, _ = wait(tuple(pending), return_when=FIRST_COMPLETED)
                for future in completed:
                    pending.pop(future)
                    future.result()
                    progress.entry_complete()
                    submit_next()

    async def _execute_cross_transfer(
        self,
        operation_id: str,
        operation: Mapping[str, Any],
        manifests: Sequence[SourceManifest],
        cancel: threading.Event,
    ) -> dict[str, Any]:
        destination = operation["destination"]
        if not isinstance(destination, Mapping):
            raise FileOperationError("missing destination")
        if operation["strategy"] == "same-target-agent":
            target = str(destination["target"])
            result = await self._cluster_mutation(
                "/api/file-transfer",
                target,
                {
                    "mode": operation["kind"],
                    "sources": [manifest.path for manifest in manifests],
                    "destination": str(destination["path"]),
                },
            )
            items = [
                item
                for item in result.get("items", [])
                if item.get("status") in {"copied", "moved"}
            ]
            if len(items) != len(manifests):
                raise FileOperationError(str(result.get("error") or "cluster transfer incomplete"))
            if operation["kind"] == "move":
                return {
                    "kind": "move_back",
                    "items": [
                        {
                            "target": target,
                            "source": str(item["source"]),
                            "destination": str(item["path"]),
                        }
                        for item in items
                    ],
                }
            return {
                "kind": "trash_destinations",
                "items": [
                    {"target": target, "path": str(item["path"])}
                    for item in items
                ],
            }
        source_local = all(self.local_files.owns_target(item.target) for item in manifests)
        destination_local = self.local_files.owns_target(str(destination["target"]))
        if source_local and not destination_local:
            committed = await self._upload_local_to_cluster(
                operation_id,
                operation,
                manifests,
                cancel,
            )
        elif not source_local and destination_local:
            committed = await self._download_cluster_to_local(
                operation_id,
                operation,
                manifests,
                cancel,
            )
        else:
            committed = await self._relay_cluster_targets(
                operation_id,
                operation,
                manifests,
                cancel,
            )
        if operation["kind"] == "move":
            return {
                "kind": "cross_move",
                "source_trash_ids": await self._trash_manifests(
                    operation_id,
                    manifests,
                ),
                "destinations": committed,
            }
        return {"kind": "trash_destinations", "items": committed}

    async def _relay_cluster_targets(
        self,
        operation_id: str,
        operation: Mapping[str, Any],
        manifests: Sequence[SourceManifest],
        cancel: threading.Event,
    ) -> list[dict[str, str]]:
        destination = operation["destination"]
        target = str(destination["target"])
        destination_path = str(destination["path"]).rstrip("/") or "/"
        await self._ensure_cluster_space(
            target,
            destination_path,
            int(operation["total_bytes"]),
        )
        stage = destination_path + f"/.dashboard-transfer-{operation_id}"
        await self._cluster_mutation("/api/file-mkdir", target, {"path": stage})
        progress = _AsyncProgress(operation_id, self.store)
        try:
            for manifest in manifests:
                top = stage + "/" + manifest.name
                if manifest.kind == "dir":
                    await self._cluster_mutation("/api/file-mkdir", target, {"path": top})
                for entry in manifest.entries:
                    if cancel.is_set():
                        raise InterruptedError("operation cancelled")
                    destination_file = (
                        top if not entry.relative else top + "/" + entry.relative
                    )
                    source_file = (
                        manifest.path
                        if not entry.relative
                        else manifest.path.rstrip("/") + "/" + entry.relative
                    )
                    if entry.kind == "dir":
                        if entry.relative:
                            await self._cluster_mutation(
                                "/api/file-mkdir",
                                target,
                                {"path": destination_file},
                            )
                        await progress.entry()
                        continue
                    await self._relay_one(
                        manifest.target,
                        source_file,
                        target,
                        destination_file,
                        entry.size,
                        progress,
                        cancel,
                    )
                    await progress.entry()
            result = await self._cluster_mutation(
                "/api/file-transfer",
                target,
                {
                    "mode": "move",
                    "sources": [stage + "/" + item.name for item in manifests],
                    "destination": destination_path,
                },
            )
            items = [
                {"target": target, "path": str(item["path"])}
                for item in result.get("items", [])
                if item.get("status") == "moved"
            ]
            if len(items) != len(manifests):
                raise FileOperationError(str(result.get("error") or "cluster commit incomplete"))
            await self._cluster_mutation(
                "/api/file-delete",
                target,
                {"path": stage, "internal_staging": True},
            )
            return items
        except Exception:
            await asyncio.to_thread(
                self.store.update,
                operation_id,
                recovery={"target": target, "staging_path": stage},
            )
            raise

    async def _relay_one(
        self,
        source_target: str,
        source_path: str,
        destination_target: str,
        destination_path: str,
        size: int,
        progress: _AsyncProgress,
        cancel: threading.Event,
    ) -> None:
        source = await self.cluster_client.stream_request(
            ProxyRequest(
                method="GET",
                path="/api/file-download",
                query=(("target", source_target), ("path", source_path)),
                headers=(),
                body=_empty_body(),
            )
        )
        if source.status_code >= 400:
            await _consume_json_response(source)
        parent, _, name = destination_path.rpartition("/")

        async def body() -> AsyncIterator[bytes]:
            async for chunk in source.body:
                if cancel.is_set():
                    raise InterruptedError("operation cancelled")
                await progress.bytes(len(chunk))
                yield chunk

        try:
            uploaded = await self.cluster_client.stream_request(
                ProxyRequest(
                    method="POST",
                    path="/api/file-upload",
                    query=(
                        ("target", destination_target),
                        ("dest", parent or "/"),
                        ("filename", name),
                    ),
                    headers=(("content-length", str(size)),),
                    body=body(),
                )
            )
            await _consume_json_response(uploaded)
        finally:
            await source.aclose()

    async def _upload_local_to_cluster(
        self,
        operation_id: str,
        operation: Mapping[str, Any],
        manifests: Sequence[SourceManifest],
        cancel: threading.Event,
    ) -> list[dict[str, str]]:
        destination = operation["destination"]
        target = str(destination["target"])
        destination_path = str(destination["path"]).rstrip("/") or "/"
        await self._ensure_cluster_space(
            target,
            destination_path,
            int(operation["total_bytes"]),
        )
        stage = destination_path + f"/.dashboard-transfer-{operation_id}"
        await self._cluster_mutation("/api/file-mkdir", target, {"path": stage})
        progress = _AsyncProgress(operation_id, self.store)
        try:
            for manifest in manifests:
                root = self.local_files.resolve(manifest.target, manifest.path)
                top = stage + "/" + manifest.name
                if manifest.kind == "dir":
                    await self._cluster_mutation("/api/file-mkdir", target, {"path": top})
                for entry in manifest.entries:
                    if cancel.is_set():
                        raise InterruptedError("operation cancelled")
                    remote_path = top if not entry.relative else top + "/" + entry.relative
                    if entry.kind == "dir":
                        if entry.relative:
                            await self._cluster_mutation(
                                "/api/file-mkdir",
                                target,
                                {"path": remote_path},
                            )
                        await progress.entry()
                        continue
                    local_path = root if not entry.relative else root / Path(entry.relative)
                    await self._upload_one(
                        target,
                        remote_path,
                        local_path,
                        entry.size,
                        progress,
                        cancel,
                    )
                    await progress.entry()
            result = await self._cluster_mutation(
                "/api/file-transfer",
                target,
                {
                    "mode": "move",
                    "sources": [stage + "/" + item.name for item in manifests],
                    "destination": destination_path,
                },
            )
            items = [
                {"target": target, "path": str(item["path"])}
                for item in result.get("items", [])
                if item.get("status") == "moved"
            ]
            if len(items) != len(manifests):
                raise FileOperationError(str(result.get("error") or "cluster commit incomplete"))
            await self._cluster_mutation(
                "/api/file-delete",
                target,
                {"path": stage, "internal_staging": True},
            )
            return items
        except Exception:
            await asyncio.to_thread(
                self.store.update,
                operation_id,
                recovery={"target": target, "staging_path": stage},
            )
            raise

    async def _upload_one(
        self,
        target: str,
        remote_path: str,
        local_path: Path,
        size: int,
        progress: _AsyncProgress,
        cancel: threading.Event,
    ) -> None:
        parent, _, name = remote_path.rpartition("/")

        async def body() -> AsyncIterator[bytes]:
            with local_path.open("rb") as stream:
                while True:
                    if cancel.is_set():
                        raise InterruptedError("operation cancelled")
                    chunk = await asyncio.to_thread(stream.read, 4 * 1024 * 1024)
                    if not chunk:
                        break
                    await progress.bytes(len(chunk))
                    yield chunk

        response = await self.cluster_client.stream_request(
            ProxyRequest(
                method="POST",
                path="/api/file-upload",
                query=(
                    ("target", target),
                    ("dest", parent or "/"),
                    ("filename", name),
                ),
                headers=(("content-length", str(size)),),
                body=body(),
            )
        )
        await _consume_json_response(response)

    async def _download_cluster_to_local(
        self,
        operation_id: str,
        operation: Mapping[str, Any],
        manifests: Sequence[SourceManifest],
        cancel: threading.Event,
    ) -> list[dict[str, str]]:
        destination = operation["destination"]
        target = str(destination["target"])
        destination_path = self.local_files.resolve(target, str(destination["path"]))
        self._ensure_local_space(destination_path, int(operation["total_bytes"]))
        stage = destination_path / f".dashboard-transfer-{operation_id}"
        stage.mkdir()
        progress = _AsyncProgress(operation_id, self.store)
        try:
            for manifest in manifests:
                top = stage / manifest.name
                if manifest.kind == "dir":
                    top.mkdir()
                for entry in manifest.entries:
                    if cancel.is_set():
                        raise InterruptedError("operation cancelled")
                    local_path = top if not entry.relative else top / Path(entry.relative)
                    remote_path = manifest.path
                    if entry.relative:
                        remote_path = remote_path.rstrip("/") + "/" + entry.relative
                    if entry.kind == "dir":
                        if entry.relative:
                            local_path.mkdir(parents=True)
                        await progress.entry()
                        continue
                    await self._download_one(
                        manifest.target,
                        remote_path,
                        local_path,
                        entry.size,
                        progress,
                        cancel,
                    )
                    await progress.entry()
            committed = []
            for manifest in manifests:
                final = destination_path / manifest.name
                if final.exists():
                    raise LocalAlreadyExists(external_path(final))
                os.replace(stage / manifest.name, final)
                committed.append({"target": target, "path": external_path(final)})
            stage.rmdir()
            self.local_files.invalidate(target, destination_path)
            return committed
        except Exception:
            await asyncio.to_thread(
                self.store.update,
                operation_id,
                recovery={"target": target, "staging_path": external_path(stage)},
            )
            raise

    async def _download_one(
        self,
        target: str,
        remote_path: str,
        local_path: Path,
        size: int,
        progress: _AsyncProgress,
        cancel: threading.Event,
    ) -> None:
        response = await self.cluster_client.stream_request(
            ProxyRequest(
                method="GET",
                path="/api/file-download",
                query=(("target", target), ("path", remote_path)),
                headers=(),
                body=_empty_body(),
            )
        )
        if response.status_code >= 400:
            await _consume_json_response(response)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = local_path.parent / f".{local_path.name}.dashboard-{uuid.uuid4().hex}.part"
        copied = 0
        try:
            with temporary.open("xb", buffering=0) as stream:
                async for chunk in response.body:
                    if cancel.is_set():
                        raise InterruptedError("operation cancelled")
                    await asyncio.to_thread(stream.write, chunk)
                    copied += len(chunk)
                    await progress.bytes(len(chunk))
                await asyncio.to_thread(os.fsync, stream.fileno())
            if copied != size:
                raise FileOperationError(
                    f"download length mismatch for {remote_path}: {copied} != {size}"
                )
            os.replace(temporary, local_path)
        finally:
            temporary.unlink(missing_ok=True)
            await response.aclose()

    async def _trash_source(
        self,
        operation_id: str,
        manifest: SourceManifest,
    ) -> dict[str, Any]:
        trash_id = uuid.uuid4().hex
        if self.local_files.owns_target(manifest.target):
            trash_path = await asyncio.to_thread(
                self._trash_local,
                manifest.target,
                manifest.path,
                trash_id,
            )
        else:
            payload = await self._cluster_json(
                "POST",
                "/internal/files/trash",
                json_body={
                    "target": manifest.target,
                    "path": manifest.path,
                    "trash_id": trash_id,
                },
            )
            trash_path = str(payload["trash_path"])
        try:
            return await asyncio.to_thread(
                self.store.add_trash,
                trash_id=trash_id,
                operation_id=operation_id,
                target=manifest.target,
                original_path=manifest.path,
                trash_path=trash_path,
                name=manifest.name,
                kind=manifest.kind,
                size=manifest.total_bytes,
            )
        except Exception as exc:
            item = {
                "target": manifest.target,
                "original_path": manifest.path,
                "trash_path": trash_path,
            }
            try:
                if self.local_files.owns_target(manifest.target):
                    await asyncio.to_thread(self._restore_local_trash, item)
                else:
                    await self._cluster_json(
                        "POST",
                        "/internal/files/restore",
                        json_body=item,
                    )
            except Exception as rollback_exc:
                raise FileOperationError(
                    f"{exc}; unjournaled trash rollback failed: {rollback_exc}"
                ) from exc
            raise

    async def _trash_manifests(
        self,
        operation_id: str,
        manifests: Sequence[SourceManifest],
    ) -> list[str]:
        """Trash a group, restoring earlier items if a later rename fails."""
        trash_ids: list[str] = []
        try:
            for manifest in manifests:
                item = await self._trash_source(operation_id, manifest)
                trash_ids.append(str(item["id"]))
        except Exception as exc:
            rollback_errors: list[str] = []
            for trash_id in reversed(trash_ids):
                try:
                    await self.restore_trash(trash_id)
                except Exception as rollback_exc:
                    rollback_errors.append(f"{trash_id}: {rollback_exc}")
            if rollback_errors:
                await asyncio.to_thread(
                    self.store.update,
                    operation_id,
                    recovery={
                        "source_trash_ids": trash_ids,
                        "rollback_errors": rollback_errors,
                    },
                )
                raise FileOperationError(
                    f"{exc}; source trash rollback incomplete: {'; '.join(rollback_errors)}"
                ) from exc
            raise
        return trash_ids

    @staticmethod
    def _rollback_local_moves(items: Sequence[Mapping[str, str]]) -> list[str]:
        errors: list[str] = []
        for item in reversed(items):
            try:
                os.replace(
                    Path(str(item["destination"]).replace("/", os.sep)),
                    Path(str(item["source"]).replace("/", os.sep)),
                )
            except OSError as exc:
                errors.append(f"{item['destination']}: {exc}")
        return errors

    @staticmethod
    def _rollback_local_commits(
        items: Sequence[Mapping[str, str]],
        stage: Path,
    ) -> list[str]:
        errors: list[str] = []
        for item in reversed(items):
            published = Path(str(item["path"]).replace("/", os.sep))
            try:
                os.replace(published, stage / published.name)
            except OSError as exc:
                errors.append(f"{item['path']}: {exc}")
        return errors

    @staticmethod
    def _ensure_local_space(destination: Path, required: int) -> None:
        if required <= 0:
            return
        available = shutil.disk_usage(destination).free
        if available < required:
            raise FileOperationError(
                f"destination has insufficient free space: {available} < {required}"
            )

    async def _ensure_cluster_space(
        self,
        target: str,
        destination: str,
        required: int,
    ) -> None:
        if required <= 0:
            return
        payload = await self._cluster_json(
            "GET",
            "/api/disk-info",
            query=(("target", target), ("path", destination)),
        )
        available = int(payload.get("free", -1))
        if available < required:
            raise FileOperationError(
                f"destination has insufficient free space: {available} < {required}"
            )

    def _trash_local(self, target: str, raw_path: str, trash_id: str) -> str:
        source = self.local_files.resolve(target, raw_path)
        volume = self.local_files.volume(target)
        if source == volume.root:
            raise FileOperationError("volume root cannot be trashed")
        trash_root = self._local_trash_root(target)
        entry = trash_root / trash_id
        entry.mkdir(parents=True)
        payload = entry / "payload"
        try:
            os.replace(source, payload)
        except Exception:
            with suppress(OSError):
                entry.rmdir()
            raise
        self.local_files.invalidate(target, source.parent)
        return external_path(payload)

    def _local_trash_root(self, target: str) -> Path:
        volume = self.local_files.volume(target)
        preferred = volume.root / ".SLURM-Dashboard-Trash" / _safe_user_name()
        try:
            preferred.mkdir(parents=True, exist_ok=True)
            _hide_windows_path(preferred.parent)
            return preferred
        except OSError:
            fallback = self.fallback_trash_root / target.replace(":", "-")
            try:
                if os.path.normcase(fallback.drive) != os.path.normcase(volume.root.drive):
                    raise FileOperationError(
                        f"no same-volume trash is writable for {external_path(volume.root)}"
                    )
                fallback.mkdir(parents=True, exist_ok=True)
                _hide_windows_path(fallback)
                return fallback
            except OSError as exc:
                raise FileOperationError("cannot create a same-volume trash directory") from exc

    def _restore_local_trash(self, item: Mapping[str, Any]) -> None:
        target = str(item["target"])
        payload = self.local_files.resolve(
            target,
            str(item["trash_path"]),
            allow_internal=True,
        )
        original = self.local_files.resolve(
            target,
            str(item["original_path"]),
            require_exists=False,
        )
        if original.exists():
            raise FileOperationConflict(f"restore destination already exists: {original}")
        original.parent.mkdir(parents=True, exist_ok=True)
        os.replace(payload, original)
        with suppress(OSError):
            payload.parent.rmdir()
        self.local_files.invalidate(target, original.parent)

    def _purge_local_trash(self, item: Mapping[str, Any]) -> None:
        target = str(item["target"])
        payload = self.local_files.resolve(
            target,
            str(item["trash_path"]),
            allow_internal=True,
        )
        if payload.is_dir():
            shutil.rmtree(payload)
        else:
            payload.unlink()
        with suppress(OSError):
            payload.parent.rmdir()
        self.local_files.invalidate(target, payload.parent)

    async def _apply_undo(self, operation_id: str, undo: Mapping[str, Any]) -> None:
        kind = str(undo.get("kind", ""))
        if kind == "restore_trash":
            for trash_id in undo.get("trash_ids", []):
                await self.restore_trash(str(trash_id))
            return
        if kind == "move_back":
            for item in reversed(list(undo.get("items", []))):
                target = str(item["target"])
                if self.local_files.owns_target(target):
                    destination = self.local_files.resolve(target, str(item["destination"]))
                    source = self.local_files.resolve(
                        target,
                        str(item["source"]),
                        require_exists=False,
                    )
                    if source.exists():
                        raise FileOperationConflict(f"undo destination exists: {source}")
                    os.replace(destination, source)
                    self.local_files.invalidate(target, source.parent)
                else:
                    await self._cluster_mutation(
                        "/api/file-transfer",
                        target,
                        {
                            "mode": "move",
                            "sources": [str(item["destination"])],
                            "destination": posixpath.dirname(str(item["source"])) or "/",
                        },
                    )
            return
        if kind in {"trash_destinations", "cross_move"}:
            if kind == "cross_move":
                for trash_id in undo.get("source_trash_ids", []):
                    await self.restore_trash(str(trash_id))
            items = undo.get("items", undo.get("destinations", []))
            for item in items:
                manifest = await self._manifest(item)
                await self._trash_source(operation_id, manifest)
            return
        if kind == "pdf_replace":
            manifest = await self._manifest(
                {"target": str(undo["target"]), "path": str(undo["path"])}
            )
            await self._trash_source(operation_id, manifest)
            await self.restore_trash(str(undo["replaced_trash_id"]))
            return
        raise FileOperationError(f"unsupported undo recipe: {kind}")

    async def _cluster_mutation(
        self,
        endpoint: str,
        target: str,
        body: Mapping[str, Any],
    ) -> dict[str, Any]:
        return await self._cluster_json(
            "POST",
            endpoint,
            query=(("target", target),),
            json_body={**body, "target": target},
        )

    async def _cluster_json(
        self,
        method: str,
        path: str,
        *,
        query: Sequence[tuple[str, str]] = (),
        json_body: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        body = _json_stream(json_body or {}) if json_body is not None else _empty_body()
        response = await self.cluster_client.stream_request(
            ProxyRequest(
                method=method,
                path=path,
                query=tuple(query),
                headers=(("content-type", "application/json"),) if json_body is not None else (),
                body=body,
            )
        )
        return await _consume_json_response(response)


class _ProgressRecorder:
    def __init__(
        self,
        operation_id: str,
        store: FileOperationStore,
        total_bytes: int,
        total_entries: int,
    ) -> None:
        self.operation_id = operation_id
        self.store = store
        self.total_bytes = total_bytes
        self.total_entries = total_entries
        self._files: dict[str, int] = {}
        self._entries = 0
        self._last_write = 0.0
        self._lock = threading.RLock()

    def file_callback(self, key: str) -> Callable[[int, int], None]:
        def update(completed: int, _total: int) -> None:
            with self._lock:
                self._files[key] = completed
                self._flush()

        return update

    def entry_complete(self) -> None:
        with self._lock:
            self._entries += 1
            self._flush()

    def _flush(self, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self._last_write < 0.1:
            return
        self._last_write = now
        self.store.update(
            self.operation_id,
            completed_bytes=min(self.total_bytes, sum(self._files.values())),
            completed_entries=min(self.total_entries, self._entries),
        )


class _AsyncProgress:
    def __init__(self, operation_id: str, store: FileOperationStore) -> None:
        self.operation_id = operation_id
        self.store = store
        self.completed_bytes = 0
        self.completed_entries = 0
        self.last_write = 0.0
        self.lock = asyncio.Lock()

    async def bytes(self, amount: int) -> None:
        async with self.lock:
            self.completed_bytes += amount
            await self._flush()

    async def entry(self) -> None:
        async with self.lock:
            self.completed_entries += 1
            await self._flush()

    async def _flush(self, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self.last_write < 0.1:
            return
        self.last_write = now
        await asyncio.to_thread(
            self.store.update,
            self.operation_id,
            completed_bytes=self.completed_bytes,
            completed_entries=self.completed_entries,
        )


async def _consume_json_response(response: ProxyResponse) -> dict[str, Any]:
    try:
        payload = b"".join([chunk async for chunk in response.body])
    finally:
        await response.aclose()
    try:
        document = json.loads(payload or b"{}")
    except (TypeError, ValueError) as exc:
        raise FileOperationError("cluster file service returned invalid JSON") from exc
    if response.status_code >= 400:
        detail = document.get("error") if isinstance(document, dict) else None
        raise FileOperationError(str(detail or f"cluster file service HTTP {response.status_code}"))
    if not isinstance(document, dict):
        raise FileOperationError("cluster file service returned a non-object")
    return document


async def _empty_body() -> AsyncIterator[bytes]:
    if False:
        yield b""


async def _json_stream(document: Mapping[str, Any]) -> AsyncIterator[bytes]:
    yield _dump(dict(document)).encode("utf-8")


def _location(value: Any) -> dict[str, str]:
    if not isinstance(value, Mapping):
        raise FileOperationError("file location must be an object")
    target = str(value.get("target", "")).strip()
    path = str(value.get("path", "")).strip()
    if not target or not path:
        raise FileOperationError("file location requires target and path")
    return {"target": target, "path": path}


def _strategy(
    kind: str,
    sources: Sequence[Mapping[str, str]],
    destination: Mapping[str, str] | None,
) -> str:
    if kind == "delete":
        return "trash-rename"
    source_targets = {source["target"] for source in sources}
    destination_target = destination["target"] if destination is not None else ""
    all_local = all(target.startswith("local:") for target in source_targets)
    destination_local = destination_target.startswith("local:")
    if all_local and destination_local:
        if kind == "move" and source_targets == {destination_target}:
            return "local-atomic-move"
        return "local-native-copy"
    if source_targets == {destination_target}:
        return "same-target-agent"
    return "cross-target-stream"


def _entries_digest(entries: Iterable[ManifestEntry]) -> str:
    digest = hashlib.sha256()
    for entry in entries:
        digest.update(
            f"{entry.relative}\0{entry.kind}\0{entry.size}\0{entry.mtime_ns}\n".encode()
        )
    return digest.hexdigest()


def _manifest_group_digest(manifests: Sequence[SourceManifest]) -> str:
    digest = hashlib.sha256()
    for manifest in manifests:
        digest.update(
            (
                f"{manifest.target}\0{manifest.path}\0{manifest.name}\0"
                f"{manifest.kind}\0{manifest.total_bytes}\0{manifest.digest}\n"
            ).encode()
        )
    return digest.hexdigest()


def _operation_payload(row: sqlite3.Row) -> dict[str, Any]:
    total_bytes = int(row["total_bytes"])
    completed_bytes = int(row["completed_bytes"])
    total_entries = int(row["total_entries"])
    completed_entries = int(row["completed_entries"])
    elapsed = max(0.0, float(row["updated_at"]) - float(row["created_at"]))
    rate = completed_bytes / elapsed if elapsed > 0 else 0.0
    remaining = max(0, total_bytes - completed_bytes)
    return {
        "id": row["id"],
        "kind": row["kind"],
        "state": row["state"],
        "sources": _load(row["sources_json"], []),
        "destination": _load(row["destination_json"], None),
        "total_bytes": total_bytes,
        "total_entries": total_entries,
        "completed_bytes": completed_bytes,
        "completed_entries": completed_entries,
        "progress": (
            completed_bytes / total_bytes
            if total_bytes
            else (
                completed_entries / total_entries
                if total_entries
                else (1.0 if row["state"] in {"committed", "undone"} else 0.0)
            )
        ),
        "bytes_per_second": round(rate, 1),
        "eta_seconds": round(remaining / rate, 1) if rate > 0 else None,
        "strategy": row["strategy"],
        "confirmation_reasons": _load(row["confirmation_json"], []),
        "requires_confirmation": bool(_load(row["confirmation_json"], [])),
        "confirmation_token": row["confirmation_token"],
        "manifest_digest": row["manifest_digest"],
        "undo": _load(row["undo_json"], None),
        "undoable": row["state"] == "committed" and bool(row["undo_json"]),
        "recovery": _load(row["recovery_json"], None),
        "error": row["error"],
        "created_at": float(row["created_at"]),
        "updated_at": float(row["updated_at"]),
        "completed_at": (
            float(row["completed_at"]) if row["completed_at"] is not None else None
        ),
    }


def _is_reparse(info: os.stat_result) -> bool:
    return bool(getattr(info, "st_file_attributes", 0) & 0x400)


def _hide_windows_path(path: Path) -> None:
    if os.name != "nt":
        return
    import ctypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    attributes = kernel32.GetFileAttributesW(str(path))
    if attributes != 0xFFFFFFFF:
        kernel32.SetFileAttributesW(str(path), attributes | 0x2)


def _safe_user_name() -> str:
    import getpass

    return "".join(char if char.isalnum() or char in "._-" else "_" for char in getpass.getuser())


def _dump(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _load(value: str | None, default: Any) -> Any:
    return json.loads(value) if value else default


__all__ = [
    "FileOperationBusy",
    "FileOperationConflict",
    "FileOperationError",
    "FileOperationManager",
    "FileOperationStore",
    "ManifestEntry",
    "SourceManifest",
]
