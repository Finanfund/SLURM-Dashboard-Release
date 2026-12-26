from __future__ import annotations

import asyncio
import json
import os
import posixpath
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from slurm_dashboard.windows_host.client import (
    OfflineClusterClient,
    ProxyRequest,
    ProxyResponse,
)
from slurm_dashboard.windows_host.file_operations import (
    FileOperationConflict,
    FileOperationManager,
    FileOperationStore,
)
from slurm_dashboard.windows_host.local_files import (
    LocalFileService,
    LocalVolume,
    external_path,
)


def _volume(target: str, root: Path) -> LocalVolume:
    return LocalVolume(
        target=target,
        root=root.resolve(),
        label=target,
        volume_name=target,
        filesystem="NTFS" if os.name == "nt" else "test",
        home=root.resolve(),
    )


async def _wait(manager: FileOperationManager, operation_id: str) -> dict[str, Any]:
    for _ in range(200):
        operation = await manager.get_operation(operation_id)
        if operation["state"] not in {"planned", "running", "undoing"}:
            return operation
        await asyncio.sleep(0.01)
    raise AssertionError("file operation did not finish")


@pytest.fixture
async def manager(tmp_path: Path) -> FileOperationManager:
    first = tmp_path / "first"
    second = tmp_path / "second"
    first.mkdir()
    second.mkdir()
    local_files = LocalFileService(
        (_volume("local:first", first), _volume("local:second", second)),
        archive_root=tmp_path / "archives",
    )
    operations = FileOperationManager(
        store=FileOperationStore(tmp_path / "operations.sqlite3"),
        local_files=local_files,
        cluster_client=OfflineClusterClient(),
        fallback_trash_root=tmp_path / "trash",
    )
    await operations.start()
    try:
        yield operations
    finally:
        await operations.close()


@pytest.mark.asyncio
async def test_local_copy_has_real_progress_and_undo_uses_trash(
    manager: FileOperationManager,
    tmp_path: Path,
) -> None:
    source = tmp_path / "first" / "source.bin"
    destination = tmp_path / "first" / "destination"
    source.write_bytes(os.urandom(2 * 1024 * 1024 + 17))
    destination.mkdir()

    plan = await manager.plan(
        {
            "kind": "copy",
            "sources": [{"target": "local:first", "path": external_path(source)}],
            "destination": {
                "target": "local:first",
                "path": external_path(destination),
            },
        }
    )
    assert plan["strategy"] == "local-native-copy"
    assert plan["requires_confirmation"] is False

    await manager.run(plan["id"], None)
    committed = await _wait(manager, plan["id"])

    copied = destination / source.name
    assert committed["state"] == "committed"
    assert committed["completed_bytes"] == source.stat().st_size
    assert committed["completed_entries"] == 1
    assert copied.read_bytes() == source.read_bytes()

    undone = await manager.undo(plan["id"])
    assert undone["state"] == "undone"
    assert not copied.exists()
    trash = await manager.list_trash("local:first")
    assert trash[0]["original_path"] == external_path(copied)


@pytest.mark.asyncio
async def test_same_volume_move_and_delete_are_reversible(
    manager: FileOperationManager,
    tmp_path: Path,
) -> None:
    source = tmp_path / "first" / "move-me"
    destination = tmp_path / "first" / "destination"
    source.mkdir()
    destination.mkdir()
    (source / "note.txt").write_text("payload", encoding="utf-8")

    plan = await manager.plan(
        {
            "kind": "move",
            "sources": [{"target": "local:first", "path": external_path(source)}],
            "destination": {
                "target": "local:first",
                "path": external_path(destination),
            },
        }
    )
    assert plan["strategy"] == "local-atomic-move"
    await manager.run(plan["id"], None)
    assert (await _wait(manager, plan["id"]))["state"] == "committed"
    assert (destination / source.name / "note.txt").read_text(encoding="utf-8") == "payload"
    assert (await manager.undo(plan["id"]))["state"] == "undone"
    assert (source / "note.txt").exists()

    delete_plan = await manager.plan(
        {
            "kind": "delete",
            "sources": [{"target": "local:first", "path": external_path(source)}],
        }
    )
    assert delete_plan["requires_confirmation"] is True
    with pytest.raises(FileOperationConflict, match="missing or stale"):
        await manager.run(delete_plan["id"], "stale-token")
    await manager.run(delete_plan["id"], delete_plan["confirmation_token"])
    assert (await _wait(manager, delete_plan["id"]))["state"] == "committed"
    assert not source.exists()
    assert (await manager.undo(delete_plan["id"]))["state"] == "undone"
    assert (source / "note.txt").exists()


@pytest.mark.asyncio
async def test_manual_trash_purge_invalidates_owner_undo(
    manager: FileOperationManager,
    tmp_path: Path,
) -> None:
    source = tmp_path / "first" / "purge-me.txt"
    source.write_text("payload", encoding="utf-8")
    plan = await manager.plan(
        {
            "kind": "delete",
            "sources": [{"target": "local:first", "path": external_path(source)}],
        }
    )
    await manager.run(plan["id"], plan["confirmation_token"])
    assert (await _wait(manager, plan["id"]))["undoable"] is True

    trash = await manager.list_trash("local:first")
    await manager.purge_trash(str(trash[0]["id"]))

    operation = await manager.get_operation(plan["id"])
    assert operation["state"] == "committed"
    assert operation["undoable"] is False
    with pytest.raises(FileOperationConflict, match="not undoable"):
        await manager.undo(plan["id"])


@pytest.mark.asyncio
async def test_cross_volume_move_commits_destination_before_trashing_source(
    manager: FileOperationManager,
    tmp_path: Path,
) -> None:
    source = tmp_path / "first" / "cross.bin"
    destination = tmp_path / "second" / "destination"
    payload = os.urandom(1024 * 1024 + 3)
    source.write_bytes(payload)
    destination.mkdir()
    plan = await manager.plan(
        {
            "kind": "move",
            "sources": [{"target": "local:first", "path": external_path(source)}],
            "destination": {
                "target": "local:second",
                "path": external_path(destination),
            },
        }
    )

    assert plan["strategy"] == "local-native-copy"
    assert plan["requires_confirmation"] is True
    await manager.run(plan["id"], plan["confirmation_token"])
    committed = await _wait(manager, plan["id"])

    assert committed["state"] == "committed"
    assert not source.exists()
    assert (destination / source.name).read_bytes() == payload
    assert (await manager.undo(plan["id"]))["state"] == "undone"
    assert source.read_bytes() == payload
    assert not (destination / source.name).exists()


@pytest.mark.asyncio
async def test_source_change_after_plan_fails_before_destination_publish(
    manager: FileOperationManager,
    tmp_path: Path,
) -> None:
    source = tmp_path / "first" / "changing.bin"
    destination = tmp_path / "first" / "destination"
    source.write_bytes(b"before")
    destination.mkdir()
    plan = await manager.plan(
        {
            "kind": "copy",
            "sources": [{"target": "local:first", "path": external_path(source)}],
            "destination": {
                "target": "local:first",
                "path": external_path(destination),
            },
        }
    )
    source.write_bytes(b"after-plan")

    await manager.run(plan["id"], None)
    failed = await _wait(manager, plan["id"])

    assert failed["state"] == "failed"
    assert "source changed after confirmation" in failed["error"]
    assert not (destination / source.name).exists()


@pytest.mark.asyncio
async def test_insufficient_local_space_fails_before_staging(
    manager: FileOperationManager,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "first" / "source.bin"
    destination = tmp_path / "second" / "destination"
    source.write_bytes(b"payload")
    destination.mkdir()
    plan = await manager.plan(
        {
            "kind": "copy",
            "sources": [{"target": "local:first", "path": external_path(source)}],
            "destination": {
                "target": "local:second",
                "path": external_path(destination),
            },
        }
    )
    monkeypatch.setattr(
        "slurm_dashboard.windows_host.file_operations.shutil.disk_usage",
        lambda _path: SimpleNamespace(free=0),
    )
    await manager.run(plan["id"], None)
    failed = await _wait(manager, plan["id"])

    assert failed["state"] == "failed"
    assert "insufficient free space" in failed["error"]
    assert not (destination / source.name).exists()
    assert not any(destination.glob(".dashboard-transfer-*"))


@pytest.mark.asyncio
async def test_duplicate_sources_and_colliding_names_are_rejected(
    manager: FileOperationManager,
    tmp_path: Path,
) -> None:
    destination = tmp_path / "first" / "destination"
    destination.mkdir()
    source = tmp_path / "first" / "source.txt"
    source.write_text("one", encoding="utf-8")
    with pytest.raises(FileOperationConflict, match="same source"):
        await manager.plan(
            {
                "kind": "copy",
                "sources": [
                    {"target": "local:first", "path": external_path(source)},
                    {"target": "local:first", "path": external_path(source)},
                ],
                "destination": {
                    "target": "local:first",
                    "path": external_path(destination),
                },
            }
        )

    other = tmp_path / "first" / "other"
    other.mkdir()
    colliding = other / source.name
    colliding.write_text("two", encoding="utf-8")
    with pytest.raises(FileOperationConflict, match="names collide"):
        await manager.plan(
            {
                "kind": "copy",
                "sources": [
                    {"target": "local:first", "path": external_path(source)},
                    {"target": "local:first", "path": external_path(colliding)},
                ],
                "destination": {
                    "target": "local:first",
                    "path": external_path(destination),
                },
            }
        )


@pytest.mark.asyncio
async def test_group_trash_restores_earlier_sources_when_later_item_fails(
    manager: FileOperationManager,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = tmp_path / "first" / "first.txt"
    second = tmp_path / "first" / "second.txt"
    first.write_text("first", encoding="utf-8")
    second.write_text("second", encoding="utf-8")
    plan = await manager.plan(
        {
            "kind": "delete",
            "sources": [
                {"target": "local:first", "path": external_path(first)},
                {"target": "local:first", "path": external_path(second)},
            ],
        }
    )
    original = manager._trash_source
    calls = 0

    async def fail_second(operation_id: str, manifest: Any) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("simulated second rename failure")
        return await original(operation_id, manifest)

    monkeypatch.setattr(manager, "_trash_source", fail_second)
    await manager.run(plan["id"], plan["confirmation_token"])
    failed = await _wait(manager, plan["id"])

    assert failed["state"] == "failed"
    assert first.read_text(encoding="utf-8") == "first"
    assert second.read_text(encoding="utf-8") == "second"
    assert await manager.list_trash("local:first") == []


@pytest.mark.asyncio
async def test_operation_history_is_bounded_to_ten(
    manager: FileOperationManager,
    tmp_path: Path,
) -> None:
    for index in range(12):
        source = tmp_path / "first" / f"delete-{index}"
        source.write_text(str(index), encoding="utf-8")
        plan = await manager.plan(
            {
                "kind": "delete",
                "sources": [{"target": "local:first", "path": external_path(source)}],
            }
        )
        await manager.run(plan["id"], plan["confirmation_token"])
        assert (await _wait(manager, plan["id"]))["state"] == "committed"

    history = await manager.list_operations(100)
    assert len(history) == 10
    assert history[0]["state"] == "committed"


@pytest.mark.asyncio
async def test_restart_marks_only_inflight_operation_interrupted(tmp_path: Path) -> None:
    store = FileOperationStore(tmp_path / "operations.sqlite3")
    store.open()
    planned = store.create_plan(
        operation_id="planned",
        kind="copy",
        sources=[{"target": "local:first", "path": "C:/source"}],
        destination={"target": "local:first", "path": "C:/destination"},
        total_bytes=1,
        total_entries=1,
        strategy="local-native-copy",
        confirmation=[],
        confirmation_token="token",
        manifest_digest="digest",
    )
    store.update(planned["id"], state="running")
    store.close()

    reopened = FileOperationStore(tmp_path / "operations.sqlite3")
    reopened.open()
    try:
        operation = reopened.get("planned")
        assert operation["state"] == "interrupted"
        assert "Host restarted" in operation["error"]
    finally:
        reopened.close()


@pytest.mark.asyncio
async def test_cluster_to_cluster_relay_is_streamed_and_reports_progress(
    tmp_path: Path,
) -> None:
    class RelayClient(OfflineClusterClient):
        def __init__(self) -> None:
            self.files = {
                ("node:a", "/source.bin"): b"relay-" * 100_000,
            }
            self.directories = {("node:b", "/destination")}

        async def stream_request(self, request: ProxyRequest) -> ProxyResponse:
            query = dict(request.query)
            if request.path == "/internal/files/manifest":
                payload = self.files[(query["target"], query["path"])]
                return response(
                    {
                        "path": query["path"],
                        "name": posixpath.basename(query["path"]),
                        "kind": "file",
                        "entries": [
                            {
                                "relative": "",
                                "kind": "file",
                                "size": len(payload),
                                "mtime_ns": 1,
                            }
                        ],
                        "total_bytes": len(payload),
                        "digest": entry_digest(len(payload)),
                    }
                )
            if request.path == "/api/file-download":
                return binary_response(self.files[(query["target"], query["path"])])
            if request.path == "/api/disk-info":
                return response({"free": 10 * 1024 * 1024 * 1024})
            if request.path == "/api/file-upload":
                payload = b"".join([chunk async for chunk in request.body])
                path = (query["dest"].rstrip("/") or "") + "/" + query["filename"]
                self.files[(query["target"], path)] = payload
                return response({"status": "ok", "path": path, "size": len(payload)})
            body = json.loads(b"".join([chunk async for chunk in request.body]) or b"{}")
            target = str(body.get("target", query.get("target", "")))
            if request.path == "/api/file-mkdir":
                self.directories.add((target, str(body["path"])))
                return response({"status": "ok", "path": body["path"]})
            if request.path == "/api/file-transfer":
                items = []
                for source in body["sources"]:
                    final = str(body["destination"]).rstrip("/") + "/" + posixpath.basename(source)
                    self.files[(target, final)] = self.files.pop((target, source))
                    items.append({"source": source, "path": final, "status": "moved"})
                return response({"success": True, "items": items})
            if request.path == "/api/file-delete":
                return response({"status": "ok"})
            if request.path == "/internal/files/trash":
                path = str(body["path"])
                trash_path = "/trash/" + str(body["trash_id"])
                self.files[(target, trash_path)] = self.files.pop((target, path))
                return response({"status": "ok", "trash_path": trash_path})
            raise AssertionError((request.method, request.path, request.query))

    async def close() -> None:
        return None

    def response(document: dict[str, Any]) -> ProxyResponse:
        async def body() -> Any:
            yield json.dumps(document).encode()

        return ProxyResponse(200, (("content-type", "application/json"),), body(), close)

    def binary_response(payload: bytes) -> ProxyResponse:
        async def body() -> Any:
            midpoint = len(payload) // 2
            yield payload[:midpoint]
            yield payload[midpoint:]

        return ProxyResponse(200, (("content-length", str(len(payload))),), body(), close)

    def entry_digest(size: int) -> str:
        import hashlib

        return hashlib.sha256(f"\0file\0{size}\0{1}\n".encode()).hexdigest()

    local_root = tmp_path / "local"
    local_root.mkdir()
    local_files = LocalFileService(
        (_volume("local:first", local_root),),
        archive_root=tmp_path / "archives",
    )
    client = RelayClient()
    manager = FileOperationManager(
        store=FileOperationStore(tmp_path / "operations.sqlite3"),
        local_files=local_files,
        cluster_client=client,
        fallback_trash_root=tmp_path / "trash",
    )
    await manager.start()
    try:
        plan = await manager.plan(
            {
                "kind": "copy",
                "sources": [{"target": "node:a", "path": "/source.bin"}],
                "destination": {"target": "node:b", "path": "/destination"},
            }
        )
        assert plan["strategy"] == "cross-target-stream"
        await manager.run(plan["id"], None)
        committed = await _wait(manager, plan["id"])
        assert committed["state"] == "committed"
        assert committed["completed_bytes"] == len(client.files[("node:a", "/source.bin")])
        assert client.files[("node:b", "/destination/source.bin")] == client.files[
            ("node:a", "/source.bin")
        ]

        upload_source = local_root / "upload.bin"
        upload_payload = b"local-to-cluster-" * 50_000
        upload_source.write_bytes(upload_payload)
        upload_plan = await manager.plan(
            {
                "kind": "copy",
                "sources": [
                    {
                        "target": "local:first",
                        "path": external_path(upload_source),
                    }
                ],
                "destination": {"target": "node:b", "path": "/destination"},
            }
        )
        await manager.run(upload_plan["id"], None)
        uploaded = await _wait(manager, upload_plan["id"])
        assert uploaded["state"] == "committed"
        assert uploaded["completed_bytes"] == len(upload_payload)
        assert client.files[("node:b", "/destination/upload.bin")] == upload_payload

        download_destination = local_root / "download"
        download_destination.mkdir()
        download_plan = await manager.plan(
            {
                "kind": "copy",
                "sources": [{"target": "node:a", "path": "/source.bin"}],
                "destination": {
                    "target": "local:first",
                    "path": external_path(download_destination),
                },
            }
        )
        await manager.run(download_plan["id"], None)
        downloaded = await _wait(manager, download_plan["id"])
        assert downloaded["state"] == "committed"
        assert downloaded["completed_bytes"] == len(client.files[("node:a", "/source.bin")])
        assert (download_destination / "source.bin").read_bytes() == client.files[
            ("node:a", "/source.bin")
        ]
    finally:
        await manager.close()
