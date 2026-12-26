from __future__ import annotations

import asyncio
import os
import subprocess
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from slurm_dashboard.cluster_agent import file_access
from slurm_dashboard.cluster_agent.file_gateway import (
    FileAlreadyExists,
    FileGateway,
    FileGatewayError,
    InvalidFileRequest,
)
from slurm_dashboard.cluster_agent.file_metadata_cache import (
    FileMetadataCache,
    normalize_cache_path,
)
from slurm_dashboard.cluster_agent.file_ops import directory_sizes, list_directory_snapshot
from slurm_dashboard.cluster_agent.slurm import SlurmSnapshot


class RecordingAudit:
    def __init__(self) -> None:
        self.events: list[tuple[str, dict[str, Any]]] = []

    def emit(self, kind: str, fields: Mapping[str, Any]) -> None:
        self.events.append((kind, dict(fields)))


def _gateway(tmp_path: Path) -> FileGateway:
    root = tmp_path / "files"
    root.mkdir()
    snapshot = SlurmSnapshot(
        1.0,
        nodes={
            "n9": {
                "name": "n9",
                "state": "idle",
                "partitions": "cpulow,cpuhigh",
            }
        },
    )
    gateway = FileGateway(
        file_root=root,
        staging_root=tmp_path / "node-local" / "staging",
        audit=RecordingAudit(),
        snapshot_provider=lambda: snapshot,
        local_host="servicelow",
    )
    gateway.start()
    return gateway


async def test_cached_directory_sizes_only_reads_scoped_successful_hits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gateway = _gateway(tmp_path)
    service = gateway.service
    root = Path(gateway.registry.file_root)
    fresh, stale, missing, invalid = (str(root / name) for name in ("x", "y", "z", "bool"))
    outside = str(root.parent / (root.name + "-outside") / "x")
    uncategorized = str(root / "old-cache-key")
    node_host = (await gateway.registry.resolve("node:n9")).host
    key = service._directory_size_key

    service.cache.set(key("node:n9", fresh, node_host), {"size": 0})
    service.cache.set(
        key("node:n9", stale, node_host), {"size": 2},
        created_at=service.cache.clock() - service.directory_size_cache_ttl - 1,
    )
    service.cache.set(key("node:n9", outside, node_host), {"size": 3})
    service.cache.set(key("node:n9", invalid, node_host), {"size": True})
    service.cache.set(key("node:n9", missing, "different-node"), {"size": 10})
    service.cache.set(key("mgmt", fresh, gateway.registry.local_host), {"size": 11})
    service.cache.set(("node:n9", normalize_cache_path(uncategorized), "size", 0), {"size": 99})
    service.cache.set(key("node:unknown", fresh, "unknown"), {"size": 12})

    def forbidden(*args: Any, **kwargs: Any) -> Any:
        pytest.fail(f"unexpected cache-only dependency: {args}, {kwargs}")

    try:
        with monkeypatch.context() as patch:
            patch.setattr(gateway.registry, "resolve", forbidden)
            patch.setattr(gateway.registry, "inventory_provider", forbidden)
            patch.setattr(service, "_call", forbidden)
            patch.setattr(service.cache, "load", forbidden)
            patch.setattr(service.cache, "checkpoint", forbidden)
            patch.setattr(gateway.audit, "emit", forbidden)
            original = fresh + os.sep
            assert gateway.cached_directory_sizes(
                [original, stale, missing, invalid, outside, uncategorized, original],
                target="node:n9",
            ) == {
                "target": "node:n9",
                "sizes": {original: 0, stale: 2},
                "states": {original: "cached", stale: "stale"},
            }
            assert gateway.cached_directory_sizes([fresh], target="mgmt")["sizes"] == {fresh: 11}
            assert gateway.cached_directory_sizes([fresh])["sizes"] == {}
            assert gateway.cached_directory_sizes([fresh], target="node:unknown")["sizes"] == {}
    finally:
        await gateway.close()


async def test_cached_directory_sizes_bounds_and_rejects_invalid_syntax(tmp_path: Path) -> None:
    gateway = _gateway(tmp_path)
    try:
        paths = [str(gateway.file_root / str(index)) for index in range(33)]
        assert gateway.cached_directory_sizes(paths[:32] * 2)["states"] == {}
        with pytest.raises(InvalidFileRequest, match="too many"):
            gateway.cached_directory_sizes(paths)
        invalid_paths = (
            "relative", str(gateway.file_root / "x" / ".."), paths[0] + "x" * 4096,
            paths[0] + "\x00",
        )
        for invalid in invalid_paths:
            with pytest.raises(InvalidFileRequest, match="invalid directory size path"):
                gateway.cached_directory_sizes([invalid])
        with pytest.raises(InvalidFileRequest, match="invalid node"):
            gateway.cached_directory_sizes(paths[:1], target="node:../invalid")
    finally:
        await gateway.close()


async def test_directory_size_admission_coalesces_and_survives_cancellation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gateway = _gateway(tmp_path)
    first = str(gateway.file_root / "first")
    other = str(gateway.file_root / "other")
    entered = asyncio.Event()
    release = asyncio.Event()
    calls: list[str] = []

    async def measure(_resolved: Any, operation: str, request: dict[str, Any]) -> dict[str, Any]:
        assert operation == "sizes"
        (path,) = request["paths"]
        calls.append(path)
        if path == first:
            entered.set()
            await release.wait()
        return {"sizes": {path: 42}, "states": {path: "ready"}}

    monkeypatch.setattr(gateway.service, "_call", measure)
    monkeypatch.setattr(file_access, "MAX_DIRECTORY_SIZE_WAITERS", 2)
    leader = asyncio.create_task(gateway.directory_sizes([first]))
    try:
        await entered.wait()
        follower = asyncio.create_task(gateway.directory_sizes([first], force=True))
        await asyncio.sleep(0)
        assert not follower.done()
        assert (await gateway.directory_sizes([first]))["states"] == {first: "busy"}
        assert (await gateway.directory_sizes([other], target="mgmt"))["states"] == {other: "busy"}
        assert (await gateway.directory_sizes([first], timeout=60))["states"] == {first: "busy"}
        leader.cancel()
        with pytest.raises(asyncio.CancelledError):
            await leader
        follower.cancel()
        with pytest.raises(asyncio.CancelledError):
            await follower
        assert (await gateway.directory_sizes([other]))["states"] == {other: "busy"}
        assert calls == [first]
        rejoined = asyncio.create_task(gateway.directory_sizes([first]))
        await asyncio.sleep(0)
        release.set()
        assert (await rejoined)["states"] == {first: "ready"}
        assert gateway.cached_directory_sizes([first])["sizes"] == {first: 42}
        assert (await gateway.directory_sizes([other]))["states"] == {other: "ready"}
        assert calls == [first, other]
    finally:
        release.set()
        await gateway.close()


async def test_directory_size_mutation_invalidates_inflight_and_shared_aliases(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gateway = _gateway(tmp_path)
    folder = str(gateway.file_root / "folder")
    changed = str(Path(folder) / "file.txt")
    entered = asyncio.Event()
    release = asyncio.Event()

    async def change(_resolved: Any, operation: str, request: dict[str, Any], *_: Any) -> dict:
        if operation == "save_text":
            return {"path": changed}
        entered.set()
        await release.wait()
        return {"sizes": {folder: 42}, "states": {folder: "ready"}}

    monkeypatch.setattr(gateway.service, "_call", change)
    alias_key = gateway.service._directory_size_key("mgmt", folder, gateway.registry.local_host)
    gateway.service.cache.set(alias_key, {"size": 25})
    measurement = asyncio.create_task(gateway.directory_sizes([folder]))
    try:
        await entered.wait()
        assert gateway.cached_directory_sizes([folder], target="mgmt")["sizes"] == {folder: 25}
        await gateway.save_text(changed, "updated", target="mgmt")
        release.set()
        assert (await measurement)["states"] == {folder: "busy"}
        assert gateway.cached_directory_sizes([folder])["sizes"] == {}
        assert gateway.cached_directory_sizes([folder], target="mgmt")["sizes"] == {}
    finally:
        release.set()
        await gateway.close()


async def test_directory_size_failure_cooldown_is_bounded_and_force_can_bypass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gateway = _gateway(tmp_path)
    paths = [str(gateway.file_root / str(index)) for index in range(4)]
    calls: list[str] = []

    async def fail(_resolved: Any, operation: str, request: dict[str, Any]) -> dict[str, Any]:
        assert operation == "sizes"
        (path,) = request["paths"]
        calls.append(path)
        return {"sizes": {path: 99}, "states": {path: "timeout"}}

    monkeypatch.setattr(gateway.service, "_call", fail)
    monkeypatch.setattr(file_access, "MAX_DIRECTORY_SIZE_FAILURES", 2)
    try:
        assert (await gateway.directory_sizes(paths[:3]))["states"] == dict.fromkeys(
            paths[:3], "timeout"
        )
        assert len(gateway.service._directory_size_failures) == 2
        assert gateway.cached_directory_sizes(paths)["states"] == {}
        await gateway.directory_sizes(paths[1:2])
        assert calls == paths[:3]
        await gateway.directory_sizes(paths[1:2], force=True)
        assert calls == [*paths[:3], paths[1]]
        oldest = next(iter(gateway.service._directory_size_failures))
        gateway.service._directory_size_failures[oldest] = (0.0, "timeout")
        await gateway.directory_sizes(paths[3:])
        assert oldest not in gateway.service._directory_size_failures
    finally:
        await gateway.close()


async def test_lost_remote_directory_size_holds_admission_for_remaining_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gateway = _gateway(tmp_path)
    paths = [str(gateway.file_root / name) for name in ("first", "other")]
    calls: list[str] = []

    async def measure(resolved: Any, _operation: str, request: dict[str, Any]) -> dict:
        calls.append(resolved.target)
        (path,) = request["paths"]
        if resolved.target == "node:n9":
            raise file_access._RemoteDirectorySizeUncertainError("timeout", time.monotonic() + 10)
        return {"sizes": {path: 42}, "states": {path: "ready"}}

    monkeypatch.setattr(gateway.service, "_call", measure)
    try:
        assert (await gateway.directory_sizes(paths[:1], target="node:n9"))["states"] == {
            paths[0]: "timeout"
        }
        blocked = await gateway.directory_sizes(paths[1:], force=True)
        assert blocked["states"] == {paths[1]: "busy"}
        assert calls == ["node:n9"]
        gateway.service._directory_size_uncertain_until = 0.0
        assert (await gateway.directory_sizes(paths[1:]))["states"] == {paths[1]: "ready"}
        assert calls == ["node:n9", "backend"]
    finally:
        await gateway.close()


def test_directory_sizes_parse_only_successful_du_totals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = [str(tmp_path / name) for name in ("good", "partial", "slow", "empty")]
    results = iter(((0, "45\tfolder\n123\t\n"), (1, "19\tpartial\n"), None, (0, "")))

    def run(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        assert command[:-1] == ["du", "-sb", "-x", "--"]
        result = next(results)
        if result is None:
            raise subprocess.TimeoutExpired(command, kwargs["timeout"])
        return subprocess.CompletedProcess(command, result[0], result[1])

    monkeypatch.setattr(subprocess, "run", run)
    response = directory_sizes(paths)
    assert response["sizes"] == {paths[0]: 45}
    assert list(response["states"].values()) == ["ready", "error", "timeout", "error"]


@pytest.mark.asyncio
async def test_stream_upload_does_not_hang_if_provider_finishes_early(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gateway = _gateway(tmp_path)

    async def completed_without_reading(*args: Any, **kwargs: Any) -> dict[str, Any]:
        del args, kwargs
        return {"path": "unused", "size": 0}

    async def chunks():
        for _ in range(12):
            yield b"x"

    monkeypatch.setattr(gateway, "call", completed_without_reading)
    try:
        with pytest.raises(FileGatewayError, match="completed before"):
            await gateway.stream_upload(
                str(gateway.file_root),
                "early.bin",
                chunks(),
                declared_size=12,
            )
    finally:
        await gateway.close()


def test_directory_listing_reuses_parent_permission_check(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "files"
    root.mkdir()
    (root / "first.txt").write_text("first", encoding="utf-8")
    (root / "second.txt").write_text("second", encoding="utf-8")
    (root / "folder").mkdir()
    original_access = os.access
    access_calls: list[tuple[Path, int]] = []

    def recording_access(path: os.PathLike[str] | str, mode: int) -> bool:
        access_calls.append((Path(path), mode))
        return original_access(path, mode)

    monkeypatch.setattr(os, "access", recording_access)
    listing = list_directory_snapshot(str(root), write_roots=(str(root),))

    assert len(listing["entries"]) == 3
    assert sum(path == root and mode == os.W_OK | os.X_OK for path, mode in access_calls) == 1


@pytest.mark.asyncio
async def test_listing_cache_is_fast_path_and_force_refreshes(tmp_path: Path) -> None:
    gateway = _gateway(tmp_path)
    root = gateway.file_root
    (root / "first.txt").write_text("first", encoding="utf-8")
    try:
        first = await gateway.list_directory(str(root))
        (root / "second.txt").write_text("second", encoding="utf-8")
        cached = await gateway.list_directory(str(root))
        refreshed = await gateway.list_directory(str(root), force=True)

        assert [item["name"] for item in first["entries"]] == ["first.txt"]
        assert cached["cache_state"] == "hit"
        assert [item["name"] for item in cached["entries"]] == ["first.txt"]
        assert {item["name"] for item in refreshed["entries"]} == {
            "first.txt",
            "second.txt",
        }
        assert refreshed["cache_state"] == "live"
    finally:
        await gateway.close()


@pytest.mark.asyncio
async def test_app_trash_is_not_exposed_in_regular_cluster_listing(tmp_path: Path) -> None:
    gateway = _gateway(tmp_path)
    root = gateway.file_root
    (root / ".slurm-dashboard-trash").mkdir()
    (root / "visible").mkdir()
    try:
        listing = await gateway.list_directory(str(root), force=True)
        assert [item["name"] for item in listing["entries"]] == ["visible"]
    finally:
        await gateway.close()


@pytest.mark.asyncio
async def test_mgmt_target_keeps_file_and_script_work_on_agent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gateway = _gateway(tmp_path)
    root = gateway.file_root
    script = root / "task.sh"
    script.write_text("#!/bin/bash\ntrue\n", encoding="utf-8")
    local_call = gateway.service.local.call
    local_calls: list[str] = []

    async def tracked_local_call(operation: str, request: dict, stream=None) -> dict:
        local_calls.append(operation)
        if operation == "bash":
            return {"status": "ok"}
        return await local_call(operation, request, stream)

    async def reject_remote_call(*args, **kwargs) -> dict:
        del args, kwargs
        raise AssertionError("mgmt must not execute file or script work remotely")

    monkeypatch.setattr(gateway.service.local, "call", tracked_local_call)
    monkeypatch.setattr(gateway.service.remote, "call", reject_remote_call)
    try:
        listing = await gateway.list_directory(str(root), target="mgmt", force=True)
        execution = await gateway.call(
            "bash",
            {"path": str(script), "timeout": 5},
            target="mgmt",
        )

        assert [entry["name"] for entry in listing["entries"]] == ["task.sh"]
        assert execution == {"status": "ok", "target": "mgmt"}
        assert local_calls == ["list", "bash"]
    finally:
        await gateway.close()


@pytest.mark.asyncio
async def test_targets_binary_ranges_and_text_reads_keep_v3_shapes(tmp_path: Path) -> None:
    gateway = _gateway(tmp_path)
    root = gateway.file_root
    payload = b"0123456789"
    path = root / "data.txt"
    path.write_bytes(payload)
    try:
        targets = await gateway.target_payload()
        text = await gateway.read_text(str(path))
        binary = await gateway.binary_source(str(path))

        assert [item["target"] for item in targets["targets"]] == [
            "mgmt",
            "backend",
            "node:n9",
        ]
        assert targets["targets"][2]["label"] == "cpuhigh-n9"
        assert text["content"] == payload.decode()
        assert b"".join(binary.iter_range(2, 5)) == b"2345"
        assert binary.size == len(payload)
    finally:
        await gateway.close()


@pytest.mark.skipif(
    os.name == "nt",
    reason="descriptor-rooted streamed upload runs on Agent Linux",
)
@pytest.mark.asyncio
async def test_raw_upload_streams_without_agent_staging_file(tmp_path: Path) -> None:
    gateway = _gateway(tmp_path)
    root = gateway.file_root

    async def chunks():
        yield b"a" * 300_000
        yield b"b" * 200_000

    try:
        result = await gateway.stream_upload(
            str(root),
            "direct.bin",
            chunks(),
            declared_size=500_000,
        )
        assert result["size"] == 500_000
        assert (root / "direct.bin").read_bytes() == b"a" * 300_000 + b"b" * 200_000
        assert not list(gateway.staging_root.glob("upload-*.part"))
    finally:
        await gateway.close()


@pytest.mark.skipif(
    os.name == "nt",
    reason="descriptor-rooted trash purge runs on Agent Linux",
)
@pytest.mark.asyncio
async def test_manifest_and_app_trash_round_trip(tmp_path: Path) -> None:
    gateway = _gateway(tmp_path)
    root = gateway.file_root
    folder = root / "folder"
    folder.mkdir()
    (folder / "data.bin").write_bytes(b"payload")
    try:
        manifest = await gateway.call(
            "manifest",
            {"path": str(folder)},
            audit_path=str(folder),
        )
        assert manifest["kind"] == "dir"
        assert manifest["total_bytes"] == 7
        assert [item["relative"] for item in manifest["entries"]] == ["", "data.bin"]

        trashed = await gateway.call(
            "trash",
            {"path": str(folder), "trash_id": "a" * 32},
            audit_path=str(folder),
        )
        assert not folder.exists()
        assert Path(trashed["trash_path"]).is_dir()

        restored = await gateway.call(
            "restore",
            {
                "original_path": str(folder),
                "trash_path": trashed["trash_path"],
            },
            audit_path=str(folder),
        )
        assert restored["path"] == str(folder)
        assert (folder / "data.bin").read_bytes() == b"payload"

        trashed = await gateway.call(
            "trash",
            {"path": str(folder), "trash_id": "b" * 32},
            audit_path=str(folder),
        )
        await gateway.call(
            "purge",
            {"trash_path": trashed["trash_path"]},
            audit_path=trashed["trash_path"],
        )
        assert not Path(trashed["trash_path"]).exists()
    finally:
        await gateway.close()


@pytest.mark.asyncio
async def test_job_log_chunks_reconstruct_utf8_and_follow_growth(tmp_path: Path) -> None:
    gateway = _gateway(tmp_path)
    path = gateway.file_root / "job.out"
    original = "开始\n" + "".join(f"第{i:03d}行: 计算完成\n" for i in range(80))
    path.write_bytes(original.encode("utf-8"))
    try:
        cursor: int | None = None
        pieces: list[str] = []
        while True:
            chunk = await gateway.job_log_chunk(
                str(path),
                before=cursor,
                max_bytes=97,
            )
            pieces.insert(0, str(chunk["content"]))
            cursor = int(chunk["start"])
            if not chunk["has_more_before"]:
                break

        assert "".join(pieces) == original
        old_end = int(chunk["file_size"])
        with path.open("ab") as stream:
            stream.write("追加日志✓\n".encode())
        growth = await gateway.job_log_chunk(
            str(path),
            after=old_end,
            max_bytes=97,
        )
        assert growth["content"] == "追加日志✓\n"
        assert growth["start"] == old_end
        assert growth["has_more_after"] is False
    finally:
        await gateway.close()


def test_metadata_cache_checkpoint_is_bounded_and_restored_read_only(tmp_path: Path) -> None:
    checkpoint = tmp_path / "cache.json.gz"
    cache = FileMetadataCache(checkpoint, max_entries=2, max_bytes=100_000)
    cache.set(("backend", "/one", "list", 0), {"allow_write": True, "entries": []})
    cache.set(("backend", "/two", "list", 0), {"allow_write": True, "entries": []})
    cache.set(("backend", "/three", "list", 0), {"allow_write": True, "entries": []})
    assert cache.stats()["entries"] == 2
    assert cache.checkpoint() is True

    restored = FileMetadataCache(checkpoint, max_entries=2, max_bytes=100_000)
    assert restored.load() == 2
    hit = restored.get(("backend", "/three", "list", 0), allow_stale=True)
    assert hit is not None
    assert hit.restored is True
    assert hit.value["allow_write"] is False


@pytest.mark.skipif(
    os.name == "nt",
    reason="descriptor-rooted mutation primitives run on Agent Linux",
)
@pytest.mark.asyncio
async def test_linux_file_crud_upload_transfer_sizes_and_archive(tmp_path: Path) -> None:
    gateway = _gateway(tmp_path)
    root = gateway.file_root
    source = root / "source.txt"
    source.write_text("before", encoding="utf-8")
    destination = root / "destination"
    destination.mkdir()
    try:
        await gateway.save_text(str(source), "after")
        assert source.read_text(encoding="utf-8") == "after"

        upload = await gateway.begin_upload(str(root), "upload.bin", declared_size=6)
        upload["size"] = await gateway.write_upload_chunk(upload, b"abc")
        upload["size"] = await gateway.write_upload_chunk(upload, b"def")
        completed = await gateway.finish_upload(upload)
        assert completed["size"] == 6
        assert (root / "upload.bin").read_bytes() == b"abcdef"

        with pytest.raises(FileAlreadyExists):
            duplicate = await gateway.begin_upload(str(root), "upload.bin", declared_size=3)
            duplicate["size"] = await gateway.write_upload_chunk(duplicate, b"new")
            await gateway.finish_upload(duplicate)

        copied = await gateway.call(
            "transfer",
            {
                "mode": "copy",
                "sources": [str(source)],
                "destination": str(destination),
            },
            audit_path=str(destination),
        )
        assert copied["summary"]["succeeded"] == 1
        assert (destination / source.name).read_text(encoding="utf-8") == "after"

        sizes = await gateway.directory_sizes([str(destination)], timeout=5)
        assert sizes["states"][str(destination)] == "ready"
        expected_size = int(
            subprocess.check_output(
                ["du", "-sb", "-x", "--", str(destination)],
                text=True,
            ).partition("\t")[0]
        )
        assert sizes["sizes"][str(destination)] == expected_size

        archive = await gateway.archive_source(str(destination))
        assert b"".join(archive.iter_range(0, 1)) == b"PK"
        archive_path = Path(archive.path)
        await archive.cleanup()
        assert not archive_path.exists()
    finally:
        await gateway.close()
