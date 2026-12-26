from __future__ import annotations

import asyncio
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from slurm_dashboard.windows_host.app import create_app
from slurm_dashboard.windows_host.config import RuntimeConfig, RuntimePaths
from slurm_dashboard.windows_host.file_api import _publish_upload
from slurm_dashboard.windows_host.local_files import (
    LocalAccessDenied,
    LocalAlreadyExists,
    LocalFileService,
    LocalMissingPath,
    LocalVolume,
    ScanResult,
    copy_file_native,
    copy_stream_atomic,
    external_path,
    scan_directory,
)


def volume(root: Path) -> LocalVolume:
    return LocalVolume(
        target="local:test",
        root=root.resolve(),
        label="test volume",
        volume_name="test",
        filesystem="NTFS" if os.name == "nt" else "test",
        home=root.resolve(),
    )


def service(root: Path, archive_root: Path) -> LocalFileService:
    return LocalFileService((volume(root),), archive_root=archive_root)


def test_refresh_tracks_hotplug_but_respects_explicit_volumes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    disks: list[LocalVolume] = []
    monkeypatch.setattr(
        "slurm_dashboard.windows_host.local_files.discover_local_volumes", lambda: tuple(disks)
    )
    provider = LocalFileService(archive_root=tmp_path)
    fixed = LocalFileService((), archive_root=tmp_path)
    assert not provider.targets()
    disks.append(volume(tmp_path))
    assert provider.refresh_targets() == [disks[0].payload()]
    assert not fixed.refresh_targets()
    disks.clear()
    assert not provider.refresh_targets()


@pytest.mark.asyncio
async def test_paused_range_releases_file_and_rejects_replacement(tmp_path: Path) -> None:
    path = tmp_path / "movie.bin"
    path.write_bytes(b"0123456789")
    provider = service(tmp_path, tmp_path / "archives")
    source = await provider.binary_source("local:test", external_path(path))
    chunks = source.iter_range(1, 6, chunk_size=2)
    assert next(chunks) == b"12"
    moved = path.rename(tmp_path / "moved.bin")
    moved.rename(path)
    assert next(chunks) == b"34"
    path.rename(moved)
    path.write_bytes(b"abcdefghij")
    os.utime(path, ns=(source.identity.st_atime_ns, source.identity.st_mtime_ns))
    with pytest.raises(OSError, match="changed"):
        next(chunks)


def test_scan_directory_is_exact_and_does_not_follow_links(tmp_path: Path) -> None:
    root = tmp_path / "tree"
    (root / "nested").mkdir(parents=True)
    (root / "a.bin").write_bytes(b"a" * 11)
    (root / "nested" / "b.bin").write_bytes(b"b" * 17)
    if hasattr(os, "symlink"):
        with suppress(OSError):
            os.symlink(root, root / "nested" / "loop", target_is_directory=True)

    result = scan_directory(root)

    assert result.bytes == 28
    assert result.files == 2
    assert result.directories == 2
    assert result.errors == 0


@pytest.mark.asyncio
async def test_local_provider_lists_reads_saves_and_constrains_root(tmp_path: Path) -> None:
    root = tmp_path / "volume"
    root.mkdir()
    folder = root / "folder"
    folder.mkdir()
    note = folder / "note.md"
    note.write_text("before", encoding="utf-8")
    provider = service(root, tmp_path / "archives")

    listing = await provider.list_directory("local:test", external_path(folder))
    assert listing["target"] == "local:test"
    assert listing["entries"][0]["name"] == "note.md"
    assert listing["entries"][0]["can_read"] is True
    assert (await provider.read_text("local:test", external_path(note)))["content"] == "before"

    saved = await provider.save_text("local:test", external_path(note), "after")
    assert saved["size"] == 5
    assert note.read_text(encoding="utf-8") == "after"

    with pytest.raises((LocalAccessDenied, LocalMissingPath)):
        provider.resolve("local:test", external_path(tmp_path / "outside"), require_exists=False)


@pytest.mark.asyncio
async def test_internal_trash_is_hidden_and_system_root_entries_are_protected(
    tmp_path: Path,
) -> None:
    root = tmp_path / "volume"
    root.mkdir()
    (root / ".SLURM-Dashboard-Trash").mkdir()
    (root / "$RECYCLE.BIN").mkdir()
    (root / "research").mkdir()
    provider = service(root, tmp_path / "archives")

    listing = await provider.list_directory("local:test", external_path(root))
    entries = {item["name"]: item for item in listing["entries"]}

    assert ".SLURM-Dashboard-Trash" not in entries
    assert entries["$RECYCLE.BIN"]["can_read"] is False
    assert entries["$RECYCLE.BIN"]["can_mutate"] is False
    assert entries["research"]["can_read"] is True
    with pytest.raises(LocalAccessDenied, match="managed through"):
        provider.resolve(
            "local:test",
            external_path(root / ".SLURM-Dashboard-Trash"),
        )


@pytest.mark.asyncio
async def test_local_provider_sizes_cache_and_invalidation(tmp_path: Path) -> None:
    root = tmp_path / "volume"
    folder = root / "folder"
    folder.mkdir(parents=True)
    (folder / "one").write_bytes(b"1" * 100)
    provider = service(root, tmp_path / "archives")

    first = await provider.directory_sizes(
        "local:test", [external_path(folder)], force=False, timeout=10
    )
    second = await provider.directory_sizes(
        "local:test", [external_path(folder)], force=False, timeout=10
    )
    assert first["sizes"][external_path(folder)] == 100
    assert first["states"][external_path(folder)] == "ready"
    assert second["states"][external_path(folder)] == "cached"

    (folder / "two").write_bytes(b"2" * 50)
    provider.invalidate("local:test", folder)
    refreshed = await provider.directory_sizes(
        "local:test", [external_path(folder)], force=False, timeout=10
    )
    assert refreshed["sizes"][external_path(folder)] == 150


@pytest.mark.asyncio
async def test_size_cache_probe_never_resolves_or_scans_a_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "volume"
    folder = root / "folder"
    folder.mkdir(parents=True)
    (folder / "data").write_bytes(b"abc")
    provider = service(root, tmp_path / "archives")
    path = external_path(folder)
    await provider.directory_sizes("local:test", [path], force=False, timeout=10)

    def unexpected_resolve(*_args: object, **_kwargs: object) -> Path:
        pytest.fail("The cache-only route must not resolve or scan a path")

    monkeypatch.setattr(provider, "resolve", unexpected_resolve)
    result = provider.cached_directory_sizes(
        "local:test", [path, path, "folder", external_path(root / "missing")],
    )
    assert result == {"sizes": {path: 3}, "states": {path: "cached"}}


@pytest.mark.asyncio
async def test_cancelled_size_scan_retains_worker_slot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "volume"
    first, second = root / "first", root / "second"
    first.mkdir(parents=True)
    second.mkdir()
    provider = service(root, tmp_path / "archives")
    entered, release = threading.Event(), threading.Event()
    cancels: list[threading.Event] = []

    def scan(path: Path, cancel: threading.Event) -> ScanResult:
        assert path == first
        cancels.append(cancel)
        entered.set()
        assert release.wait(5)
        return ScanResult(bytes=3, files=1, directories=1, errors=0, elapsed_ms=10.0)

    monkeypatch.setattr("slurm_dashboard.windows_host.local_files.scan_directory", scan)
    request = asyncio.create_task(
        provider.directory_sizes("local:test", [external_path(first)], force=False, timeout=10)
    )
    try:
        assert await asyncio.to_thread(entered.wait, 3)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
        other = await provider.directory_sizes(
            "local:test", [external_path(second)], force=False, timeout=10,
        )
        assert other["states"] == {external_path(second): "busy"}
        assert len(cancels) == 1 and cancels[0].is_set()
        active = provider._size_scan
        assert active is not None
    finally:
        release.set()
        if not request.done():
            request.cancel()
            with suppress(asyncio.CancelledError):
                await request
    await active
    assert not provider.cached_directory_sizes("local:test", [external_path(first)])["sizes"]


def test_native_copy_reports_real_bytes_and_is_fail_if_exists(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    destination = tmp_path / "destination.bin"
    source.write_bytes(os.urandom(2 * 1024 * 1024 + 123))
    progress: list[tuple[int, int]] = []

    copied = copy_file_native(
        source,
        destination,
        progress=lambda completed, total: progress.append((completed, total)),
    )

    assert copied == source.stat().st_size
    assert destination.read_bytes() == source.read_bytes()
    assert progress[-1] == (copied, copied)
    with pytest.raises(LocalAlreadyExists):
        copy_file_native(source, destination)


def test_atomic_stream_publish_validates_length_and_cleans_partial(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    destination = tmp_path / "destination.bin"
    source.write_bytes(b"payload")
    with source.open("rb") as stream:
        assert copy_stream_atomic(stream, destination, declared_size=7) == 7
    assert destination.read_bytes() == b"payload"

    failed = tmp_path / "failed.bin"
    with source.open("rb") as stream, pytest.raises(Exception, match="declared size"):
        copy_stream_atomic(stream, failed, declared_size=8)
    assert not failed.exists()
    assert not list(tmp_path.glob("*.part"))


def test_no_overwrite_publish_is_atomic_across_concurrent_writers(tmp_path: Path) -> None:
    final = tmp_path / "destination.bin"
    temporaries = [tmp_path / "first.part", tmp_path / "second.part"]
    temporaries[0].write_bytes(b"first")
    temporaries[1].write_bytes(b"second")
    barrier = threading.Barrier(2)

    def publish(temporary: Path) -> bool:
        barrier.wait()
        try:
            _publish_upload(temporary, final, overwrite=False)
        except LocalAlreadyExists:
            return False
        return True

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(publish, temporaries))

    assert sorted(results) == [False, True]
    assert final.read_bytes() in {b"first", b"second"}


def test_cancelled_scan_or_copy_does_not_publish_destination(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    destination = tmp_path / "destination.bin"
    source.write_bytes(b"x" * 1024)
    cancel = threading.Event()
    cancel.set()
    with pytest.raises(InterruptedError):
        copy_file_native(source, destination, cancel=cancel)
    assert not destination.exists()


def test_local_provider_is_exposed_through_existing_file_routes(tmp_path: Path) -> None:
    root = tmp_path / "volume"
    root.mkdir()
    (root / "note.txt").write_text("hello", encoding="utf-8")
    provider = service(root, tmp_path / "archives")
    asset_root = (
        Path(__file__).parents[2]
        / "src"
        / "slurm_dashboard"
        / "windows_host"
        / "web"
    )
    config = RuntimeConfig(
        paths=RuntimePaths.for_data_root(tmp_path / "runtime", asset_root),
        access_password="password",
        session_secret="secret",
    )
    with TestClient(create_app(config, local_file_service=provider)) as client:
        login = client.post(
            "/login",
            data={"password": "password"},
            follow_redirects=False,
        )
        assert login.status_code == 303
        targets = client.get("/api/file-targets").json()
        assert targets["targets"][0]["target"] == "local:test"
        listing = client.get(
            "/api/files",
            params={"target": "local:test", "path": external_path(root)},
        )
        assert listing.status_code == 200
        assert listing.json()["entries"][0]["name"] == "note.txt"
        preview = client.get(
            "/api/file-preview",
            params={
                "target": "local:test",
                "path": external_path(root / "note.txt"),
            },
        )
        assert preview.status_code == 200
        assert preview.content == b"hello"

        image = root / "板书 & #1.jpg"
        image.write_bytes(b"image data")
        params = {"path": external_path(image)}
        inline = client.get("/api/local-preview/test", params=params)
        assert inline.status_code == 200
        assert inline.headers["content-type"] == "image/jpeg"
        assert inline.content == image.read_bytes()
        partial = client.get(
            "/api/local-preview/test", params=params, headers={"Range": "bytes=1-3"}
        )
        assert partial.status_code == 206
        assert partial.content == b"mag"
        assert client.get(
            "/api/local-preview/missing", params={**params, "target": "local:test"}
        ).status_code == 422
        outside = tmp_path / "outside.jpg"
        outside.write_bytes(b"outside")
        assert client.get(
            "/api/local-preview/test", params={"path": external_path(outside)}
        ).status_code == 403


def test_local_markdown_pdf_is_saved_recorded_and_undoable(tmp_path: Path) -> None:
    root = tmp_path / "volume"
    root.mkdir()
    note = root / "note.md"
    note.write_text("# Local", encoding="utf-8")
    provider = service(root, tmp_path / "archives")
    asset_root = (
        Path(__file__).parents[2]
        / "src"
        / "slurm_dashboard"
        / "windows_host"
        / "web"
    )
    config = RuntimeConfig(
        paths=RuntimePaths.for_data_root(tmp_path / "runtime", asset_root),
        access_password="password",
        session_secret="secret",
    )

    async def render(_: str) -> bytes:
        return b"%PDF-local-volume"

    with TestClient(
        create_app(
            config,
            local_file_service=provider,
            pdf_renderer=render,
        )
    ) as client:
        client.post("/login", data={"password": "password"})
        exported = client.post(
            "/api/markdown-export",
            json={
                "path": external_path(note),
                "target": "local:test",
                "content": "# Local",
            },
        )
        assert exported.status_code == 200
        document = exported.json()
        output = root / "note.pdf"
        assert output.read_bytes() == b"%PDF-local-volume"
        history = client.get("/api/file-operations").json()
        assert history[0]["id"] == document["operation_id"]
        assert history[0]["kind"] == "pdf"
        assert history[0]["undoable"] is True

        undone = client.post(
            f"/api/file-operations/{document['operation_id']}/undo"
        )
        assert undone.status_code == 200
        assert undone.json()["state"] == "undone"
        assert not output.exists()
