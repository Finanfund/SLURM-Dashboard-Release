from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slurm_dashboard.cluster_agent.api import create_internal_app
from slurm_dashboard.cluster_agent.config import AgentConfig
from slurm_dashboard.cluster_agent.paths import RuntimePaths
from slurm_dashboard.cluster_agent.runtime import AgentRuntime
from slurm_dashboard.cluster_agent.slurm import FakeSlurmProvider, SlurmSnapshot

TOKEN = "route-contract-token"
INSTANCE_ID = "agent-instance"
AUTH_HEADERS = {
    "X-Slurm-Dashboard-Release-Token": TOKEN,
    "X-Slurm-Dashboard-Agent-Instance-Id": INSTANCE_ID,
}

EXPECTED_PROXY_ROUTES = {
    ("POST", "/api/bash"),
    ("GET", "/api/directory-sizes"),
    ("GET", "/api/directory-sizes/cached"),
    ("GET", "/api/disk-info"),
    ("GET", "/api/file-content"),
    ("POST", "/api/file-delete"),
    ("GET", "/api/file-download"),
    ("GET", "/api/file-info"),
    ("POST", "/api/file-mkdir"),
    ("GET", "/api/file-preview"),
    ("POST", "/api/file-rename"),
    ("POST", "/api/file-save"),
    ("GET", "/api/file-targets"),
    ("POST", "/api/file-transfer"),
    ("GET", "/api/file-tree"),
    ("POST", "/api/file-upload"),
    ("GET", "/api/files"),
    ("GET", "/api/folder-download"),
    ("GET", "/api/history-jobs"),
    ("POST", "/api/history/batch"),
    ("GET", "/api/history/job/{job_id}"),
    ("GET", "/api/history/node/{node_name}"),
    ("GET", "/api/job/{job_id}"),
    ("POST", "/api/job/{job_id}/cancel"),
    ("POST", "/api/job/{job_id}/force-cancel"),
    ("GET", "/api/job/{job_id}/numa"),
    ("GET", "/api/log/{job_id}"),
    ("GET", "/api/login-node/info"),
    ("POST", "/api/login-node/force-kill"),
    ("POST", "/api/login-node/kill"),
    ("GET", "/api/login-node/progress/{request_id}"),
    ("GET", "/api/login-node/targets"),
    ("POST", "/api/sbatch"),
}


class FakeHistory:
    def get_node_history(self, node: str, *, points: int, since: float) -> list[dict[str, Any]]:
        return [{"node": node, "points": points, "since": since}]

    def get_job_history(self, job_id: str, *, points: int, since: float) -> list[dict[str, Any]]:
        return [{"job_id": job_id, "points": points, "since": since}]

    def get_history_batch(
        self,
        node: str | None,
        job_ids: list[str],
        *,
        points: int,
        since: float,
    ) -> dict[str, Any]:
        return {
            "node": node,
            "job_ids": job_ids,
            "points": points,
            "since": since,
        }

    def archived_jobs_payload(self, *, limit: int) -> dict[str, Any]:
        return {"jobs": [{"job_id": "123"}], "limit": limit}


class FakeControl:
    def __init__(self) -> None:
        self.kill_calls: list[tuple[int, int, str, bool]] = []
        self.login_calls: list[dict[str, Any]] = []

    def job_control_capability(self, job: dict[str, Any]) -> dict[str, Any]:
        return {
            "can_cancel": str(job.get("job_id")) == "123",
            "can_force_cancel": str(job.get("job_id")) == "123",
            "control_reason": "owned_active_job",
        }

    def job_details(self, job_id: str) -> dict[str, str]:
        return {"JobId": job_id, "JobState": "RUNNING"}

    def cancel_job(self, job_id: str) -> dict[str, Any]:
        return {"success": True, "message": f"cancelled {job_id}"}

    def force_cancel_job(self, job_id: str, confirm_name: str) -> dict[str, Any]:
        return {
            "success": True,
            "message": f"force-cancelled {job_id} {confirm_name}",
        }

    def job_numa(self, job_id: str) -> dict[str, Any]:
        return {"job_id": job_id, "node": "svc01", "numa_nodes": []}

    def job_log_path(self, job_id: str, log_type: str) -> str:
        return f"/logs/{job_id}.{log_type}"

    def login_targets(self, _snapshot: object) -> dict[str, Any]:
        return {"targets": [{"target": "backend"}, {"target": "node:svc01"}]}

    def login_info(self, _snapshot: object, **kwargs: Any) -> dict[str, Any]:
        self.login_calls.append(kwargs)
        return {
            "hostname": "svc01",
            "monitor_target": kwargs["target"],
            "processes": [
                {
                    "pid": 4321,
                    "start_ticks": 987654,
                    "user": "alex",
                    "command": "python",
                }
            ],
        }

    def kill_process(
        self,
        pid: int,
        start_ticks: int,
        *,
        target: str,
        force: bool = False,
    ) -> dict[str, Any]:
        self.kill_calls.append((pid, start_ticks, target, force))
        return {"success": True, "message": "terminated matching process"}


class FakeBinarySource:
    def __init__(
        self,
        data: bytes,
        *,
        filename: str,
        media_type: str,
        target: str = "backend",
    ) -> None:
        self.data = data
        self.target = target
        self.path = f"/fake/{filename}"
        self.filename = filename
        self.size = len(data)
        self.mtime = 1_700_000_000.0
        self.media_type = media_type
        self.cleaned = False
        self.ranges: list[tuple[int, int]] = []

    async def iter_range(self, start: int = 0, end: int | None = None) -> Any:
        selected_end = self.size - 1 if end is None else end
        self.ranges.append((start, selected_end))
        midpoint = start + max(1, (selected_end - start + 1) // 2)
        yield self.data[start:midpoint]
        if midpoint <= selected_end:
            yield self.data[midpoint : selected_end + 1]

    async def cleanup(self) -> None:
        self.cleaned = True


class FakeFiles:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.targets: list[tuple[str, str]] = []
        self.sources: list[FakeBinarySource] = []
        self.uploaded = bytearray()

    async def list_directory(
        self, path: str, *, target: str = "backend", force: bool = False
    ) -> dict[str, Any]:
        del force
        self.targets.append(("list", target))
        return {"path": path, "files": [{"name": "alpha.txt", "type": "file"}]}

    async def tree(
        self,
        path: str,
        *,
        target: str = "backend",
        limit: int,
        force: bool = False,
    ) -> dict[str, Any]:
        del force
        self.targets.append(("tree", target))
        return {"path": path, "limit": limit, "files": [{"name": "sub", "type": "directory"}]}

    async def stat(self, path: str, *, target: str = "backend") -> dict[str, Any]:
        self.targets.append(("stat", target))
        return {"path": path, "name": Path(path).name, "size": 10}

    async def read_text(self, path: str, *, target: str = "backend") -> dict[str, Any]:
        self.targets.append(("read_text", target))
        return {"path": path, "content": "hello"}

    async def save_text(
        self, path: str, content: str, *, target: str = "backend"
    ) -> dict[str, Any]:
        self.targets.append(("save_text", target))
        self.calls.append(("save_text", {"path": path, "content": content}))
        return {"path": path}

    async def binary_source(self, path: str, *, target: str = "backend") -> FakeBinarySource:
        self.targets.append(("binary_source", target))
        source = FakeBinarySource(
            b"0123456789",
            filename=Path(path).name,
            media_type="application/octet-stream",
            target=target,
        )
        self.sources.append(source)
        return source

    async def archive_source(self, path: str, *, target: str = "backend") -> FakeBinarySource:
        self.targets.append(("archive", target))
        source = FakeBinarySource(
            b"ZIP-DATA",
            filename=f"{Path(path).name}.zip",
            media_type="application/zip",
            target=target,
        )
        self.sources.append(source)
        return source

    async def begin_upload(
        self,
        destination: str,
        filename: str,
        *,
        target: str = "backend",
        declared_size: int | None = None,
        overwrite: bool = False,
    ) -> dict[str, Any]:
        self.targets.append(("upload", target))
        self.calls.append(
            (
                "upload_begin",
                {
                    "destination": destination,
                    "filename": filename,
                    "target": target,
                    "declared_size": declared_size,
                    "overwrite": overwrite,
                },
            )
        )
        return {
            "temporary": "/staging/upload.part",
            "target": target,
            "path": f"{destination.rstrip('/')}/{filename}",
            "size": 0,
            "overwrite": overwrite,
        }

    async def write_upload_chunk(self, _session: dict[str, Any], chunk: bytes) -> int:
        self.uploaded.extend(chunk)
        return len(self.uploaded)

    async def finish_upload(self, session: dict[str, Any]) -> dict[str, Any]:
        return {
            "path": session["path"],
            "size": len(self.uploaded),
            "overwritten": bool(session["overwrite"]),
        }

    async def abort_upload(self, _session: dict[str, Any]) -> None:
        return None

    async def stream_upload(
        self,
        destination: str,
        filename: str,
        chunks: Any,
        *,
        target: str = "backend",
        declared_size: int | None = None,
        overwrite: bool = False,
    ) -> dict[str, Any]:
        self.targets.append(("upload", target))
        async for chunk in chunks:
            self.uploaded.extend(chunk)
        return {
            "path": f"{destination.rstrip('/')}/{filename}",
            "size": len(self.uploaded),
            "overwritten": overwrite,
            "declared_size": declared_size,
        }

    async def directory_sizes(
        self,
        paths: list[str],
        *,
        target: str = "backend",
        force: bool = False,
        timeout: int,
    ) -> dict[str, Any]:
        del force
        self.targets.append(("sizes", target))
        return {
            "sizes": {path: len(path) for path in paths},
            "paths": paths,
            "timeout": timeout,
        }

    def cached_directory_sizes(self, paths: list[str], *, target: str) -> dict[str, Any]:
        self.targets.append(("cached-sizes", target))
        self.calls.append(("cached-sizes", {"paths": paths}))
        return {
            "sizes": {paths[0]: 20},
            "states": {paths[0]: "cached"},
            "target": target,
        }

    async def job_log_tail(self, path: str, *, lines: int) -> str:
        return f"tail:{path}:{lines}"

    async def job_log_chunk(
        self,
        path: str,
        *,
        before: int | None = None,
        after: int | None = None,
        max_bytes: int,
    ) -> dict[str, Any]:
        return {
            "content": f"chunk:{path}:{before}:{after}:{max_bytes}",
            "start": 10,
            "end": 20,
            "file_size": 30,
            "has_more_before": True,
            "has_more_after": True,
            "truncated": False,
        }

    async def target_payload(self, *, include_capacity: bool = False) -> dict[str, Any]:
        self.calls.append(("file-targets", {"include_capacity": include_capacity}))
        return {"targets": [{"target": "backend"}], "default_target": "backend"}

    def clear_cache(self) -> int:
        return 3

    def breaker_status(self) -> dict[str, Any]:
        return {"state": "ready", "cache": {"entries": 3, "bytes": 120}}

    async def call(
        self,
        operation: str,
        request: dict[str, Any],
        **_kwargs: Any,
    ) -> dict[str, Any]:
        self.targets.append((operation, str(_kwargs.get("target", "backend"))))
        self.calls.append((operation, dict(request)))
        if operation == "transfer":
            return {"items": request["sources"], "summary": {"completed": len(request["sources"])}}
        if operation == "disk":
            return {"path": request["path"], "total": 1000, "free": 750}
        if operation in {"bash", "sbatch"}:
            return {"status": "ok", "operation": operation, "path": request["path"]}
        if operation == "rename":
            return {"path": f"{Path(request['path']).parent}/{request['name']}"}
        if operation == "manifest":
            return {
                "path": request["path"],
                "name": Path(request["path"]).name,
                "kind": "file",
                "entries": [],
                "total_bytes": 0,
                "digest": "0" * 64,
            }
        if operation == "trash":
            return {"trash_path": f"/trash/{request['trash_id']}"}
        if operation in {"restore", "purge"}:
            return {"status": "ok"}
        return {"path": request.get("path", "")}


@pytest.fixture
def api_harness(tmp_path: Path) -> Any:
    config = AgentConfig(
        "dataset",
        "release",
        INSTANCE_ID,
        RuntimePaths.from_root(tmp_path / "runtime"),
        "svc01",
        "123",
        release_token=TOKEN,
        file_root=tmp_path,
    )
    runtime = AgentRuntime(config, provider=FakeSlurmProvider([SlurmSnapshot(1.0)]))
    history = FakeHistory()
    control = FakeControl()
    files = FakeFiles()
    runtime.history = history  # type: ignore[assignment]
    runtime.control = control  # type: ignore[assignment]
    runtime.files = files  # type: ignore[assignment]
    runtime.collector = SimpleNamespace(last_snapshot=None)  # type: ignore[assignment]
    app = create_internal_app(runtime, run_sampler=False)
    with TestClient(app) as client:
        yield SimpleNamespace(
            app=app,
            client=client,
            runtime=runtime,
            history=history,
            control=control,
            files=files,
        )


def _concrete_url(path: str) -> str:
    return (
        path.replace("{job_id}", "123")
        .replace("{node_name}", "svc01")
        .replace("{request_id}", "request-1")
    )


def test_frozen_proxy_route_manifest_is_registered_exactly(api_harness: Any) -> None:
    registered = {
        (method, route.path)
        for route in api_harness.app.routes
        if route.path.startswith("/api/")
        for method in route.methods
    }

    assert registered == EXPECTED_PROXY_ROUTES


def test_private_file_cache_control_reaches_the_single_agent_cache(api_harness: Any) -> None:
    stats = api_harness.client.get("/internal/file-cache", headers=AUTH_HEADERS)
    cleared = api_harness.client.post("/internal/file-cache/clear", headers=AUTH_HEADERS)

    assert stats.json()["cache"] == {"entries": 3, "bytes": 120}
    assert cleared.json() == {"status": "ok", "entries": 3}


@pytest.mark.parametrize(("method", "path"), sorted(EXPECTED_PROXY_ROUTES))
def test_every_proxy_route_requires_release_token_and_instance_fence(
    api_harness: Any,
    method: str,
    path: str,
) -> None:
    url = _concrete_url(path)

    missing_token = api_harness.client.request(method, url)
    missing_instance = api_harness.client.request(
        method,
        url,
        headers={"X-Slurm-Dashboard-Release-Token": TOKEN},
    )

    assert missing_token.status_code == 403
    assert missing_token.json() == {"error": "invalid release token"}
    assert missing_instance.status_code == 409
    assert missing_instance.json()["agent_instance_id"] == INSTANCE_ID


def test_history_job_and_log_routes_keep_representative_shapes(api_harness: Any) -> None:
    client = api_harness.client
    grouped = client.get("/api/history/job/120100_%5B497-599%2532%5D", headers=AUTH_HEADERS)
    assert grouped.status_code == 200

    node = client.get(
        "/api/history/node/svc01?points=12&since=7",
        headers=AUTH_HEADERS,
    )
    job_history = client.get(
        "/api/history/job/123?points=9&since=4",
        headers=AUTH_HEADERS,
    )
    batch = client.post(
        "/api/history/batch",
        headers=AUTH_HEADERS,
        json={"node": "svc01", "job_ids": ["123"], "points": 6, "since": 3},
    )
    archived = client.get("/api/history-jobs?limit=5", headers=AUTH_HEADERS)
    job = client.get("/api/job/123", headers=AUTH_HEADERS)
    cancel = client.post("/api/job/123/cancel", headers=AUTH_HEADERS)
    numa = client.get("/api/job/123/numa", headers=AUTH_HEADERS)
    log = client.get("/api/log/123?log_type=stderr&lines=25", headers=AUTH_HEADERS)
    chunked_log = client.get(
        "/api/log/123?log_type=stderr&chunk_bytes=131072&before=20",
        headers=AUTH_HEADERS,
    )
    archived_log = client.get(
        "/api/log/123?log_type=stdout&lines=10&path=/archive/123.out",
        headers=AUTH_HEADERS,
    )

    assert node.status_code == 200
    assert node.json() == {
        "node": "svc01",
        "data": [{"node": "svc01", "points": 12, "since": 7.0}],
    }
    assert job_history.status_code == 200
    assert job_history.json()["data"] == [{"job_id": "123", "points": 9, "since": 4.0}]
    assert batch.status_code == 200
    assert batch.json() == {
        "node": "svc01",
        "job_ids": ["123"],
        "points": 6,
        "since": 3.0,
    }
    assert archived.status_code == 200
    assert archived.json() == {
        "jobs": [
            {
                "job_id": "123",
                "can_cancel": True,
                "can_force_cancel": True,
                "control_reason": "owned_active_job",
            }
        ],
        "limit": 5,
    }
    assert job.status_code == 200
    assert job.json() == {"JobId": "123", "JobState": "RUNNING"}
    assert cancel.status_code == 200
    assert cancel.json() == {
        "status": "submitted",
        "mode": "normal",
        "job_id": "123",
        "message": "cancelled 123",
    }
    assert numa.status_code == 200
    assert numa.json()["job_id"] == "123"
    assert log.status_code == 200
    assert log.json() == {
        "job_id": "123",
        "log_type": "stderr",
        "path": "/logs/123.stderr",
        "content": "tail:/logs/123.stderr:25",
    }
    assert chunked_log.status_code == 200
    assert chunked_log.json() == {
        "job_id": "123",
        "log_type": "stderr",
        "path": "/logs/123.stderr",
        "content": "chunk:/logs/123.stderr:20:None:131072",
        "start": 10,
        "end": 20,
        "file_size": 30,
        "has_more_before": True,
        "has_more_after": True,
        "truncated": False,
    }
    assert archived_log.status_code == 200
    assert archived_log.json() == {
        "job_id": "123",
        "log_type": "stdout",
        "path": "/archive/123.out",
        "content": "tail:/archive/123.out:10",
    }


def test_completed_log_explicit_path_bypasses_expired_scheduler_metadata(api_harness: Any) -> None:
    api_harness.runtime.control.job_log_path = lambda *_args: None
    missing = api_harness.client.get("/api/log/123", headers=AUTH_HEADERS)
    assert missing.status_code == 404
    assert missing.json()["code"] == "JOB_LOG_PATH_UNAVAILABLE"
    restored = api_harness.client.get(
        "/api/log/123", params={"path": "/archive/123.out", "chunk_bytes": 131072},
        headers=AUTH_HEADERS,
    )
    assert restored.status_code == 200
    assert restored.json()["path"] == "/archive/123.out"
    assert restored.json()["content"].startswith("chunk:/archive/123.out:")


def test_file_metadata_mutation_upload_and_script_routes(api_harness: Any) -> None:
    client = api_harness.client
    root = str(api_harness.runtime.config.file_root)

    targets = client.get("/api/file-targets", headers=AUTH_HEADERS)
    targets_with_capacity = client.get(
        "/api/file-targets?include_capacity=true",
        headers=AUTH_HEADERS,
    )
    files = client.get(f"/api/files?path={root}&folder_sizes=1", headers=AUTH_HEADERS)
    info = client.get(f"/api/file-info?path={root}/alpha.txt", headers=AUTH_HEADERS)
    tree = client.get(f"/api/file-tree?path={root}&limit=17", headers=AUTH_HEADERS)
    content = client.get(f"/api/file-content?path={root}/alpha.txt", headers=AUTH_HEADERS)
    saved = client.post(
        "/api/file-save",
        headers=AUTH_HEADERS,
        json={"path": f"{root}/alpha.txt", "content": "updated"},
    )
    deleted = client.post(
        "/api/file-delete",
        headers=AUTH_HEADERS,
        json={"path": f"{root}/old.txt"},
    )
    renamed = client.post(
        "/api/file-rename",
        headers=AUTH_HEADERS,
        json={"path": f"{root}/alpha.txt", "new_name": "beta.txt"},
    )
    created = client.post(
        "/api/file-mkdir",
        headers=AUTH_HEADERS,
        json={"path": f"{root}/new-dir"},
    )
    transferred = client.post(
        "/api/file-transfer",
        headers=AUTH_HEADERS,
        json={
            "mode": "copy",
            "sources": [f"{root}/alpha.txt"],
            "destination": f"{root}/copies",
        },
    )
    disk = client.get("/api/disk-info", headers=AUTH_HEADERS, params={"path": root})
    uploaded = client.post(
        "/api/file-upload",
        headers=AUTH_HEADERS,
        params={"dest": root, "filename": "upload.bin", "overwrite": "1"},
        content=b"upload-body",
    )
    sbatch = client.post(
        "/api/sbatch",
        headers=AUTH_HEADERS,
        json={"path": f"{root}/job.sbatch"},
    )
    bash = client.post(
        "/api/bash",
        headers=AUTH_HEADERS,
        json={"path": f"{root}/script.sh"},
    )

    assert targets.status_code == 200
    assert targets_with_capacity.status_code == 200
    assert ("file-targets", {"include_capacity": True}) in api_harness.runtime.files.calls
    assert targets.json()["default_target"] == "backend"
    assert files.status_code == 200
    assert files.json()["directory_sizes_pending"] is True
    assert info.status_code == 200
    assert info.json()["name"] == "alpha.txt"
    assert tree.status_code == 200
    assert tree.json()["limit"] == 17
    assert content.status_code == 200
    assert content.json()["content"] == "hello"
    assert saved.status_code == 200
    assert saved.json() == {"status": "ok", "message": "File saved"}
    assert deleted.status_code == 200
    assert deleted.json()["status"] == "ok"
    assert renamed.status_code == 200
    assert renamed.json()["path"].endswith("/beta.txt")
    assert created.status_code == 200
    assert created.json()["status"] == "ok"
    assert transferred.status_code == 200
    assert transferred.json()["summary"] == {"completed": 1}
    assert disk.status_code == 200
    assert disk.json()["target"] == "backend"
    assert uploaded.status_code == 200
    assert uploaded.json() == {
        "status": "ok",
        "path": f"{root}/upload.bin",
        "size": len(b"upload-body"),
        "overwritten": True,
    }
    assert bytes(api_harness.files.uploaded) == b"upload-body"
    assert sbatch.status_code == 200
    assert sbatch.json()["operation"] == "sbatch"
    assert bash.status_code == 200
    assert bash.json()["operation"] == "bash"


def test_internal_manifest_and_trash_contract(api_harness: Any) -> None:
    client = api_harness.client
    manifest = client.get(
        "/internal/files/manifest",
        headers=AUTH_HEADERS,
        params={"target": "node:batch01", "path": "/share/data.bin"},
    )
    trashed = client.post(
        "/internal/files/trash",
        headers=AUTH_HEADERS,
        json={
            "target": "node:batch01",
            "path": "/share/data.bin",
            "trash_id": "a" * 32,
        },
    )
    restored = client.post(
        "/internal/files/restore",
        headers=AUTH_HEADERS,
        json={
            "target": "node:batch01",
            "original_path": "/share/data.bin",
            "trash_path": "/trash/" + "a" * 32,
        },
    )
    purged = client.post(
        "/internal/files/purge",
        headers=AUTH_HEADERS,
        json={
            "target": "node:batch01",
            "trash_path": "/trash/" + "a" * 32,
        },
    )

    assert manifest.status_code == 200
    assert manifest.json()["name"] == "data.bin"
    assert trashed.json()["trash_path"] == "/trash/" + "a" * 32
    assert restored.json()["status"] == "ok"
    assert purged.json()["status"] == "ok"
    assert ("manifest", "node:batch01") in api_harness.files.targets
    assert ("trash", "node:batch01") in api_harness.files.targets


def test_directory_sizes_accepts_repeated_path_query_values(api_harness: Any) -> None:
    root = str(api_harness.runtime.config.file_root)

    response = api_harness.client.get(
        "/api/directory-sizes",
        headers=AUTH_HEADERS,
        params=[("path", f"{root}/a"), ("path", f"{root}/b"), ("timeout", "9")],
    )

    assert response.status_code == 200
    assert response.json()["paths"] == [f"{root}/a", f"{root}/b"]
    assert response.json()["timeout"] == 9


def test_cached_directory_sizes_routes_to_cache_only_gateway(api_harness: Any) -> None:
    first = f"{api_harness.runtime.config.file_root}/a"
    target = "node:svc01"
    response = api_harness.client.get(
        "/api/directory-sizes/cached",
        headers=AUTH_HEADERS,
        params=[("path", first), ("path", f"{first}/b"), ("target", target), ("force", "1")],
    )

    assert response.status_code == 200
    assert response.json() == {
        "sizes": {first: 20},
        "states": {first: "cached"},
        "target": target,
    }
    assert ("cached-sizes", target) in api_harness.files.targets
    assert ("cached-sizes", {"paths": [first, f"{first}/b"]}) in api_harness.files.calls
    assert ("sizes", target) not in api_harness.files.targets


def test_file_routes_forward_the_selected_cluster_target(api_harness: Any) -> None:
    client = api_harness.client
    root = str(api_harness.runtime.config.file_root)
    target = "node:svc01"

    assert client.get(
        "/api/files",
        headers=AUTH_HEADERS,
        params={"path": root, "target": target, "force": 1},
    ).status_code == 200
    assert client.get(
        "/api/file-info",
        headers=AUTH_HEADERS,
        params={"path": f"{root}/a.txt", "target": target},
    ).status_code == 200
    assert client.get(
        "/api/file-content",
        headers=AUTH_HEADERS,
        params={"path": f"{root}/a.txt", "target": target},
    ).status_code == 200
    assert client.post(
        "/api/file-save",
        headers=AUTH_HEADERS,
        json={"path": f"{root}/a.txt", "content": "x", "target": target},
    ).status_code == 200
    assert client.get(
        "/api/directory-sizes",
        headers=AUTH_HEADERS,
        params={"path": root, "target": target},
    ).status_code == 200
    assert client.get(
        "/api/disk-info",
        headers=AUTH_HEADERS,
        params={"path": root, "target": target},
    ).status_code == 200
    assert client.post(
        "/api/file-transfer",
        headers=AUTH_HEADERS,
        json={
            "mode": "copy",
            "sources": [f"{root}/a.txt"],
            "destination": f"{root}/copy",
            "target": target,
        },
    ).status_code == 200

    assert set(api_harness.files.targets) >= {
        ("list", target),
        ("stat", target),
        ("read_text", target),
        ("save_text", target),
        ("sizes", target),
        ("disk", target),
        ("transfer", target),
    }


def test_binary_routes_stream_ranges_and_run_cleanup(api_harness: Any) -> None:
    client = api_harness.client

    download = client.get(
        "/api/file-download?path=/root/data.bin",
        headers={**AUTH_HEADERS, "Range": "bytes=2-5"},
    )
    preview = client.get(
        "/api/file-preview?path=/root/data.bin",
        headers=AUTH_HEADERS,
    )
    folder = client.get(
        "/api/folder-download?path=/root/results",
        headers=AUTH_HEADERS,
    )
    unsatisfiable = client.get(
        "/api/file-download?path=/root/data.bin",
        headers={**AUTH_HEADERS, "Range": "bytes=99-100"},
    )

    assert download.status_code == 206
    assert download.content == b"2345"
    assert download.headers["content-range"] == "bytes 2-5/10"
    assert download.headers["content-length"] == "4"
    assert download.headers["content-encoding"] == "identity"
    assert download.headers["accept-ranges"] == "bytes"
    assert "attachment" in download.headers["content-disposition"]
    assert preview.status_code == 200
    assert preview.content == b"0123456789"
    assert "inline" in preview.headers["content-disposition"]
    assert folder.status_code == 200
    assert folder.content == b"ZIP-DATA"
    assert folder.headers["content-type"].startswith("application/zip")
    assert unsatisfiable.status_code == 416
    assert unsatisfiable.headers["content-range"] == "bytes */10"
    assert all(source.cleaned for source in api_harness.files.sources)
    assert api_harness.files.sources[0].ranges == [(2, 5)]


def test_login_routes_preserve_progress_and_identity_safe_kill_inputs(
    api_harness: Any,
) -> None:
    client = api_harness.client

    targets = client.get("/api/login-node/targets", headers=AUTH_HEADERS)
    initial = client.get(
        "/api/login-node/progress/request-1",
        headers=AUTH_HEADERS,
    )
    info = client.get(
        "/api/login-node/info",
        headers=AUTH_HEADERS,
        params={
            "target": "node:svc01",
            "sort": "rss_kb",
            "limit": 7,
            "detail": 1,
            "exclude_root": 0,
            "request_id": "request-1",
        },
    )
    completed = client.get(
        "/api/login-node/progress/request-1",
        headers=AUTH_HEADERS,
    )
    valid_kill = client.post(
        "/api/login-node/kill",
        headers=AUTH_HEADERS,
        json={"pid": 4321, "start_ticks": 987654, "target_id": "node:svc01"},
    )
    calls_after_valid = list(api_harness.control.kill_calls)
    valid_force_kill = client.post(
        "/api/login-node/force-kill",
        headers=AUTH_HEADERS,
        json={"pid": 4321, "start_ticks": 987654, "target_id": "node:svc01"},
    )
    missing_identity = client.post(
        "/api/login-node/kill",
        headers=AUTH_HEADERS,
        json={"pid": 4321},
    )
    boolean_identity = client.post(
        "/api/login-node/kill",
        headers=AUTH_HEADERS,
        json={"pid": True, "start_ticks": 987654},
    )

    assert targets.status_code == 200
    assert targets.json()["targets"][1]["target"] == "node:svc01"
    assert initial.status_code == 200
    assert initial.json()["done"] is False
    assert info.status_code == 200
    assert info.json()["monitor_target"] == "node:svc01"
    assert api_harness.control.login_calls == [
        {
            "sort_by": "rss_kb",
            "limit": 7,
            "detailed_commands": True,
            "exclude_root": False,
            "target": "node:svc01",
        }
    ]
    assert completed.status_code == 200
    assert completed.json()["done"] is True
    assert completed.json()["percent"] == 100
    assert valid_kill.status_code == 200
    assert valid_kill.json()["success"] is True
    assert calls_after_valid == [(4321, 987654, "node:svc01", False)]
    assert valid_force_kill.status_code == 200
    assert api_harness.control.kill_calls[-1] == (4321, 987654, "node:svc01", True)
    assert missing_identity.status_code == 400
    assert boolean_identity.status_code == 400
    assert api_harness.control.kill_calls == [
        (4321, 987654, "node:svc01", False),
        (4321, 987654, "node:svc01", True),
    ]


def test_large_login_node_response_uses_legacy_gzip_settings(api_harness: Any) -> None:
    def verbose_login_info(_snapshot: object, **kwargs: Any) -> dict[str, Any]:
        return {
            "hostname": "mgmt",
            "monitor_target": kwargs["target"],
            "processes": [{"pid": 4321, "command": "x" * 4096}],
        }

    api_harness.control.login_info = verbose_login_info
    response = api_harness.client.get(
        "/api/login-node/info",
        headers={**AUTH_HEADERS, "Accept-Encoding": "gzip"},
        params={"target": "mgmt", "detail": 1, "exclude_root": 0},
    )

    assert response.status_code == 200
    assert response.headers["content-encoding"] == "gzip"
    assert len(response.json()["processes"][0]["command"]) == 4096
