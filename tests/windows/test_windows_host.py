from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import logging
import socket
import subprocess
from dataclasses import replace
from pathlib import Path, PurePosixPath
from threading import Event, Lock, Timer
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from slurm_dashboard.shared.protocol import (
    BatchEnvelope,
    Cursor,
    DurableAck,
    EventRecord,
    ReceivedAck,
)
from slurm_dashboard.windows_host.app import _agent_settings, create_app
from slurm_dashboard.windows_host.cache import ByteLRUCache
from slurm_dashboard.windows_host.client import (
    AgentIdentityError,
    AgentIdentityExpectation,
    BinarySaveResponse,
    ClusterHealth,
    HttpTunnelClusterClient,
    OfflineClusterClient,
    ProxyRequest,
    ProxyResponse,
)
from slurm_dashboard.windows_host.compatibility import LEGACY_ROUTES, RouteOwner
from slurm_dashboard.windows_host.config import RuntimeConfig, RuntimePaths
from slurm_dashboard.windows_host.credentials import CredentialRepository, HostCredentials
from slurm_dashboard.windows_host.events import PollingAgentEventSource, SnapshotBroadcaster
from slurm_dashboard.windows_host.history_projection import HistoryQueryTooLarge
from slurm_dashboard.windows_host.history_usage import HistoryUsageTooLarge
from slurm_dashboard.windows_host.local_files import LocalFileService
from slurm_dashboard.windows_host.markdown import LocalPdfRepository
from slurm_dashboard.windows_host.persistence import SegmentStore
from slurm_dashboard.windows_host.settings import LocalSettingsRepository
from slurm_dashboard.windows_host.supervisor import (
    AgentDiscovery,
    AgentJobConfig,
    AmbiguousAgentError,
    OpenSshLifecycleBackend,
    RuntimeSupervisor,
    TunnelConfig,
    parse_agent_discovery,
    select_available_loopback_port,
)
from slurm_dashboard.windows_host.sync import SyncState, SyncWorker


def make_config(tmp_path: Path) -> RuntimeConfig:
    asset_root = Path(__file__).parents[2] / "src" / "slurm_dashboard" / "windows_host" / "web"
    return RuntimeConfig(
        paths=RuntimePaths.for_data_root(tmp_path / "runtime", asset_root),
        cluster_name="v3 fidelity test",
        access_password="correct-password",
        session_secret="test-secret",
        cache_high_watermark_bytes=100,
        cache_low_watermark_bytes=60,
    )


def login(client: TestClient) -> None:
    response = client.post("/login", data={"password": "correct-password"}, follow_redirects=False)
    assert response.status_code == 303


def test_excessive_history_returns_explicit_error_and_host_remains_available(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = create_app(make_config(tmp_path))

    def too_large(*_args: object, **_kwargs: object) -> list[object]:
        raise HistoryQueryTooLarge("请缩短时间范围")

    with TestClient(app) as client:
        login(client)
        monkeypatch.setattr(app.state.host.history, "get_job_history", too_large)
        response = client.get("/api/history/job/42")
        assert response.status_code == 413
        assert response.json()["error"] == "请缩短时间范围"
        assert client.get("/api/health").status_code == 200


@pytest.mark.asyncio
async def test_history_cancel_keeps_concurrency_slot_until_sql_thread_finishes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = create_app(make_config(tmp_path))
    endpoint = next(route.endpoint for route in app.routes
                    if getattr(route, "path", "") == "/api/history/job/{job_id}")
    started: list[str] = []
    lock = Lock()
    two_started = Event()
    release = Event()

    def blocked_read(job_id: str, **_kwargs: object) -> list[object]:
        with lock:
            started.append(job_id)
            if len(started) == 2:
                two_started.set()
        assert release.wait(5)
        return []

    async def connected() -> bool:
        return False

    monkeypatch.setattr(app.state.host.history, "get_job_history", blocked_read)
    request = SimpleNamespace(is_disconnected=connected)
    watchdog = Timer(3, release.set)
    watchdog.start()
    tasks = [asyncio.create_task(endpoint(str(i), request, points=0, since=0))
             for i in range(3)]
    try:
        assert await asyncio.to_thread(two_started.wait, 4)
        tasks[0].cancel()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not release.is_set()
        assert len(started) == 2
        assert not tasks[0].done()
    finally:
        release.set()
        watchdog.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
    assert isinstance(results[0], asyncio.CancelledError)
    assert all(result.status_code == 200 for result in results[1:])


def test_factory_and_paths_are_import_pure(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    assert not config.paths.data_root.exists()
    app = create_app(config)
    assert app.title == "科研资源管理器"
    assert not config.paths.data_root.exists()


def test_runtime_directories_are_created_only_at_startup(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    app = create_app(config)
    assert not config.paths.log_dir.exists()
    with TestClient(app):
        assert config.paths.log_dir.is_dir()
        assert config.paths.cache_dir.is_dir()
        assert config.paths.application_log_file.exists()
        assert config.paths.audit_log_file.exists()


def test_legacy_login_index_and_static_surface(tmp_path: Path) -> None:
    with TestClient(create_app(make_config(tmp_path))) as client:
        login_page = client.get("/login")
        assert login_page.status_code == 200
        assert "访问验证" in login_page.text
        assert client.get("/", follow_redirects=False).status_code == 303
        login(client)
        index = client.get("/")
        assert index.status_code == 200
        assert "<title>v3 fidelity test</title>" in index.text
        assert 'class="brand-logo"' in index.text
        assert "/static/img/app-icon.png" in index.text
        assert client.get("/static/img/app-icon.png").status_code == 200
        assert client.get("/static/img/favicon.ico").status_code == 200
        asset = client.get("/static/css/style.css")
        assert asset.status_code == 200
        assert "navbar" in asset.text


def test_job_history_success_progress_auto_hides_with_animation(tmp_path: Path) -> None:
    with TestClient(create_app(make_config(tmp_path))) as client:
        login(client)
        script = client.get("/static/js/app.js")
        stylesheet = client.get("/static/css/style.css")
        assert script.status_code == stylesheet.status_code == 200
        assert 'if (phase === "complete" || phase === "empty")' in script.text
        assert "hideCompletedJobHistoryProgress(root)" in script.text
        assert 'root.classList.add("is-hiding")' in script.text
        assert 'root.classList.add("d-none")' in script.text
        assert ".job-history-load.is-hiding" in stylesheet.text
        assert "max-height 320ms ease" in stylesheet.text
        assert "opacity 220ms ease" in stylesheet.text


def test_frontend_interaction_refinements_are_bounded_and_lazy(tmp_path: Path) -> None:
    with TestClient(create_app(make_config(tmp_path))) as client:
        login(client)
        index = client.get("/")
        script = client.get("/static/js/app.js")
        stylesheet = client.get("/static/css/style.css")

    assert "文件管理" in index.text
    assert "任务监控" in index.text
    assert 'aria-keyshortcuts="Control+B Meta+B"' in index.text
    assert 'event.code === "KeyB"' in script.text
    assert "MARKDOWN_ZOOM_STORAGE_KEY" in script.text
    assert "restoreMarkdownPreviewZoom()" in script.text
    assert "bindJobLogInfiniteScroll()" in script.text
    assert "loadOlderJobLog()" in script.text
    assert "&chunk_bytes=131072&before=" in script.text
    assert "setTimeout(function() {" in script.text
    assert "}, 1000);" in script.text
    assert ".login-poll-progress.is-hiding" in stylesheet.text
    assert ".task-monitor-result.is-refreshing" in stylesheet.text


def test_file_operation_center_bypasses_http_cache(tmp_path: Path) -> None:
    with TestClient(create_app(make_config(tmp_path))) as client:
        login(client)
        index = client.get("/")
        script = client.get("/static/js/app.js")

        assert "/static/css/style.css?v=67" in index.text
        assert "/static/js/app.js?v=121" in index.text
        assert 'id="refreshFileTargets"' in index.text
    assert "/static/js/markdown_preview.js?v=7" in index.text
    assert 'options = Object.assign({cache:"no-store"}, options || {});' in script.text
    assert "return fetch(url, options)" in script.text
    assert "function canControlLegacyStaleOwnedJob(job)" in script.text
    assert "function canForceKillLegacyMgmtProcess(process)" in script.text


def test_local_settings_and_bookmarks(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    with TestClient(create_app(config)) as client:
        login(client)
        updated = client.post(
            "/api/settings",
            json={"refreshIntervalSec": 15, "showJobCurves": True},
        )
        assert updated.status_code == 200
        assert updated.json()["settings"]["refreshIntervalSec"] == 15
        bookmarks = client.post(
            "/api/bookmarks",
            json={"bookmarks": [{"target": "backend", "path": "/home/user", "type": "dir"}]},
        )
        assert bookmarks.status_code == 200
        assert bookmarks.json()["bookmarks"][0]["path"] == "/home/user"
    saved = LocalSettingsRepository(config.paths.settings_file).load()
    assert saved["refreshIntervalSec"] == 15
    assert saved["bookmarks"][0]["target"] == "backend"


def test_task_monitor_sort_and_limit_are_host_persisted(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    with TestClient(create_app(config)) as client:
        login(client)
        initial = client.get("/api/settings").json()
        assert initial["loginNodeProcessSort"] == "cpu_pct"
        assert initial["loginNodeProcessLimit"] == 50

        updated = client.post(
            "/api/settings",
            json={"loginNodeProcessSort": "rss_kb", "loginNodeProcessLimit": 200},
        )
        assert updated.status_code == 200
        assert updated.json()["settings"]["loginNodeProcessSort"] == "rss_kb"
        assert updated.json()["settings"]["loginNodeProcessLimit"] == 200

    saved = LocalSettingsRepository(config.paths.settings_file).load()
    assert saved["loginNodeProcessSort"] == "rss_kb"
    assert saved["loginNodeProcessLimit"] == 200


def test_host_only_task_monitor_preferences_are_not_sent_to_agent() -> None:
    settings = {
        "refreshIntervalSec": 15,
        "loginNodeProcessSort": "elapsed",
        "loginNodeProcessLimit": 100,
        "jobAutoCollapseThreshold": 5,
        "jobAutoCollapseExemptUsers": ["alex"],
    }

    assert _agent_settings(settings) == {"refreshIntervalSec": 15}


def test_job_folding_settings_defaults_persistence_and_validation(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    with TestClient(create_app(config)) as client:
        login(client)
        initial = client.get("/api/settings").json()
        assert initial["jobAutoCollapseThreshold"] == 5
        assert initial["jobAutoCollapseExemptUsers"] == []
        updated = client.post("/api/settings", json={
            "jobAutoCollapseThreshold": 12,
            "jobAutoCollapseExemptUsers": ["alex", "someone"],
        })
        assert updated.status_code == 200
        for invalid in (0, -1, 10001, 2.5, True):
            assert client.post("/api/settings", json={
                "jobAutoCollapseThreshold": invalid,
            }).status_code == 422
        assert client.post("/api/settings", json={
            "jobAutoCollapseExemptUsers": [123],
        }).status_code == 422
    saved = LocalSettingsRepository(config.paths.settings_file).load()
    assert saved["jobAutoCollapseThreshold"] == 12
    assert saved["jobAutoCollapseExemptUsers"] == ["alex", "someone"]
    with TestClient(create_app(config)) as client:
        login(client)
        assert client.post("/api/settings", json={
            "jobAutoCollapseExemptUsers": [],
        }).status_code == 200
        assert client.get("/api/settings").json()["jobAutoCollapseExemptUsers"] == []


def test_history_routes_replay_and_query_the_windows_durable_store(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    event = EventRecord(
        cursor=Cursor("dataset", "epoch-1", 1),
        kind="data",
        name="cluster_snapshot",
        occurred_at_ns=10_000_000_000,
        payload={
            "format": "cluster-history-sample-v1",
            "snapshot": {
                "timestamp": 10,
                "nodes": [],
                "jobs": [{"job_id": "42", "user": "alex", "state": "RUNNING"}],
            },
            "history": {
                "nodes": {"svc01": {"t": 10, "cpu": 25}},
                "jobs": {"42": {"t": 10, "cpu": 50, "mem": 8, "num_cpus": 4}},
            },
        },
    )
    with SegmentStore(config.paths.history_dir) as store:
        store.ingest(BatchEnvelope.from_records([event], producer_instance_id="agent").to_wire())

    with TestClient(create_app(config)) as client:
        login(client)
        client.post("/api/settings", json={"historyTrackUsers": "alex"})
        assert client.get("/api/history/node/svc01?points=1").json()["data"][0]["cpu"] == 25
        assert client.get("/api/history/job/42").json()["data"][0]["mem"] == 8
        grouped = client.get("/api/history/job/120100_%5B497-599%2532%5D")
        assert grouped.status_code == 200
        assert grouped.json()["data"] == []
        manifest = client.get("/api/history/job/42/manifest?since=0").json()
        assert manifest["total_points"] == 1
        assert manifest["first_timestamp"] == 10
        assert manifest["unavailable_reason"] is None
        batch = client.post(
            "/api/history/batch",
            json={"node": "svc01", "job_ids": ["42"], "points": 10, "since": 0},
        ).json()
        assert batch["node"]["data"][0]["t"] == 10
        assert batch["jobs"][0]["data"][0]["cpu"] == 50
        history_jobs = client.get("/api/history-jobs?limit=100").json()
        assert history_jobs["jobs"][0]["job_id"] == "42"


def test_usage_history_route_is_local_authenticated_and_bounded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = create_app(make_config(tmp_path))
    path = "/api/history/usage"
    query = {"start": "2026-11-30", "end": "2026-12-01", "granularity": "month"}
    with TestClient(app) as client:
        assert client.get(path, params=query).status_code == 401
        login(client)
        app.state.host.history.import_legacy([], {"42": {"job": {
            "user": "former", "state": "COMPLETED", "num_cpus": 4,
            "start_time": "2026-11-30T23:30:00+08:00", "time_used": "1:00:00",
        }}})
        assert client.post("/api/settings", json={"historyTrackUsers": "alex"}).status_code == 200
        response = client.get(path, params=query)
        assert response.status_code == 200
        assert response.json()["users"] == [{
            "user": "former", "core_hours": 4,
            "bins": {"2026-11-30": 2, "2026-12-01": 2},
        }]
        all_query = {"all_history": "true", "granularity": "month"}
        assert client.get(path, params=all_query).json() == response.json()
        assert client.get(path, params={**all_query, "granularity": "year"}).status_code == 422
        for invalid in (
            {"start": "2026-02-30"}, {"start": "20261130"}, {"start": "2026-12-02"},
            {"start": "2016-01-01"}, {"granularity": "year"},
        ):
            response = client.get(path, params={**query, **invalid})
            assert response.status_code == 422
            assert response.json()["error"]

        def too_large(_period: object) -> None:
            raise HistoryUsageTooLarge("请缩短范围")

        monkeypatch.setattr(app.state.host.history, "archived_usage_payload", too_large)
        response = client.get(path, params=query)
        assert response.status_code == 413
        assert response.json()["error"] == "请缩短范围"


def test_archived_job_log_uses_the_local_indexed_path(tmp_path: Path) -> None:
    config = replace(make_config(tmp_path), agent_enabled=True)
    event = EventRecord(
        cursor=Cursor("dataset", "epoch-1", 1),
        kind="data",
        name="cluster_snapshot",
        occurred_at_ns=20_000_000_000,
        payload={
            "format": "cluster-history-sample-v1",
            "snapshot": {
                "timestamp": 20,
                "nodes": [],
                "jobs": [
                    {
                        "job_id": "42",
                        "user": "alex",
                        "state": "COMPLETED",
                        "end_timestamp": 20,
                        "stdout_path": "/archive/42.out",
                        "stderr_path": "/archive/42.err",
                    }
                ],
            },
            "history": {"nodes": {}, "jobs": {}},
        },
    )
    with SegmentStore(config.paths.history_dir) as store:
        store.ingest(BatchEnvelope.from_records([event], producer_instance_id="agent").to_wire())

    class ArchivedLogClient:
        def __init__(self) -> None:
            self.requests: list[ProxyRequest] = []

        async def snapshot(self) -> dict[str, object]:
            return {"nodes": [], "jobs": []}

        async def stream_request(self, request: ProxyRequest) -> ProxyResponse:
            self.requests.append(request)
            payload = json.dumps(
                {"job_id": "42", "log_type": "stdout", "content": "archived log"}
            ).encode()

            async def body():
                yield payload

            async def close() -> None:
                return None

            return ProxyResponse(
                200,
                (("content-type", "application/json"),),
                body(),
                close,
            )

    agent = ArchivedLogClient()
    with TestClient(create_app(config, cluster_client=agent)) as client:
        login(client)
        response = client.get("/api/log/42?log_type=stdout&lines=500&before=200&chunk_bytes=131072")
        indexed_query = agent.requests[-1].query
        override = client.get("/api/log/42", params={
            "path": "/custom/log file.out", "log_type": "stderr", "after": 100,
            "chunk_bytes": 131072,
        })
        assert override.status_code == 200
        assert dict(agent.requests[-1].query)["path"] == "/custom/log file.out"
        assert dict(agent.requests[-1].query)["after"] == "100"
        invalid = client.get("/api/log/42", params={"path": "relative.out"})
        assert invalid.status_code == 422

    assert response.status_code == 200
    assert response.json()["content"] == "archived log"
    assert indexed_query == (
        ("log_type", "stdout"),
        ("lines", "500"),
        ("before", "200"),
        ("chunk_bytes", "131072"),
        ("path", "/archive/42.out"),
    )


def test_true_byte_weighted_lru_evicts_to_low_watermark() -> None:
    cache: ByteLRUCache[str, str] = ByteLRUCache(high_watermark_bytes=100, low_watermark_bytes=60)
    assert cache.put("a", "A", weight_bytes=40)
    assert cache.put("b", "B", weight_bytes=40)
    assert cache.get("a") == "A"  # b is now the LRU entry
    assert cache.put("c", "C", weight_bytes=30)
    assert cache.get("b") is None
    assert cache.get("a") is None
    assert cache.get("c") == "C"
    assert cache.stats().bytes == 30
    assert cache.put("oversize", "X", weight_bytes=101) is False
    assert cache.get("oversize") is None


def test_offline_state_and_typed_client_seam(tmp_path: Path) -> None:
    class RecordingClient:
        def __init__(self) -> None:
            self.snapshot_calls = 0

        async def health(self) -> ClusterHealth:
            return ClusterHealth(state="ready", detail="tunnel connected")

        async def status(self) -> dict[str, str]:
            return {"state": "ready"}

        async def snapshot(self) -> dict[str, object]:
            self.snapshot_calls += 1
            return {"nodes": {}, "jobs": {}}

        async def stream_request(self, request: ProxyRequest) -> ProxyResponse:
            async def body():
                yield b"{}"

            async def close() -> None:
                return None

            return ProxyResponse(200, (("content-type", "application/json"),), body(), close)

    offline_app = create_app(make_config(tmp_path), cluster_client=OfflineClusterClient())
    with TestClient(offline_app) as client:
        login(client)
        assert client.get("/api/health").json()["cluster_state"] == "offline"
        assert client.get("/api/health").json()["product"] == "slurm-dashboard-local"
        assert client.get("/api/snapshot").json() == {
            "error": "No data yet",
            "_host_connection": {"sync_state": "offline", "event_source": False},
        }
    typed_config = make_config(tmp_path / "typed")
    typed_config = RuntimeConfig(
        paths=typed_config.paths,
        access_password=typed_config.access_password,
        session_secret=typed_config.session_secret,
        agent_enabled=True,
    )
    recording_client = RecordingClient()
    typed_app = create_app(typed_config, cluster_client=recording_client)
    with TestClient(typed_app) as client:
        login(client)
        assert client.get("/api/health").json()["cluster_state"] == "ready"
        assert client.get("/api/snapshot").json() == {"nodes": {}, "jobs": {}}
        assert client.get("/api/snapshot").json() == {"nodes": {}, "jobs": {}}
        assert recording_client.snapshot_calls == 1


def test_all_frozen_legacy_routes_are_registered(tmp_path: Path) -> None:
    expected_file = Path(__file__).parents[2] / "docs" / "baseline" / "legacy-api-routes.json"
    baseline = json.loads(expected_file.read_text(encoding="utf-8"))
    expected = {(item["method"], item["path"]) for item in baseline["routes"]}
    app = create_app(make_config(tmp_path))
    actual: set[tuple[str, str]] = set()
    for route in app.router.routes:
        path = getattr(route, "path", None)
        methods = getattr(route, "methods", None)
        if path == "/ws":
            actual.add(("WS", path))
        elif isinstance(path, str) and methods:
            actual.update((method, path) for method in methods)
    assert expected <= actual


def test_proxy_download_and_upload_are_streamed(tmp_path: Path) -> None:
    class StreamingClient:
        def __init__(self) -> None:
            self.requests: list[ProxyRequest] = []

        async def health(self) -> ClusterHealth:
            return ClusterHealth("ready")

        async def status(self) -> dict[str, str]:
            return {"state": "ready"}

        async def snapshot(self) -> dict[str, object]:
            return {"nodes": {}, "jobs": {}}

        async def stream_request(self, request: ProxyRequest) -> ProxyResponse:
            self.requests.append(request)
            assert inspect.isasyncgen(request.body)

            async def body():
                yield b"first-"
                yield b"second"

            async def close() -> None:
                return None

            return ProxyResponse(
                206,
                (("content-type", "application/octet-stream"), ("content-range", "bytes 0-11/12")),
                body(),
                close,
            )

    agent = StreamingClient()
    streaming_config = make_config(tmp_path)
    streaming_config = RuntimeConfig(
        paths=streaming_config.paths,
        access_password=streaming_config.access_password,
        session_secret=streaming_config.session_secret,
        agent_enabled=True,
    )
    with TestClient(create_app(streaming_config, cluster_client=agent)) as client:
        login(client)
        response = client.get(
            "/api/file-download?path=/remote/big.bin",
            headers={"Range": "bytes=0-11"},
        )
        assert response.status_code == 206
        assert response.content == b"first-second"
        assert response.headers["content-range"] == "bytes 0-11/12"
        assert agent.requests[-1].headers
        assert ("range", "bytes=0-11") in agent.requests[-1].headers
        upload = client.post("/api/file-upload", content=b"not-buffered-by-host")
        assert upload.status_code == 206
        assert agent.requests[-1].path == "/api/file-upload"


def test_file_metadata_routes_stream_without_a_stale_host_cache(
    tmp_path: Path,
) -> None:
    class FileClient:
        def __init__(self) -> None:
            self.list_calls = 0
            self.tree_calls = 0
            self.mutation_calls = 0

        async def health(self) -> ClusterHealth:
            return ClusterHealth("ready")

        async def status(self) -> dict[str, str]:
            return {"state": "ready"}

        async def snapshot(self) -> dict[str, object]:
            return {"nodes": [], "jobs": []}

        async def file_cache_stats(self) -> dict[str, object]:
            return {"state": "ready", "cache": {"entries": 3, "bytes": 120}}

        async def clear_file_cache(self) -> dict[str, object]:
            return {"status": "ok", "entries": 3}

        async def stream_request(self, request: ProxyRequest) -> ProxyResponse:
            if request.path == "/api/files":
                self.list_calls += 1
                payload = {"path": "/shared", "call": self.list_calls, "entries": []}
            elif request.path == "/api/file-tree":
                self.tree_calls += 1
                payload = {"path": "/shared", "call": self.tree_calls, "entries": []}
            else:
                self.mutation_calls += 1
                payload = {"status": "ok"}
            encoded = json.dumps(payload).encode("utf-8")

            async def body():
                yield encoded[:3]
                yield encoded[3:]

            async def close() -> None:
                return None

            return ProxyResponse(
                200,
                (("content-type", "application/json"),),
                body(),
                close,
            )

    agent = FileClient()
    config = replace(
        make_config(tmp_path),
        agent_enabled=True,
        cache_high_watermark_bytes=1024 * 1024,
        cache_low_watermark_bytes=512 * 1024,
    )
    with TestClient(create_app(config, cluster_client=agent)) as client:
        login(client)
        first = client.get("/api/files?path=/shared&target=mgmt&_bench=first")
        second = client.get("/api/files?path=/shared&target=mgmt&_bench=second")
        assert first.json()["call"] == 1
        assert second.json()["call"] == 2
        assert agent.list_calls == 2

        tree_first = client.get("/api/file-tree?path=/shared&target=mgmt")
        tree_second = client.get("/api/file-tree?path=/shared&target=mgmt")
        assert tree_first.json()["call"] == 1
        assert tree_second.json()["call"] == 2
        assert agent.tree_calls == 2
        assert client.get("/api/cache/stats").json()["file_metadata"] == {
            "entries": 3,
            "bytes": 120,
            "state": "ready",
        }
        cache_stats = client.get("/api/cache/stats").json()
        assert cache_stats["disk_size_mb"] >= 0
        assert cache_stats["batch_files"] == cache_stats["history"]["chunk_count"]
        assert cache_stats["total_points"] == (
            cache_stats["history"]["node_points"] + cache_stats["history"]["job_points"]
        )
        assert cache_stats["pending_points"] == cache_stats["history"]["hot_points"]
        assert client.post("/api/cache/clear").json()["file_metadata_entries"] == 3


def test_supervisor_is_fail_closed_and_never_launches_multiple_tunnels(tmp_path: Path) -> None:
    assert parse_agent_discovery(
        "17|local-agent|profile-a|RUNNING|batch01",
        job_name="local-agent",
        profile="profile-a",
    )
    selected = parse_agent_discovery(
        "18|local-agent|profile-a|PENDING|\n17|local-agent|profile-a|RUNNING|batch01",
        job_name="local-agent",
        profile="profile-a",
    )
    assert selected is not None and selected.job_id == "17"
    pending = parse_agent_discovery(
        "18|local-agent|profile-a|PENDING||Nodes required for job are DOWN|0:00|9-23:50:00",
        job_name="local-agent",
        profile="profile-a",
    )
    assert pending is not None
    assert pending.reason == "Nodes required for job are DOWN"
    assert pending.elapsed_seconds == 0
    assert pending.remaining_seconds == 9 * 86_400 + 23 * 3_600 + 50 * 60
    completing = parse_agent_discovery(
        "19|local-agent|profile-a|COMPLETING|batch01|Completing|1:02|0:00",
        job_name="local-agent",
        profile="profile-a",
    )
    assert completing is not None
    assert completing.state == "COMPLETING"
    assert completing.node == "batch01"
    try:
        parse_agent_discovery(
            "17|local-agent|profile-a|RUNNING|batch01\n18|local-agent|profile-a|RUNNING|batch02",
            job_name="local-agent",
            profile="profile-a",
        )
    except AmbiguousAgentError:
        pass
    else:
        raise AssertionError("multiple matching agents must fail closed")
    with pytest.raises(AmbiguousAgentError, match="exact submission token"):
        parse_agent_discovery(
            "17|local-agent|profile-a@submit-1|RUNNING|batch01\n"
            "18|local-agent|profile-a@submit-1|PENDING|",
            job_name="local-agent",
            profile="profile-a",
            submission_token="submit-1",
        )

    class Process:
        stopped = False

        def poll(self) -> int | None:
            return 0 if self.stopped else None

        def terminate(self) -> None:
            self.stopped = True

    class Factory:
        def __init__(self) -> None:
            self.commands: list[tuple[str, ...]] = []

        def launch(self, command: tuple[str, ...]) -> Process:
            self.commands.append(command)
            return Process()

    factory = Factory()
    tunnel = TunnelConfig(
        ssh_executable=Path(r"C:\Windows\System32\OpenSSH\ssh.exe"),
        ssh_host="mgmt",
        ssh_user="user",
        local_port=18765,
        remote_port=8765,
    )
    supervisor = RuntimeSupervisor(tunnel, factory)
    assert supervisor.ensure_tunnel()
    assert supervisor.ensure_tunnel()
    assert len(factory.commands) == 1
    command = factory.commands[0]
    assert "BatchMode=yes" in command and "ExitOnForwardFailure=yes" in command
    assert "127.0.0.1:18765:127.0.0.1:8765" in command
    assert supervisor.active_processes == 1
    job_command = AgentJobConfig(
        namespace="slurm-dashboard-local",
        job_name="local-agent",
        profile="profile-a",
        release_dir=PurePosixPath("/var/tmp/1001/slurm-dashboard-local/releases/release"),
        state_dir=PurePosixPath("/var/tmp/1001/slurm-dashboard-local/state"),
        launcher_script=PurePosixPath(
            "/var/tmp/1001/slurm-dashboard-local/releases/release/bin/slurm-dashboard-agent"
        ),
    ).sbatch_command()
    assert "--job-name=local-agent" in job_command
    joined_job = " ".join(job_command)
    assert "--partition=servicelow" in job_command
    assert "--mem=64G" in job_command
    assert "--runtime-root /var/tmp/1001/slurm-dashboard-local/state" in joined_job
    assert "--dataset-id dataset" in joined_job
    assert "--release-token-file /var/tmp/1001/slurm-dashboard-local/state/release-token" in (
        joined_job
    )
    assert "while [ ! -f" in joined_job


def test_broadcaster_merges_snapshot_and_local_sync_state() -> None:
    async def exercise() -> dict[str, object]:
        broadcaster = SnapshotBroadcaster()
        await broadcaster.publish(
            {
                "snapshot": {"nodes": {"batch01": {}}, "jobs": {"17": {}}},
                "sync_state": "caught_up",
            }
        )
        await broadcaster.publish({"sync_state": "degraded"})
        return broadcaster.current()

    merged = asyncio.run(exercise())
    assert merged["nodes"] == {"batch01": {}}
    assert merged["jobs"] == {"17": {}}
    assert merged["_host_connection"] == {
        "sync_state": "degraded",
        "websocket_clients": 0,
        "event_source": False,
    }


def test_slow_websocket_client_does_not_block_other_clients() -> None:
    class SlowWebSocket:
        def __init__(self) -> None:
            self.started = asyncio.Event()
            self.release = asyncio.Event()
            self.messages: list[dict[str, object]] = []

        async def send_json(self, message: dict[str, object]) -> None:
            self.started.set()
            await self.release.wait()
            self.messages.append(message)

    class FastWebSocket:
        def __init__(self) -> None:
            self.messages: list[dict[str, object]] = []

        async def send_json(self, message: dict[str, object]) -> None:
            self.messages.append(message)

    async def exercise() -> None:
        broadcaster = SnapshotBroadcaster()
        slow = SlowWebSocket()
        fast = FastWebSocket()
        await broadcaster.attach(slow)  # type: ignore[arg-type]
        await broadcaster.attach(fast)  # type: ignore[arg-type]
        slow_task = broadcaster._clients[slow].task  # type: ignore[index]
        fast_task = broadcaster._clients[fast].task  # type: ignore[index]
        await asyncio.wait_for(slow.started.wait(), timeout=1)

        await asyncio.wait_for(
            broadcaster.publish({"snapshot": {"generation": 1}}),
            timeout=0.1,
        )
        for _ in range(100):
            if any(message.get("generation") == 1 for message in fast.messages):
                break
            await asyncio.sleep(0.001)

        assert any(message.get("generation") == 1 for message in fast.messages)
        slow.release.set()
        for _ in range(100):
            if any(message.get("generation") == 1 for message in slow.messages):
                break
            await asyncio.sleep(0.001)
        assert any(message.get("generation") == 1 for message in slow.messages)
        broadcaster.detach(slow)  # type: ignore[arg-type]
        broadcaster.detach(fast)  # type: ignore[arg-type]
        await asyncio.sleep(0)
        assert slow_task is not None and slow_task.done()
        assert fast_task is not None and fast_task.done()

    asyncio.run(exercise())


def test_failed_websocket_sender_is_detached() -> None:
    class FailedWebSocket:
        async def send_json(self, message: dict[str, object]) -> None:
            del message
            raise ConnectionError("client disconnected")

    async def exercise() -> None:
        broadcaster = SnapshotBroadcaster()
        websocket = FailedWebSocket()
        await broadcaster.attach(websocket)  # type: ignore[arg-type]
        for _ in range(100):
            if broadcaster.client_count == 0:
                break
            await asyncio.sleep(0.001)
        assert broadcaster.client_count == 0

    asyncio.run(exercise())


def test_server_controls_drive_the_agent_and_suspend_automatic_restart(tmp_path: Path) -> None:
    calls: list[str] = []

    class Agent:
        async def ensure_identity(self) -> None:
            return None

        async def health(self) -> ClusterHealth:
            return ClusterHealth("ready")

        async def status(self) -> dict[str, str]:
            calls.append("status")
            return {"state": "ready"}

        async def snapshot(self) -> dict[str, object]:
            return {"nodes": [], "jobs": []}

        async def set_sampling(self, *, paused: bool) -> dict[str, str]:
            calls.append("pause" if paused else "resume")
            return {"status": "paused" if paused else "running"}

        async def shutdown_agent(self) -> dict[str, str]:
            calls.append("shutdown")
            return {"status": "shutting_down"}

        async def next_batch(self) -> None:
            return None

        async def ack_received(self, _received: object) -> None:
            return None

        async def ack_durable(self, _durable: object) -> None:
            return None

    class Supervisor:
        async def start(self) -> None:
            calls.append("supervisor-start")

        async def stop(self) -> None:
            calls.append("supervisor-stop")

    config = replace(
        make_config(tmp_path),
        agent_enabled=True,
        supervisor_enabled=True,
    )
    with TestClient(
        create_app(
            config,
            cluster_client=Agent(),
            runtime_supervisor=Supervisor(),
        )
    ) as client:
        login(client)
        assert client.post("/api/server/pause").json() == {"status": "paused"}
        assert client.get("/api/server/status").json()["paused"] is True
        assert client.get("/api/server/status").json()["paused"] is True
        assert client.post("/api/server/resume").json() == {"status": "running"}
        assert client.post("/api/server/stop").json() == {"status": "shutting_down"}

    assert calls[:6] == [
        "supervisor-start",
        "pause",
        "status",
        "resume",
        "shutdown",
        "supervisor-stop",
    ]


def test_first_run_credentials_are_persisted_without_hard_coded_defaults(tmp_path: Path) -> None:
    path = tmp_path / "credentials.json"
    repository = CredentialRepository(path)
    assert repository.load() is None
    created = repository.load_or_create(access_password=None, session_secret=None)
    restarted = CredentialRepository(path).load()
    assert restarted == created
    assert created.access_password != "change-me"
    assert len(created.session_secret) >= 32


def test_sync_worker_emits_received_before_persist_and_durable_after() -> None:
    batch = BatchEnvelope.from_records(
        [
            EventRecord.audit(
                Cursor("dataset", "epoch-1", 1),
                "sample",
                {},
                occurred_at_ns=1,
            )
        ],
        producer_instance_id="agent",
    )
    received = ReceivedAck(batch.last_cursor, batch.payload_sha256)
    durable = DurableAck(batch.last_cursor, batch.payload_sha256)

    class Store:
        def __init__(self) -> None:
            self.calls: list[str] = []

        def open(self) -> None:
            self.calls.append("open")

        def close(self) -> None:
            self.calls.append("close")

        def receive(self, wire: bytes) -> SimpleNamespace:
            assert wire == batch.to_wire()
            self.calls.append("receive:batch")
            return SimpleNamespace(ack=received, batch=batch, wire_bytes=len(wire))

        def make_durable(self, received_batch: SimpleNamespace) -> SimpleNamespace:
            assert received_batch.ack is received
            self.calls.append("make_durable")
            return SimpleNamespace(ack=durable)

        def durable_cursor(self, _dataset_id: str) -> None:
            return None

        def latest_gap(self, _dataset_id: str) -> None:
            return None

    class Agent:
        def __init__(self) -> None:
            self.acks: list[tuple[str, object]] = []

        async def backlog(self) -> dict[str, object]:
            return {
                "dataset_id": "dataset",
                "stream_epoch": "epoch-1",
                "pending_batches": 1,
                "pending_records": 1,
                "pending_bytes": len(batch.to_wire()),
                "first_sequence": 1,
                "last_sequence": 1,
                "first_occurred_at_ns": 1,
                "last_occurred_at_ns": 1,
                "tail_batch_sha256": batch.payload_sha256,
                "node_local_free_bytes": 1,
                "node_local_protected": True,
            }

        async def next_batch(self, *, after_sequence: int | None = None) -> bytes | None:
            del after_sequence
            return batch.to_wire()

        async def ack_received(self, received_ack: object) -> None:
            self.acks.append(("received", received_ack))

        async def ack_durable(self, durable_ack: object) -> None:
            self.acks.append(("durable", durable_ack))

    async def exercise() -> tuple[Store, Agent, SyncWorker]:
        store = Store()
        agent = Agent()

        async def on_state(_: SyncState) -> None:
            return None

        worker = SyncWorker(
            store=store,
            adapter=agent,
            enabled=True,
            on_state=on_state,
            flush_records=1,
        )
        await asyncio.to_thread(store.open)
        assert await worker.run_once()
        await worker.stop()
        return store, agent, worker

    store, agent, worker = asyncio.run(exercise())
    assert store.calls == ["open", "receive:batch", "make_durable", "close"]
    assert agent.acks == [("received", received), ("durable", durable)]
    assert worker.state is SyncState.OFFLINE


def test_disabled_host_makes_no_remote_calls_and_pdf_uses_injected_renderer(tmp_path: Path) -> None:
    calls: list[str] = []

    class OfflineProofClient:
        async def health(self):
            calls.append("health")
            raise AssertionError("disabled host must not call remote health")

        async def status(self):
            calls.append("status")
            raise AssertionError("disabled host must not call remote status")

        async def snapshot(self):
            calls.append("snapshot")
            raise AssertionError("disabled host must not call remote snapshot")

        async def stream_request(self, request):
            calls.append(f"stream:{request.path}")
            raise AssertionError("disabled host must not proxy")

        async def next_batch(self):
            calls.append("next_batch")
            raise AssertionError("disabled host must not sync")

        async def acknowledge(self, received, durable):
            calls.append("ack")
            raise AssertionError("disabled host must not acknowledge")

    class Store:
        def open(self) -> None:
            return None

        def close(self) -> None:
            return None

    async def render(_: str) -> bytes:
        return b"%PDF-test"

    config = make_config(tmp_path)
    config = RuntimeConfig(
        paths=config.paths,
        cluster_name=config.cluster_name,
        access_password=config.access_password,
        session_secret=config.session_secret,
        agent_enabled=False,
        sync_enabled=False,
    )
    app = create_app(
        config,
        cluster_client=OfflineProofClient(),
        pdf_renderer=render,
        sync_store=Store(),
    )
    with TestClient(app) as client:
        login(client)
        assert client.get("/api/server/status").json()["collector_loop"]["state"] == "offline"
        assert client.get("/api/files").status_code == 503
        exported = client.post(
            "/api/markdown-export",
            json={"path": "/remote/note.md", "target": "backend", "content": "# Title"},
        )
        assert exported.status_code == 200
        assert exported.json()["path"] == "/remote/note.pdf"
        assert exported.json()["size"] == len(b"%PDF-test")
    assert calls == []


def test_supervisor_lifecycle_is_opt_in(tmp_path: Path) -> None:
    class Store:
        def open(self) -> None:
            return None

        def close(self) -> None:
            return None

    class Supervisor:
        def __init__(self) -> None:
            self.events: list[str] = []

        def start(self) -> bool:
            self.events.append("start")
            return True

        def stop(self) -> None:
            self.events.append("stop")

    config = make_config(tmp_path)
    enabled = RuntimeConfig(
        paths=config.paths,
        access_password=config.access_password,
        session_secret=config.session_secret,
        supervisor_enabled=True,
    )
    supervisor = Supervisor()
    with TestClient(create_app(enabled, sync_store=Store(), runtime_supervisor=supervisor)):
        assert supervisor.events == ["start"]
    assert supervisor.events == ["start", "stop"]


def test_app_first_run_credentials_survive_restart(tmp_path: Path) -> None:
    class Store:
        def open(self) -> None:
            return None

        def close(self) -> None:
            return None

    asset_root = Path(__file__).parents[2] / "src" / "slurm_dashboard" / "windows_host" / "web"
    config = RuntimeConfig(paths=RuntimePaths.for_data_root(tmp_path / "runtime", asset_root))
    with TestClient(create_app(config, sync_store=Store())):
        credentials = CredentialRepository(config.paths.credentials_file).load()
    assert credentials is not None
    restarted = create_app(config, sync_store=Store())
    with TestClient(restarted) as client:
        response = client.post(
            "/login",
            data={"password": credentials.access_password},
            follow_redirects=False,
        )
        assert response.status_code == 303


def test_fixed_supervisor_uses_mgmt_only_for_servicelow_forwarding() -> None:
    class Process:
        def poll(self) -> None:
            return None

        def terminate(self) -> None:
            return None

    class Factory:
        def __init__(self) -> None:
            self.command: tuple[str, ...] | None = None

        def launch(self, command: tuple[str, ...]) -> Process:
            self.command = command
            return Process()

    factory = Factory()
    tunnel = TunnelConfig(
        ssh_executable=Path(r"C:\Windows\System32\OpenSSH\ssh.exe"),
        ssh_host="mgmt",
        ssh_user="user",
        local_port=28765,
        remote_port=28765,
        remote_host="svc01",
    )
    supervisor = RuntimeSupervisor(tunnel, factory)
    assert supervisor.ensure_tunnel()
    assert factory.command is not None
    assert "127.0.0.1:28765:svc01:28765" in factory.command
    assert "squeue" not in factory.command


def test_private_tunnel_port_falls_back_when_preferred_port_is_occupied() -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as occupied:
        occupied.bind(("127.0.0.1", 0))
        occupied.listen()
        preferred_port = int(occupied.getsockname()[1])

        selected_port = select_available_loopback_port(preferred_port)

    assert selected_port != preferred_port
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", selected_port))


def test_received_then_crash_is_replayed_before_durable_ack() -> None:
    batch = BatchEnvelope.from_records(
        [
            EventRecord.audit(
                Cursor("dataset", "epoch-1", 1),
                "sample",
                {},
                occurred_at_ns=1,
            )
        ],
        producer_instance_id="agent",
    )
    received = ReceivedAck(batch.last_cursor, batch.payload_sha256)
    durable = DurableAck(batch.last_cursor, batch.payload_sha256)

    class Store:
        fail_once = True

        def receive(self, wire: bytes) -> SimpleNamespace:
            assert wire == batch.to_wire()
            return SimpleNamespace(ack=received, batch=batch, wire_bytes=len(wire))

        def make_durable(self, _batch: SimpleNamespace) -> SimpleNamespace:
            if self.fail_once:
                self.fail_once = False
                raise OSError("simulated crash before fsync")
            return SimpleNamespace(ack=durable)

        def durable_cursor(self, _dataset_id: str) -> None:
            return None

        def latest_gap(self, _dataset_id: str) -> None:
            return None

    class Agent:
        def __init__(self) -> None:
            self.acks: list[tuple[str, object]] = []

        async def backlog(self) -> dict[str, object]:
            return {
                "dataset_id": "dataset",
                "stream_epoch": "epoch-1",
                "pending_batches": 1,
                "pending_records": 1,
                "pending_bytes": len(batch.to_wire()),
                "first_sequence": 1,
                "last_sequence": 1,
                "first_occurred_at_ns": 1,
                "last_occurred_at_ns": 1,
                "tail_batch_sha256": batch.payload_sha256,
                "node_local_free_bytes": 1,
                "node_local_protected": True,
            }

        async def next_batch(self, *, after_sequence: int | None = None) -> bytes:
            del after_sequence
            return batch.to_wire()

        async def ack_received(self, ack: object) -> None:
            self.acks.append(("received", ack))

        async def ack_durable(self, ack: object) -> None:
            self.acks.append(("durable", ack))

    async def exercise() -> tuple[list[tuple[str, object]], SyncState]:
        agent = Agent()

        async def on_state(_: SyncState) -> None:
            return None

        worker = SyncWorker(
            store=Store(),
            adapter=agent,
            enabled=True,
            on_state=on_state,
            flush_records=1,
        )
        assert await worker.run_once() is False
        assert agent.acks == [("received", received)]
        assert await worker.run_once() is True
        return agent.acks, worker.state

    acknowledgements, state = asyncio.run(exercise())
    assert acknowledgements == [
        ("received", received),
        ("received", received),
        ("durable", durable),
    ]
    assert state is SyncState.ONLINE


def test_owned_http_client_ignores_environment_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, object] = {}
    sentinel = SimpleNamespace()

    def create_client(**kwargs: object) -> object:
        captured.update(kwargs)
        return sentinel

    monkeypatch.setattr(httpx, "AsyncClient", create_client)
    client = HttpTunnelClusterClient("http://127.0.0.1:28771")

    assert client._http_client() is sentinel
    assert captured == {"timeout": None, "trust_env": False}


def test_stream_request_uses_io_timeouts_and_bounds_response_close() -> None:
    captured: dict[str, object] = {}
    never = asyncio.Event()

    class Headers:
        def multi_items(self) -> list[tuple[str, str]]:
            return []

    class Response:
        status_code = 200
        headers = Headers()

        async def aiter_raw(self):
            yield b"payload"

        async def aclose(self) -> None:
            await never.wait()

    class Client:
        def build_request(self, *args: object, **kwargs: object) -> object:
            del args
            captured.update(kwargs)
            return object()

        async def send(self, request: object, *, stream: bool) -> Response:
            del request
            assert stream
            return Response()

    async def body():
        if False:
            yield b""

    async def exercise() -> None:
        client = HttpTunnelClusterClient(
            "http://127.0.0.1:28771",
            client=Client(),  # type: ignore[arg-type]
            stream_timeout_seconds=0.02,
            stream_close_timeout_seconds=0.01,
        )
        response = await client.stream_request(ProxyRequest("GET", "/file", (), (), body()))
        timeout = captured["timeout"]
        assert isinstance(timeout, httpx.Timeout)
        assert timeout.read == 0.02
        assert timeout.write == 0.02
        with pytest.raises(TimeoutError):
            await response.aclose()

    asyncio.run(exercise())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("path", "query", "read_seconds"),
    [
        ("/api/directory-sizes", (("path", "/a"), ("timeout", "120")), 150.0),
        ("/api/directory-sizes", (("path", "/a"), ("path", "/a"), ("path", "/b")), 120.0),
        (
            "/api/directory-sizes",
            (("timeout", "600"), *(("path", f"/{i}") for i in range(12))),
            5040.0,
        ),
        ("/api/directory-sizes", (("path", "/a"), ("timeout", "99999")), 30.0),
        ("/api/directory-sizes/cached", (("path", "/a"), ("timeout", "600")), 30.0),
        ("/api/files", (("path", "/a"), ("timeout", "600")), 30.0),
    ],
)
async def test_only_live_directory_sizes_extend_proxy_read_budget(
    path: str, query: tuple[tuple[str, str], ...], read_seconds: float,
) -> None:
    async def handle(request: httpx.Request) -> httpx.Response:
        assert request.extensions["timeout"] == {
            "connect": 10.0, "read": read_seconds, "write": 30.0, "pool": 10.0,
        }
        return httpx.Response(200, json={"sizes": {}})

    async def empty_body():
        for item in ():
            yield item

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as transport:
        client = HttpTunnelClusterClient("http://127.0.0.1:28771", client=transport)
        proxied = await client.stream_request(ProxyRequest("GET", path, query, (), empty_body()))
        assert proxied.status_code == 200
        await proxied.aclose()


def test_directory_cache_route_preserves_old_agent_404_without_scanning(tmp_path: Path) -> None:
    config = replace(make_config(tmp_path), agent_enabled=True)
    requests: list[str] = []

    class OldAgent(OfflineClusterClient):
        async def stream_request(self, request: ProxyRequest) -> ProxyResponse:
            requests.append(request.path)
            if request.path == "/api/directory-sizes":
                raise httpx.ReadTimeout("directory scan exceeded its reply budget")
            assert request.path == "/api/directory-sizes/cached"
            assert tuple(pair for pair in request.query if pair[0] == "path") == (
                ("path", "/a"), ("path", "/b"),
            )

            async def body():
                yield b'{"detail":"Not Found"}'

            async def close() -> None:
                return None

            return ProxyResponse(404, (("content-type", "application/json"),), body(), close)

    with TestClient(create_app(config, cluster_client=OldAgent())) as client:
        login(client)
        cache = client.get("/api/directory-sizes/cached?path=/a&path=/b")
        assert cache.status_code == 404 and requests == ["/api/directory-sizes/cached"]
        timeout = client.get("/api/directory-sizes?path=/a&timeout=120")
        assert timeout.status_code == 504
        assert "超时" in timeout.json()["error"]


def test_http_client_identity_fence_two_stage_ack_and_snapshot_coalescing() -> None:
    calls: list[str] = []
    active_snapshots = 0
    max_active_snapshots = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal active_snapshots, max_active_snapshots
        calls.append(request.url.path)
        assert request.headers["x-slurm-dashboard-release-token"] == "token"
        if request.url.path == "/internal/health":
            return httpx.Response(
                200,
                json={
                    "state": "ready",
                    "job_id": "17",
                    "node_name": "svc01",
                    "dataset_id": "dataset",
                    "release_sha256": "a" * 64,
                    "agent_instance_id": "instance",
                },
            )
        assert request.headers["x-slurm-dashboard-agent-instance-id"] == "instance"
        if request.url.path == "/internal/snapshot":
            active_snapshots += 1
            max_active_snapshots = max(max_active_snapshots, active_snapshots)
            await asyncio.sleep(0.01)
            active_snapshots -= 1
            return httpx.Response(200, json={"nodes": [], "jobs": []})
        return httpx.Response(200, json={"status": "ok"})

    async def exercise() -> None:
        identity = AgentIdentityExpectation(
            token="token",
            dataset_id="dataset",
            release_sha256="a" * 64,
            instance_id="instance",
            job_id="17",
            hostname="svc01",
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as transport:
            client = HttpTunnelClusterClient(
                "http://127.0.0.1:8765",
                client=transport,
                identity=identity,
            )
            first, second = await asyncio.gather(client.snapshot(), client.snapshot())
            assert first == second == {"nodes": [], "jobs": []}
            assert (await client.status())["state"] == "ready"
            assert client.cached_status(max_age_seconds=60) is not None
            client.invalidate_status_cache()
            assert client.cached_status(max_age_seconds=60) is None
            cursor = Cursor("dataset", "epoch", 1)
            await client.ack_received(ReceivedAck(cursor, "b" * 64))
            await client.ack_durable(DurableAck(cursor, "b" * 64))

    asyncio.run(exercise())
    assert calls.count("/internal/health") == 1
    assert calls.count("/internal/snapshot") == 1
    assert max_active_snapshots == 1
    assert "/internal/sync/receive" in calls
    assert "/internal/sync/durable" in calls


def test_http_client_rejects_identity_mismatch() -> None:
    async def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "state": "ready",
                "job_id": "wrong",
                "node_name": "svc01",
                "dataset_id": "dataset",
                "release_sha256": "a" * 64,
                "agent_instance_id": "instance",
            },
        )

    async def exercise() -> None:
        identity = AgentIdentityExpectation(
            token="token",
            dataset_id="dataset",
            release_sha256="a" * 64,
            instance_id="instance",
            job_id="17",
            hostname="svc01",
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as transport:
            client = HttpTunnelClusterClient(
                "http://127.0.0.1:8765",
                client=transport,
                identity=identity,
            )
            with pytest.raises(AgentIdentityError, match="job_id"):
                await client.health()

    asyncio.run(exercise())


def test_identity_allows_same_node_autonomous_job_renewal() -> None:
    identity = AgentIdentityExpectation(
        token="token",
        dataset_id="dataset",
        release_sha256="a" * 64,
        instance_id="instance",
        hostname="svc01",
    )
    identity.verify(
        {
            "state": "ready",
            "job_id": "renewed-job-id",
            "node_name": "svc01",
            "dataset_id": "dataset",
            "release_sha256": "a" * 64,
            "agent_instance_id": "instance",
        }
    )


def test_polling_event_source_is_single_and_bounded() -> None:
    class SnapshotClient:
        def __init__(self) -> None:
            self.calls = 0
            self.in_flight = 0
            self.max_in_flight = 0

        async def snapshot(self) -> dict[str, object]:
            self.calls += 1
            self.in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self.in_flight)
            await asyncio.sleep(0)
            self.in_flight -= 1
            return {"sequence": self.calls}

    async def exercise() -> SnapshotClient:
        client = SnapshotClient()
        source = PollingAgentEventSource(client, interval_seconds=0.001)
        iterator = source.events()
        assert (await anext(iterator))["snapshot"] == {"sequence": 1}
        assert (await anext(iterator))["snapshot"] == {"sequence": 2}
        await iterator.aclose()
        return client

    observed = asyncio.run(exercise())
    assert observed.calls == 2
    assert observed.max_in_flight == 1


def test_snapshot_broadcaster_exposes_raw_latest_snapshot() -> None:
    async def exercise() -> None:
        broadcaster = SnapshotBroadcaster()
        assert broadcaster.latest_snapshot() is None
        await broadcaster.publish({"sync_state": "connecting"})
        assert broadcaster.latest_snapshot() is None
        await broadcaster.publish({"snapshot": {"nodes": [], "jobs": []}})
        assert broadcaster.latest_snapshot() == {"nodes": [], "jobs": []}
        assert "_host_connection" not in broadcaster.latest_snapshot()

    asyncio.run(exercise())


def test_file_targets_are_local_and_match_v3_inventory_shape(tmp_path: Path) -> None:
    config = replace(
        make_config(tmp_path),
        agent_enabled=True,
        expected_hostname="svc01",
        agent_file_root=PurePosixPath("/share/home/alex"),
    )

    class RecordingClient:
        identity = SimpleNamespace(hostname="svc01")

        def __init__(self) -> None:
            self.proxy_calls = 0

        async def health(self) -> ClusterHealth:
            return ClusterHealth("ready")

        async def status(self) -> dict[str, str]:
            return {"state": "ready"}

        async def snapshot(self) -> dict[str, object]:
            return {
                "nodes": [
                    {"name": "svc01", "partitions": "servicelow", "state": "mixed"},
                    {"name": "n9", "partitions": "cpulow,cpuhigh", "state": "idle"},
                    {"name": "n10", "partitions": "batchlow", "state": "allocated"},
                ],
                "jobs": [],
            }

        async def stream_request(self, request: ProxyRequest) -> ProxyResponse:
            del request
            self.proxy_calls += 1
            raise AssertionError("file target inventory must not cross the tunnel")

    cluster = RecordingClient()
    local_files = LocalFileService((), archive_root=tmp_path / "archives")
    with TestClient(
        create_app(
            config,
            cluster_client=cluster,
            local_file_service=local_files,
        )
    ) as client:
        login(client)
        response = client.get("/api/file-targets")
        assert response.status_code == 200
        payload = response.json()
        assert payload["default_target"] == "mgmt"
        assert [item["target"] for item in payload["targets"]] == [
            "mgmt",
            "backend",
            "node:n9",
            "node:n10",
            "node:svc01",
        ]
        n9 = payload["targets"][2]
        assert n9 == {
            "target": "node:n9",
            "kind": "node",
            "host": "n9",
            "node": "n9",
            "label": "cpuhigh-n9",
            "partition": "cpuhigh",
            "partitions": ["cpulow", "cpuhigh"],
            "state": "idle",
            "default_path": "/",
            "home_path": "/share/home/alex",
            "is_local": False,
        }
        assert cluster.proxy_calls == 0


def test_settings_are_migrated_once_from_live_v3_schema(tmp_path: Path) -> None:
    legacy = tmp_path / "user_settings.json"
    legacy.write_text(
        json.dumps(
            {
                "historyDurationMin": 30,
                "refreshIntervalSec": 10,
                "memoryBufferTimeoutSec": 3600,
                "unknown": "ignored",
            }
        ),
        encoding="utf-8",
    )
    config = replace(make_config(tmp_path), legacy_settings_file=legacy)
    with TestClient(create_app(config)) as client:
        login(client)
        settings = client.get("/api/settings").json()
        assert settings["historyDurationMin"] == 30
        assert settings["memoryBufferTimeoutSec"] == 3600
        assert "unknown" not in settings
    legacy.write_text('{"historyDurationMin": 99}', encoding="utf-8")
    with TestClient(create_app(config)) as client:
        login(client)
        assert client.get("/api/settings").json()["historyDurationMin"] == 30


def test_browser_status_uses_agent_state_not_local_websocket(tmp_path: Path) -> None:
    with TestClient(create_app(make_config(tmp_path))) as client:
        login(client)
        index = client.get("/")
        assert '<i class="bi bi-wifi-off"></i> 离线' in index.text
        assert 'id="wsStatus" class="btn btn-sm cluster-status-button' in index.text
        assert 'id="clusterBackendModal"' in index.text
        assert (
            '<select class="form-select form-select-sm" id="clusterBackendPartitionInput">'
        ) in index.text
        assert (
            '<select class="form-select form-select-sm font-monospace" '
            'id="clusterBackendNodeInput">'
        ) in index.text
        assert (
            '<select class="form-select form-select-sm" id="clusterBackendWalltimeInput">'
        ) in index.text
        assert 'id="clusterBackendNodeSuggestions"' not in index.text
        assert 'id="clusterBackendHandoff"' in index.text
        assert 'id="clusterBackendHandoffExpected"' in index.text
        assert 'id="clusterBackendSuccessorBtn"' in index.text
        assert 'id="clusterBackendCancelSuccessorBtn"' in index.text
        assert 'id="clusterBackendSwitchBtn"' in index.text
        assert 'id="clusterBackendCheckBtn"' in index.text
        assert 'id="clusterBackendForceStopBtn"' in index.text
        script = client.get("/static/js/app.js").text
        assert 'setStatusBadge("success", "bi-wifi", "已连接")' not in script
        assert 'setStatusBadge("secondary", "bi-wifi-off", "离线")' in script
        assert 'fetch("/api/system/connection", {cache: "no-store"})' in script
        assert "function openClusterBackendManager()" in script
        assert "function renderClusterBackendHandoff(status, allowed, operation)" in script
        assert "runClusterBackendCommand('successor')" in index.text
        assert "runClusterBackendCommand('cancel_successor')" in index.text
        assert "runClusterBackendCommand('switch')" in index.text
        assert "body = {expected_job_id: String(currentJobId)}" in script
        assert '"/api/system/connection/successor/cancel"' in script
        assert "function updateClusterBackendSwitchAction()" in script
        assert "if (!S.wsConnected || !S.wsPushEnabled) fetchSnapshot()" in script
        with client.websocket_connect("/ws") as websocket:
            message = websocket.receive_json()
            assert message["_host_connection"]["sync_state"] == "offline"
            assert message["_host_connection"]["event_source"] is False


def test_local_pdf_is_deterministic_conflict_atomic_and_browser_accessible(
    tmp_path: Path,
) -> None:
    async def render(_: str) -> bytes:
        return b"%PDF-local"

    config = make_config(tmp_path)
    with TestClient(create_app(config, pdf_renderer=render)) as client:
        login(client)
        payload = {"path": "/remote/note.md", "target": "backend", "content": "# Title"}
        created = client.post("/api/markdown-export", json=payload)
        assert created.status_code == 200
        document = created.json()
        assert document["path"] == "/remote/note.pdf"
        assert client.get(document["artifact_url"]).content == b"%PDF-local"
        conflict = client.post("/api/markdown-export", json=payload)
        assert conflict.status_code == 409
        assert conflict.json() == {
            "error": "PDF already exists",
            "exists": True,
            "path": "/remote/note.pdf",
            "output_path": "/remote/note.pdf",
        }
        overwritten = client.post(
            "/api/markdown-export",
            json={**payload, "overwrite": True},
        )
        assert overwritten.status_code == 200
        assert overwritten.json()["overwritten"] is True
    assert len(list(config.paths.render_dir.glob("*.pdf"))) == 1
    assert not list(config.paths.render_dir.glob("*.tmp"))


def test_default_pdf_renderer_is_shared_by_all_export_requests(
    tmp_path: Path,
    monkeypatch,
) -> None:
    instances: list[object] = []
    rendered_urls: list[str] = []

    class Renderer:
        def __init__(self) -> None:
            instances.append(self)

        async def render(self, url: str) -> bytes:
            rendered_urls.append(url)
            return b"%PDF-shared"

    monkeypatch.setattr("slurm_dashboard.windows_host.app.PlaywrightPdfRenderer", Renderer)
    with TestClient(create_app(make_config(tmp_path))) as client:
        login(client)
        for name in ("one", "two"):
            response = client.post(
                "/api/markdown-export",
                json={
                    "path": f"/remote/{name}.md",
                    "target": "backend",
                    "content": f"# {name}",
                },
            )
            assert response.status_code == 200
    assert len(instances) == 1
    assert len(rendered_urls) == 2


def test_pdf_repository_enforces_aggregate_byte_and_entry_quota(tmp_path: Path) -> None:
    root = tmp_path / "pdfs"
    root.mkdir()
    repository = LocalPdfRepository(root, max_bytes=10, max_entries=2)
    for index in range(3):
        repository.save_artifact(
            f"/note-{index}.md",
            b"1234",
            target="backend",
            overwrite=False,
        )
    retained = list(root.glob("*.pdf"))
    assert len(retained) == 2
    assert sum(path.stat().st_size for path in retained) == 8


def test_online_markdown_uploads_rendered_bytes_through_agent_seam(tmp_path: Path) -> None:
    saved: list[tuple[str, str, bytes, bool]] = []

    class Agent:
        async def health(self) -> ClusterHealth:
            return ClusterHealth("ready")

        async def status(self) -> dict[str, str]:
            return {"state": "ready"}

        async def snapshot(self) -> dict[str, object]:
            return {"nodes": [], "jobs": []}

        async def save_binary(
            self,
            *,
            target: str,
            path: str,
            content: bytes,
            overwrite: bool,
        ) -> BinarySaveResponse:
            saved.append((target, path, content, overwrite))
            return BinarySaveResponse(200, {"status": "ok"})

    async def render(_: str) -> bytes:
        return b"%PDF-online"

    config = replace(make_config(tmp_path), agent_enabled=True)
    with TestClient(create_app(config, cluster_client=Agent(), pdf_renderer=render)) as client:
        login(client)
        response = client.post(
            "/api/markdown-export",
            json={"path": "/work/a.md", "target": "backend", "content": "# A"},
        )
        assert response.status_code == 200
    assert saved == [("backend", "/work/a.pdf", b"%PDF-online", False)]


def test_tunnel_supervision_never_polls_remote_state_and_restarts_only_after_exit() -> None:
    class Tunnel:
        def __init__(self) -> None:
            self.exit_code: int | None = None

        def poll(self) -> int | None:
            return self.exit_code

        def terminate(self) -> None:
            self.exit_code = 0

    class Factory:
        def __init__(self) -> None:
            self.commands: list[tuple[str, ...]] = []
            self.processes: list[Tunnel] = []

        def launch(self, command: tuple[str, ...]) -> Tunnel:
            process = Tunnel()
            self.commands.append(command)
            self.processes.append(process)
            return process

    async def exercise() -> Factory:
        now = [0.0]
        factory = Factory()
        supervisor = RuntimeSupervisor(
            TunnelConfig(
                ssh_executable=Path("ssh.exe"),
                ssh_host="mgmt",
                ssh_user="alex",
                local_port=18779,
                remote_host="svc01",
                remote_port=28779,
            ),
            factory,
            interval_seconds=60,
            clock=lambda: now[0],
        )
        await supervisor.start()
        assert supervisor.ensure_tunnel()
        assert supervisor.ensure_tunnel()
        assert len(factory.commands) == 1
        factory.processes[0].exit_code = 255
        assert supervisor.ensure_tunnel() is False
        now[0] = 14.9
        assert supervisor.ensure_tunnel() is False
        assert len(factory.commands) == 1
        now[0] = 15.0
        assert supervisor.ensure_tunnel()
        assert len(factory.commands) == 2
        factory.processes[1].exit_code = 255
        assert supervisor.ensure_tunnel() is False
        now[0] = 44.9
        assert supervisor.ensure_tunnel() is False
        assert len(factory.commands) == 2
        now[0] = 45.0
        assert supervisor.ensure_tunnel()
        assert len(factory.commands) == 3
        await supervisor.stop()
        return factory

    factory = asyncio.run(exercise())
    assert all("squeue" not in command for command in factory.commands)
    assert all(command.count("alex@mgmt") == 1 for command in factory.commands)


def test_stage_streams_verified_bundle_to_exact_compute_node(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    archive = tmp_path / "release.tar.gz"
    archive.write_bytes(b"verified-cluster-bundle")
    bundle_sha = hashlib.sha256(archive.read_bytes()).hexdigest()
    calls: list[tuple[tuple[str, ...], str | None]] = []

    def run(command: tuple[str, ...], **kwargs: object) -> object:
        command_tuple = tuple(str(item) for item in command)
        input_text = kwargs.get("input")
        calls.append((command_tuple, input_text if isinstance(input_text, str) else None))
        returncode = 1 if any("test -f" in item for item in command_tuple) else 0
        return SimpleNamespace(returncode=returncode, stdout="", stderr="")

    monkeypatch.setattr(OpenSshLifecycleBackend, "_run_owned_process", staticmethod(run))
    tunnel = TunnelConfig(
        ssh_executable=Path(r"C:\Windows\System32\OpenSSH\ssh.exe"),
        ssh_host="login.example.invalid",
        ssh_user="alex",
        local_port=18765,
        remote_port=28765,
    )
    backend = OpenSshLifecycleBackend(tunnel)
    job = AgentJobConfig(
        namespace="namespace",
        job_name="slurm_dashboard_local_v1",
        profile="review",
        release_dir=PurePosixPath("/var/tmp/1001/slurm-dashboard-local/releases/review-release"),
        state_dir=PurePosixPath("/var/tmp/1001/slurm-dashboard-local/state"),
        launcher_script=PurePosixPath(
            "/var/tmp/1001/slurm-dashboard-local/releases/review-release/bin/slurm-dashboard-agent"
        ),
        dataset_id="review-dataset",
        release_id="review-release",
        release_sha256="a" * 64,
        agent_instance_id="review-instance",
        release_token="release-token-at-least-sixteen",
        bundle_archive=archive,
        bundle_sha256=bundle_sha,
    )

    asyncio.run(
        backend.stage(
            job,
            AgentDiscovery(
                "424242",
                "slurm_dashboard_local_v1",
                "review",
                "RUNNING",
                "svc01",
            ),
        )
    )
    deferred_state = PurePosixPath("/var/tmp/1001/slurm-dashboard-local/switch-state")
    deferred_job = replace(
        job,
        state_dir=deferred_state,
        predecessor_stream_epoch="epoch-old",
        predecessor_sequence=42,
        predecessor_cursor_file=deferred_state / "predecessor-cursor.json",
    )
    target = AgentDiscovery(
        "424243", "slurm_dashboard_local_v1", "review", "RUNNING", "cpu04"
    )
    prepare_start = len(calls)
    asyncio.run(backend.prepare_release(deferred_job, target))
    prepare_calls = calls[prepare_start:]
    assert all(input_text is None for _, input_text in prepare_calls)
    assert all(
        "predecessor-cursor.json" not in " ".join(command) for command, _ in prepare_calls
    )
    assert all("release-token" not in " ".join(command) for command, _ in prepare_calls)
    assert not any(
        "printf" in " ".join(command) and str(deferred_job.ready_marker) in " ".join(command)
        for command, _ in prepare_calls
    )
    activation_start = len(calls)
    asyncio.run(backend.activate_release(replace(deferred_job, predecessor_sequence=99), target))
    assert len(calls) == activation_start + 1
    assert str(deferred_job.ready_marker) in " ".join(calls[-1][0])

    flattened = [" ".join(command) for command, _ in calls]
    assert any("scp.exe" in command and "ProxyJump=alex@login" in command for command in flattened)
    assert any(
        "sha256sum -c -" in command
        and "runtime/bin/python3 -B" in command
        and "verify-bundle.py" in command
        for command in flattened
    )
    assert any(input_text == "release-token-at-least-sixteen\n" for _, input_text in calls)
    assert any(
        input_text
        == 'release-token-at-least-sixteen\n{"dataset_id":"review-dataset",'
        '"sequence":99,"stream_epoch":"epoch-old"}\n'
        for _, input_text in calls
    )
    assert any("predecessor-cursor.json" in command for command in flattened)
    assert all("release-token-at-least-sixteen" not in command for command in flattened)


def test_exact_discovery_treats_slurm_invalid_job_id_as_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[bool] = []

    def run(_command: tuple[str, ...], **kwargs: object) -> object:
        calls.append(bool(kwargs.get("check")))
        return SimpleNamespace(
            returncode=1,
            stdout="",
            stderr="slurm_load_jobs error: Invalid job id specified\n",
        )

    monkeypatch.setattr(OpenSshLifecycleBackend, "_run_owned_process", staticmethod(run))
    backend = OpenSshLifecycleBackend(
        TunnelConfig(
            ssh_executable=Path(r"C:\Windows\System32\OpenSSH\ssh.exe"),
            ssh_host="login.example.invalid",
            ssh_user="alex",
            local_port=18765,
            remote_port=28765,
        )
    )

    result = asyncio.run(
        backend.discover(("squeue", "--noheader", "--jobs=120001", "--states=RUNNING,PENDING"))
    )

    assert result == ""
    assert calls == [False]


def test_exact_discovery_retries_one_transient_ssh_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[tuple[str, ...], float | None]] = []

    def run(command: tuple[str, ...], **kwargs: object) -> object:
        command_tuple = tuple(str(item) for item in command)
        timeout = kwargs.get("timeout")
        calls.append((command_tuple, float(timeout) if timeout is not None else None))
        if len(calls) == 1:
            raise subprocess.TimeoutExpired(command_tuple, timeout or 0)
        return SimpleNamespace(
            returncode=0,
            stdout=(
                "120002|slurm-dashboard-local-agent|slurm-dashboard-local|"
                "PENDING||Nodes required for job are DOWN|0:00|9-23:50:00\n"
            ),
            stderr="",
        )

    monkeypatch.setattr(OpenSshLifecycleBackend, "_run_owned_process", staticmethod(run))
    backend = OpenSshLifecycleBackend(
        TunnelConfig(
            ssh_executable=Path(r"C:\Windows\System32\OpenSSH\ssh.exe"),
            ssh_host="login.example.invalid",
            ssh_user="alex",
            local_port=18765,
            remote_port=28765,
        ),
        discovery_retry_seconds=0,
    )

    output = asyncio.run(backend.discover(("squeue", "--noheader", "--jobs=120002")))

    assert "120002" in output
    assert len(calls) == 2
    assert all(timeout == 12.0 for _, timeout in calls)
    assert all("ConnectionAttempts=1" in command for command, _ in calls)


def test_stage_reuses_verified_release_but_refreshes_allocation_identity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    archive = tmp_path / "release.tar.gz"
    archive.write_bytes(b"verified-cluster-bundle")
    calls: list[tuple[tuple[str, ...], str | None]] = []

    def run(command: tuple[str, ...], **kwargs: object) -> object:
        command_tuple = tuple(str(item) for item in command)
        input_text = kwargs.get("input")
        calls.append((command_tuple, input_text if isinstance(input_text, str) else None))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(OpenSshLifecycleBackend, "_run_owned_process", staticmethod(run))
    tunnel = TunnelConfig(
        ssh_executable=Path(r"C:\Windows\System32\OpenSSH\ssh.exe"),
        ssh_host="login.example.invalid",
        ssh_user="alex",
        local_port=18765,
        remote_port=28765,
    )
    backend = OpenSshLifecycleBackend(tunnel)
    job = AgentJobConfig(
        namespace="namespace",
        job_name="slurm_dashboard_local_v1",
        profile="review",
        release_dir=PurePosixPath("/var/tmp/1001/slurm-dashboard-local/releases/review-release"),
        state_dir=PurePosixPath("/var/tmp/1001/slurm-dashboard-local/state"),
        launcher_script=PurePosixPath(
            "/var/tmp/1001/slurm-dashboard-local/releases/review-release/bin/slurm-dashboard-agent"
        ),
        dataset_id="review-dataset",
        release_id="review-release",
        release_sha256="a" * 64,
        agent_instance_id="replacement-instance",
        release_token="replacement-token-at-least-sixteen",
        bundle_archive=archive,
        bundle_sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),
    )

    asyncio.run(
        backend.stage(
            job,
            AgentDiscovery(
                "525252",
                "slurm_dashboard_local_v1",
                "review",
                "RUNNING",
                "svc01",
            ),
        )
    )

    flattened = [" ".join(command) for command, _ in calls]
    assert not any("scp.exe" in command for command in flattened)
    assert any(
        "sha256sum -c -" in command and "verify-bundle.py" in command for command in flattened
    )
    assert any("525252" in command for command in flattened)
    assert any(input_text == "replacement-token-at-least-sixteen\n" for _, input_text in calls)
    assert all("replacement-token-at-least-sixteen" not in command for command in flattened)


def test_mgmt_force_kill_uses_exact_remote_process_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[tuple[str, ...], str | None, bool]] = []

    def run(command: tuple[str, ...], **kwargs: object) -> object:
        calls.append((tuple(command), kwargs.get("input"), bool(kwargs.get("check"))))
        return SimpleNamespace(returncode=0, stdout="ok\t已发送 KILL 到进程 123\n", stderr="")

    monkeypatch.setattr(OpenSshLifecycleBackend, "_run_owned_process", staticmethod(run))
    tunnel = TunnelConfig(
        ssh_executable=Path(r"C:\Windows\System32\OpenSSH\ssh.exe"),
        ssh_host="mgmt",
        ssh_user="alex",
        local_port=18765,
        remote_port=28765,
    )

    result = asyncio.run(
        OpenSshLifecycleBackend(tunnel).signal_mgmt_process(123, 987654, force=True)
    )

    assert result == {
        "success": True,
        "message": "已发送 KILL 到进程 123",
        "signal": "KILL",
    }
    command, input_text, check = calls[0]
    assert command[-1] == "bash -s -- 123 987654 alex KILL"
    assert input_text is not None and 'actual_user=$(stat -c %U "/proc/$pid"' in input_text
    assert check is False


def test_windows_host_owns_mgmt_force_kill_route(tmp_path: Path) -> None:
    class Lifecycle:
        def __init__(self) -> None:
            self.calls: list[tuple[int, int, bool]] = []

        def bind_data_plane(self, **_kwargs: object) -> None:
            return None

        async def start(self) -> None:
            return None

        async def close(self) -> None:
            return None

        def observe_sync_state(self, _state: str) -> None:
            return None

        async def signal_mgmt_process(
            self, pid: int, start_ticks: int, *, force: bool
        ) -> dict[str, object]:
            self.calls.append((pid, start_ticks, force))
            return {"success": True, "message": "accepted", "signal": "KILL"}

    lifecycle = Lifecycle()
    app = create_app(make_config(tmp_path), lifecycle_controller=lifecycle)  # type: ignore[arg-type]
    with TestClient(app) as client:
        login(client)
        response = client.post(
            "/api/login-node/force-kill",
            json={"pid": 123, "start_ticks": 987654, "target_id": "mgmt"},
        )

    assert response.status_code == 200
    assert response.json() == {"success": True, "message": "accepted", "signal": "KILL"}
    assert lifecycle.calls == [(123, 987654, True)]


def test_windows_host_owns_immediate_successor_route(tmp_path: Path) -> None:
    class Lifecycle:
        def __init__(self) -> None:
            self.calls: list[str] = []

        def bind_data_plane(self, **_kwargs: object) -> None:
            return None

        async def start(self) -> None:
            return None

        async def close(self) -> None:
            return None

        def observe_sync_state(self, _state: str) -> None:
            return None

        async def request_successor(self, expected_job_id: str) -> dict[str, object]:
            self.calls.append(expected_job_id)
            return {
                "job_id": expected_job_id,
                "successor_job_id": "424243",
                "handoff": {"state": "scheduled"},
            }

    lifecycle = Lifecycle()
    app = create_app(make_config(tmp_path), lifecycle_controller=lifecycle)  # type: ignore[arg-type]
    with TestClient(app) as client:
        login(client)
        invalid = client.post("/api/system/connection/successor", json={})
        response = client.post(
            "/api/system/connection/successor",
            json={"expected_job_id": "424242"},
        )

    assert invalid.status_code == 422
    assert response.status_code == 200
    assert response.json()["successor_job_id"] == "424243"
    assert lifecycle.calls == ["424242"]


def test_windows_host_owns_backend_check_and_forced_stop(tmp_path: Path) -> None:
    from slurm_dashboard.windows_host.cluster_lifecycle import LifecycleConflictError

    class Lifecycle:
        def __init__(self) -> None:
            self.calls: list[str] = []

        def bind_data_plane(self, **_kwargs: object) -> None:
            pass

        async def start(self) -> None:
            pass

        async def close(self) -> None:
            pass

        async def check_backend(self) -> dict[str, object]:
            self.calls.append("check")
            return {"state": "querying", "operation": {"kind": "check"}}

        async def force_stop_backend(self, confirm_job_id: str) -> dict[str, object]:
            if confirm_job_id != "424242":
                raise LifecycleConflictError("Job changed")
            self.calls.append(confirm_job_id)
            return {"state": "querying", "operation": {"kind": "force_stop"}}

    lifecycle = Lifecycle()
    app = create_app(make_config(tmp_path), lifecycle_controller=lifecycle)  # type: ignore[arg-type]
    with TestClient(app) as client:
        login(client)
        checked = client.post("/api/system/connection/check")
        assert checked.status_code == 202
        assert checked.json()["operation"]["kind"] == "check"
        for body in ({}, {"confirm_job_id": 424242}, {"confirm_job_id": "all"}):
            assert client.post("/api/system/connection/force-stop", json=body).status_code == 422
        assert client.post(
            "/api/system/connection/force-stop", content="{"
        ).status_code == 400
        assert client.post(
            "/api/system/connection/force-stop", json={"confirm_job_id": "424243"}
        ).status_code == 409
        stopped = client.post(
            "/api/system/connection/force-stop", json={"confirm_job_id": "424242"}
        )
        assert stopped.status_code == 202
        assert stopped.json()["operation"]["kind"] == "force_stop"
    assert lifecycle.calls == ["check", "424242"]


def test_windows_host_owns_successor_cancel_and_backend_switch_routes(tmp_path: Path) -> None:
    class Lifecycle:
        def __init__(self) -> None:
            self.cancel_calls: list[tuple[str, str]] = []
            self.switch_calls: list[tuple[str, dict[str, object]]] = []

        def bind_data_plane(self, **_kwargs: object) -> None:
            return None

        async def start(self) -> None:
            return None

        async def close(self) -> None:
            return None

        def observe_sync_state(self, _state: str) -> None:
            return None

        async def cancel_successor(
            self,
            expected_job_id: str,
            expected_successor_job_id: str,
        ) -> dict[str, object]:
            self.cancel_calls.append((expected_job_id, expected_successor_job_id))
            return {
                "job_id": expected_job_id,
                "successor_job_id": None,
                "handoff": {"state": "canceled"},
            }

        async def switch_backend(
            self,
            expected_job_id: str,
            preferences: object,
        ) -> dict[str, object]:
            serialized = preferences.model_dump()  # type: ignore[attr-defined]
            self.switch_calls.append((expected_job_id, serialized))
            return {
                "job_id": expected_job_id,
                "state": "switching",
                "operation": {"kind": "switch"},
            }

    lifecycle = Lifecycle()
    app = create_app(make_config(tmp_path), lifecycle_controller=lifecycle)  # type: ignore[arg-type]
    with TestClient(app) as client:
        login(client)
        invalid_cancel = client.post(
            "/api/system/connection/successor/cancel",
            json={"expected_job_id": "424242"},
        )
        canceled = client.post(
            "/api/system/connection/successor/cancel",
            json={
                "expected_job_id": "424242",
                "expected_successor_job_id": "424243",
            },
        )
        invalid_switch = client.post(
            "/api/system/connection/switch",
            json={"expected_job_id": "424242", "node": "svc01", "partition": "batchlow"},
        )
        switched = client.post(
            "/api/system/connection/switch",
            json={
                "expected_job_id": "424242",
                "node": "cpu04",
                "partition": "cpuhigh",
                "walltime": "2-23:50:00",
                "auto_renew": True,
            },
        )

    assert invalid_cancel.status_code == 422
    assert canceled.status_code == 200
    assert canceled.json()["handoff"]["state"] == "canceled"
    assert invalid_switch.status_code == 422
    assert switched.status_code == 202
    assert lifecycle.cancel_calls == [("424242", "424243")]
    assert lifecycle.switch_calls == [
        (
            "424242",
            {
                "node": "cpu04",
                "partition": "cpuhigh",
                "walltime": "2-23:50:00",
                "auto_renew": True,
            },
        )
    ]


def test_public_defaults_are_offline_and_ignore_ambient_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import os

    for name in list(os.environ):
        if name.startswith("DASHBOARD_"):
            monkeypatch.delenv(name)
    monkeypatch.chdir(tmp_path)
    (tmp_path / "user_settings.json").write_text("{}", encoding="utf-8")
    config = RuntimeConfig.from_environment()
    config.validate_standard_runtime()
    assert not config.agent_enabled and not config.cluster_lifecycle_enabled
    assert not config.remote_access_enabled and not config.supervisor_enabled
    assert config.access_password is None and config.legacy_settings_file is None
    monkeypatch.setenv("DASHBOARD_CLUSTER_LIFECYCLE_ENABLED", "1")
    with pytest.raises(ValueError, match="SSH_HOST"):
        RuntimeConfig.from_environment().validate_standard_runtime()
    monkeypatch.setenv("DASHBOARD_LIFECYCLE_SSH_HOST", "login.example.org")
    monkeypatch.setenv("DASHBOARD_LIFECYCLE_SSH_USER", "alice")
    with pytest.raises(ValueError, match="FILE_ROOT"):
        RuntimeConfig.from_environment().validate_standard_runtime()
    monkeypatch.setenv("DASHBOARD_AGENT_FILE_ROOT", "/work/alice")
    RuntimeConfig.from_environment().validate_standard_runtime()


def test_ports_docs_and_route_ownership_are_fail_closed(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="different"):
        RuntimeConfig(
            paths=make_config(tmp_path).paths,
            web_port=8765,
            tunnel_port=8765,
        )
    app = create_app(make_config(tmp_path))
    assert app.openapi_url is None
    with TestClient(app) as client:
        login(client)
        assert client.get("/docs").status_code == 404
        assert client.get("/openapi.json").status_code == 404
    owners = {(route.method, route.path): route.owner for route in LEGACY_ROUTES}
    for route in (
        ("GET", "/api/file-targets"),
        ("GET", "/api/history-jobs"),
        ("POST", "/api/history/batch"),
        ("GET", "/api/history/job/{job_id}"),
        ("GET", "/api/history/node/{node_name}"),
    ):
        assert owners[route] is RouteOwner.LOCAL
    for route in (
        ("GET", "/api/file-tree"),
        ("GET", "/api/files"),
    ):
        assert owners[route] is RouteOwner.FILE
    for route in (
        ("GET", "/api/login-node/info"),
        ("POST", "/api/login-node/kill"),
    ):
        assert owners[route] is RouteOwner.PROXY


def test_generated_first_run_password_callback_fires_exactly_once(tmp_path: Path) -> None:
    asset_root = Path(__file__).parents[2] / "src" / "slurm_dashboard" / "windows_host" / "web"
    config = RuntimeConfig(paths=RuntimePaths.for_data_root(tmp_path / "runtime", asset_root))
    revealed: list[tuple[str, Path]] = []

    def reveal(credentials: HostCredentials, path: Path) -> None:
        revealed.append((credentials.access_password, path))

    with TestClient(create_app(config, on_first_run_credentials=reveal)):
        pass
    with TestClient(create_app(config, on_first_run_credentials=reveal)):
        pass
    persisted = CredentialRepository(config.paths.credentials_file).load()
    assert persisted is not None
    assert revealed == [(persisted.access_password, config.paths.credentials_file)]


def test_audit_handlers_are_closed_after_lifespan(tmp_path: Path) -> None:
    with TestClient(create_app(make_config(tmp_path))):
        assert logging.getLogger("slurm_dashboard.windows_host.audit").handlers
    assert not logging.getLogger("slurm_dashboard.windows_host.audit").handlers
    assert not logging.getLogger("slurm_dashboard.windows_host").handlers
