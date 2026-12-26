from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from slurm_dashboard.cluster_agent.capacity import CapacityBudget, CapacityState
from slurm_dashboard.cluster_agent.config import AgentConfig
from slurm_dashboard.cluster_agent.paths import RuntimePaths
from slurm_dashboard.cluster_agent.runtime import AgentRuntime
from slurm_dashboard.cluster_agent.slurm import FakeSlurmProvider, SlurmSnapshot
from slurm_dashboard.shared.protocol import Cursor


def test_successor_runtime_publishes_epoch_transition_before_sampling(tmp_path: Path) -> None:
    paths = RuntimePaths.from_root(tmp_path / "runtime")
    predecessor = Cursor("dataset", "epoch-old", 63021)
    config = AgentConfig(
        "dataset",
        "release",
        "instance",
        paths,
        "svc01",
        "123",
        stream_epoch="epoch-new",
        predecessor_cursor=predecessor,
    )

    runtime = AgentRuntime(config, provider=FakeSlurmProvider([]))
    runtime.start()
    pending = runtime.outbox.pending()

    assert [batch.first_sequence for batch in pending] == [0]
    assert pending[0].records[0].transition() is not None
    assert pending[0].records[0].transition().predecessor == predecessor
    assert runtime.history.next_sequence == 1

    asyncio.run(runtime.stop())
    restarted = AgentRuntime(config, provider=FakeSlurmProvider([]))
    restarted.start()
    assert [batch.first_sequence for batch in restarted.outbox.pending()] == [0]


def test_fastapi_internal_health_and_runtime_endpoints_are_private_runtime_views(
    tmp_path: Path,
) -> None:
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from slurm_dashboard.cluster_agent.api import create_internal_app

    paths = RuntimePaths.from_root(tmp_path / "runtime")
    runtime = AgentRuntime(AgentConfig("dataset", "release", "instance", paths, "svc01", "123"))
    assert not paths.root.exists()

    app = create_internal_app(runtime)
    assert not paths.root.exists(), "route creation must not implicitly start the agent"
    runtime.start()
    client = TestClient(app)

    health = client.get("/internal/health")
    runtime_view = client.get("/internal/runtime")

    assert health.status_code == 200
    assert health.json()["status"] == "ok"
    assert health.json()["job_id"] == "123"
    assert health.json()["capacity"]["state"] == "PROTECTED"
    assert runtime_view.status_code == 200
    assert runtime_view.json()["release_id"] == "release"
    assert runtime_view.json()["runtime_root"] == str(paths.root)


def test_immediate_successor_endpoint_reports_disabled_and_uncertain_states(
    tmp_path: Path,
) -> None:
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from slurm_dashboard.cluster_agent.api import create_internal_app

    runtime = AgentRuntime(
        AgentConfig(
            "dataset",
            "release",
            "instance",
            RuntimePaths.from_root(tmp_path / "runtime"),
            "svc01",
            "123",
        ),
        provider=FakeSlurmProvider([]),
    )
    runtime.start()
    with TestClient(create_internal_app(runtime, run_sampler=False)) as client:
        disabled = client.post("/internal/renewal/successor")
        runtime.submit_successor_now = lambda: {  # type: ignore[method-assign]
            "status": "uncertain",
            "state": "uncertain",
            "current_job_id": "123",
            "successor_job_id": None,
            "dependency": "afterany:123",
            "detail": "awaiting exact reconciliation",
        }
        uncertain = client.post("/internal/renewal/successor")

    assert disabled.status_code == 409
    assert uncertain.status_code == 202
    assert uncertain.json()["state"] == "uncertain"
    asyncio.run(runtime.stop())


def test_successor_cancel_endpoint_validates_identity_and_returns_result(tmp_path: Path) -> None:
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from slurm_dashboard.cluster_agent.api import create_internal_app

    runtime = AgentRuntime(
        AgentConfig(
            "dataset",
            "release",
            "instance",
            RuntimePaths.from_root(tmp_path / "runtime"),
            "svc01",
            "123",
        ),
        provider=FakeSlurmProvider([]),
    )
    runtime.start()
    runtime.cancel_successor_now = lambda expected: {  # type: ignore[method-assign]
        "status": "canceled",
        "state": "canceled",
        "current_job_id": "123",
        "successor_job_id": None,
        "expected": expected,
    }
    with TestClient(create_internal_app(runtime, run_sampler=False)) as client:
        invalid = client.post(
            "/internal/renewal/successor/cancel",
            json={"expected_successor_job_id": "wrong"},
        )
        canceled = client.post(
            "/internal/renewal/successor/cancel",
            json={"expected_successor_job_id": "456"},
        )

    assert invalid.status_code == 422
    assert canceled.status_code == 200
    assert canceled.json()["state"] == "canceled"
    assert canceled.json()["expected"] == "456"
    asyncio.run(runtime.stop())


async def test_checkpoint_serialization_is_amortized_not_repeated_every_sample(
    tmp_path: Path,
) -> None:
    snapshot = SlurmSnapshot(
        1.0,
        nodes={"svc01": {"name": "svc01", "state": "idle"}},
        jobs={},
        partitions={},
    )
    provider = FakeSlurmProvider([snapshot])
    runtime = AgentRuntime(
        AgentConfig(
            "dataset",
            "release",
            "instance",
            RuntimePaths.from_root(tmp_path / "runtime"),
            "svc01",
            "123",
            checkpoint_interval_samples=3,
        ),
        provider=provider,
    )
    runtime.start()
    original = runtime.history.create_warm_checkpoint
    calls = 0

    def counted() -> bytes:
        nonlocal calls
        calls += 1
        return original()

    runtime.history.create_warm_checkpoint = counted  # type: ignore[method-assign]

    results = [await runtime.collect_once() for _ in range(5)]

    assert all(result["collected"] for result in results)
    assert calls == 2, "first sample plus one configured interval checkpoint"
    assert provider.calls == 5
    assert runtime.snapshot_payload()["_collect_time_ms"] >= 0


def test_legacy_checkpoint_keeps_stream_state_without_serializing_live_history(
    tmp_path: Path,
) -> None:
    from slurm_dashboard.cluster_agent.legacy_adapter import LegacyLiveHistory

    runtime = AgentRuntime(
        AgentConfig(
            "dataset",
            "release",
            "instance",
            RuntimePaths.from_root(tmp_path / "runtime"),
            "svc01",
            "123",
        )
    )
    assert isinstance(runtime.history, LegacyLiveHistory)
    runtime.history.snapshot = {"timestamp": 123.0, "nodes": [], "jobs": [], "partitions": []}
    runtime.history.next_sequence = 42
    runtime.history.collector._node_history = {"svc01": [{"t": 1.0}] * 10_000}
    runtime.history.collector._node_history_times = {"svc01": [1.0] * 10_000}

    checkpoint = runtime.history.create_warm_checkpoint()
    document = json.loads(checkpoint)

    assert document["format"] == "slurm-dashboard-legacy-agent-state-v2"
    assert "node_history" not in document
    assert len(checkpoint) < 1024
    runtime.history.restore_warm_checkpoint(checkpoint)
    assert runtime.history.next_sequence == 42
    assert runtime.history.snapshot is not None
    assert runtime.history.snapshot["timestamp"] == 123.0
    assert runtime.history.collector._node_history == {}


def test_internal_settings_update_reaches_the_legacy_collector(tmp_path: Path) -> None:
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from slurm_dashboard.cluster_agent.api import create_internal_app
    from slurm_dashboard.cluster_agent.legacy_adapter import LegacySlurmProvider

    runtime = AgentRuntime(
        AgentConfig(
            "dataset",
            "release",
            "instance",
            RuntimePaths.from_root(tmp_path / "runtime"),
            "svc01",
            "123",
        )
    )
    assert isinstance(runtime.provider, LegacySlurmProvider)
    runtime.start()
    with TestClient(create_internal_app(runtime, run_sampler=False)) as client:
        response = client.post(
            "/internal/settings",
            json={"refreshIntervalSec": 15, "gpuMonitorEnabled": False},
        )
        unknown = client.post("/internal/settings", json={"notASetting": True})

    assert response.status_code == 200
    settings = runtime.provider.collector._load_user_settings_cached()
    assert settings["refreshIntervalSec"] == 15
    assert settings["gpuMonitorEnabled"] is False
    assert unknown.status_code == 422
    asyncio.run(runtime.stop())


def test_login_routes_use_the_migrated_legacy_collector(tmp_path: Path) -> None:
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from slurm_dashboard.cluster_agent.api import create_internal_app
    from slurm_dashboard.cluster_agent.legacy_adapter import LegacySlurmProvider

    runtime = AgentRuntime(
        AgentConfig(
            "dataset",
            "release",
            "instance",
            RuntimePaths.from_root(tmp_path / "runtime"),
            "svc01",
            "123",
        )
    )
    assert isinstance(runtime.provider, LegacySlurmProvider)
    observed: dict[str, Any] = {}

    async def targets() -> dict[str, Any]:
        return {"targets": [{"target": "mgmt", "kind": "login"}]}

    async def info(**kwargs: Any) -> dict[str, Any]:
        observed.update(kwargs)
        kwargs["progress_callback"](1, 2, "probe")
        kwargs["progress_callback"](2, 2, "done")
        return {"hostname": "mgmt", "processes": [{"pid": 123, "start_ticks": 456}]}

    async def kill(
        pid: int,
        start_ticks: int,
        *,
        target: str,
        force: bool = False,
    ) -> dict[str, Any]:
        observed["kill"] = (pid, start_ticks, target, force)
        return {"success": True}

    collector = runtime.provider.collector
    collector.get_login_node_targets = targets  # type: ignore[method-assign]
    collector.get_login_node_info = info  # type: ignore[method-assign]
    collector.kill_process = kill  # type: ignore[method-assign]
    runtime.start()
    with TestClient(create_internal_app(runtime, run_sampler=False)) as client:
        target_response = client.get("/api/login-node/targets")
        info_response = client.get(
            "/api/login-node/info",
            params={
                "sort": "mem",
                "limit": 20,
                "detail": 1,
                "exclude_root": 0,
                "force": 1,
                "target": "mgmt",
                "request_id": "refresh-one",
            },
        )
        progress_response = client.get("/api/login-node/progress/refresh-one")
        kill_response = client.post(
            "/api/login-node/kill",
            json={"pid": 123, "start_ticks": 456, "target_id": "mgmt"},
        )

    assert target_response.json()["targets"][0]["target"] == "mgmt"
    assert info_response.json()["processes"][0]["start_ticks"] == 456
    assert progress_response.json()["percent"] == 100
    assert observed["sort_by"] == "mem"
    assert observed["force_refresh"] is True
    assert observed["kill"] == (123, 456, "mgmt", False)
    assert kill_response.json()["success"] is True
    asyncio.run(runtime.stop())


async def test_process_rss_hard_watermark_pauses_without_discarding_last_cursor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import slurm_dashboard.cluster_agent.runtime as runtime_module

    budget = CapacityBudget(
        protected_root_reserve_bytes=1,
        outbox_limit_bytes=100_000,
        checkpoint_limit_bytes=100_000,
        release_limit_bytes=1,
        raw_log_limit_bytes=1,
        staging_margin_bytes=1,
        ram_soft_watermark_bytes=60,
        ram_hard_watermark_bytes=100,
    )
    readings = iter((10, 10, 100, 100))

    def read_rss(*, fallback: int) -> int:
        del fallback
        return next(readings)

    monkeypatch.setattr(runtime_module, "_read_process_rss_bytes", read_rss)
    snapshot = SlurmSnapshot(
        1.0,
        nodes={"svc01": {"name": "svc01", "state": "idle"}},
    )
    provider = FakeSlurmProvider([snapshot])
    runtime = AgentRuntime(
        AgentConfig(
            "dataset",
            "release",
            "instance",
            RuntimePaths.from_root(tmp_path / "runtime"),
            "svc01",
            "123",
            capacity=budget,
        ),
        provider=provider,
    )
    runtime.start()

    first: dict[str, Any] = await runtime.collect_once()
    second: dict[str, Any] = await runtime.collect_once()

    assert first["collected"] is True
    assert second["collected"] is False
    assert runtime.capacity.state is CapacityState.CAPACITY_EXHAUSTED
    assert provider.calls == 1
    assert runtime.history.next_sequence == 2
    assert [batch.last_sequence for batch in runtime.outbox.pending()] == [1]
    assert runtime.health_payload()["outbox"]["highest_sequence"] == 1
