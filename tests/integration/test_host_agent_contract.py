from __future__ import annotations

import os
from pathlib import Path

import httpx
import pytest

from slurm_dashboard.cluster_agent.api import create_internal_app
from slurm_dashboard.cluster_agent.config import AgentConfig
from slurm_dashboard.cluster_agent.paths import RuntimePaths as AgentRuntimePaths
from slurm_dashboard.cluster_agent.runtime import AgentRuntime
from slurm_dashboard.cluster_agent.slurm import FakeSlurmProvider, SlurmSnapshot
from slurm_dashboard.windows_host.client import (
    AgentIdentityError,
    AgentIdentityExpectation,
    HttpTunnelClusterClient,
)
from slurm_dashboard.windows_host.persistence import SegmentStore
from slurm_dashboard.windows_host.sync import SyncState, SyncWorker

TOKEN = "integration-release-token"
RELEASE_SHA256 = "a" * 64


@pytest.mark.asyncio
async def test_real_host_client_and_agent_share_identity_ack_and_upload_contract(
    tmp_path: Path,
) -> None:
    file_root = tmp_path / "cluster-files"
    file_root.mkdir()
    runtime = AgentRuntime(
        AgentConfig(
            dataset_id="integration-dataset",
            release_id="integration-release",
            agent_instance_id="integration-instance",
            runtime_paths=AgentRuntimePaths.from_root(tmp_path / "agent-runtime"),
            node_name="svc01",
            job_id="424242",
            release_token=TOKEN,
            release_sha256=RELEASE_SHA256,
            file_root=file_root,
        ),
        provider=FakeSlurmProvider(
            [
                SlurmSnapshot(
                    1.0,
                    nodes={"svc01": {"name": "svc01", "state": "idle"}},
                    jobs={},
                    partitions={"servicelow": {"name": "servicelow"}},
                )
            ]
        ),
    )
    runtime.start()
    await runtime.collect_once()

    shutdown_requests: list[str] = []
    transport = httpx.ASGITransport(
        app=create_internal_app(
            runtime,
            run_sampler=False,
            shutdown_callback=lambda: shutdown_requests.append("requested"),
        )
    )
    async with httpx.AsyncClient(transport=transport, base_url="http://agent") as http:
        identity = AgentIdentityExpectation(
            token=TOKEN,
            dataset_id="integration-dataset",
            release_sha256=RELEASE_SHA256,
            instance_id="integration-instance",
            job_id="424242",
            hostname="svc01",
        )
        client = HttpTunnelClusterClient("http://agent", client=http, identity=identity)
        await client.ensure_identity()
        settings_result = await client.update_settings(
            {"refreshIntervalSec": 15, "gpuMonitorEnabled": False}
        )
        assert settings_result["settings_applied"] == [
            "gpuMonitorEnabled",
            "refreshIntervalSec",
        ]
        assert (await client.snapshot())["nodes"][0]["name"] == "svc01"

        states: list[SyncState] = []

        async def record_state(state: SyncState) -> None:
            states.append(state)

        store = SegmentStore(tmp_path / "windows-history")
        store.open()
        try:
            worker = SyncWorker(
                store=store,
                adapter=client,
                enabled=True,
                on_state=record_state,
                flush_records=1,
            )
            assert await worker.run_once() is True
            durable = store.durable_cursor("integration-dataset")
            assert durable is not None
            assert durable.sequence == 1
            assert runtime.outbox.pending() == []
            assert states == [SyncState.ONLINE]
        finally:
            store.close()

        if os.name != "nt":
            output = file_root / "report.pdf"
            output.write_bytes(b"old")
            remote_path = output.as_posix()
            conflict = await client.save_binary(
                target="backend",
                path=remote_path,
                content=b"%PDF-new",
                overwrite=False,
            )
            assert conflict.status_code == 409
            assert output.read_bytes() == b"old"

            replaced = await client.save_binary(
                target="backend",
                path=remote_path,
                content=b"%PDF-new",
                overwrite=True,
            )
            assert replaced.status_code == 200
            assert replaced.payload["overwritten"] is True
            assert output.read_bytes() == b"%PDF-new"

        assert (await client.set_sampling(paused=True))["status"] == "paused"
        assert (await client.set_sampling(paused=False))["status"] == "running"
        assert (await client.set_sampling(paused=True))["status"] == "paused"
        runtime.submit_successor_now = lambda: {  # type: ignore[method-assign]
            "status": "submitted",
            "state": "submitted",
            "current_job_id": "424242",
            "successor_job_id": "424243",
            "dependency": "afterany:424242",
            "node_name": "svc01",
            "time_limit": "9-23:50:00",
            "detail": "",
        }
        renewal = await client.submit_successor()
        assert renewal["successor_job_id"] == "424243"
        assert renewal["dependency"] == "afterany:424242"
        assert (await client.shutdown_agent())["status"] == "shutting_down"
        assert shutdown_requests == ["requested"]

        wrong_identity = AgentIdentityExpectation(
            token=TOKEN,
            dataset_id="integration-dataset",
            release_sha256=RELEASE_SHA256,
            instance_id="integration-instance",
            job_id="999999",
            hostname="svc01",
        )
        wrong_client = HttpTunnelClusterClient(
            "http://agent",
            client=http,
            identity=wrong_identity,
        )
        with pytest.raises(AgentIdentityError, match="job_id"):
            await wrong_client.ensure_identity()

    await runtime.stop()
