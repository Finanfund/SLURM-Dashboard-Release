from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from slurm_dashboard.windows_host.client import (
    AgentIdentityExpectation,
    HttpTunnelClusterClient,
)
from slurm_dashboard.windows_host.cluster_lifecycle import SwitchableClusterClient


def _identity() -> AgentIdentityExpectation:
    return AgentIdentityExpectation(
        token="release-token",
        dataset_id="dataset",
        release_sha256="a" * 64,
        instance_id="agent-instance",
        job_id="17",
        hostname="svc01",
    )


def test_durable_anchor_reads_exact_backend_ledger_with_identity_fence() -> None:
    ledger = {
        "dataset_id": "dataset",
        "stream_epoch": "epoch-1",
        "sequence": 42,
        "batch_sha256": "b" * 64,
        "nested": {"preserved": [1, 2, 3]},
    }
    calls: list[tuple[str, str, dict[str, str]]] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path, dict(request.headers)))
        assert request.headers["x-slurm-dashboard-release-token"] == "release-token"
        assert request.headers["x-slurm-dashboard-agent-instance-id"] == "agent-instance"
        if request.url.path == "/internal/runtime":
            return httpx.Response(200, json={"runtime_root": "/var/tmp/agent/state"})
        assert request.url.path == "/api/file-content"
        assert dict(request.url.params) == {
            "target": "backend",
            "path": "/var/tmp/agent/state/outbox/durable-ack.json",
        }
        return httpx.Response(200, json={"content": json.dumps(ledger)})

    async def exercise() -> dict[str, object]:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as transport:
            client = HttpTunnelClusterClient(
                "http://127.0.0.1:8765",
                client=transport,
                identity=_identity(),
            )
            result = await SwitchableClusterClient(client).durable_anchor()
            assert result == ledger
            assert result is not ledger
            return result

    assert asyncio.run(exercise()) == ledger
    assert [path for _, path, _ in calls] == ["/internal/runtime", "/api/file-content"]


@pytest.mark.parametrize(
    "runtime_root",
    ["/share/home/alex/state", "var/tmp/agent/state", "/var/tmp/agent/../other"],
)
def test_durable_anchor_rejects_non_local_runtime_before_file_read(runtime_root: str) -> None:
    calls: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/internal/runtime":
            return httpx.Response(200, json={"runtime_root": runtime_root})
        pytest.fail("durable_anchor attempted a file read for an invalid runtime root")

    async def exercise() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as transport:
            client = HttpTunnelClusterClient(
                "http://127.0.0.1:8765",
                client=transport,
                identity=_identity(),
            )
            with pytest.raises(ValueError, match="node-local runtime"):
                await client.durable_anchor()

    asyncio.run(exercise())
    assert calls == ["/internal/runtime"]


@pytest.mark.parametrize(
    "document",
    [
        {"content": "not-json"},
        {"content": json.dumps({"durable_sequence": 1}), "truncated": True},
        {"content": "x" * 8193},
        {"content": json.dumps(["not", "an", "object"])},
    ],
)
def test_durable_anchor_rejects_incomplete_or_nonobject_ledger(document: dict[str, object]) -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/internal/runtime":
            return httpx.Response(200, json={"runtime_root": "/tmp/agent/state"})
        assert request.url.path == "/api/file-content"
        return httpx.Response(200, json=document)

    async def exercise() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as transport:
            client = HttpTunnelClusterClient(
                "http://127.0.0.1:8765",
                client=transport,
                identity=_identity(),
            )
            with pytest.raises((ValueError, json.JSONDecodeError)):
                await client.durable_anchor()

    asyncio.run(exercise())
