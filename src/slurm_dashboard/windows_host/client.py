"""Typed seam between browser host routes and the tunneled cluster agent."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from dataclasses import dataclass
from pathlib import PurePosixPath
from posixpath import basename, dirname
from time import monotonic
from typing import Any, Protocol, TypeAlias

import httpx

from slurm_dashboard.shared.protocol import DurableAck, ReceivedAck

JsonObject: TypeAlias = dict[str, Any]
CloseCallback: TypeAlias = Callable[[], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class ClusterHealth:
    state: str
    detail: str = ""


class AgentIdentityError(RuntimeError):
    """The loopback endpoint is not the exact agent selected by Windows."""


@dataclass(slots=True)
class AgentIdentityExpectation:
    token: str
    dataset_id: str
    release_sha256: str
    instance_id: str
    job_id: str | None = None
    hostname: str | None = None

    def bind(self, *, job_id: str, hostname: str) -> None:
        self.job_id = job_id
        self.hostname = hostname

    def verify(self, payload: JsonObject) -> None:
        expected = {
            "job_id": self.job_id,
            "hostname": self.hostname,
            "dataset_id": self.dataset_id,
            "release_sha256": self.release_sha256,
            "agent_instance_id": self.instance_id,
        }
        actual = {
            "job_id": payload.get("job_id"),
            "hostname": payload.get("hostname", payload.get("node_name")),
            "dataset_id": payload.get("dataset_id"),
            "release_sha256": payload.get("release_sha256"),
            "agent_instance_id": payload.get("agent_instance_id"),
        }
        required = {name: value for name, value in expected.items() if name != "job_id"}
        missing = sorted(name for name, value in required.items() if not value)
        if missing:
            raise AgentIdentityError(
                f"agent identity expectation is incomplete: {', '.join(missing)}"
            )
        mismatched = sorted(
            name for name, value in expected.items() if value is not None and actual[name] != value
        )
        if mismatched:
            raise AgentIdentityError(f"agent identity fence mismatch: {', '.join(mismatched)}")


@dataclass(frozen=True, slots=True)
class BinarySaveResponse:
    status_code: int
    payload: JsonObject


@dataclass(slots=True)
class ProxyRequest:
    """A request whose body remains an asynchronous stream end-to-end."""

    method: str
    path: str
    query: tuple[tuple[str, str], ...]
    headers: tuple[tuple[str, str], ...]
    body: AsyncIterator[bytes]


@dataclass(slots=True)
class ProxyResponse:
    """A response whose body must be consumed or closed by the caller."""

    status_code: int
    headers: tuple[tuple[str, str], ...]
    body: AsyncIterator[bytes]
    aclose: CloseCallback


class ClusterClient(Protocol):
    async def ensure_identity(self) -> None: ...

    async def health(self) -> ClusterHealth: ...

    async def status(self) -> JsonObject: ...

    async def snapshot(self) -> JsonObject: ...

    async def stream_request(self, request: ProxyRequest) -> ProxyResponse: ...

    async def backlog(self) -> JsonObject: ...

    async def next_batch(self, *, after_sequence: int | None = None) -> bytes | None: ...

    async def ack_received(self, received: ReceivedAck) -> None: ...

    async def ack_durable(self, durable: DurableAck) -> None: ...

    async def set_sampling(self, *, paused: bool) -> JsonObject: ...

    async def update_settings(self, settings: JsonObject) -> JsonObject: ...

    async def file_cache_stats(self) -> JsonObject: ...

    async def clear_file_cache(self) -> JsonObject: ...

    async def submit_successor(self) -> JsonObject: ...

    async def cancel_successor(self, expected_successor_job_id: str) -> JsonObject: ...

    async def shutdown_agent(self) -> JsonObject: ...

    async def save_binary(
        self,
        *,
        target: str,
        path: str,
        content: bytes,
        overwrite: bool,
    ) -> BinarySaveResponse: ...


async def _empty_body() -> AsyncIterator[bytes]:
    if False:
        yield b""


async def _json_body(document: JsonObject) -> AsyncIterator[bytes]:
    import json

    yield json.dumps(document, ensure_ascii=False).encode("utf-8")


async def _noop_close() -> None:
    return None


class OfflineClusterClient:
    """Deliberate offline behavior; no implicit local machine provider exists."""

    async def ensure_identity(self) -> None:
        raise AgentIdentityError("Cluster tunnel is not connected")

    async def health(self) -> ClusterHealth:
        return ClusterHealth(state="offline", detail="Cluster tunnel is not connected")

    async def status(self) -> JsonObject:
        return {"state": "offline", "detail": "Cluster tunnel is not connected"}

    async def snapshot(self) -> JsonObject:
        # v3 clients already understand this pre-first-sample response shape.
        return {"error": "No data yet"}

    async def stream_request(self, request: ProxyRequest) -> ProxyResponse:
        return ProxyResponse(
            status_code=503,
            headers=(("content-type", "application/json"),),
            body=_json_body({"error": "Cluster tunnel is not connected"}),
            aclose=_noop_close,
        )

    async def backlog(self) -> JsonObject:
        return {
            "dataset_id": "",
            "stream_epoch": "",
            "pending_batches": 0,
            "pending_records": 0,
            "pending_bytes": 0,
            "first_sequence": None,
            "last_sequence": None,
            "first_occurred_at_ns": None,
            "last_occurred_at_ns": None,
            "tail_batch_sha256": None,
            "durable_cursor": None,
            "write_blocked": False,
            "limit_bytes": 0,
            "node_local_free_bytes": 0,
            "node_local_protected": False,
            "capacity_state": "offline",
            "capacity_reason": "Cluster tunnel is not connected",
        }

    async def next_batch(self, *, after_sequence: int | None = None) -> bytes | None:
        del after_sequence
        return None

    async def ack_received(self, received: ReceivedAck) -> None:
        return None

    async def ack_durable(self, durable: DurableAck) -> None:
        return None

    async def set_sampling(self, *, paused: bool) -> JsonObject:
        del paused
        raise ConnectionError("Cluster tunnel is not connected")

    async def update_settings(self, settings: JsonObject) -> JsonObject:
        del settings
        raise ConnectionError("Cluster tunnel is not connected")

    async def file_cache_stats(self) -> JsonObject:
        return {"state": "offline", "cache": {"entries": 0, "bytes": 0}}

    async def clear_file_cache(self) -> JsonObject:
        raise ConnectionError("Cluster tunnel is not connected")

    async def submit_successor(self) -> JsonObject:
        raise ConnectionError("Cluster tunnel is not connected")

    async def cancel_successor(self, expected_successor_job_id: str) -> JsonObject:
        del expected_successor_job_id
        raise ConnectionError("Cluster tunnel is not connected")

    async def shutdown_agent(self) -> JsonObject:
        raise ConnectionError("Cluster tunnel is not connected")

    async def save_binary(
        self,
        *,
        target: str,
        path: str,
        content: bytes,
        overwrite: bool,
    ) -> BinarySaveResponse:
        del target, path, content, overwrite
        return BinarySaveResponse(
            503,
            {"error": "Cluster tunnel is not connected"},
        )


class HttpTunnelClusterClient:
    """HTTP client for a Windows-owned loopback SSH tunnel.

    ``stream_request`` intentionally forwards ASGI chunks to HTTPX and HTTPX
    chunks back to ASGI. It never reads a file upload/download into memory.
    """

    def __init__(
        self,
        base_url: str,
        client: httpx.AsyncClient | None = None,
        *,
        identity: AgentIdentityExpectation | None = None,
        stream_timeout_seconds: float = 30.0,
        stream_close_timeout_seconds: float = 5.0,
    ) -> None:
        if stream_timeout_seconds <= 0 or stream_close_timeout_seconds <= 0:
            raise ValueError("stream timeouts must be positive")
        self._base_url = base_url.rstrip("/")
        self._client = client
        self._owns_client = client is None
        self.identity = identity
        self._stream_timeout = httpx.Timeout(
            stream_timeout_seconds,
            connect=min(10.0, stream_timeout_seconds),
            pool=min(10.0, stream_timeout_seconds),
        )
        self._stream_close_timeout_seconds = stream_close_timeout_seconds
        self._snapshot_task: asyncio.Task[JsonObject] | None = None
        self._health_payload: JsonObject | None = None
        self._health_cached_at = 0.0

    async def ensure_identity(self) -> None:
        health = await self.health()
        if health.state not in {"ready", "online"}:
            raise AgentIdentityError(f"agent is not ready: {health.state}")

    async def health(self) -> ClusterHealth:
        payload = await self._get_json("/internal/health", fence_instance=False)
        if self.identity is not None:
            self.identity.verify(payload)
        self._remember_health(payload)
        return ClusterHealth(
            state=str(payload.get("state", "unknown")),
            detail=str(payload.get("detail", "")),
        )

    async def status(self) -> JsonObject:
        payload = await self._get_json("/internal/health")
        if self.identity is not None:
            self.identity.verify(payload)
        state = str(payload.get("state", "unknown"))
        if state not in {"ready", "online"}:
            raise AgentIdentityError(f"agent is not ready: {state}")
        self._remember_health(payload)
        return payload

    def cached_status(self, *, max_age_seconds: float) -> JsonObject | None:
        if (
            self._health_payload is None
            or max_age_seconds <= 0
            or monotonic() - self._health_cached_at >= max_age_seconds
        ):
            return None
        return dict(self._health_payload)

    def invalidate_status_cache(self) -> None:
        self._health_payload = None
        self._health_cached_at = 0.0

    def _remember_health(self, payload: JsonObject) -> None:
        self._health_payload = dict(payload)
        self._health_cached_at = monotonic()

    async def snapshot(self) -> JsonObject:
        task = self._snapshot_task
        if task is None or task.done():
            task = asyncio.create_task(self._fetch_snapshot())
            self._snapshot_task = task
        try:
            return await task
        finally:
            if self._snapshot_task is task and task.done():
                self._snapshot_task = None

    async def _fetch_snapshot(self) -> JsonObject:
        return await self._get_json("/internal/snapshot")

    async def backlog(self) -> JsonObject:
        return await self._get_json("/internal/sync/backlog")

    async def durable_anchor(self) -> JsonObject:
        """Read the selected Agent's small node-local ledger without changing it."""

        runtime = await self._get_json("/internal/runtime")
        root = runtime.get("runtime_root")
        if not isinstance(root, str):
            raise ValueError("Agent runtime root is missing")
        path = PurePosixPath(root)
        if (
            not path.is_absolute()
            or ".." in path.parts
            or not root.startswith(("/var/tmp/", "/tmp/"))
        ):
            raise ValueError("Agent ledger must be in its node-local runtime")
        response = await self._request(
            "GET",
            "/api/file-content",
            params={"target": "backend", "path": str(path / "outbox" / "durable-ack.json")},
        )
        response.raise_for_status()
        document = response.json()
        content = document.get("content") if isinstance(document, dict) else None
        if (
            not isinstance(content, str)
            or len(content) > 8192
            or document.get("truncated")
        ):
            raise ValueError("Agent durable ledger is unavailable or incomplete")
        anchor = json.loads(content)
        if not isinstance(anchor, dict):
            raise ValueError("Agent durable ledger must be an object")
        return anchor

    async def next_batch(self, *, after_sequence: int | None = None) -> bytes | None:
        params = {} if after_sequence is None else {"after_sequence": str(after_sequence)}
        response = await self._request(
            "GET",
            "/internal/sync/next",
            params=params,
        )
        if response.status_code == 204:
            return None
        response.raise_for_status()
        return response.content

    async def ack_received(self, received: ReceivedAck) -> None:
        from .sync import ack_document

        response = await self._request(
            "POST",
            "/internal/sync/receive",
            json=ack_document(received),
        )
        if response.status_code in {404, 405}:
            response = await self._request(
                "POST",
                "/internal/sync/ack",
                json={"received": ack_document(received)},
            )
        response.raise_for_status()

    async def ack_durable(self, durable: DurableAck) -> None:
        from .sync import ack_document

        response = await self._request(
            "POST",
            "/internal/sync/durable",
            json=ack_document(durable),
        )
        if response.status_code in {404, 405}:
            received = ReceivedAck(durable.cursor, durable.batch_sha256)
            response = await self._request(
                "POST",
                "/internal/sync/ack",
                json={
                    "received": ack_document(received),
                    "durable": ack_document(durable),
                },
            )
        response.raise_for_status()

    async def set_sampling(self, *, paused: bool) -> JsonObject:
        endpoint = "/internal/sampling/pause" if paused else "/internal/sampling/resume"
        response = await self._request("POST", endpoint)
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise ValueError("cluster agent returned a non-object sampling response")
        return payload

    async def update_settings(self, settings: JsonObject) -> JsonObject:
        response = await self._request("POST", "/internal/settings", json=settings)
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise ValueError("cluster agent returned a non-object settings response")
        return payload

    async def file_cache_stats(self) -> JsonObject:
        return await self._get_json("/internal/file-cache")

    async def clear_file_cache(self) -> JsonObject:
        response = await self._request("POST", "/internal/file-cache/clear")
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise ValueError("cluster agent returned a non-object cache response")
        return payload

    async def submit_successor(self) -> JsonObject:
        response = await self._request("POST", "/internal/renewal/successor")
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise ValueError("cluster agent returned a non-object renewal response")
        return payload

    async def cancel_successor(self, expected_successor_job_id: str) -> JsonObject:
        response = await self._request(
            "POST",
            "/internal/renewal/successor/cancel",
            json={"expected_successor_job_id": expected_successor_job_id},
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise ValueError("cluster agent returned a non-object renewal response")
        return payload

    async def shutdown_agent(self) -> JsonObject:
        response = await self._request("POST", "/internal/shutdown")
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise ValueError("cluster agent returned a non-object shutdown response")
        return payload

    async def save_binary(
        self,
        *,
        target: str,
        path: str,
        content: bytes,
        overwrite: bool,
    ) -> BinarySaveResponse:
        response = await self._request(
            "POST",
            "/api/file-upload",
            params={
                "dest": dirname(path) or "/",
                "filename": basename(path),
                "target": target,
                "overwrite": "1" if overwrite else "0",
            },
            headers={"content-type": "application/pdf"},
            content=content,
        )
        try:
            payload = response.json()
        except ValueError:
            payload = {"error": response.text}
        if not isinstance(payload, dict):
            payload = {"result": payload}
        return BinarySaveResponse(response.status_code, payload)

    async def stream_request(self, request: ProxyRequest) -> ProxyResponse:
        client = self._http_client()
        target = f"{self._base_url}{request.path}"
        headers = dict(request.headers)
        if self.identity is not None:
            headers.setdefault("X-Slurm-Dashboard-Release-Token", self.identity.token)
            headers.setdefault(
                "X-Slurm-Dashboard-Agent-Instance-Id",
                self.identity.instance_id,
            )
        outbound = client.build_request(
            request.method,
            target,
            params=request.query,
            headers=headers,
            content=request.body,
            timeout=self._stream_request_timeout(request),
        )
        response = await client.send(outbound, stream=True)

        async def close() -> None:
            await asyncio.wait_for(
                response.aclose(),
                timeout=self._stream_close_timeout_seconds,
            )

        return ProxyResponse(
            status_code=response.status_code,
            headers=tuple(response.headers.multi_items()),
            body=response.aiter_raw(),
            aclose=close,
        )

    def _stream_request_timeout(self, request: ProxyRequest) -> httpx.Timeout:
        timeout = self._stream_timeout
        if request.method != "GET" or request.path != "/api/directory-sizes":
            return timeout

        # The Agent returns a complete JSON reply after up to eight serial scans.
        # Leave room for its remote helper and tunnel without extending other I/O.
        paths = [value for key, value in request.query if key == "path"][:8]
        try:
            scan_seconds = int(dict(request.query).get("timeout", "30"))
        except ValueError:
            return timeout
        if not paths or not 1 <= scan_seconds <= 600:
            return timeout
        read_budget = len(set(paths)) * (scan_seconds + 30.0)
        return httpx.Timeout(
            connect=timeout.connect,
            read=max(timeout.read or 0.0, read_budget),
            write=timeout.write,
            pool=timeout.pool,
        )

    async def _get_json(self, path: str, *, fence_instance: bool = True) -> JsonObject:
        response = await self._request("GET", path, fence_instance=fence_instance)
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise ValueError("cluster agent returned a non-object JSON response")
        return payload

    async def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        fence_instance = bool(kwargs.pop("fence_instance", True))
        headers = dict(kwargs.pop("headers", {}))
        if self.identity is not None:
            headers.setdefault("X-Slurm-Dashboard-Release-Token", self.identity.token)
            if fence_instance:
                headers.setdefault(
                    "X-Slurm-Dashboard-Agent-Instance-Id",
                    self.identity.instance_id,
                )
        kwargs["headers"] = headers
        if self._owns_client:
            kwargs.setdefault("timeout", 10.0)
        return await self._http_client().request(
            method,
            f"{self._base_url}{path}",
            **kwargs,
        )

    def _http_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=None, trust_env=False)
        return self._client

    async def aclose(self) -> None:
        if not self._owns_client or self._client is None:
            return
        client, self._client = self._client, None
        await asyncio.wait_for(
            client.aclose(),
            timeout=self._stream_close_timeout_seconds,
        )


def without_hop_by_hop_headers(headers: Iterable[tuple[str, str]]) -> tuple[tuple[str, str], ...]:
    """Keep entity/range headers but remove HTTP connection-level headers."""
    blocked = {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
    }
    return tuple((name, value) for name, value in headers if name.lower() not in blocked)
