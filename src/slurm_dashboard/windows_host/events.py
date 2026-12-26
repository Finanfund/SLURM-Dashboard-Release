"""Host-side WebSocket fan-out for cached agent snapshot events."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, Protocol

from fastapi import WebSocket

from .client import JsonObject


class AgentEventSource(Protocol):
    def events(self) -> AsyncIterator[JsonObject]: ...


class SnapshotClient(Protocol):
    async def snapshot(self) -> JsonObject: ...


@dataclass(slots=True)
class _ClientMailbox:
    queue: asyncio.Queue[JsonObject]
    task: asyncio.Task[None] | None = None


class PollingAgentEventSource:
    """Turn the agent snapshot endpoint into a live, reconnecting event stream."""

    def __init__(self, client: SnapshotClient, *, interval_seconds: float = 10.0) -> None:
        self._client = client
        self._interval_seconds = max(0.1, interval_seconds)

    async def events(self) -> AsyncIterator[JsonObject]:
        while True:
            try:
                snapshot = await self._client.snapshot()
            except asyncio.CancelledError:
                raise
            except Exception:
                # The SyncWorker owns the durable-sync state machine. Snapshot
                # polling must never overwrite PendingDecision/Backpressure.
                yield {}
            else:
                yield {"snapshot": snapshot}
            await asyncio.sleep(self._interval_seconds)


class SnapshotBroadcaster:
    """Merges the newest agent snapshot with local connection/sync state."""

    def __init__(self, on_snapshot: Callable[[JsonObject], None] | None = None) -> None:
        self._snapshot: JsonObject = {"error": "No data yet"}
        self._has_snapshot = False
        self._clients: dict[WebSocket, _ClientMailbox] = {}
        self._sync_state = "offline"
        self._task: asyncio.Task[None] | None = None
        self._on_snapshot = on_snapshot
        self._source_active = False

    @property
    def client_count(self) -> int:
        return len(self._clients)

    @property
    def source_active(self) -> bool:
        return self._source_active

    def current(self) -> JsonObject:
        result = dict(self._snapshot)
        result["_host_connection"] = {
            "sync_state": self._sync_state,
            "websocket_clients": len(self._clients),
            "event_source": self._source_active,
        }
        return result

    def latest_snapshot(self) -> JsonObject | None:
        """Return the raw cached snapshot without browser connection metadata."""
        return dict(self._snapshot) if self._has_snapshot else None

    async def publish(self, event: Mapping[str, Any]) -> None:
        snapshot = event.get("snapshot")
        if isinstance(snapshot, Mapping):
            self._snapshot = dict(snapshot)
            self._has_snapshot = True
            if self._on_snapshot is not None:
                self._on_snapshot(self._snapshot)
        elif any(key != "sync_state" for key in event):
            self._snapshot = dict(event)
            self._has_snapshot = True
            if self._on_snapshot is not None:
                self._on_snapshot(self._snapshot)
        if isinstance(event.get("sync_state"), str):
            self._sync_state = event["sync_state"]
        await self._broadcast()

    async def attach(self, websocket: WebSocket) -> None:
        if websocket in self._clients:
            return
        mailbox = _ClientMailbox(asyncio.Queue(maxsize=1))
        self._clients[websocket] = mailbox
        self._enqueue(mailbox, self.current())
        mailbox.task = asyncio.create_task(self._send_client(websocket, mailbox))
        mailbox.task.add_done_callback(self._consume_sender_result)

    def detach(self, websocket: WebSocket) -> None:
        mailbox = self._clients.pop(websocket, None)
        if mailbox is None or mailbox.task is None:
            return
        if mailbox.task is not asyncio.current_task():
            mailbox.task.cancel()

    def start(self, source: AgentEventSource | None) -> None:
        if source is not None and self._task is None:
            self._source_active = True
            self._task = asyncio.create_task(self._consume(source))

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        self._source_active = False

    async def _consume(self, source: AgentEventSource) -> None:
        try:
            async for event in source.events():
                await self.publish(event)
        except asyncio.CancelledError:
            raise
        except Exception:
            self._source_active = False
            self._sync_state = "degraded"
            await self._broadcast()
        else:
            self._source_active = False
            await self._broadcast()

    async def _broadcast(self) -> None:
        message = self.current()
        for mailbox in tuple(self._clients.values()):
            self._enqueue(mailbox, message)

    @staticmethod
    def _enqueue(mailbox: _ClientMailbox, message: JsonObject) -> None:
        if mailbox.queue.full():
            with suppress(asyncio.QueueEmpty):
                mailbox.queue.get_nowait()
        mailbox.queue.put_nowait(message)

    async def _send_client(
        self,
        websocket: WebSocket,
        mailbox: _ClientMailbox,
    ) -> None:
        try:
            while True:
                await websocket.send_json(await mailbox.queue.get())
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        finally:
            if self._clients.get(websocket) is mailbox:
                self._clients.pop(websocket, None)

    @staticmethod
    def _consume_sender_result(task: asyncio.Task[None]) -> None:
        with suppress(asyncio.CancelledError, Exception):
            task.result()
