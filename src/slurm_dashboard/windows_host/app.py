"""FastAPI application factory for the local Windows dashboard host."""

from __future__ import annotations

import asyncio
import inspect
import ipaddress
import json
import logging
import re
import secrets
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from time import monotonic
from typing import Any

import httpx
from fastapi import FastAPI, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import (
    FileResponse,
    HTMLResponse,
    JSONResponse,
    RedirectResponse,
    Response,
    StreamingResponse,
)
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field, ValidationError
from starlette.background import BackgroundTask
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.middleware.sessions import SessionMiddleware
from starlette.types import ASGIApp

from ..shared.job_ids import JOB_ID_RE as _JOB_ID_RE
from ..shared.protocol import Cursor
from .access import AccessPolicy, AccessSurface
from .audit import AuditSink, configure_logging
from .cache import ByteLRUCache
from .client import (
    AgentIdentityExpectation,
    ClusterClient,
    HttpTunnelClusterClient,
    OfflineClusterClient,
    ProxyRequest,
    ProxyResponse,
    without_hop_by_hop_headers,
)
from .cluster_lifecycle import (
    ClusterLifecycleController,
    LifecycleBusyError,
    LifecycleConflictError,
    LifecycleError,
    LifecyclePreferences,
    SwitchableClusterClient,
    lifecycle_launch_options,
)
from .compatibility import dynamic_routes
from .config import RuntimeConfig
from .credentials import CredentialRepository, HostCredentials
from .events import AgentEventSource, PollingAgentEventSource, SnapshotBroadcaster
from .file_api import local_file_response, register_file_operation_routes
from .file_operations import FileOperationManager, FileOperationStore
from .history_projection import HistoryQueryTooLarge, LocalHistoryProjection
from .history_usage import HistoryUsageTooLarge, UsageRange, parse_granularity
from .local_files import LocalAlreadyExists, LocalFileService
from .markdown import LocalPdfRepository, PdfRenderer, PlaywrightPdfRenderer, PrintDocumentStore
from .settings import HOST_ONLY_SETTING_KEYS, LocalSettingsRepository, SettingsPatch
from .sync import BatchStore, SyncState, SyncWorker

_NODE_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_LOGGER = logging.getLogger(__name__)


class RemotePasswordPatch(BaseModel):
    password: str = Field(min_length=8, max_length=256)


@dataclass(slots=True)
class HostState:
    settings: LocalSettingsRepository
    cache: ByteLRUCache[str, Any]
    cluster_client: ClusterClient
    credentials: HostCredentials
    documents: PrintDocumentStore
    pdf_repository: LocalPdfRepository
    broadcaster: SnapshotBroadcaster
    history: LocalHistoryProjection
    local_files: LocalFileService
    file_operations: FileOperationManager
    lifecycle: ClusterLifecycleController | None = None
    sync_worker: SyncWorker | None = None
    paused: bool = False
    audit: AuditSink | None = None
    cluster_status: dict[str, Any] | None = None
    cluster_status_cached_at: float = 0.0


class AuthMiddleware(BaseHTTPMiddleware):
    """v3-compatible session guard for HTTP; WebSocket checks itself."""

    def __init__(self, app: ASGIApp, *, access_policy: AccessPolicy) -> None:
        super().__init__(app)
        self._access_policy = access_policy

    async def dispatch(self, request: Request, call_next: Any) -> Any:
        path = request.url.path
        if self._access_policy.surface(request.scope) is AccessSurface.INVALID:
            return JSONResponse({"error": "Invalid listener"}, status_code=421)
        if (
            path in {"/login", "/logout"}
            or path.startswith("/static/")
            or path.startswith("/_internal/markdown-print/")
        ):
            return await call_next(request)
        if not self._access_policy.is_authenticated(request.scope, request.session):
            if path.startswith("/api/"):
                return JSONResponse(
                    {"error": "Unauthorized", "detail": "Please log in first."}, status_code=401
                )
            return RedirectResponse(f"/login?next={path}", status_code=303)
        return await call_next(request)


def create_app(
    config: RuntimeConfig,
    cluster_client: ClusterClient | None = None,
    agent_event_source: AgentEventSource | None = None,
    pdf_renderer: PdfRenderer | None = None,
    sync_store: BatchStore | None = None,
    runtime_supervisor: Any | None = None,
    lifecycle_controller: ClusterLifecycleController | None = None,
    local_file_service: LocalFileService | None = None,
    file_operation_manager: FileOperationManager | None = None,
    on_first_run_credentials: Callable[[HostCredentials, Path], None] | None = None,
    access_policy: AccessPolicy | None = None,
) -> FastAPI:
    """Build an import-pure app. Mutable runtime directories appear only in lifespan."""
    credential_repository = CredentialRepository(config.paths.credentials_file)
    previous_credentials: HostCredentials | None = None
    if access_policy is None:
        previous_credentials = credential_repository.load()
        credentials = HostCredentials(
            access_password=(
                config.access_password
                or (
                    previous_credentials.access_password
                    if previous_credentials
                    else secrets.token_urlsafe(24)
                )
            ),
            session_secret=(
                config.session_secret
                or (
                    previous_credentials.session_secret
                    if previous_credentials
                    else secrets.token_urlsafe(32)
                )
            ),
        )
        selected_access_policy = AccessPolicy.legacy(credentials.access_password)
    else:
        if not config.session_secret:
            raise ValueError("dual-listener access requires an explicit session secret")
        credentials = HostCredentials(access_password="", session_secret=config.session_secret)
        selected_access_policy = access_policy
    selected_client = cluster_client
    if selected_client is None:
        if config.agent_enabled:
            identity = AgentIdentityExpectation(
                token=config.agent_token or "",
                dataset_id=config.expected_dataset_id or "",
                release_sha256=config.expected_release_sha256 or "",
                instance_id=config.expected_instance_id or "",
                job_id=config.expected_job_id,
                hostname=config.expected_hostname,
            )
            selected_client = HttpTunnelClusterClient(
                config.agent_base_url,
                identity=identity,
            )
        else:
            selected_client = OfflineClusterClient()
    cache: ByteLRUCache[str, Any] = ByteLRUCache(
        high_watermark_bytes=config.cache_high_watermark_bytes,
        low_watermark_bytes=config.cache_low_watermark_bytes,
    )

    def cache_snapshot(snapshot: dict[str, Any]) -> None:
        cache.put(
            "snapshot",
            dict(snapshot),
            weight_bytes=len(json.dumps(snapshot, ensure_ascii=False).encode("utf-8")),
        )

    selected_local_files = local_file_service or LocalFileService(
        archive_root=config.paths.cache_dir / "local-archives"
    )
    selected_file_operations = file_operation_manager or FileOperationManager(
        store=FileOperationStore(config.paths.file_operations_db),
        local_files=selected_local_files,
        cluster_client=selected_client,
        fallback_trash_root=config.paths.trash_dir,
    )
    state = HostState(
        settings=LocalSettingsRepository(config.paths.settings_file),
        cache=cache,
        cluster_client=selected_client,
        credentials=credentials,
        documents=PrintDocumentStore(),
        pdf_repository=LocalPdfRepository(
            config.paths.render_dir,
            max_bytes=config.rendered_pdf_max_bytes,
            max_entries=config.rendered_pdf_max_entries,
        ),
        broadcaster=SnapshotBroadcaster(on_snapshot=cache_snapshot),
        history=LocalHistoryProjection(config.paths.history_dir / "projection.sqlite3"),
        local_files=selected_local_files,
        file_operations=selected_file_operations,
        lifecycle=lifecycle_controller,
    )
    selected_pdf_renderer = pdf_renderer or PlaywrightPdfRenderer().render
    history_read_slots = asyncio.Semaphore(2)

    async def history_response(request: Request, read: Callable[[], Any]) -> Response:
        # Bound expensive reads/JSON encoding, including abandoned browser tabs.
        # Check disconnect after admission so obsolete queued work does not hit SSD.
        async with history_read_slots:
            if await request.is_disconnected():
                return Response(status_code=499)
            work = asyncio.create_task(asyncio.to_thread(lambda: JSONResponse(read())))
            try:
                return await asyncio.shield(work)
            except asyncio.CancelledError:
                # Cancelling a browser request cannot stop a running SQLite
                # thread. Retain its admission slot until that thread finishes.
                with suppress(Exception):
                    await work
                raise
            except (HistoryQueryTooLarge, HistoryUsageTooLarge) as exc:
                return JSONResponse(status_code=413, content={"error": str(exc)})

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        nonlocal history_read_slots
        history_read_slots = asyncio.Semaphore(2)
        config.paths.ensure_runtime_dirs()
        state.settings.migrate_once(config.legacy_settings_file)
        if not selected_access_policy.is_dual_listener:
            state.credentials, credentials_created = (
                credential_repository.load_or_create_with_status(
                    access_password=credentials.access_password,
                    session_secret=credentials.session_secret,
                )
            )
            if (
                credentials_created
                and previous_credentials is None
                and config.access_password is None
                and on_first_run_credentials is not None
            ):
                on_first_run_credentials(state.credentials, config.paths.credentials_file)
        state.audit = configure_logging(
            config.paths.application_log_file,
            config.paths.audit_log_file,
        )
        state.audit.write("host_started", cluster_name=config.cluster_name)

        async def update_sync_state(sync_state: SyncState) -> None:
            if sync_state is SyncState.ONLINE:
                try:
                    await state.cluster_client.update_settings(
                        _agent_settings(state.settings.load())
                    )
                except Exception as exc:
                    _audit(state, "agent_settings_sync_failed", error=str(exc))
            await state.broadcaster.publish({"sync_state": sync_state.value})
            if state.lifecycle is not None:
                state.lifecycle.observe_sync_state(sync_state.value)

        store: BatchStore
        if sync_store is None:
            from .persistence.store import SegmentStore

            store = SegmentStore(config.paths.history_dir)
        else:
            store = sync_store
        await asyncio.to_thread(state.history.open)
        durable_records = getattr(store, "iter_durable_records", None)
        if callable(durable_records):
            await asyncio.to_thread(store.open)
            durable_records_after = getattr(store, "iter_durable_records_after", None)
            if callable(durable_records_after):
                applied = await asyncio.to_thread(state.history.applied_cursors)
                records = durable_records_after(applied)
            else:
                records = durable_records()
            await asyncio.to_thread(lambda: state.history.catch_up(records))

        def refresh_history_gaps() -> None:
            gaps = getattr(store, "gap_markers", None)
            if callable(gaps):
                state.history.set_gap_markers(gaps())

        await asyncio.to_thread(refresh_history_gaps)
        state.sync_worker = SyncWorker(
            store=store,
            adapter=state.cluster_client,
            enabled=(config.agent_enabled and config.sync_enabled and state.lifecycle is None),
            on_state=update_sync_state,
            on_records_received=state.history.preview,
            on_records_durable=state.history.apply,
            on_gaps_changed=refresh_history_gaps,
            flush_seconds=config.durable_flush_seconds,
            flush_bytes=config.durable_flush_bytes,
            flush_records=config.durable_flush_records,
            source_envelope_max_bytes=config.durable_source_envelope_max_bytes,
        )

        async def start_lifecycle_data_plane() -> None:
            if state.sync_worker is not None:
                state.sync_worker.enabled = True
                await state.sync_worker.start()
            state.broadcaster.start(
                PollingAgentEventSource(
                    state.cluster_client,
                    interval_seconds=config.refresh_interval_seconds,
                )
            )

        async def stop_lifecycle_data_plane() -> None:
            await state.broadcaster.stop()
            if state.sync_worker is not None:
                state.sync_worker.enabled = False
                await state.sync_worker.stop()
            await state.broadcaster.publish({"sync_state": "offline"})

        async def drain_lifecycle_data_plane() -> None:
            if state.sync_worker is None:
                raise RuntimeError("Cluster history synchronization is unavailable")
            await state.sync_worker.drain(timeout_seconds=120.0)

        if state.lifecycle is not None:
            bind_cursor = getattr(state.lifecycle, "bind_durable_cursor_provider", None)
            if callable(bind_cursor):

                def durable_cursor_for_provisioning(dataset_id: str) -> Cursor | None:
                    # Stopping the lifecycle data plane closes the sync store.
                    # Explicit replacement provisioning still needs its durable
                    # predecessor before the data plane is started again.
                    store.open()
                    return store.durable_cursor(dataset_id)

                bind_cursor(durable_cursor_for_provisioning)
            state.lifecycle.bind_data_plane(
                start=start_lifecycle_data_plane,
                stop=stop_lifecycle_data_plane,
                drain=drain_lifecycle_data_plane,
            )
            await state.lifecycle.start()
        if config.supervisor_enabled and runtime_supervisor is not None:
            await _maybe_await(runtime_supervisor.start())
        if state.lifecycle is None:
            await state.sync_worker.start()
        if config.agent_enabled and state.lifecycle is None and agent_event_source is None:
            try:
                await state.cluster_client.update_settings(_agent_settings(state.settings.load()))
            except Exception as exc:
                _audit(state, "agent_settings_sync_failed", error=str(exc))
            try:
                snapshot = await state.cluster_client.snapshot()
                worker_state = (
                    state.sync_worker.state.value
                    if state.sync_worker is not None
                    else SyncState.ONLINE.value
                )
                await state.broadcaster.publish({"snapshot": snapshot, "sync_state": worker_state})
            except Exception:
                await state.broadcaster.publish({"sync_state": "degraded"})
        elif config.agent_enabled:
            await state.broadcaster.publish({"sync_state": "connecting"})
        else:
            await state.broadcaster.publish({"sync_state": "offline"})
        await state.file_operations.start()
        if state.lifecycle is None:
            state.broadcaster.start(agent_event_source)
        try:
            yield
        finally:
            if state.lifecycle is not None:
                await state.lifecycle.close()
            await state.broadcaster.stop()
            await state.file_operations.close()
            if state.sync_worker is not None:
                await state.sync_worker.stop()
            await asyncio.to_thread(state.history.close)
            if config.supervisor_enabled and runtime_supervisor is not None:
                await _maybe_await(runtime_supervisor.stop())
            close_client = getattr(state.cluster_client, "aclose", None)
            if callable(close_client):
                await _maybe_await(close_client())
            if state.audit is not None:
                state.audit.write("host_stopped")
                state.audit.close()

    app = FastAPI(
        title="科研资源管理器",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
    )
    app.state.host = state
    app.mount("/static", StaticFiles(directory=config.paths.static_dir), name="static")
    templates = Jinja2Templates(directory=str(config.paths.template_dir))
    app.add_middleware(AuthMiddleware, access_policy=selected_access_policy)
    app.add_middleware(
        SessionMiddleware,
        secret_key=credentials.session_secret,
        max_age=86400 * 7,
        https_only=False,
    )

    @app.get("/login", response_class=HTMLResponse)
    async def login_page(request: Request, next: str = "/") -> Response:
        if selected_access_policy.surface(request.scope) is AccessSurface.TRUSTED_LOCAL:
            return RedirectResponse(_safe_next(next), status_code=303)
        return templates.TemplateResponse(
            request=request,
            name="login.html",
            context={"next": next, "cluster_name": config.cluster_name, "error": None},
        )

    @app.post("/login", response_class=HTMLResponse)
    async def login_submit(request: Request, next: str = "/") -> Response:
        if selected_access_policy.surface(request.scope) is AccessSurface.TRUSTED_LOCAL:
            return RedirectResponse(_safe_next(next), status_code=303)
        form = await request.form()
        if selected_access_policy.verify_password(str(form.get("password", ""))):
            selected_access_policy.authenticate_session(request.session)
            _audit(state, "login_succeeded", client=_client_address(request))
            return RedirectResponse(_safe_next(next), status_code=303)
        _audit(state, "login_failed", client=_client_address(request))
        return templates.TemplateResponse(
            request=request,
            name="login.html",
            context={
                "next": next,
                "cluster_name": config.cluster_name,
                "error": "密码错误，请重试。",  # noqa: RUF001
            },
            status_code=401,
        )

    @app.post("/logout")
    async def logout(request: Request) -> RedirectResponse:
        request.session.clear()
        _audit(state, "logout", client=_client_address(request))
        return RedirectResponse("/login", status_code=303)

    @app.get("/", response_class=HTMLResponse)
    async def index(request: Request) -> HTMLResponse:
        file_target_payload = _file_targets_from_snapshot(
            state.broadcaster.latest_snapshot(),
            file_root=str(config.agent_file_root),
            backend_hostname=str(
                getattr(getattr(state.cluster_client, "identity", None), "hostname", None)
                or config.expected_hostname
                or "agent"
            ),
            local_targets=await asyncio.to_thread(state.local_files.refresh_targets),
        )
        access_surface = selected_access_policy.surface(request.scope)
        return templates.TemplateResponse(
            request=request,
            name="index.html",
            context={
                "cluster_name": config.cluster_name,
                "refresh_interval": config.refresh_interval_seconds,
                "user_settings": state.settings.load(),
                "file_browser_root": str(config.agent_file_root),
                "file_targets": file_target_payload["targets"],
                "local_lifecycle_controls": selected_access_policy.surface(request.scope)
                in {AccessSurface.LEGACY, AccessSurface.TRUSTED_LOCAL},
                "remote_password_controls": (
                    access_surface is AccessSurface.TRUSTED_LOCAL
                    and selected_access_policy.is_dual_listener
                ),
            },
        )

    @app.websocket("/ws")
    async def websocket_endpoint(websocket: WebSocket) -> None:
        if not selected_access_policy.is_authenticated(websocket.scope, websocket.session):
            await websocket.close(code=4001)
            return
        await websocket.accept()
        try:
            await state.broadcaster.attach(websocket)
            while True:
                await websocket.receive_text()
        except WebSocketDisconnect:
            pass
        finally:
            state.broadcaster.detach(websocket)

    @app.post("/api/server/pause")
    async def server_pause(request: Request) -> Response:
        if selected_access_policy.surface(request.scope) is AccessSurface.REMOTE_AUTHENTICATED:
            return JSONResponse(status_code=403, content={"error": "local access required"})
        if not _cluster_client_active(config, state):
            return JSONResponse(
                status_code=503,
                content={"error": "Cluster agent is not enabled"},
            )
        try:
            result = await state.cluster_client.set_sampling(paused=True)
        except Exception as exc:
            return JSONResponse(status_code=503, content={"error": str(exc)})
        state.paused = True
        state.cluster_status = None
        _invalidate_client_status(state.cluster_client)
        _audit(state, "server_paused")
        return JSONResponse(result)

    @app.post("/api/server/resume")
    async def server_resume(request: Request) -> Response:
        if selected_access_policy.surface(request.scope) is AccessSurface.REMOTE_AUTHENTICATED:
            return JSONResponse(status_code=403, content={"error": "local access required"})
        if not _cluster_client_active(config, state):
            return JSONResponse(
                status_code=503,
                content={"error": "Cluster agent is not enabled"},
            )
        try:
            result = await state.cluster_client.set_sampling(paused=False)
        except Exception as exc:
            return JSONResponse(status_code=503, content={"error": str(exc)})
        state.paused = False
        state.cluster_status = None
        _invalidate_client_status(state.cluster_client)
        _audit(state, "server_resumed")
        return JSONResponse(result)

    @app.get("/api/server/status")
    async def server_status() -> dict[str, Any]:
        if _cluster_client_active(config, state):
            status_max_age = max(1.0, float(config.refresh_interval_seconds))
            cached_status = getattr(state.cluster_client, "cached_status", None)
            client_status = (
                cached_status(max_age_seconds=status_max_age) if callable(cached_status) else None
            )
            if isinstance(client_status, dict):
                tunnel = client_status
                state.cluster_status = dict(tunnel)
                state.cluster_status_cached_at = monotonic()
            elif (
                state.cluster_status is not None
                and monotonic() - state.cluster_status_cached_at < status_max_age
            ):
                tunnel = dict(state.cluster_status)
            else:
                try:
                    tunnel = await state.cluster_client.status()
                except Exception as exc:
                    tunnel = {"state": "degraded", "detail": str(exc)}
                state.cluster_status = dict(tunnel)
                state.cluster_status_cached_at = monotonic()
        else:
            tunnel = {"state": "offline", "detail": "Cluster agent is disabled"}
        return {
            "paused": state.paused,
            "refresh_interval": config.refresh_interval_seconds,
            "lifecycle": {
                "enabled": state.lifecycle is not None or runtime_supervisor is not None,
                "last_error": (
                    getattr(runtime_supervisor, "last_error", None)
                    if runtime_supervisor is not None
                    else None
                ),
            },
            "collector_loop": {
                "state": (
                    state.sync_worker.state.value if state.sync_worker is not None else "offline"
                ),
                "last_error": (
                    state.sync_worker.last_error if state.sync_worker is not None else None
                ),
            },
            "user_settings": state.settings.load(),
            "clients": state.broadcaster.client_count,
            "cluster_tunnel": tunnel,
        }

    @app.get("/api/system/connection")
    async def cluster_connection_status() -> dict[str, Any]:
        if state.lifecycle is None:
            online = _cluster_client_active(config, state)
            return {
                "state": "online" if online else "unconfigured",
                "revision": 0,
                "observed_at": monotonic(),
                "configured": online,
                "preferences": {
                    "node": config.expected_hostname or config.lifecycle_default_node,
                    "partition": config.lifecycle_default_partition,
                    "walltime": config.lifecycle_default_walltime,
                    "auto_renew": True,
                },
                "launch_options": lifecycle_launch_options(),
                "job_id": config.expected_job_id,
                "job_state": "RUNNING" if online else None,
                "job_reason": "",
                "successor_job_id": None,
                "compute_node": config.expected_hostname,
                "requested_walltime_seconds": 0,
                "remaining_walltime_seconds": None,
                "backend_runtime_seconds": 0,
                "auto_renew": True,
                "health_reason": "Static Agent configuration" if online else "",
                "handoff": {
                    "state": "unavailable",
                    "current_job_id": config.expected_job_id,
                    "current_node": config.expected_hostname,
                    "current_started_at": None,
                    "successor_job_id": None,
                    "successor_job_state": None,
                    "successor_node": config.expected_hostname,
                    "dependency": None,
                    "expected_at": None,
                    "expected_in_seconds": None,
                    "time_source": "unavailable",
                    "successor_walltime_seconds": 0,
                    "manual_submission_supported": False,
                    "manual_cancellation_supported": False,
                    "detail": "Dynamic lifecycle is disabled",
                    "previous_job_id": None,
                    "last_handoff_at": None,
                },
                "operation": None,
                "switch_target": None,
                "tunnel": {"active_processes": 0, "last_error": None},
                "allowed_commands": [],
            }
        return await state.lifecycle.refresh_health()

    @app.post("/api/system/connection/check")
    async def cluster_connection_check() -> Response:
        if state.lifecycle is None:
            return JSONResponse(status_code=503, content={"error": "Dynamic lifecycle is disabled"})
        try:
            result = await state.lifecycle.check_backend()
        except LifecycleError as exc:
            return _lifecycle_error_response(exc)
        return JSONResponse(status_code=202, content=result)

    @app.post("/api/system/connection/force-stop")
    async def cluster_connection_force_stop(request: Request) -> Response:
        if state.lifecycle is None:
            return JSONResponse(status_code=503, content={"error": "Dynamic lifecycle is disabled"})
        try:
            body = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError):
            return JSONResponse(status_code=400, content={"error": "invalid JSON body"})
        job_id = body.get("confirm_job_id") if isinstance(body, dict) else None
        if not isinstance(job_id, str) or not job_id.isdigit():
            return JSONResponse(status_code=422, content={"error": "confirm_job_id is required"})
        try:
            result = await state.lifecycle.force_stop_backend(job_id)
        except LifecycleError as exc:
            return _lifecycle_error_response(exc)
        _audit(state, "cluster_backend_force_stop_requested", job_id=job_id,
               unsynced_data_may_be_lost=True)
        return JSONResponse(status_code=202, content=result)

    @app.post("/api/system/connection/connect")
    async def cluster_connection_connect(request: Request) -> Response:
        if state.lifecycle is None:
            return JSONResponse(status_code=503, content={"error": "Dynamic lifecycle is disabled"})
        try:
            body = await request.json()
            preferences = LifecyclePreferences.model_validate(body)
            result = await state.lifecycle.connect(preferences)
        except ValidationError as exc:
            return JSONResponse(
                status_code=422,
                content={"detail": exc.errors(include_context=False)},
            )
        except (json.JSONDecodeError, UnicodeDecodeError):
            return JSONResponse(status_code=400, content={"error": "invalid JSON body"})
        except (LifecycleBusyError, LifecycleError) as exc:
            return _lifecycle_error_response(exc)
        _audit(state, "cluster_connection_requested", preferences=preferences.model_dump())
        return JSONResponse(status_code=202, content=result)

    @app.post("/api/system/connection/reconnect")
    async def cluster_connection_reconnect() -> Response:
        if state.lifecycle is None:
            return JSONResponse(status_code=503, content={"error": "Dynamic lifecycle is disabled"})
        try:
            result = await state.lifecycle.reconnect()
        except (LifecycleBusyError, LifecycleError) as exc:
            return _lifecycle_error_response(exc)
        _audit(state, "cluster_reconnect_requested")
        return JSONResponse(status_code=202, content=result)

    @app.post("/api/system/connection/disconnect")
    async def cluster_connection_disconnect() -> Response:
        if state.lifecycle is None:
            return JSONResponse(status_code=503, content={"error": "Dynamic lifecycle is disabled"})
        try:
            result = await state.lifecycle.disconnect()
        except (LifecycleBusyError, LifecycleError) as exc:
            return _lifecycle_error_response(exc)
        _audit(state, "cluster_disconnected", remote_job_preserved=True)
        return JSONResponse(content=result)

    @app.post("/api/system/connection/cancel")
    async def cluster_connection_cancel() -> Response:
        if state.lifecycle is None:
            return JSONResponse(status_code=503, content={"error": "Dynamic lifecycle is disabled"})
        try:
            result = await state.lifecycle.cancel_operation()
        except (LifecycleBusyError, LifecycleError) as exc:
            return _lifecycle_error_response(exc)
        _audit(state, "cluster_lifecycle_operation_canceled")
        return JSONResponse(content=result)

    @app.post("/api/system/connection/stop")
    async def cluster_connection_stop(request: Request) -> Response:
        if state.lifecycle is None:
            return JSONResponse(status_code=503, content={"error": "Dynamic lifecycle is disabled"})
        try:
            body = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError):
            return JSONResponse(status_code=400, content={"error": "invalid JSON body"})
        confirm_job_id = body.get("confirm_job_id") if isinstance(body, dict) else None
        if not isinstance(confirm_job_id, str):
            return JSONResponse(status_code=422, content={"error": "confirm_job_id is required"})
        try:
            result = await state.lifecycle.stop_backend(confirm_job_id)
        except (LifecycleBusyError, LifecycleError) as exc:
            return _lifecycle_error_response(exc)
        _audit(state, "cluster_backend_stopped", job_id=confirm_job_id)
        return JSONResponse(content=result)

    @app.post("/api/system/connection/successor")
    async def cluster_connection_successor(request: Request) -> Response:
        if state.lifecycle is None:
            return JSONResponse(status_code=503, content={"error": "Dynamic lifecycle is disabled"})
        try:
            body = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError):
            return JSONResponse(status_code=400, content={"error": "invalid JSON body"})
        expected_job_id = body.get("expected_job_id") if isinstance(body, dict) else None
        if not isinstance(expected_job_id, str) or not expected_job_id.isdigit():
            return JSONResponse(status_code=422, content={"error": "expected_job_id is required"})
        try:
            result = await state.lifecycle.request_successor(expected_job_id)
        except (LifecycleBusyError, LifecycleError) as exc:
            return _lifecycle_error_response(exc)
        successor = result.get("successor_job_id")
        handoff = result.get("handoff")
        _audit(
            state,
            "cluster_successor_requested",
            current_job_id=expected_job_id,
            successor_job_id=successor,
            handoff_state=(handoff.get("state") if isinstance(handoff, dict) else None),
        )
        status_code = (
            202 if isinstance(handoff, dict) and handoff.get("state") == "uncertain" else 200
        )
        return JSONResponse(status_code=status_code, content=result)

    @app.post("/api/system/connection/successor/cancel")
    async def cluster_connection_successor_cancel(request: Request) -> Response:
        if state.lifecycle is None:
            return JSONResponse(status_code=503, content={"error": "Dynamic lifecycle is disabled"})
        try:
            body = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError):
            return JSONResponse(status_code=400, content={"error": "invalid JSON body"})
        expected_job_id = body.get("expected_job_id") if isinstance(body, dict) else None
        expected_successor_job_id = (
            body.get("expected_successor_job_id") if isinstance(body, dict) else None
        )
        if not isinstance(expected_job_id, str) or not expected_job_id.isdigit():
            return JSONResponse(status_code=422, content={"error": "expected_job_id is required"})
        if (
            not isinstance(expected_successor_job_id, str)
            or not expected_successor_job_id.isdigit()
        ):
            return JSONResponse(
                status_code=422,
                content={"error": "expected_successor_job_id is required"},
            )
        try:
            result = await state.lifecycle.cancel_successor(
                expected_job_id,
                expected_successor_job_id,
            )
        except (LifecycleBusyError, LifecycleError) as exc:
            return _lifecycle_error_response(exc)
        _audit(
            state,
            "cluster_successor_canceled",
            current_job_id=expected_job_id,
            successor_job_id=expected_successor_job_id,
        )
        return JSONResponse(content=result)

    @app.post("/api/system/connection/switch")
    async def cluster_connection_switch(request: Request) -> Response:
        if state.lifecycle is None:
            return JSONResponse(status_code=503, content={"error": "Dynamic lifecycle is disabled"})
        try:
            body = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError):
            return JSONResponse(status_code=400, content={"error": "invalid JSON body"})
        if not isinstance(body, dict):
            return JSONResponse(status_code=422, content={"error": "JSON object is required"})
        expected_job_id = body.get("expected_job_id")
        if not isinstance(expected_job_id, str) or not expected_job_id.isdigit():
            return JSONResponse(status_code=422, content={"error": "expected_job_id is required"})
        try:
            preferences = LifecyclePreferences.model_validate(
                {key: value for key, value in body.items() if key != "expected_job_id"}
            )
            result = await state.lifecycle.switch_backend(expected_job_id, preferences)
        except ValidationError as exc:
            return JSONResponse(
                status_code=422,
                content={"detail": exc.errors(include_context=False)},
            )
        except (LifecycleBusyError, LifecycleError) as exc:
            return _lifecycle_error_response(exc)
        _audit(
            state,
            "cluster_backend_switch_requested",
            current_job_id=expected_job_id,
            preferences=preferences.model_dump(),
        )
        return JSONResponse(status_code=202, content=result)

    @app.get("/api/health")
    async def health() -> dict[str, str]:
        if _cluster_client_active(config, state):
            try:
                status = await state.cluster_client.health()
            except Exception as exc:
                return {
                    "status": "ok", "product": "slurm-dashboard-local",
                    "cluster_state": "degraded", "detail": str(exc),
                }
        else:
            status = await OfflineClusterClient().health()
        return {
            "status": "ok", "product": "slurm-dashboard-local",
            "cluster_state": status.state, "detail": status.detail,
        }

    @app.get("/api/sync/backlog")
    async def sync_backlog() -> Response:
        if state.sync_worker is None or not state.sync_worker.enabled:
            return JSONResponse(
                status_code=503,
                content={"error": "Cluster history synchronization is disabled"},
            )
        try:
            return JSONResponse(await state.sync_worker.backlog_status())
        except Exception as exc:
            return JSONResponse(status_code=503, content={"error": str(exc)})

    @app.post("/api/sync/backlog/replay")
    async def sync_backlog_replay(request: Request) -> Response:
        if state.sync_worker is None or not state.sync_worker.enabled:
            return JSONResponse(
                status_code=503,
                content={"error": "Cluster history synchronization is disabled"},
            )
        body = await request.json()
        decision_id = body.get("decision_id") if isinstance(body, dict) else None
        try:
            result = await state.sync_worker.choose_replay(
                str(decision_id or ""),
                confirm_missing=isinstance(body, dict) and body.get("confirm_missing") is True,
            )
        except ValueError as exc:
            return JSONResponse(status_code=409, content={"error": str(exc)})
        except Exception as exc:
            return JSONResponse(status_code=503, content={"error": str(exc)})
        _audit(
            state,
            "backlog_replay_selected",
            decision_id=result["decision_id"],
            through_sequence=result["through_sequence"],
            recovery=result["recovery"],
        )
        return JSONResponse(result)

    @app.post("/api/sync/backlog/discard")
    async def sync_backlog_discard(request: Request) -> Response:
        if state.sync_worker is None or not state.sync_worker.enabled:
            return JSONResponse(
                status_code=503,
                content={"error": "Cluster history synchronization is disabled"},
            )
        body = await request.json()
        decision_id = body.get("decision_id") if isinstance(body, dict) else None
        confirmed = body.get("confirm") is True if isinstance(body, dict) else False
        try:
            result = await state.sync_worker.choose_discard(
                str(decision_id or ""),
                confirmed=confirmed,
            )
        except ValueError as exc:
            return JSONResponse(status_code=409, content={"error": str(exc)})
        except Exception as exc:
            return JSONResponse(status_code=503, content={"error": str(exc)})
        _audit(
            state,
            "backlog_discard_confirmed",
            decision_id=result["decision_id"],
            gap=result["gap"],
        )
        return JSONResponse(result)

    @app.get("/api/snapshot")
    async def snapshot() -> dict[str, Any]:
        result = state.broadcaster.latest_snapshot()
        if result is None and _cluster_client_active(config, state):
            try:
                result = await state.cluster_client.snapshot()
                worker_state = (
                    state.sync_worker.state.value
                    if state.sync_worker is not None
                    else SyncState.ONLINE.value
                )
                await state.broadcaster.publish({"snapshot": result, "sync_state": worker_state})
            except Exception:
                cached = state.cache.get("snapshot")
                result = dict(cached) if isinstance(cached, dict) else {"error": "No data yet"}
                result["_host_connection"] = {
                    "sync_state": "degraded",
                    "event_source": state.broadcaster.source_active,
                }
        elif result is None:
            cached = state.cache.get("snapshot")
            result = dict(cached) if isinstance(cached, dict) else {"error": "No data yet"}
            result["_host_connection"] = {
                "sync_state": "offline",
                "event_source": state.broadcaster.source_active,
            }
        if state.paused:
            result = dict(result)
            result["_server_paused"] = True
        return result

    @app.get("/api/history/node/{node_name}")
    async def node_history(
        node_name: str,
        request: Request,
        points: int = Query(default=0, ge=0, le=100_000),
        since: float = Query(default=0, ge=0),
    ) -> Response:
        if not _NODE_NAME_RE.fullmatch(node_name):
            return JSONResponse(status_code=422, content={"error": "invalid node name"})
        return await history_response(
            request,
            lambda: {"node": node_name, "data": state.history.get_node_history(
                node_name, points=points, since=since,
            )},
        )

    @app.get("/api/history/job/{job_id}")
    async def job_history(
        job_id: str,
        request: Request,
        points: int = Query(default=0, ge=0, le=100_000),
        since: float = Query(default=0, ge=0),
    ) -> Response:
        if not _JOB_ID_RE.fullmatch(job_id):
            return JSONResponse(status_code=422, content={"error": "invalid Slurm job id"})
        return await history_response(
            request,
            lambda: {"job_id": job_id, "data": state.history.get_job_history(
                job_id, points=points, since=since,
            )},
        )

    @app.get("/api/history/job/{job_id}/manifest")
    async def job_history_manifest(
        job_id: str,
        request: Request,
        since: float = Query(default=0, ge=0),
    ) -> Response:
        if not _JOB_ID_RE.fullmatch(job_id):
            return JSONResponse(status_code=422, content={"error": "invalid Slurm job id"})
        return await history_response(
            request, lambda: state.history.job_manifest(job_id, since=since),
        )

    @app.post("/api/history/batch")
    async def history_batch(request: Request) -> Response:
        try:
            body = await request.json()
            node = body.get("node")
            raw_job_ids = body.get("job_ids", [])
            points = int(body.get("points", 300))
            since = float(body.get("since", 0))
            if node is not None and (
                not isinstance(node, str) or not _NODE_NAME_RE.fullmatch(node)
            ):
                raise ValueError("invalid node name")
            if not isinstance(raw_job_ids, list) or len(raw_job_ids) > 200:
                raise ValueError("job_ids must be a bounded list")
            job_ids = list(dict.fromkeys(str(value) for value in raw_job_ids))
            if any(not _JOB_ID_RE.fullmatch(job_id) for job_id in job_ids):
                raise ValueError("invalid Slurm job id")
            if node is None and not job_ids:
                raise ValueError("at least one node or job series is required")
            if not 0 <= points <= 100_000 or since < 0:
                raise ValueError("history query bounds are invalid")
        except (AttributeError, TypeError, ValueError, json.JSONDecodeError) as exc:
            return JSONResponse(status_code=422, content={"error": str(exc)})
        return await history_response(
            request,
            lambda: state.history.get_history_batch(node, job_ids, points=points, since=since),
        )

    @app.get("/api/history-jobs")
    async def history_jobs(
        request: Request,
        limit: int = Query(default=100, ge=0, le=100_000),
    ) -> Response:
        settings = state.settings.load()
        return await history_response(
            request,
            lambda: state.history.archived_jobs_payload(
                limit=limit, history_track_users=str(settings.get("historyTrackUsers", "")),
            ),
        )

    @app.get("/api/history/usage")
    async def history_usage(
        request: Request,
        granularity: str,
        start: str = "",
        end: str = "",
        all_history: bool = False,
    ) -> Response:
        try:
            selection = (
                parse_granularity(granularity) if all_history
                else UsageRange.parse(start, end, granularity)
            )
        except ValueError as exc:
            return JSONResponse(status_code=422, content={"error": str(exc)})
        return await history_response(
            request, lambda: state.history.archived_usage_payload(selection)
        )

    @app.get("/api/file-targets")
    async def file_targets() -> dict[str, Any]:
        identity = getattr(state.cluster_client, "identity", None)
        backend_hostname = (
            getattr(identity, "hostname", None) or config.expected_hostname or "agent"
        )
        return _file_targets_from_snapshot(
            state.broadcaster.latest_snapshot(),
            file_root=str(config.agent_file_root),
            backend_hostname=str(backend_hostname),
            local_targets=await asyncio.to_thread(state.local_files.refresh_targets),
        )

    @app.get("/api/settings")
    async def get_settings() -> dict[str, Any]:
        return state.settings.load()

    @app.post("/api/settings")
    async def save_settings(patch: SettingsPatch) -> dict[str, Any]:
        settings = state.settings.update(patch)
        if _cluster_client_active(config, state):
            try:
                await state.cluster_client.update_settings(_agent_settings(settings))
            except Exception as exc:
                _audit(state, "agent_settings_sync_failed", error=str(exc))
        _audit(state, "settings_saved", keys=sorted(patch.model_dump(exclude_unset=True)))
        return {"status": "ok", "settings": settings}

    @app.post("/api/system/remote-password")
    async def change_remote_password(request: Request, patch: RemotePasswordPatch) -> Response:
        if selected_access_policy.surface(request.scope) is not AccessSurface.TRUSTED_LOCAL:
            return JSONResponse(
                status_code=403,
                content={"error": "trusted local access required"},
            )
        try:
            generation = selected_access_policy.change_remote_password(patch.password)
        except ValueError as exc:
            return JSONResponse(status_code=422, content={"error": str(exc)})
        _audit(state, "remote_password_changed", auth_generation=generation)
        return JSONResponse({"status": "ok", "auth_generation": generation})

    @app.get("/api/bookmarks")
    async def get_bookmarks() -> dict[str, Any]:
        return {"bookmarks": state.settings.load()["bookmarks"]}

    @app.post("/api/bookmarks")
    async def save_bookmarks(request: Request) -> Response:
        body = await request.json()
        try:
            patch = SettingsPatch.model_validate({"bookmarks": body.get("bookmarks", [])})
        except (AttributeError, ValidationError) as exc:
            detail = (
                exc.errors(include_input=False, include_context=False)
                if isinstance(exc, ValidationError)
                else []
            )
            return JSONResponse(status_code=422, content={"detail": detail})
        settings = state.settings.update(patch)
        _audit(state, "bookmarks_saved", count=len(settings["bookmarks"]))
        return JSONResponse(content={"status": "ok", "bookmarks": settings["bookmarks"]})

    @app.post("/api/cache/clear")
    async def clear_cache() -> Response:
        entries = state.cache.clear()
        history_entries = await asyncio.to_thread(state.history.clear_query_cache)
        local_file_entries = state.local_files.clear_cache()
        file_entries = 0
        try:
            if _cluster_client_active(config, state):
                remote = await state.cluster_client.clear_file_cache()
                file_entries = int(remote.get("entries", 0) or 0)
        except Exception as exc:
            _audit(state, "cache_clear_failed", error=str(exc), entries=entries)
            return JSONResponse(
                status_code=503,
                content={
                    "status": "partial",
                    "error": str(exc),
                    "file_metadata_entries": 0,
                },
            )
        _audit(
            state,
            "cache_cleared",
            entries=entries,
            file_metadata_entries=file_entries,
            local_file_entries=local_file_entries,
            history_chunk_entries=history_entries,
        )
        return JSONResponse(
            {
                "status": "ok",
                "message": "运行时响应与文件元数据缓存已清除 (本地历史记录未删除)",
                "file_metadata_entries": file_entries,
                "local_file_entries": local_file_entries,
                "history_chunk_entries": history_entries,
            }
        )

    @app.get("/api/cache/stats")
    async def cache_stats() -> dict[str, Any]:
        stats = state.cache.stats()
        history = await asyncio.to_thread(state.history.stats)
        file_metadata: dict[str, Any] = {
            "entries": 0,
            "bytes": 0,
            "state": "offline",
        }
        if _cluster_client_active(config, state):
            try:
                remote = await state.cluster_client.file_cache_stats()
                raw_cache = remote.get("cache")
                if isinstance(raw_cache, dict):
                    file_metadata = dict(raw_cache)
                    file_metadata["state"] = str(remote.get("state", "ready"))
            except Exception as exc:
                file_metadata = {"entries": 0, "bytes": 0, "state": "degraded", "error": str(exc)}
        total_points = int(history["node_points"]) + int(history["job_points"])
        return {
            "memory": {"entries": stats.entries, "bytes": stats.bytes},
            "watermarks": {
                "high_bytes": stats.high_watermark_bytes,
                "low_bytes": stats.low_watermark_bytes,
            },
            "history": history,
            "file_metadata": file_metadata,
            # Flat v3-compatible fields keep the settings footer stable while the
            # nested fields remain the canonical, typed contract.
            "disk_size_mb": round(int(history["database_bytes"]) / (1024 * 1024), 2),
            "batch_files": int(history["chunk_count"]),
            "total_points": total_points,
            "pending_points": int(history["hot_points"]),
            "first_timestamp": history["first_timestamp"],
        }

    @app.get("/api/log/{job_id}")
    async def archived_job_log(
        job_id: str,
        log_type: str = Query(default="stdout", pattern="^(stdout|stderr)$"),
        lines: int = Query(default=200, ge=1, le=5000),
        before: int | None = Query(default=None, ge=0),
        after: int | None = Query(default=None, ge=0),
        chunk_bytes: int | None = Query(default=None, ge=4096, le=1024 * 1024),
        path: str | None = Query(default=None, max_length=4096),
    ) -> Response:
        if not _JOB_ID_RE.fullmatch(job_id):
            return JSONResponse(status_code=422, content={"error": "invalid Slurm job id"})
        indexed_job = await asyncio.to_thread(state.history.get_job, job_id)
        query: list[tuple[str, str]] = [
            ("log_type", log_type),
            ("lines", str(lines)),
        ]
        if before is not None:
            query.append(("before", str(before)))
        if after is not None:
            query.append(("after", str(after)))
        if chunk_bytes is not None:
            query.append(("chunk_bytes", str(chunk_bytes)))
        if path:
            if not path.startswith("/") or "\x00" in path:
                return JSONResponse(status_code=422, content={"error": "请输入集群文件的绝对路径"})
            query.append(("path", path))
        elif indexed_job is not None:
            archived_path = str(indexed_job.get(f"{log_type}_path", "") or "")
            if archived_path:
                query.append(("path", archived_path))
        proxy_client = (
            state.cluster_client
            if _cluster_client_active(config, state)
            else OfflineClusterClient()
        )
        proxied = await proxy_client.stream_request(
            ProxyRequest(
                method="GET",
                path=f"/api/log/{job_id}",
                query=tuple(query),
                headers=(),
                body=_empty_stream(),
            )
        )
        return StreamingResponse(
            proxied.body,
            status_code=proxied.status_code,
            headers=dict(without_hop_by_hop_headers(proxied.headers)),
            background=BackgroundTask(proxied.aclose),
        )

    @app.get("/_internal/markdown-print/{token}", response_class=HTMLResponse)
    async def markdown_print_page(request: Request, token: str) -> Response:
        if not _request_is_loopback(request):
            return Response(status_code=403)
        document = state.documents.get(token)
        if document is None:
            return Response(status_code=404)
        return templates.TemplateResponse(
            request=request,
            name="markdown_print.html",
            context={
                "token": token,
                "document": document,
                "title": document.path.rsplit("/", 1)[-1],
            },
        )

    @app.get("/_internal/markdown-print/{token}/asset")
    async def markdown_print_asset(request: Request, token: str, path: str = "") -> Response:
        if not _request_is_loopback(request):
            return Response(status_code=403)
        document = state.documents.get(token)
        if document is None or not path:
            return Response(status_code=404)
        if state.local_files.owns_target(document.target):
            try:
                source = await state.local_files.binary_source(document.target, path)
            except Exception:
                return Response(status_code=404)
            return StreamingResponse(
                source.iter_range(),
                media_type=source.media_type,
                headers={"Content-Length": str(source.size)},
                background=BackgroundTask(source.cleanup),
            )
        asset_client = (
            state.cluster_client
            if _cluster_client_active(config, state)
            else OfflineClusterClient()
        )
        proxied = await asset_client.stream_request(
            ProxyRequest(
                method="GET",
                path="/api/file-preview",
                query=(("path", path), ("target", document.target)),
                headers=(),
                body=_empty_stream(),
            )
        )
        return StreamingResponse(
            proxied.body,
            status_code=proxied.status_code,
            headers=dict(without_hop_by_hop_headers(proxied.headers)),
            background=BackgroundTask(proxied.aclose),
        )

    @app.get("/_internal/markdown-artifact/{artifact_id}")
    async def markdown_artifact(artifact_id: str) -> Response:
        path = state.pdf_repository.resolve(artifact_id)
        if path is None:
            return Response(status_code=404)
        return FileResponse(
            path,
            media_type="application/pdf",
            headers={"Cache-Control": "private, no-store"},
        )

    @app.post("/api/markdown-export")
    async def markdown_export(request: Request) -> Response:
        try:
            body = await request.json()
        except ValueError:
            return JSONResponse(status_code=400, content={"error": "Invalid JSON body"})
        path = body.get("path", "") if isinstance(body, dict) else ""
        target = body.get("target", "backend") if isinstance(body, dict) else "backend"
        content = body.get("content", "") if isinstance(body, dict) else ""
        overwrite = bool(body.get("overwrite")) if isinstance(body, dict) else False
        if not isinstance(path, str) or not path.lower().endswith(".md"):
            return JSONResponse(status_code=400, content={"error": "Markdown path is required"})
        if not isinstance(content, str):
            return JSONResponse(status_code=400, content={"error": "Markdown content must be text"})
        if len(content.encode("utf-8")) > 5 * 1024 * 1024:
            return JSONResponse(status_code=413, content={"error": "Markdown file is too large"})
        token = state.documents.create(path=path, target=str(target), content=content)
        reservation: dict[str, Any] | None = None
        try:
            base_url = str(request.base_url).rstrip("/")
            pdf = await selected_pdf_renderer(f"{base_url}/_internal/markdown-print/{token}")
            artifact_only = not state.local_files.owns_target(
                str(target)
            ) and not _cluster_client_active(config, state)
            artifact = state.pdf_repository.save_artifact(
                path,
                pdf,
                overwrite=overwrite if artifact_only else True,
                target=str(target),
            )
            if artifact_only:
                operation = {"id": ""}
            else:
                reservation = await state.file_operations.prepare_pdf(
                    str(target),
                    artifact.logical_path,
                    overwrite=overwrite,
                )
            if state.local_files.owns_target(str(target)):
                await state.local_files.save_binary(
                    str(target),
                    artifact.logical_path,
                    pdf,
                    overwrite=False,
                )
            elif _cluster_client_active(config, state):
                remote = await state.cluster_client.save_binary(
                    target=str(target),
                    path=artifact.logical_path,
                    content=pdf,
                    overwrite=False,
                )
                if not 200 <= remote.status_code < 300:
                    status_code = 409 if remote.status_code == 409 else 503
                    if reservation is not None:
                        await state.file_operations.abort_pdf(reservation)
                    reservation = None
                    return JSONResponse(status_code=status_code, content=remote.payload)
            if not artifact_only:
                if reservation is None:
                    raise RuntimeError("PDF operation reservation is missing")
                operation = await state.file_operations.commit_pdf(
                    reservation,
                    size=len(pdf),
                )
        except (FileExistsError, LocalAlreadyExists) as exc:
            if reservation is not None:
                await state.file_operations.abort_pdf(reservation)
            return JSONResponse(
                status_code=409,
                content={
                    "error": "PDF already exists",
                    "exists": True,
                    "path": str(exc),
                    "output_path": str(exc),
                },
            )
        except ValueError as exc:
            if reservation is not None:
                await state.file_operations.abort_pdf(reservation)
            return JSONResponse(status_code=413, content={"error": str(exc)})
        except Exception as exc:
            if reservation is not None:
                try:
                    await state.file_operations.abort_pdf(reservation)
                except Exception:
                    _LOGGER.exception("Failed to restore PDF overwrite backup")
            _LOGGER.exception("Markdown PDF export failed for %s", path)
            return JSONResponse(status_code=503, content={"error": str(exc)})
        finally:
            state.documents.discard(token)
        return JSONResponse(
            content={
                "status": "ok",
                "path": artifact.logical_path,
                "size": artifact.size,
                "overwritten": overwrite,
                "artifact_url": artifact.browser_path,
                "operation_id": operation["id"],
            }
        )

    @app.post("/api/server/stop")
    async def server_stop(request: Request) -> Response:
        if selected_access_policy.surface(request.scope) is AccessSurface.REMOTE_AUTHENTICATED:
            return JSONResponse(status_code=403, content={"error": "local access required"})
        if not _cluster_client_active(config, state):
            return JSONResponse(
                status_code=503,
                content={"error": "Cluster agent is not enabled"},
            )
        try:
            result = await state.cluster_client.shutdown_agent()
        except Exception as exc:
            return JSONResponse(status_code=503, content={"error": str(exc)})
        state.cluster_status = None
        _invalidate_client_status(state.cluster_client)
        if config.supervisor_enabled and runtime_supervisor is not None:
            await _maybe_await(runtime_supervisor.stop())
        _audit(state, "server_stop_requested")
        await state.broadcaster.publish({"sync_state": "offline"})
        return JSONResponse(result)

    async def send_proxy_request(request: Request) -> ProxyResponse:
        proxy_client = (
            state.cluster_client
            if _cluster_client_active(config, state)
            else OfflineClusterClient()
        )
        return await proxy_client.stream_request(
            ProxyRequest(
                method=request.method,
                path=request.url.path,
                query=tuple(request.query_params.multi_items()),
                headers=tuple(
                    (name, value)
                    for name, value in request.headers.items()
                    if name.lower() not in {"host", "connection"}
                ),
                body=request.stream(),
            )
        )

    async def control_mgmt_process(request: Request, *, force: bool) -> Response | None:
        try:
            body = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError):
            return JSONResponse(
                status_code=400,
                content={"success": False, "message": "无效或过期的进程标识"},
            )
        if not isinstance(body, dict) or body.get("target_id") != "mgmt":
            return None
        pid = body.get("pid")
        start_ticks = body.get("start_ticks")
        if (
            not isinstance(pid, int)
            or isinstance(pid, bool)
            or pid <= 1
            or not isinstance(start_ticks, int)
            or isinstance(start_ticks, bool)
            or start_ticks <= 0
        ):
            return JSONResponse(
                status_code=400,
                content={"success": False, "message": "无效或过期的进程标识"},
            )
        if state.lifecycle is None:
            return None
        try:
            result = await state.lifecycle.signal_mgmt_process(
                pid,
                start_ticks,
                force=force,
            )
        except ValueError as exc:
            return JSONResponse(status_code=400, content={"success": False, "message": str(exc)})
        except Exception as exc:
            _audit(state, "mgmt_process_control_failed", pid=pid, force=force, error=str(exc))
            return JSONResponse(
                status_code=503,
                content={"success": False, "message": f"mgmt 进程控制失败 ({exc})"},
            )
        _audit(state, "mgmt_process_control_requested", pid=pid, force=force)
        return JSONResponse(result)

    @app.get("/api/local-preview/{volume}")
    async def local_preview(request: Request, volume: str) -> Response:
        # Keep the volume in the route even if a client strips query parameters.
        return await local_file_response(state.local_files, request, preview_volume=volume)

    async def proxy_route(request: Request) -> Response:
        """Forward unimplemented v3 cluster routes without buffering their body."""
        target = request.query_params.get("target", "")
        if state.local_files.owns_target(target):
            return await local_file_response(state.local_files, request)
        if request.url.path in {"/api/login-node/kill", "/api/login-node/force-kill"}:
            controlled = await control_mgmt_process(
                request,
                force=request.url.path.endswith("/force-kill"),
            )
            if controlled is not None:
                return controlled
        try:
            proxied = await send_proxy_request(request)
        except httpx.ReadTimeout:
            if request.url.path != "/api/directory-sizes":
                raise
            return JSONResponse(status_code=504, content={"error": "等待集群目录大小结果超时"})
        return StreamingResponse(
            proxied.body,
            status_code=proxied.status_code,
            headers=dict(without_hop_by_hop_headers(proxied.headers)),
            background=BackgroundTask(proxied.aclose),
        )

    for route in dynamic_routes():
        app.add_api_route(
            route.path,
            proxy_route,
            methods=[route.method],
            name=f"proxy_{route.method}_{route.path}",
        )
    app.add_api_route("/api/directory-sizes/cached", proxy_route, methods=["GET"])
    register_file_operation_routes(app, state.file_operations)

    return app


def _safe_next(next_path: str) -> str:
    return next_path if next_path.startswith("/") and not next_path.startswith("//") else "/"


def _agent_settings(settings: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in settings.items() if key not in HOST_ONLY_SETTING_KEYS}


def _cluster_client_active(config: RuntimeConfig, state: HostState) -> bool:
    if isinstance(state.cluster_client, SwitchableClusterClient):
        return state.cluster_client.active
    return config.agent_enabled


def _lifecycle_error_response(error: LifecycleError) -> JSONResponse:
    status = 409 if isinstance(error, (LifecycleBusyError, LifecycleConflictError)) else 503
    return JSONResponse(status_code=status, content={"error": str(error)})


def _invalidate_client_status(client: ClusterClient) -> None:
    invalidate = getattr(client, "invalidate_status_cache", None)
    if callable(invalidate):
        invalidate()


def _file_targets_from_snapshot(
    snapshot: dict[str, Any] | None,
    *,
    file_root: str,
    backend_hostname: str,
    local_targets: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Reproduce the v3 target inventory from the Host's latest snapshot."""
    targets: list[dict[str, Any]] = list(local_targets or ())
    targets.extend(
        [
            {
                "target": "mgmt",
                "kind": "login",
                "host": "mgmt",
                "label": "mgmt 登录节点",
                "default_path": file_root,
                "home_path": file_root,
                "is_local": False,
            },
            {
                "target": "backend",
                "kind": "backend",
                "host": backend_hostname,
                "label": f"{backend_hostname} 当前后端",
                "default_path": file_root,
                "home_path": file_root,
                "is_local": True,
            },
        ]
    )
    raw_nodes = snapshot.get("nodes", []) if snapshot is not None else []
    nodes: list[tuple[str, dict[str, Any]]] = []
    if isinstance(raw_nodes, list):
        for raw_node in raw_nodes:
            if not isinstance(raw_node, dict):
                continue
            name = str(raw_node.get("name", "")).strip()
            if re.fullmatch(r"[A-Za-z0-9_.-]+", name):
                nodes.append((name, raw_node))
    elif isinstance(raw_nodes, dict):
        for raw_name, raw_node in raw_nodes.items():
            name = str(raw_name).strip()
            if re.fullmatch(r"[A-Za-z0-9_.-]+", name) and isinstance(raw_node, dict):
                nodes.append((name, raw_node))

    for node_name, item in sorted(nodes, key=lambda pair: _natural_key(pair[0])):
        partitions = _split_partitions(item.get("partitions", ""))
        preferred = (
            sorted(
                partitions,
                key=lambda name: (0 if "high" in name.lower() else 1, name.lower()),
            )[0]
            if partitions
            else ""
        )
        targets.append(
            {
                "target": f"node:{node_name}",
                "kind": "node",
                "host": node_name,
                "node": node_name,
                "label": f"{preferred}-{node_name}" if preferred else node_name,
                "partition": preferred,
                "partitions": partitions,
                "state": str(item.get("state", "")),
                "default_path": "/",
                "home_path": file_root,
                "is_local": node_name == backend_hostname,
            }
        )
    return {"targets": targets, "default_target": "mgmt"}


def _split_partitions(value: Any) -> list[str]:
    raw_values = value if isinstance(value, list) else str(value or "").split(",")
    result: list[str] = []
    for raw_value in raw_values:
        name = str(raw_value).strip().rstrip("*")
        if name and name not in result:
            result.append(name)
    return result


def _natural_key(value: str) -> list[int | str]:
    return [int(part) if part.isdigit() else part.lower() for part in re.split(r"(\d+)", value)]


def _client_address(request: Request) -> str:
    return request.client.host if request.client is not None else "unknown"


def _request_is_loopback(request: Request) -> bool:
    if request.client is None:
        return False
    try:
        return ipaddress.ip_address(request.client.host).is_loopback
    except ValueError:
        return False


async def _empty_stream() -> AsyncIterator[bytes]:
    if False:
        yield b""


def _audit(state: HostState, event: str, **fields: Any) -> None:
    if state.audit is not None:
        state.audit.write(event, **fields)
    else:
        logging.getLogger("slurm_dashboard.windows_host").debug("audit unavailable: %s", event)


async def _maybe_await(value: Any) -> None:
    if inspect.isawaitable(value):
        await value
