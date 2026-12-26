"""Private FastAPI contract for Windows-proxied legacy cluster operations."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import re
from contextlib import asynccontextmanager, suppress
from email.utils import formatdate
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import quote

from starlette.middleware.gzip import GZipMiddleware
from starlette.requests import Request
from starlette.responses import Response

from slurm_dashboard.shared.protocol import Cursor

from .file_gateway import FileGatewayError, GatewayBinarySource
from .history import OutboxError
from .runtime import RenewalUnavailableError
from .slurm import validate_job_id

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from fastapi import FastAPI

    from .runtime import AgentRuntime


_LOGIN_REQUEST_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_NODE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_TOKEN_HEADER = "x-slurm-dashboard-release-token"
_INSTANCE_HEADER = "x-slurm-dashboard-agent-instance-id"


def create_internal_app(
    runtime: AgentRuntime,
    *,
    run_sampler: bool = True,
    shutdown_callback: Callable[[], None] | None = None,
) -> FastAPI:
    """Create routes without implicitly starting the runtime or touching the filesystem."""

    from fastapi import FastAPI, Query
    from fastapi.responses import JSONResponse, Response

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if run_sampler and runtime.started:
            await runtime.start_sampling()
        try:
            yield
        finally:
            await runtime.stop_sampling()

    app = FastAPI(
        title="SLURM Dashboard Agent",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
    )
    app.add_middleware(GZipMiddleware, minimum_size=1024, compresslevel=5)

    @app.middleware("http")
    async def release_and_instance_fence(request: Request, call_next: Any) -> Response:
        token = runtime.config.release_token
        if token:
            supplied = request.headers.get(_TOKEN_HEADER, "")
            if not hmac.compare_digest(supplied, token):
                return JSONResponse(status_code=403, content={"error": "invalid release token"})
            if request.url.path not in {"/internal/health", "/health"}:
                instance = request.headers.get(_INSTANCE_HEADER, "")
                if not hmac.compare_digest(instance, runtime.config.agent_instance_id):
                    return JSONResponse(
                        status_code=409,
                        content={
                            "error": "agent instance fence mismatch",
                            "agent_instance_id": runtime.config.agent_instance_id,
                        },
                    )
        return cast(Response, await call_next(request))

    @app.get("/internal/health")
    @app.get("/health")
    def health() -> dict[str, Any]:
        return runtime.health_payload()

    @app.get("/internal/runtime")
    @app.get("/status")
    def runtime_state() -> dict[str, Any]:
        return runtime.runtime_payload()

    @app.get("/internal/snapshot")
    @app.get("/snapshot")
    def internal_snapshot() -> dict[str, Any]:
        payload = runtime.snapshot_payload()
        jobs = payload.get("jobs")
        if isinstance(jobs, list):
            payload["jobs"] = [
                {
                    **job,
                    **runtime.control.job_control_capability(job),
                }
                if isinstance(job, dict)
                else job
                for job in jobs
            ]
        return payload

    @app.post("/internal/collect")
    async def collect_now() -> dict[str, Any]:
        return await runtime.collect_once()

    @app.post("/internal/settings")
    async def update_settings(request: Request) -> Response:
        try:
            body = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError):
            return JSONResponse(status_code=400, content={"error": "invalid JSON body"})
        if not isinstance(body, dict):
            return JSONResponse(status_code=422, content={"error": "settings must be an object"})
        try:
            result = runtime.update_settings(body)
        except ValueError as error:
            return JSONResponse(status_code=422, content={"error": str(error)})
        return JSONResponse(result)

    @app.get("/internal/file-cache")
    async def file_cache_status() -> dict[str, Any]:
        return runtime.files.breaker_status()

    @app.post("/internal/file-cache/clear")
    async def clear_file_cache() -> dict[str, Any]:
        return {"status": "ok", "entries": runtime.files.clear_cache()}

    @app.post("/internal/sampling/pause")
    async def pause_sampling() -> dict[str, str]:
        await runtime.stop_sampling()
        return {"status": "paused"}

    @app.post("/internal/sampling/resume")
    async def resume_sampling() -> dict[str, str]:
        await runtime.start_sampling()
        return {"status": "running"}

    @app.post("/internal/renewal/successor")
    async def submit_successor_now() -> Response:
        try:
            result = await asyncio.to_thread(runtime.submit_successor_now)
        except RenewalUnavailableError as error:
            return JSONResponse(status_code=409, content={"error": str(error)})
        except Exception as error:
            return JSONResponse(status_code=503, content={"error": str(error)})
        return JSONResponse(
            status_code=202 if result.get("state") == "uncertain" else 200,
            content=result,
        )

    @app.post("/internal/renewal/successor/cancel")
    async def cancel_successor_now(request: Request) -> Response:
        try:
            body = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError):
            return JSONResponse(status_code=400, content={"error": "invalid JSON body"})
        expected = body.get("expected_successor_job_id") if isinstance(body, dict) else None
        if not isinstance(expected, str) or not expected.isdigit():
            return JSONResponse(
                status_code=422,
                content={"error": "expected_successor_job_id is required"},
            )
        try:
            result = await asyncio.to_thread(runtime.cancel_successor_now, expected)
        except RenewalUnavailableError as error:
            return JSONResponse(status_code=409, content={"error": str(error)})
        except Exception as error:
            return JSONResponse(status_code=503, content={"error": str(error)})
        return JSONResponse(content=result)

    @app.post("/internal/shutdown")
    async def shutdown_agent() -> Response:
        from fastapi.responses import JSONResponse
        from starlette.background import BackgroundTask

        if shutdown_callback is None:
            return JSONResponse(
                status_code=501,
                content={"error": "agent process shutdown is not configured"},
            )
        await runtime.stop_sampling()
        return JSONResponse(
            {"status": "shutting_down"},
            background=BackgroundTask(shutdown_callback),
        )

    async def sync_backlog() -> dict[str, Any]:
        return runtime.backlog_payload()

    app.add_api_route("/internal/sync/backlog", sync_backlog, methods=["GET"])

    async def sync_next(
        after_sequence: int | None = Query(default=None, ge=0, le=(1 << 64) - 1),
    ) -> Response:
        pending = runtime.outbox.pending(
            after_sequence=-1 if after_sequence is None else after_sequence,
            limit=1,
        )
        if not pending:
            return Response(status_code=204)
        batch = pending[0]
        return Response(
            content=batch.to_wire(),
            media_type="application/x-msgpack",
            headers={
                "X-Slurm-Dataset-Id": batch.dataset_id,
                "X-Slurm-Stream-Epoch": batch.stream_epoch,
                "X-Slurm-First-Sequence": str(batch.first_sequence),
                "X-Slurm-Last-Sequence": str(batch.last_sequence),
                "X-Slurm-Payload-Sha256": batch.payload_sha256,
            },
        )

    app.add_api_route("/internal/sync/next", sync_next, methods=["GET"])
    app.add_api_route("/internal/outbox", sync_next, methods=["GET"])

    async def sync_receive(request: Request) -> Response:
        try:
            document = _single_ack_document(await request.json(), "received")
            cursor = Cursor.from_wire(document["cursor"])
            digest = str(document["batch_sha256"])
            runtime.outbox.validate_received_ack(cursor, batch_sha256=digest)
        except (KeyError, TypeError, ValueError, OutboxError, json.JSONDecodeError) as error:
            return JSONResponse(status_code=409, content={"error": str(error)})
        return JSONResponse(
            {
                "status": "received",
                "received_cursor": cursor.to_wire(),
                "deleted_batches": 0,
            }
        )

    async def sync_durable(request: Request) -> Response:
        try:
            document = _single_ack_document(await request.json(), "durable")
            cursor = Cursor.from_wire(document["cursor"])
            deleted = runtime.outbox.durable_ack(cursor, batch_sha256=str(document["batch_sha256"]))
        except (KeyError, TypeError, ValueError, OutboxError, json.JSONDecodeError) as error:
            return JSONResponse(status_code=409, content={"error": str(error)})
        return JSONResponse(
            {
                "status": "durable",
                "durable_cursor": cursor.to_wire(),
                "deleted_batches": deleted,
            }
        )

    app.add_api_route("/internal/sync/receive", sync_receive, methods=["POST"])
    app.add_api_route("/internal/sync/durable", sync_durable, methods=["POST"])

    async def sync_ack(request: Request) -> Response:
        try:
            body = await request.json()
            received = _ack_document(body, "received")
            received_cursor = Cursor.from_wire(received["cursor"])
            runtime.outbox.validate_received_ack(
                received_cursor, batch_sha256=str(received["batch_sha256"])
            )
            if not isinstance(body, dict):
                raise ValueError("ACK body must be an object")
            durable_raw = body.get("durable")
            if durable_raw is None:
                return JSONResponse(
                    {
                        "status": "received",
                        "received_cursor": received_cursor.to_wire(),
                        "durable_cursor": None,
                        "deleted_batches": 0,
                    }
                )
            durable = _ack_document(body, "durable")
            if received["cursor"] != durable["cursor"]:
                raise ValueError("received and durable ACK cursors differ")
            if received["batch_sha256"] != durable["batch_sha256"]:
                raise ValueError("received and durable ACK digests differ")
            cursor = Cursor.from_wire(durable["cursor"])
            deleted = runtime.outbox.durable_ack(cursor, batch_sha256=str(durable["batch_sha256"]))
        except (KeyError, TypeError, ValueError, OutboxError, json.JSONDecodeError) as error:
            return JSONResponse(status_code=409, content={"error": str(error)})
        return JSONResponse(
            {
                "status": "ok",
                "received_cursor": cursor.to_wire(),
                "durable_cursor": cursor.to_wire(),
                "deleted_batches": deleted,
            }
        )

    app.add_api_route("/internal/sync/ack", sync_ack, methods=["POST"])
    app.add_api_route("/internal/ack", sync_ack, methods=["POST"])

    @app.get("/api/history/node/{node_name}")
    def node_history(
        node_name: str,
        points: int = Query(default=0, ge=0, le=100_000),
        since: float = Query(default=0, ge=0),
    ) -> Response:
        if not _NODE_RE.fullmatch(node_name):
            return JSONResponse(status_code=422, content={"error": "invalid node name"})
        return JSONResponse(
            {
                "node": node_name,
                "data": runtime.history.get_node_history(node_name, points=points, since=since),
            }
        )

    @app.get("/api/history/job/{job_id}")
    def job_history(
        job_id: str,
        points: int = Query(default=0, ge=0, le=100_000),
        since: float = Query(default=0, ge=0),
    ) -> Response:
        try:
            validate_job_id(job_id)
        except ValueError as error:
            return JSONResponse(status_code=422, content={"error": str(error)})
        return JSONResponse(
            {
                "job_id": job_id,
                "data": runtime.history.get_job_history(job_id, points=points, since=since),
            }
        )

    @app.post("/api/history/batch")
    async def history_batch(request: Request) -> Response:
        try:
            body = await request.json()
            node = body.get("node")
            job_ids = body.get("job_ids", [])
            points = int(body.get("points", 300))
            since = float(body.get("since", 0))
            if node is not None and (not isinstance(node, str) or not _NODE_RE.fullmatch(node)):
                raise ValueError("invalid node name")
            if not isinstance(job_ids, list) or len(job_ids) > 200:
                raise ValueError("job_ids must be a bounded list")
            unique_jobs = list(dict.fromkeys(validate_job_id(str(item)) for item in job_ids))
            if node is None and not unique_jobs:
                raise ValueError("at least one node or job series is required")
            if not 0 <= points <= 100_000 or since < 0:
                raise ValueError("history query bounds are invalid")
        except (AttributeError, TypeError, ValueError, json.JSONDecodeError) as error:
            return JSONResponse(status_code=422, content={"error": str(error)})
        return JSONResponse(
            runtime.history.get_history_batch(node, unique_jobs, points=points, since=since)
        )

    @app.get("/api/history-jobs")
    def history_jobs(limit: int = Query(default=100, ge=0, le=100_000)) -> dict[str, Any]:
        payload = runtime.history.archived_jobs_payload(limit=limit)
        jobs = payload.get("jobs")
        if isinstance(jobs, list):
            payload["jobs"] = [
                {
                    **job,
                    **runtime.control.job_control_capability(job),
                }
                if isinstance(job, dict)
                else job
                for job in jobs
            ]
        return payload

    @app.get("/api/job/{job_id}")
    async def job_details(job_id: str) -> Response:
        try:
            details = await asyncio.to_thread(runtime.control.job_details, job_id)
        except ValueError as error:
            return JSONResponse(status_code=422, content={"error": str(error)})
        if details is None:
            return JSONResponse(status_code=404, content={"error": "Job not found"})
        return JSONResponse(details)

    @app.post("/api/job/{job_id}/cancel")
    async def cancel_job(job_id: str) -> Response:
        try:
            result = await asyncio.to_thread(runtime.control.cancel_job, job_id)
        except ValueError as error:
            return JSONResponse(status_code=422, content={"error": str(error)})
        if not result.get("success"):
            return JSONResponse(
                {"error": result.get("message", "Unable to cancel job")},
                status_code=409,
            )
        return JSONResponse(
            {
                "status": "submitted",
                "mode": "normal",
                "job_id": job_id,
                "message": result.get("message", ""),
            }
        )

    @app.post("/api/job/{job_id}/force-cancel")
    async def force_cancel_job(job_id: str, request: Request) -> Response:
        try:
            body = await request.json()
            if not isinstance(body, dict):
                raise ValueError("confirmation body must be an object")
            confirm_job_id = body.get("confirm_job_id")
            confirm_name = body.get("confirm_name")
            if confirm_job_id != job_id:
                raise ValueError("force-stop job confirmation does not match")
            if not isinstance(confirm_name, str) or not 1 <= len(confirm_name) <= 256:
                raise ValueError("force-stop name confirmation is invalid")
            result = await asyncio.to_thread(
                runtime.control.force_cancel_job,
                job_id,
                confirm_name,
            )
        except (ValueError, json.JSONDecodeError) as error:
            return JSONResponse(status_code=422, content={"error": str(error)})
        if not result.get("success"):
            return JSONResponse(
                {"error": result.get("message", "Unable to force stop job")},
                status_code=409,
            )
        return JSONResponse(
            {
                "status": "submitted",
                "mode": "force",
                "job_id": job_id,
                "message": result.get("message", ""),
            }
        )

    @app.get("/api/job/{job_id}/numa")
    async def job_numa(job_id: str) -> Response:
        try:
            result = await asyncio.to_thread(runtime.control.job_numa, job_id)
        except ValueError as error:
            return JSONResponse(status_code=422, content={"error": str(error)})
        return JSONResponse(result)

    @app.get("/api/log/{job_id}")
    async def job_log(
        job_id: str,
        log_type: str = Query(default="stdout", pattern="^(stdout|stderr)$"),
        lines: int = Query(default=200, ge=1, le=5000),
        path: str | None = Query(default=None),
        before: int | None = Query(default=None, ge=0),
        after: int | None = Query(default=None, ge=0),
        chunk_bytes: int | None = Query(default=None, ge=4096, le=1024 * 1024),
    ) -> Response:
        try:
            resolved_path = path or await asyncio.to_thread(
                runtime.control.job_log_path, job_id, log_type
            )
            if not resolved_path:
                return JSONResponse(status_code=404, content={
                    "code": "JOB_LOG_PATH_UNAVAILABLE",
                    "error": "未保存此任务的日志路径, 且 Slurm 当前无法提供路径。"
                    "这不表示文件已删除; 可指定日志文件的绝对路径。",
                })
            if resolved_path == "/dev/null":
                content = f"No {log_type} file configured for job {job_id}"
                chunk = {
                    "content": content,
                    "start": 0,
                    "end": len(content.encode("utf-8")),
                    "file_size": len(content.encode("utf-8")),
                    "has_more_before": False,
                    "has_more_after": False,
                    "truncated": False,
                }
            elif chunk_bytes is not None:
                chunk = await runtime.files.job_log_chunk(
                    resolved_path,
                    before=before,
                    after=after,
                    max_bytes=chunk_bytes,
                )
                content = str(chunk["content"])
            else:
                content = await runtime.files.job_log_tail(resolved_path, lines=lines)
                chunk = None
        except ValueError as error:
            return JSONResponse(status_code=422, content={"error": str(error)})
        except FileGatewayError as error:
            return _file_error_response(error)
        payload: dict[str, Any] = {
            "job_id": job_id,
            "log_type": log_type,
            "path": resolved_path,
            "content": content,
        }
        if chunk is not None:
            payload.update(chunk)
        return JSONResponse(payload)

    @app.get("/api/file-targets")
    async def file_targets(
        include_capacity: bool = Query(default=False),
    ) -> dict[str, Any]:
        return await runtime.files.target_payload(include_capacity=include_capacity)

    @app.get("/internal/files/manifest")
    async def internal_file_manifest(
        path: str = Query(default=""),
        target: str = Query(default="backend"),
    ) -> Response:
        if not path:
            return JSONResponse(status_code=400, content={"error": "No path"})
        try:
            return JSONResponse(
                await runtime.files.call(
                    "manifest",
                    {"path": path},
                    target=target,
                    audit_path=path,
                )
            )
        except FileGatewayError as error:
            return _file_error_response(error)

    @app.post("/internal/files/trash")
    async def internal_file_trash(request: Request) -> Response:
        return await _internal_json_file_action(runtime, request, "trash")

    @app.post("/internal/files/restore")
    async def internal_file_restore(request: Request) -> Response:
        return await _internal_json_file_action(runtime, request, "restore")

    @app.post("/internal/files/purge")
    async def internal_file_purge(request: Request) -> Response:
        return await _internal_json_file_action(runtime, request, "purge")

    @app.get("/api/files")
    async def files(
        path: str = Query(default=""),
        folder_sizes: int = Query(default=0),
        force: int = Query(default=0),
        target: str = Query(default="backend"),
    ) -> Response:
        try:
            result = await runtime.files.list_directory(
                path or str(runtime.config.file_root),
                target=target,
                force=force > 0,
            )
            result["directory_sizes_pending"] = bool(folder_sizes)
            return JSONResponse(result)
        except FileGatewayError as error:
            return _file_error_response(error)

    @app.get("/api/file-info")
    async def file_info(
        path: str = Query(default=""), target: str = Query(default="backend")
    ) -> Response:
        if not path.strip():
            return JSONResponse(status_code=400, content={"error": "No path"})
        try:
            return JSONResponse(await runtime.files.stat(path, target=target))
        except FileGatewayError as error:
            return _file_error_response(error)

    @app.get("/api/file-tree")
    async def file_tree(
        path: str = Query(default="/"),
        limit: int = Query(default=500, ge=1, le=2000),
        force: int = Query(default=0),
        target: str = Query(default="backend"),
    ) -> Response:
        try:
            return JSONResponse(
                await runtime.files.tree(path, target=target, limit=limit, force=force > 0)
            )
        except FileGatewayError as error:
            return _file_error_response(error)

    @app.get("/api/file-content")
    async def file_content(
        path: str = Query(default=""), target: str = Query(default="backend")
    ) -> Response:
        if not path.strip():
            return JSONResponse(status_code=400, content={"error": "No path"})
        try:
            return JSONResponse(await runtime.files.read_text(path, target=target))
        except FileGatewayError as error:
            return _file_error_response(error)

    @app.post("/api/file-save")
    async def file_save(request: Request) -> Response:
        try:
            body = await request.json()
            path = body.get("path", "")
            content = body.get("content", "")
            target = str(body.get("target", "backend"))
            if not path:
                return JSONResponse(status_code=400, content={"error": "No path"})
            if not isinstance(content, str):
                return JSONResponse(status_code=400, content={"error": "Content must be text"})
            await runtime.files.save_text(path, content, target=target)
            return JSONResponse({"status": "ok", "message": "File saved"})
        except (AttributeError, json.JSONDecodeError):
            return JSONResponse(status_code=400, content={"error": "invalid JSON body"})
        except FileGatewayError as error:
            return _file_error_response(error)

    @app.get("/api/file-download")
    async def file_download(
        request: Request,
        path: str = Query(default=""),
        target: str = Query(default="backend"),
    ) -> Response:
        if not path:
            return JSONResponse(status_code=400, content={"error": "No path"})
        try:
            return _binary_response(
                request,
                await runtime.files.binary_source(path, target=target),
                disposition="attachment",
            )
        except FileGatewayError as error:
            return _file_error_response(error)

    @app.get("/api/file-preview")
    async def file_preview(
        request: Request,
        path: str = Query(default=""),
        target: str = Query(default="backend"),
    ) -> Response:
        if not path:
            return JSONResponse(status_code=400, content={"error": "No path"})
        try:
            return _binary_response(
                request,
                await runtime.files.binary_source(path, target=target),
                disposition="inline",
            )
        except FileGatewayError as error:
            return _file_error_response(error)

    @app.get("/api/folder-download")
    async def folder_download(
        request: Request,
        path: str = Query(default=""),
        target: str = Query(default="backend"),
    ) -> Response:
        if not path:
            return JSONResponse(status_code=400, content={"error": "未提供路径"})
        try:
            return _binary_response(
                request,
                await runtime.files.archive_source(path, target=target),
                disposition="attachment",
            )
        except FileGatewayError as error:
            return _file_error_response(error)

    @app.post("/api/file-upload")
    async def file_upload(request: Request) -> Response:
        destination = request.query_params.get("dest", "")
        target = request.query_params.get("target", "backend")
        upload_name = request.query_params.get("filename", "") or request.headers.get(
            "x-filename", ""
        )
        overwrite = request.query_params.get("overwrite", "0") == "1"
        upload_file: Any | None = None
        if request.headers.get("content-type", "").lower().startswith("multipart/form-data"):
            try:
                form = await request.form()
            except (RuntimeError, ValueError) as error:
                return JSONResponse(status_code=400, content={"error": str(error)})
            destination = str(form.get("dest", destination))
            target = str(form.get("target", target))
            candidate = form.get("file")
            if candidate is not None and hasattr(candidate, "read"):
                upload_file = candidate
                upload_name = str(getattr(candidate, "filename", "") or upload_name)
        if not destination or not upload_name:
            return JSONResponse(status_code=400, content={"error": "No destination or filename"})
        declared_raw = request.headers.get("content-length", "")
        declared = int(declared_raw) if declared_raw.isdigit() and upload_file is None else None
        if upload_file is None:
            try:
                result = await runtime.files.stream_upload(
                    destination,
                    upload_name,
                    request.stream(),
                    target=target,
                    declared_size=declared,
                    overwrite=overwrite,
                )
                return JSONResponse(
                    {
                        "status": "ok",
                        "path": result["path"],
                        "size": result["size"],
                        "overwritten": result["overwritten"],
                    }
                )
            except FileGatewayError as error:
                return _file_error_response(error)
        session: dict[str, Any] | None = None
        try:
            session = await runtime.files.begin_upload(
                destination,
                upload_name,
                target=target,
                declared_size=declared,
                overwrite=overwrite,
            )
            while chunk := await upload_file.read(256 * 1024):
                session["size"] = await runtime.files.write_upload_chunk(session, chunk)
            result = await runtime.files.finish_upload(session)
            return JSONResponse(
                {
                    "status": "ok",
                    "path": result["path"],
                    "size": result["size"],
                    "overwritten": result["overwritten"],
                }
            )
        except FileGatewayError as error:
            if session is not None:
                with suppress(FileGatewayError):
                    await runtime.files.abort_upload(session)
            return _file_error_response(error)

    @app.post("/api/file-delete")
    async def file_delete(request: Request) -> Response:
        return await _json_file_mutation(runtime, request, "delete")

    @app.post("/api/file-rename")
    async def file_rename(request: Request) -> Response:
        return await _json_file_mutation(runtime, request, "rename")

    @app.post("/api/file-mkdir")
    async def file_mkdir(request: Request) -> Response:
        return await _json_file_mutation(runtime, request, "mkdir")

    @app.post("/api/file-transfer")
    async def file_transfer(request: Request) -> Response:
        try:
            body = await request.json()
            mode = body.get("mode")
            sources = body.get("sources")
            destination = body.get("destination")
            target = str(body.get("target", "backend"))
            if mode not in {"copy", "move"} or not isinstance(sources, list) or not destination:
                raise ValueError("invalid file transfer request")
            result = await runtime.files.call(
                "transfer",
                {"mode": mode, "sources": sources, "destination": destination},
                target=target,
                audit_path=str(destination),
            )
            return JSONResponse(
                {"success": True, "items": result["items"], "summary": result["summary"]}
            )
        except (AttributeError, ValueError, json.JSONDecodeError) as error:
            return JSONResponse(status_code=422, content={"error": str(error)})
        except FileGatewayError as error:
            return _file_error_response(error)

    @app.get("/api/directory-sizes")
    async def directory_sizes(
        request: Request,
        target: str = Query(default="backend"),
        force: int = Query(default=0),
        timeout: int = Query(default=30, ge=1, le=600),
    ) -> Response:
        try:
            paths = request.query_params.getlist("path")
            return JSONResponse(
                await runtime.files.directory_sizes(
                    paths,
                    target=target,
                    force=force > 0,
                    timeout=timeout,
                )
            )
        except FileGatewayError as error:
            return _file_error_response(error)

    @app.get("/api/directory-sizes/cached")
    async def cached_directory_sizes(
        request: Request, target: str = Query(default="backend")
    ) -> Response:
        try:
            paths = request.query_params.getlist("path")
            return JSONResponse(runtime.files.cached_directory_sizes(paths, target=target))
        except FileGatewayError as error:
            return _file_error_response(error)

    @app.get("/api/disk-info")
    async def disk_info(
        path: str = Query(default=""), target: str = Query(default="backend")
    ) -> Response:
        selected = path or str(runtime.config.file_root)
        try:
            result = await runtime.files.call(
                "disk",
                {"path": selected},
                target=target,
                audit_path=selected,
            )
            result["target"] = target
            return JSONResponse(result)
        except FileGatewayError as error:
            return _file_error_response(error)

    async def run_script(request: Request, operation: str, timeout: int) -> Response:
        try:
            body = await request.json()
            path = body.get("path", "")
            target = str(body.get("target", "backend"))
            if not path:
                return JSONResponse(status_code=400, content={"error": "未提供文件路径"})
            result = await runtime.files.call(
                operation,
                {"path": path, "timeout": timeout},
                target=target,
                timeout=timeout + 2,
                audit_path=path,
            )
            return JSONResponse(result)
        except (AttributeError, json.JSONDecodeError):
            return JSONResponse(status_code=400, content={"error": "invalid JSON body"})
        except FileGatewayError as error:
            return _file_error_response(error)

    @app.post("/api/sbatch")
    async def sbatch(request: Request) -> Response:
        return await run_script(request, "sbatch", 10)

    @app.post("/api/bash")
    async def bash(request: Request) -> Response:
        return await run_script(request, "bash", 60)

    @app.get("/api/login-node/targets")
    async def login_targets() -> dict[str, Any]:
        return await runtime.login_targets()

    @app.get("/api/login-node/progress/{request_id}")
    def login_progress(request_id: str) -> Response:
        headers = {"Cache-Control": "no-store, max-age=0"}
        if not _LOGIN_REQUEST_RE.fullmatch(request_id):
            return JSONResponse({"error": "无效的刷新批次"}, status_code=400, headers=headers)
        state = runtime.login_progress.get(
            request_id,
            {
                "request_id": request_id,
                "completed": 0,
                "total": 1,
                "percent": 0,
                "stage": "正在创建采样任务",
                "done": False,
                "error": "",
            },
        )
        return JSONResponse(state, headers=headers)

    @app.get("/api/login-node/info")
    async def login_info(
        sort: str = Query(default="cpu_pct"),
        limit: int = Query(default=50, ge=0, le=500),
        detail: int = Query(default=-1),
        exclude_root: int = Query(default=-1),
        force: int = Query(default=0),
        target: str = Query(default="backend"),
        request_id: str = Query(default=""),
    ) -> Response:
        valid_request = request_id if _LOGIN_REQUEST_RE.fullmatch(request_id) else ""
        if valid_request:
            runtime.login_progress[valid_request] = {
                "request_id": valid_request,
                "completed": 0,
                "total": 1,
                "percent": 0,
                "stage": "正在创建采样任务",
                "done": False,
                "error": "",
            }
        try:

            def update_progress(completed: int, total: int, stage: str) -> None:
                if not valid_request:
                    return
                safe_total = max(1, int(total))
                runtime.login_progress[valid_request].update(
                    {
                        "completed": max(0, int(completed)),
                        "total": safe_total,
                        "percent": min(100, round(max(0, int(completed)) * 100 / safe_total)),
                        "stage": str(stage),
                    }
                )

            result = await runtime.login_info(
                sort_by=sort,
                limit=limit,
                detailed_commands=None if detail < 0 else detail > 0,
                exclude_root=None if exclude_root < 0 else exclude_root > 0,
                force_refresh=force > 0,
                target=target,
                progress_callback=update_progress,
            )
        except ValueError as error:
            if valid_request:
                runtime.login_progress[valid_request].update(
                    {
                        "completed": 1,
                        "percent": 100,
                        "stage": "采样不可用",
                        "done": True,
                        "error": str(error),
                    }
                )
            return JSONResponse(status_code=422, content={"error": str(error)})
        except TimeoutError as error:
            if valid_request:
                runtime.login_progress[valid_request].update(
                    {
                        "completed": 1,
                        "percent": 100,
                        "stage": "采样超时",
                        "done": True,
                        "error": str(error),
                    }
                )
            return JSONResponse(status_code=504, content={"error": str(error)})
        if valid_request:
            runtime.login_progress[valid_request].update(
                {"completed": 1, "percent": 100, "stage": "采样完成", "done": True}
            )
        return JSONResponse(
            result,
            headers={
                "Content-Type": "application/json; charset=utf-8",
                "Cache-Control": "no-store, max-age=0",
            },
        )

    async def control_login_process(request: Request, *, force: bool) -> Response:
        try:
            body = await request.json()
            pid = body.get("pid")
            start_ticks = body.get("start_ticks")
            target_id = body.get("target_id")
            if (
                not isinstance(pid, int)
                or isinstance(pid, bool)
                or pid <= 0
                or not isinstance(start_ticks, int)
                or isinstance(start_ticks, bool)
                or start_ticks <= 0
                or not isinstance(target_id, str)
                or not target_id
            ):
                return JSONResponse(
                    {"success": False, "message": "无效或过期的进程标识"},
                    status_code=400,
                )
            result = await runtime.kill_login_process(
                pid,
                start_ticks,
                target=target_id,
                force=force,
            )
            return JSONResponse(result)
        except (AttributeError, json.JSONDecodeError):
            return JSONResponse(
                {"success": False, "message": "无效或过期的进程标识"},
                status_code=400,
            )

    @app.post("/api/login-node/kill")
    async def login_kill(request: Request) -> Response:
        return await control_login_process(request, force=False)

    @app.post("/api/login-node/force-kill")
    async def login_force_kill(request: Request) -> Response:
        return await control_login_process(request, force=True)

    return app

    # FastAPI closes over the helper imports above; helper functions remain pure.


def _ack_document(body: object, name: str) -> dict[str, Any]:
    if not isinstance(body, dict):
        raise ValueError("ACK body must be an object")
    document = body.get(name)
    if not isinstance(document, dict):
        raise ValueError(f"missing {name} ACK")
    if document.get("stage") != name:
        raise ValueError(f"{name} ACK stage is invalid")
    if not isinstance(document.get("cursor"), dict):
        raise ValueError(f"{name} ACK cursor is invalid")
    digest = document.get("batch_sha256")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError(f"{name} ACK digest is invalid")
    return document


def _single_ack_document(body: object, stage: str) -> dict[str, Any]:
    if isinstance(body, dict) and stage in body:
        return _ack_document(body, stage)
    return _ack_document({stage: body}, stage)


def _parse_byte_range(value: str, size: int) -> tuple[int, int] | None:
    if not value or not value.startswith("bytes=") or "," in value or size <= 0:
        return None
    start_raw, separator, end_raw = value[6:].strip().partition("-")
    if not separator:
        return None
    try:
        if not start_raw:
            suffix = int(end_raw)
            if suffix <= 0:
                return None
            return max(0, size - suffix), size - 1
        start = int(start_raw)
        end = int(end_raw) if end_raw else size - 1
    except ValueError:
        return None
    if start < 0 or start >= size or end < start:
        return None
    return start, min(end, size - 1)


def _binary_response(
    request: Request, source: GatewayBinarySource, *, disposition: str
) -> Response:
    from fastapi.responses import Response, StreamingResponse
    from starlette.background import BackgroundTask

    etag_seed = f"{source.target}\0{source.path}\0{source.size}\0{source.mtime}".encode()
    etag = f'"{hashlib.sha256(etag_seed).hexdigest()[:32]}"'
    headers = {
        "Accept-Ranges": "bytes",
        "Content-Encoding": "identity",
        "ETag": etag,
        "Last-Modified": formatdate(source.mtime, usegmt=True),
        "Cache-Control": "private, no-cache",
        "X-Content-Type-Options": "nosniff",
        "Content-Disposition": f"{disposition}; filename*=UTF-8''{quote(source.filename)}",
    }
    background = BackgroundTask(source.cleanup)
    if request.headers.get("if-none-match") == etag:
        return Response(status_code=304, headers=headers, background=background)
    requested_range = request.headers.get("range", "")
    byte_range = _parse_byte_range(requested_range, source.size)
    if requested_range and byte_range is None:
        return Response(
            status_code=416,
            headers={**headers, "Content-Range": f"bytes */{source.size}"},
            background=background,
        )
    if byte_range is None:
        start, end, status = 0, max(-1, source.size - 1), 200
        headers["Content-Length"] = str(source.size)
    else:
        start, end = byte_range
        status = 206
        headers.update(
            {
                "Content-Length": str(end - start + 1),
                "Content-Range": f"bytes {start}-{end}/{source.size}",
            }
        )
    return StreamingResponse(
        source.iter_range(start, end),
        status_code=status,
        media_type=source.media_type,
        headers=headers,
        background=background,
    )


def _file_error_response(error: FileGatewayError) -> Response:
    from fastapi.responses import JSONResponse

    return JSONResponse(
        status_code=error.status_code,
        content={"error": str(error) or "file operation failed"},
    )


async def _json_file_mutation(runtime: AgentRuntime, request: Request, operation: str) -> Response:
    from fastapi.responses import JSONResponse

    try:
        body = await request.json()
        path = body.get("path", "")
        if not path:
            return JSONResponse(status_code=400, content={"error": "No path"})
        payload: dict[str, Any] = {"path": path}
        target = str(body.get("target", "backend"))
        if operation == "rename":
            name = body.get("name", body.get("new_name", ""))
            if not name:
                return JSONResponse(
                    status_code=400, content={"error": "Path and name are required"}
                )
            payload["name"] = name
        result = await runtime.files.call(
            operation,
            payload,
            target=target,
            audit_path=str(path),
        )
        response: dict[str, Any] = {"status": "ok"}
        if "path" in result:
            response["path"] = result["path"]
        return JSONResponse(response)
    except (AttributeError, json.JSONDecodeError):
        return JSONResponse(status_code=400, content={"error": "invalid JSON body"})
    except FileGatewayError as error:
        return _file_error_response(error)


async def _internal_json_file_action(
    runtime: AgentRuntime,
    request: Request,
    operation: str,
) -> Response:
    from fastapi.responses import JSONResponse

    required = {
        "trash": ("path", "trash_id"),
        "restore": ("original_path", "trash_path"),
        "purge": ("trash_path",),
    }[operation]
    try:
        body = await request.json()
        if not isinstance(body, dict) or any(not body.get(name) for name in required):
            raise ValueError(f"{operation} request is incomplete")
        target = str(body.get("target", "backend"))
        payload = {name: str(body[name]) for name in required}
        result = await runtime.files.call(
            operation,
            payload,
            target=target,
            audit_path=str(body.get("path") or body.get("trash_path") or ""),
        )
        return JSONResponse(result)
    except (AttributeError, ValueError, json.JSONDecodeError) as error:
        return JSONResponse(status_code=422, content={"error": str(error)})
    except FileGatewayError as error:
        return _file_error_response(error)
