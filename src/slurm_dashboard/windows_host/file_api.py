"""Target-aware Host HTTP adapter for Windows-local file routes."""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import quote

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from starlette.background import BackgroundTask

from .file_operations import (
    FileOperationBusy,
    FileOperationConflict,
    FileOperationError,
    FileOperationManager,
)
from .local_files import (
    LocalAccessDenied,
    LocalAlreadyExists,
    LocalBinarySource,
    LocalFileError,
    LocalFileService,
    LocalMissingPath,
    LocalPayloadTooLarge,
    LocalTargetError,
    external_path,
)


async def local_file_response(
    service: LocalFileService, request: Request, *, preview_volume: str | None = None
) -> Response:
    """Execute one legacy file route against the Windows provider."""
    endpoint = request.url.path
    target = request.query_params.get("target", "")
    if preview_volume is not None:
        endpoint = "/api/file-preview"
        target = f"local:{preview_volume}"
    try:
        if endpoint == "/api/files" and request.method == "GET":
            result = await service.list_directory(
                target,
                request.query_params.get("path"),
            )
            result["directory_sizes_pending"] = request.query_params.get("folder_sizes") == "1"
            return JSONResponse(result)
        if endpoint == "/api/file-tree" and request.method == "GET":
            return JSONResponse(
                await service.list_directory(
                    target,
                    request.query_params.get("path") or external_path(service.volume(target).root),
                    limit=_bounded_int(request.query_params.get("limit"), 500, 1, 2000),
                    directories_only=True,
                )
            )
        if endpoint == "/api/file-info" and request.method == "GET":
            return JSONResponse(
                await service.stat(target, _required_query(request, "path"))
            )
        if endpoint == "/api/file-content" and request.method == "GET":
            return JSONResponse(
                await service.read_text(target, _required_query(request, "path"))
            )
        if endpoint == "/api/file-save" and request.method == "POST":
            body = await _json_body(request)
            content = body.get("content")
            if not isinstance(content, str):
                raise LocalTargetError("Content must be text")
            return JSONResponse(
                await service.save_text(target, str(body.get("path", "")), content)
            )
        if endpoint in {"/api/file-download", "/api/file-preview"} and request.method == "GET":
            source = await service.binary_source(target, _required_query(request, "path"))
            return _binary_response(
                request,
                source,
                disposition="inline" if endpoint.endswith("preview") else "attachment",
            )
        if endpoint == "/api/folder-download" and request.method == "GET":
            source = await service.archive_source(target, _required_query(request, "path"))
            return _binary_response(request, source, disposition="attachment")
        if endpoint == "/api/file-upload" and request.method == "POST":
            return JSONResponse(await _upload(service, request, target))
        if endpoint == "/api/file-rename" and request.method == "POST":
            body = await _json_body(request)
            return JSONResponse(
                await service.rename(
                    target,
                    str(body.get("path", "")),
                    str(body.get("name", "")),
                )
            )
        if endpoint == "/api/file-mkdir" and request.method == "POST":
            body = await _json_body(request)
            return JSONResponse(await service.mkdir(target, str(body.get("path", ""))))
        if endpoint == "/api/directory-sizes" and request.method == "GET":
            return JSONResponse(
                await service.directory_sizes(
                    target,
                    request.query_params.getlist("path"),
                    force=request.query_params.get("force") == "1",
                    timeout=_bounded_int(request.query_params.get("timeout"), 30, 1, 600),
                )
            )
        if endpoint == "/api/directory-sizes/cached" and request.method == "GET":
            return JSONResponse(
                service.cached_directory_sizes(target, request.query_params.getlist("path"))
            )
        if endpoint == "/api/disk-info" and request.method == "GET":
            return JSONResponse(
                await service.disk_info(target, request.query_params.get("path"))
            )
        if endpoint in {"/api/file-delete", "/api/file-transfer"}:
            return JSONResponse(
                status_code=409,
                content={
                    "error": "Use the transactional file operation API",
                    "transactional": True,
                },
            )
        if endpoint in {"/api/bash", "/api/sbatch"}:
            return JSONResponse(
                status_code=422,
                content={"error": "Windows local scripts cannot be submitted to Slurm"},
            )
        return JSONResponse(status_code=404, content={"error": "Unknown local file route"})
    except LocalMissingPath as exc:
        return JSONResponse(status_code=404, content={"error": str(exc)})
    except LocalAccessDenied as exc:
        return JSONResponse(status_code=403, content={"error": str(exc)})
    except LocalAlreadyExists as exc:
        return JSONResponse(status_code=409, content={"error": str(exc), "exists": True})
    except LocalPayloadTooLarge as exc:
        return JSONResponse(status_code=413, content={"error": str(exc)})
    except (LocalFileError, ValueError, json.JSONDecodeError) as exc:
        return JSONResponse(status_code=422, content={"error": str(exc)})


def register_file_operation_routes(app: FastAPI, manager: FileOperationManager) -> None:
    """Expose the bounded transaction manager without another router component."""

    async def document(request: Request) -> dict[str, Any]:
        try:
            payload = await request.json()
        except (TypeError, ValueError, json.JSONDecodeError) as exc:
            raise FileOperationError("JSON body must be an object") from exc
        if not isinstance(payload, dict):
            raise FileOperationError("JSON body must be an object")
        return payload

    async def response(action: Any) -> Response:
        try:
            result = await action
            return JSONResponse(result)
        except KeyError as exc:
            return JSONResponse(status_code=404, content={"error": f"Not found: {exc.args[0]}"})
        except (FileOperationBusy, FileOperationConflict) as exc:
            return JSONResponse(status_code=409, content={"error": str(exc)})
        except (FileOperationError, LocalFileError, ValueError) as exc:
            return JSONResponse(status_code=422, content={"error": str(exc)})
        except Exception as exc:
            return JSONResponse(status_code=503, content={"error": str(exc)})

    @app.post("/api/file-operations/plan")
    async def plan_operation(request: Request) -> Response:
        try:
            payload = await document(request)
        except FileOperationError as exc:
            return JSONResponse(status_code=422, content={"error": str(exc)})
        return await response(manager.plan(payload))

    @app.get("/api/file-operations")
    async def list_operations(request: Request) -> Response:
        limit = _bounded_int(request.query_params.get("limit"), 10, 1, 10)
        return await response(manager.list_operations(limit))

    @app.get("/api/file-operations/{operation_id}")
    async def get_operation(operation_id: str) -> Response:
        return await response(manager.get_operation(operation_id))

    @app.post("/api/file-operations/{operation_id}/start")
    async def start_operation(operation_id: str, request: Request) -> Response:
        try:
            payload = await document(request)
        except FileOperationError as exc:
            return JSONResponse(status_code=422, content={"error": str(exc)})
        token = payload.get("confirmation_token")
        return await response(manager.run(operation_id, str(token) if token else None))

    @app.post("/api/file-operations/{operation_id}/cancel")
    async def cancel_operation(operation_id: str) -> Response:
        return await response(manager.cancel(operation_id))

    @app.post("/api/file-operations/{operation_id}/undo")
    async def undo_operation(operation_id: str) -> Response:
        return await response(manager.undo(operation_id))

    @app.get("/api/file-trash")
    async def list_trash(request: Request) -> Response:
        return await response(manager.list_trash(request.query_params.get("target")))

    @app.post("/api/file-trash/{trash_id}/restore")
    async def restore_trash(trash_id: str) -> Response:
        return await response(manager.restore_trash(trash_id))

    @app.post("/api/file-trash/{trash_id}/purge")
    async def purge_trash(trash_id: str) -> Response:
        return await response(manager.purge_trash(trash_id))


async def _upload(
    service: LocalFileService,
    request: Request,
    target: str,
) -> dict[str, Any]:
    destination = request.query_params.get("dest", "")
    filename = request.query_params.get("filename", "") or request.headers.get("x-filename", "")
    upload_file: Any | None = None
    if request.headers.get("content-type", "").lower().startswith("multipart/form-data"):
        form = await request.form()
        destination = str(form.get("dest", destination))
        target = str(form.get("target", target))
        candidate = form.get("file")
        if candidate is not None and hasattr(candidate, "read"):
            upload_file = candidate
            filename = str(getattr(candidate, "filename", "") or filename)
    if not destination or not filename or any(char in filename for char in '/\\\x00'):
        raise LocalTargetError("No destination or valid filename")
    parent = service.resolve(target, destination)
    if not parent.is_dir() or not os.access(parent, os.W_OK):
        raise LocalAccessDenied(destination)
    final = service.resolve(target, str(parent / filename), require_exists=False)
    overwrite = request.query_params.get("overwrite") == "1"
    if final.exists() and not overwrite:
        raise LocalAlreadyExists(external_path(final))
    temporary = parent / f".{filename}.dashboard-{uuid.uuid4().hex}.part"
    size = 0
    try:
        with temporary.open("xb", buffering=0) as stream:
            if upload_file is not None:
                while chunk := await upload_file.read(1024 * 1024):
                    size += len(chunk)
                    await asyncio.to_thread(stream.write, chunk)
            else:
                async for chunk in request.stream():
                    if chunk:
                        size += len(chunk)
                        await asyncio.to_thread(stream.write, chunk)
            await asyncio.to_thread(os.fsync, stream.fileno())
        await asyncio.to_thread(_publish_upload, temporary, final, overwrite=overwrite)
    finally:
        temporary.unlink(missing_ok=True)
    service.invalidate(target, parent)
    return {
        "status": "ok",
        "path": external_path(final),
        "size": size,
        "overwritten": overwrite,
    }


def _publish_upload(temporary: Path, final: Path, *, overwrite: bool) -> None:
    if overwrite:
        os.replace(temporary, final)
        return
    try:
        if os.name == "nt":
            os.rename(temporary, final)
        else:
            os.link(temporary, final)
    except FileExistsError as exc:
        raise LocalAlreadyExists(external_path(final)) from exc
    if os.name != "nt":
        temporary.unlink()


def _binary_response(
    request: Request,
    source: LocalBinarySource,
    *,
    disposition: str,
) -> Response:
    start, end, partial = _parse_range(request.headers.get("range"), source.size)
    length = max(0, end - start + 1)
    headers = {
        "accept-ranges": "bytes",
        "content-length": str(length),
        "content-disposition": _content_disposition(disposition, source.filename),
        "last-modified": _http_date(source.mtime),
    }
    if partial:
        headers["content-range"] = f"bytes {start}-{end}/{source.size}"

    async def close() -> None:
        await asyncio.to_thread(source.cleanup)

    return StreamingResponse(
        source.iter_range(start, end),
        status_code=206 if partial else 200,
        media_type=source.media_type,
        headers=headers,
        background=BackgroundTask(close),
    )


def _parse_range(value: str | None, size: int) -> tuple[int, int, bool]:
    if not value:
        return 0, max(-1, size - 1), False
    if not value.startswith("bytes=") or "," in value:
        raise LocalTargetError("invalid byte range")
    raw_start, separator, raw_end = value[6:].partition("-")
    if not separator:
        raise LocalTargetError("invalid byte range")
    if raw_start:
        start = int(raw_start)
        end = min(size - 1, int(raw_end)) if raw_end else size - 1
    else:
        suffix = int(raw_end)
        start = max(0, size - suffix)
        end = size - 1
    if start < 0 or end < start or start >= size:
        raise LocalTargetError("byte range is outside the file")
    return start, end, True


def _content_disposition(disposition: str, filename: str) -> str:
    safe_ascii = "".join(
        char if 32 <= ord(char) < 127 and char not in '"\\' else "_"
        for char in filename
    )
    return (
        f'{disposition}; filename="{safe_ascii}"; '
        f"filename*=UTF-8''{quote(filename, safe='')}"
    )


def _http_date(timestamp: float) -> str:
    from email.utils import formatdate

    return formatdate(timestamp, usegmt=True)


async def _json_body(request: Request) -> dict[str, Any]:
    body = await request.json()
    if not isinstance(body, dict):
        raise LocalTargetError("JSON body must be an object")
    return body


def _required_query(request: Request, name: str) -> str:
    value = request.query_params.get(name, "")
    if not value:
        raise LocalTargetError(f"No {name}")
    return value


def _bounded_int(value: str | None, default: int, low: int, high: int) -> int:
    try:
        return max(low, min(high, int(value))) if value is not None else default
    except ValueError:
        return default


__all__ = ["local_file_response", "register_file_operation_routes"]
