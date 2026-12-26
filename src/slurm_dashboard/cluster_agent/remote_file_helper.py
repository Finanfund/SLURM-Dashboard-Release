#!/usr/bin/env python3
"""Fixed remote-side filesystem helper.

The dashboard sends one JSON request over stdin for metadata/mutations. Uploads
send one JSON header line followed by raw bytes, so file bodies are never placed
in argv, JSON, cache, or temporary dashboard storage.
"""

import argparse
import json
import os
import sys
import traceback

from .file_ops import (
    cleanup_archive,
    create_archive,
    delete_path,
    directory_sizes,
    disk_info,
    list_directory_snapshot,
    mkdir_path,
    path_manifest,
    path_snapshot,
    purge_trash_path,
    read_text,
    rename_path,
    restore_trash_path,
    run_script,
    save_binary_stream,
    save_text,
    transfer_paths,
    trash_path,
    upload_stream,
)


def handle_request(operation: str, request: dict) -> dict:
    roots = tuple(request.get("write_roots") or ())
    if operation == "list":
        return list_directory_snapshot(
            request["path"],
            write_roots=roots,
            limit=request.get("limit"),
            directories_only=bool(request.get("directories_only", False)),
        )
    if operation == "tree":
        return list_directory_snapshot(
            request["path"],
            write_roots=roots,
            limit=int(request.get("limit", 500)),
            directories_only=True,
        )
    if operation == "read_text":
        return read_text(request["path"], int(request["max_size"]))
    if operation == "stat":
        return path_snapshot(request["path"], roots)
    if operation == "save_text":
        return save_text(request["path"], request["content"], roots, int(request["max_size"]))
    if operation == "delete":
        delete_path(request["path"], roots)
        return {"status": "ok"}
    if operation == "manifest":
        return path_manifest(request["path"], roots)
    if operation == "trash":
        return trash_path(request["path"], request["trash_id"], roots)
    if operation == "restore":
        return restore_trash_path(
            request["original_path"],
            request["trash_path"],
            roots,
        )
    if operation == "purge":
        return purge_trash_path(request["trash_path"], roots)
    if operation == "rename":
        return {"status": "ok", "path": rename_path(request["path"], request["name"], roots)}
    if operation == "mkdir":
        return {"status": "ok", "path": mkdir_path(request["path"], roots)}
    if operation == "transfer":
        return transfer_paths(
            request["sources"], request["destination"], request["operation"], roots,
        )
    if operation == "disk":
        return disk_info(request["path"])
    if operation == "sizes":
        return directory_sizes(
            request.get("paths") or (),
            int(request.get("max_paths", 8)),
            int(request.get("timeout", 30)),
        )
    if operation == "archive":
        return create_archive(
            request["path"],
            max_files=int(request["max_files"]),
            max_input_bytes=int(request["max_input_bytes"]),
            max_output_bytes=int(request["max_output_bytes"]),
            max_depth=int(request["max_depth"]),
        )
    if operation == "cleanup_archive":
        return cleanup_archive(request["path"])
    if operation in ("bash", "sbatch"):
        return run_script(request["path"], operation, roots, int(request.get("timeout", 60)))
    raise ValueError("unsupported operation")


def handle_upload(request: dict, stream) -> dict:
    return upload_stream(
        request["dest"],
        request["name"],
        stream,
        tuple(request.get("write_roots") or ()),
        int(request["max_size"]),
        request.get("declared_size"),
    )


def handle_binary_save(request: dict, stream) -> dict:
    return save_binary_stream(
        request["path"],
        stream,
        tuple(request.get("write_roots") or ()),
        int(request["max_size"]),
        request.get("declared_size"),
        bool(request.get("overwrite", False)),
    )


def _error_kind(exc: Exception) -> str:
    from .file_safety import FileSafetyError, FileSizeLimitError, ZipLimitError

    if isinstance(exc, (FileSizeLimitError, ZipLimitError)):
        return "too_large"
    if isinstance(exc, (PermissionError, FileSafetyError)):
        return "permission"
    if isinstance(exc, FileNotFoundError):
        return "not_found"
    if isinstance(exc, FileExistsError):
        return "exists"
    if isinstance(exc, (ValueError, KeyError, TypeError)):
        return "invalid"
    return "internal"


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("operation")
    args = parser.parse_args(argv)
    try:
        header = sys.stdin.buffer.readline(1024 * 1024)
        if not header:
            raise ValueError("missing request")
        request = json.loads(header.decode("utf-8"))
        if args.operation == "upload":
            result = handle_upload(request, sys.stdin.buffer)
        elif args.operation == "save_binary":
            result = handle_binary_save(request, sys.stdin.buffer)
        else:
            result = handle_request(args.operation, request)
        payload = {"ok": True, "result": result}
        sys.stdout.write(json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
        return 0
    except Exception as exc:
        payload = {"ok": False, "error": str(exc), "kind": _error_kind(exc)}
        sys.stdout.write(json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
        if os.getenv("DASHBOARD_FILE_HELPER_TRACE") == "1":
            traceback.print_exc(file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
