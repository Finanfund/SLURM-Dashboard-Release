"""Pure local filesystem operations shared by the dashboard and remote helper."""

import contextlib
import getpass
import hashlib
import os
import re
import shutil
import stat
import subprocess
import tempfile
import time
import uuid
from typing import BinaryIO, Iterable, Optional, Sequence, Tuple

try:
    import pwd
except ImportError:  # pragma: no cover - the Agent runs on Linux
    pwd = None

from .file_safety import (
    FileSizeLimitError,
    create_limited_zip_rooted,
    delete_rooted_path,
    mkdir_rooted_path,
    rename_rooted_path,
    transfer_rooted_paths,
    write_bytes_atomic_rooted,
    write_stream_atomic_at,
)


def canonical_path(path: str) -> str:
    if not isinstance(path, str) or not path.strip() or "\x00" in path:
        raise ValueError("invalid path")
    return os.path.realpath(os.path.abspath(path))


def normalize_write_roots(write_roots: Iterable[str]) -> Tuple[str, ...]:
    roots = []
    for root in write_roots or ():
        try:
            resolved = canonical_path(str(root))
        except (TypeError, ValueError, OSError):
            continue
        if resolved not in roots:
            roots.append(resolved)
    return tuple(roots)


def path_in_write_roots(path: str, write_roots: Sequence[str]) -> bool:
    try:
        resolved = canonical_path(path)
    except (ValueError, OSError):
        return False
    for root in normalize_write_roots(write_roots):
        try:
            if os.path.commonpath((root, resolved)) == root:
                return True
        except ValueError:
            continue
    return False


def _owner_name(uid: int, cache=None) -> str:
    if cache is not None and uid in cache:
        return cache[uid]
    try:
        result = pwd.getpwuid(uid).pw_name if pwd is not None else str(uid)
    except KeyError:
        result = str(uid)
    if cache is not None:
        cache[uid] = result
    return result


def _file_ext(name: str, is_dir: bool) -> str:
    if is_dir:
        return "文件夹"
    base = os.path.basename(name)
    if "." not in base or (base.startswith(".") and base.count(".") == 1):
        return ""
    return base.rsplit(".", 1)[-1].lower()


def _parent_mutation_allowed(
    path: str,
    entry_stat: os.stat_result,
    parent_stat=None,
    parent_access=None,
) -> bool:
    parent = os.path.dirname(path) or "/"
    if parent_access is None:
        parent_access = os.access(parent, os.W_OK | os.X_OK)
    if not parent_access:
        return False
    if parent_stat is None:
        try:
            parent_stat = os.stat(parent, follow_symlinks=False)
        except OSError:
            return False
    if parent_stat.st_mode & stat.S_ISVTX:
        euid = os.geteuid()
        if euid != 0 and euid not in (entry_stat.st_uid, parent_stat.st_uid):
            return False
    return True


def entry_permissions(
    path: str,
    entry_stat: os.stat_result,
    is_dir: bool,
    *,
    write_roots: Sequence[str],
    _within_write_root=None,
    _parent_stat=None,
    _parent_access=None,
) -> dict:
    """Return permissions as seen by the helper's effective user.

    Mutation additionally observes the parent sticky bit and the configured
    write roots.  This is only metadata for UI decisions; every mutation is
    checked again by the mutation primitive itself.
    """

    read_mode = os.R_OK | os.X_OK if is_dir else os.R_OK
    can_read = bool(os.access(path, read_mode))
    within_write_root = path_in_write_roots(path, write_roots) if _within_write_root is None else bool(_within_write_root)
    can_edit = bool(
        not is_dir
        and stat.S_ISREG(entry_stat.st_mode)
        and can_read
        and within_write_root
        and os.access(path, os.W_OK)
    )
    can_mutate = bool(
        within_write_root and _parent_mutation_allowed(
            path, entry_stat, _parent_stat, _parent_access
        )
    )
    return {
        "can_read": can_read,
        "can_edit": can_edit,
        "can_mutate": can_mutate,
    }


def directory_permissions(path: str, write_roots: Sequence[str]) -> dict:
    can_read = bool(os.access(path, os.R_OK | os.X_OK))
    allow_write = bool(
        path_in_write_roots(path, write_roots)
        and os.access(path, os.W_OK | os.X_OK)
    )
    return {
        "can_read": can_read,
        "allow_write": allow_write,
        "can_mutate": allow_write,
    }


def _entry_payload(
    de: os.DirEntry,
    write_roots: Sequence[str],
    *,
    directory_write_enabled=False,
    parent_stat=None,
    owner_cache=None,
) -> dict:
    # Follow a symlink for read/browse semantics but never report it editable.
    is_symlink = de.is_symlink()
    try:
        st = de.stat(follow_symlinks=True)
        is_dir = stat.S_ISDIR(st.st_mode)
    except OSError:
        st = de.stat(follow_symlinks=False)
        is_dir = False
    permissions = entry_permissions(
        de.path,
        st,
        is_dir,
        write_roots=write_roots,
        _within_write_root=directory_write_enabled and not is_symlink,
        _parent_stat=parent_stat,
        _parent_access=directory_write_enabled,
    )
    if is_symlink:
        permissions["can_edit"] = False
        permissions["can_mutate"] = False
    return {
        "name": de.name,
        "path": de.path,
        "type": "dir" if is_dir else "file",
        "size": int(st.st_size),
        "mtime": float(st.st_mtime),
        "owner": _owner_name(st.st_uid, owner_cache),
        "perm": stat.filemode(st.st_mode)[1:],
        "ext": _file_ext(de.name, is_dir),
        "is_symlink": is_symlink,
        **permissions,
    }


def list_directory_snapshot(
    path: str,
    *,
    write_roots: Sequence[str] = (),
    limit: Optional[int] = None,
    directories_only: bool = False,
) -> dict:
    path = canonical_path(path)
    if not os.path.isdir(path):
        raise FileNotFoundError(path)
    write_roots = normalize_write_roots(write_roots)
    permissions = directory_permissions(path, write_roots)
    if not permissions["can_read"]:
        raise PermissionError(path)

    entries = []
    truncated = False
    owner_cache = {}
    try:
        parent_stat = os.stat(path, follow_symlinks=False)
    except OSError:
        parent_stat = None
    with os.scandir(path) as iterator:
        for de in iterator:
            if (
                de.name == ".slurm-dashboard-trash"
                and any(path == root for root in write_roots)
            ):
                continue
            try:
                payload = _entry_payload(
                    de,
                    write_roots,
                    directory_write_enabled=permissions["allow_write"],
                    parent_stat=parent_stat,
                    owner_cache=owner_cache,
                )
            except OSError:
                # Keep an inaccessible race/error visible instead of silently
                # turning it into a writable row.
                payload = {
                    "name": de.name,
                    "path": de.path,
                    "type": "file",
                    "size": 0,
                    "mtime": 0.0,
                    "owner": "",
                    "perm": "---------",
                    "ext": _file_ext(de.name, False),
                    "is_symlink": de.is_symlink(),
                    "can_read": False,
                    "can_edit": False,
                    "can_mutate": False,
                }
            if directories_only and payload["type"] != "dir":
                continue
            entries.append(payload)

    entries.sort(key=lambda item: (item["type"] != "dir", item["name"].lower()))
    if limit is not None and len(entries) > limit:
        entries = entries[:limit]
        truncated = True
    return {
        "path": path,
        "entries": entries,
        "truncated": truncated,
        **permissions,
    }


def read_text(path: str, max_size: int) -> dict:
    path = canonical_path(path)
    st = os.stat(path)
    if not stat.S_ISREG(st.st_mode):
        raise FileNotFoundError(path)
    if not os.access(path, os.R_OK):
        raise PermissionError(path)
    if st.st_size > max_size:
        raise FileSizeLimitError("file too large")
    with open(path, "r", encoding="utf-8", errors="replace") as handle:
        content = handle.read()
    return {"path": path, "content": content, "size": int(st.st_size)}


def path_snapshot(path: str, write_roots: Sequence[str] = ()) -> dict:
    path = canonical_path(path)
    st = os.stat(path)
    is_dir = stat.S_ISDIR(st.st_mode)
    permissions = entry_permissions(path, st, is_dir, write_roots=write_roots)
    return {
        "path": path,
        "name": os.path.basename(path.rstrip(os.sep)) or os.sep,
        "type": "dir" if is_dir else "file",
        "size": int(st.st_size),
        "mtime": float(st.st_mtime),
        "owner": _owner_name(st.st_uid),
        "perm": stat.filemode(st.st_mode)[1:],
        **permissions,
    }


def save_text(path: str, content: str, write_roots: Sequence[str], max_size: int) -> dict:
    encoded = content.encode("utf-8")
    root = matching_write_root(path, write_roots)
    info = path_snapshot(path, write_roots)
    if not info.get("can_edit"):
        raise PermissionError(path)
    saved_path, size = write_bytes_atomic_rooted(
        path, encoded, root, max_size, require_existing_writable=True
    )
    return {"path": saved_path, "size": size}


def upload_stream(
    dest: str,
    name: str,
    stream: BinaryIO,
    write_roots: Sequence[str],
    max_size: int,
    declared_size: Optional[int] = None,
) -> dict:
    root = matching_write_root(dest, write_roots)
    request_limit = max_size if declared_size is None else min(max_size, max(0, int(declared_size)))
    path, size = write_stream_atomic_at(
        stream, dest, name, root, max_size, request_limit, chunk_size=64 * 1024,
        require_existing_writable=True,
    )
    return {"path": path, "size": size}


def save_binary_stream(
    path: str,
    stream: BinaryIO,
    write_roots: Sequence[str],
    max_size: int,
    declared_size: Optional[int] = None,
    overwrite: bool = False,
) -> dict:
    """Atomically write a generated binary file at an exact rooted path."""
    target = os.path.abspath(path)
    root = matching_write_root(target, write_roots)
    parent = os.path.dirname(target) or root
    name = os.path.basename(target)
    request_limit = max_size if declared_size is None else min(max_size, max(0, int(declared_size)))
    saved_path, size = write_stream_atomic_at(
        stream,
        parent,
        name,
        root,
        max_size,
        request_limit,
        chunk_size=256 * 1024,
        require_existing_writable=True,
        replace_existing=bool(overwrite),
    )
    return {"path": saved_path, "size": size}


def matching_write_root(path: str, write_roots: Sequence[str]) -> str:
    resolved = canonical_path(path)
    matches = []
    for root in normalize_write_roots(write_roots):
        try:
            if os.path.commonpath((root, resolved)) == root:
                matches.append(root)
        except ValueError:
            continue
    if not matches:
        raise PermissionError(path)
    return max(matches, key=len)


def delete_path(path: str, write_roots: Sequence[str]) -> None:
    delete_rooted_path(path, matching_write_root(path, write_roots))


def path_manifest(
    path: str,
    write_roots: Sequence[str],
    *,
    max_entries: int = 200_000,
) -> dict:
    """Build a stable, symlink-free transfer manifest without reading file bodies."""
    del write_roots
    source = canonical_path(path)
    root_info = os.stat(source, follow_symlinks=False)
    if stat.S_ISLNK(root_info.st_mode):
        raise ValueError("symlinks cannot be transferred")
    entries = []
    if stat.S_ISREG(root_info.st_mode):
        kind = "file"
        entries.append(
            {
                "relative": "",
                "kind": "file",
                "size": int(root_info.st_size),
                "mtime_ns": int(root_info.st_mtime_ns),
            }
        )
    elif stat.S_ISDIR(root_info.st_mode):
        kind = "dir"
        entries.append(
            {
                "relative": "",
                "kind": "dir",
                "size": 0,
                "mtime_ns": 0,
            }
        )
        stack = [(source, "")]
        while stack:
            current, relative = stack.pop()
            with os.scandir(current) as iterator:
                for item in iterator:
                    info = item.stat(follow_symlinks=False)
                    child_relative = (
                        item.name if not relative else relative + "/" + item.name
                    )
                    if item.is_symlink():
                        raise ValueError("symlinks cannot be transferred")
                    if stat.S_ISDIR(info.st_mode):
                        entry_kind = "dir"
                        stack.append((item.path, child_relative))
                    elif stat.S_ISREG(info.st_mode):
                        entry_kind = "file"
                    else:
                        raise ValueError("special files cannot be transferred")
                    entries.append(
                        {
                            "relative": child_relative,
                            "kind": entry_kind,
                            "size": int(info.st_size) if entry_kind == "file" else 0,
                            "mtime_ns": int(info.st_mtime_ns) if entry_kind == "file" else 0,
                        }
                    )
                    if len(entries) > max_entries:
                        raise ValueError("source contains more than 200,000 entries")
    else:
        raise ValueError("special files cannot be transferred")
    entries.sort(key=lambda entry: entry["relative"])
    digest = hashlib.sha256()
    for entry in entries:
        digest.update(
            (
                "%s\0%s\0%s\0%s\n"
                % (
                    entry["relative"],
                    entry["kind"],
                    entry["size"],
                    entry["mtime_ns"],
                )
            ).encode("utf-8")
        )
    return {
        "path": source,
        "name": os.path.basename(source),
        "kind": kind,
        "entries": entries,
        "total_bytes": sum(entry["size"] for entry in entries),
        "digest": digest.hexdigest(),
    }


def trash_path(path: str, trash_id: str, write_roots: Sequence[str]) -> dict:
    """Atomically move a path into an APP-owned trash directory on the same FS."""
    if not re.fullmatch(r"[0-9a-f]{32}", str(trash_id)):
        raise ValueError("invalid trash id")
    source = canonical_path(path)
    root = matching_write_root(source, write_roots)
    if source == root:
        raise PermissionError("file browser root cannot be trashed")
    trash_root = os.path.join(
        root,
        ".slurm-dashboard-trash",
        re.sub(r"[^A-Za-z0-9._-]", "_", getpass.getuser()),
    )
    entry = os.path.join(trash_root, trash_id)
    payload = os.path.join(entry, "payload")
    os.makedirs(entry, mode=0o700, exist_ok=False)
    try:
        os.replace(source, payload)
    except Exception:
        os.rmdir(entry)
        raise
    return {"status": "ok", "trash_path": payload}


def restore_trash_path(
    original_path: str,
    trash_path_value: str,
    write_roots: Sequence[str],
) -> dict:
    original = os.path.abspath(original_path)
    payload = canonical_path(trash_path_value)
    root = matching_write_root(original, write_roots)
    if matching_write_root(payload, write_roots) != root:
        raise PermissionError("trash payload and restore destination differ")
    trash_root = os.path.join(root, ".slurm-dashboard-trash")
    if os.path.commonpath((trash_root, payload)) != trash_root:
        raise PermissionError("path is not an APP trash payload")
    if os.path.lexists(original):
        raise FileExistsError(original)
    os.makedirs(os.path.dirname(original), exist_ok=True)
    os.replace(payload, original)
    with contextlib.suppress(OSError):
        os.rmdir(os.path.dirname(payload))
    return {"status": "ok", "path": original}


def purge_trash_path(trash_path_value: str, write_roots: Sequence[str]) -> dict:
    payload = canonical_path(trash_path_value)
    root = matching_write_root(payload, write_roots)
    trash_root = os.path.join(root, ".slurm-dashboard-trash")
    if os.path.commonpath((trash_root, payload)) != trash_root:
        raise PermissionError("path is not an APP trash payload")
    delete_rooted_path(payload, root)
    with contextlib.suppress(OSError):
        os.rmdir(os.path.dirname(payload))
    return {"status": "ok"}


def rename_path(path: str, name: str, write_roots: Sequence[str]) -> str:
    return rename_rooted_path(path, name, matching_write_root(path, write_roots))


def mkdir_path(path: str, write_roots: Sequence[str]) -> str:
    return mkdir_rooted_path(path, matching_write_root(path, write_roots))


def transfer_paths(
    source_paths: Sequence[str],
    destination: str,
    operation: str,
    write_roots: Sequence[str],
) -> dict:
    """Transfer a batch only within one target's configured mutation root."""
    destination_root = matching_write_root(destination, write_roots)
    for source in source_paths:
        source_root = matching_write_root(source, write_roots)
        if source_root != destination_root:
            raise PermissionError("cross-root file transfers are not allowed")
    return transfer_rooted_paths(
        list(source_paths), destination, destination_root, operation=operation,
    )


def disk_info(path: str) -> dict:
    path = canonical_path(path)
    usage = shutil.disk_usage(path)
    mount = path
    while mount != os.path.dirname(mount) and not os.path.ismount(mount):
        mount = os.path.dirname(mount)
    return {
        "path": path,
        "mount": mount,
        "total": int(usage.total),
        "used": int(usage.used),
        "free": int(usage.free),
        "avail": int(usage.free),
        "percent": round(usage.used / usage.total * 100, 1) if usage.total else 0,
    }


def directory_sizes(paths: Sequence[str], max_paths: int = 8, timeout: int = 30) -> dict:
    """Measure directories independently so one slow NFS tree cannot erase a batch."""
    max_paths = max(1, min(int(max_paths), 8))
    timeout = max(1, min(int(timeout), 600))
    sizes = {}
    states = {}
    elapsed_ms = {}

    seen = set()
    requested_paths = []
    for raw_path in list(paths)[:max_paths]:
        requested = str(raw_path)
        if requested in seen:
            continue
        seen.add(requested)
        requested_paths.append(requested)

    for requested in requested_paths:
        started = time.perf_counter()
        try:
            resolved = canonical_path(requested)
            completed = subprocess.run(
                ["du", "-sb", "-x", "--", resolved],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                universal_newlines=True,
                errors="replace",
                timeout=timeout,
                check=False,
            )
            raw_size, separator, _ = completed.stdout.partition("\t")
            if completed.returncode == 0 and separator and raw_size.isdigit():
                sizes[requested] = int(raw_size)
                states[requested] = "ready"
            else:
                states[requested] = "error"
        except subprocess.TimeoutExpired:
            states[requested] = "timeout"
        except (OSError, ValueError):
            states[requested] = "error"
        elapsed_ms[requested] = round((time.perf_counter() - started) * 1000, 1)

    return {"sizes": sizes, "states": states, "elapsed_ms": elapsed_ms}


def create_archive(
    path: str,
    *,
    max_files: int,
    max_input_bytes: int,
    max_output_bytes: int,
    max_depth: int,
) -> dict:
    path = canonical_path(path)
    if not os.path.isdir(path) or not os.access(path, os.R_OK | os.X_OK):
        raise PermissionError(path)
    archive_path = os.path.join(tempfile.gettempdir(), f"dashboard-file-{os.getpid()}-{uuid.uuid4().hex}.zip")
    create_limited_zip_rooted(
        path,
        archive_path,
        path,
        max_files=max_files,
        max_input_bytes=max_input_bytes,
        max_output_bytes=max_output_bytes,
        max_depth=max_depth,
    )
    result = path_snapshot(archive_path, (tempfile.gettempdir(),))
    result["source_name"] = os.path.basename(path.rstrip(os.sep)) or "root"
    return result


def cleanup_archive(path: str) -> dict:
    resolved = canonical_path(path)
    temp_root = canonical_path(tempfile.gettempdir())
    if os.path.commonpath((temp_root, resolved)) != temp_root or not os.path.basename(resolved).startswith("dashboard-file-"):
        raise PermissionError(path)
    try:
        os.unlink(resolved)
    except FileNotFoundError:
        pass
    return {"status": "ok"}


def run_script(path: str, kind: str, write_roots: Sequence[str], timeout: int = 60) -> dict:
    path = canonical_path(path)
    if not path_in_write_roots(path, write_roots) or not os.path.isfile(path):
        raise PermissionError(path)
    if kind == "bash":
        command = ["bash", path]
    elif kind == "sbatch":
        command = ["sbatch", "--export=ALL,PYTHONUNBUFFERED=1", path]
    else:
        raise ValueError("unsupported script kind")
    completed = subprocess.run(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        errors="replace",
        timeout=timeout,
        check=False,
    )
    return {
        "success": completed.returncode == 0,
        "returncode": completed.returncode,
        "message": completed.stdout.strip(),
        "output": completed.stdout,
    }
