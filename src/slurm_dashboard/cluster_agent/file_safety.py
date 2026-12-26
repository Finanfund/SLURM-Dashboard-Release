"""Descriptor-rooted safety primitives for file-browser mutations and archives."""

import contextlib
import ctypes
import errno
import io
import os
import stat
import unicodedata
import uuid
import zipfile


class FileSafetyError(ValueError):
    """A requested filesystem operation is outside the permitted boundary."""


class FileSizeLimitError(FileSafetyError):
    """A streamed upload exceeded one of its configured limits."""


class ZipLimitError(FileSafetyError):
    """Creating an archive would exceed one of its configured limits."""


def _real(path):
    return os.path.realpath(os.fspath(path))


def is_within_root(path, root):
    """Return whether *path* resolves inside (or equal to) *root*."""
    try:
        return os.path.commonpath([_real(root), _real(path)]) == _real(root)
    except (TypeError, ValueError):
        return False


def ensure_mutation_target(path, root, *, allow_root=False):
    """Resolve a mutation target and reject escapes or the root itself."""
    resolved = _real(path)
    root_real = _real(root)
    if not is_within_root(resolved, root_real):
        raise FileSafetyError("path is outside the file browser root")
    if not allow_root and resolved == root_real:
        raise FileSafetyError("file browser root cannot be mutated")
    return resolved


def _validate_upload_filename(filename):
    if not isinstance(filename, str) or not filename.strip() or filename in {".", ".."}:
        raise FileSafetyError("invalid filename")
    if os.path.isabs(filename) or "/" in filename or "\\" in filename:
        raise FileSafetyError("filename must not contain a path")
    if any(unicodedata.category(char) == "Cc" for char in filename):
        raise FileSafetyError("filename contains a control character")


def _relative_parts(path, root, *, allow_root):
    root_real = _real(root)
    path_abs = os.path.abspath(os.fspath(path))
    try:
        if os.path.commonpath([root_real, path_abs]) != root_real:
            raise FileSafetyError("path is outside the file browser root")
    except ValueError:
        raise FileSafetyError("path is outside the file browser root")
    relative = os.path.relpath(path_abs, root_real)
    if relative == ".":
        if not allow_root:
            raise FileSafetyError("file browser root cannot be mutated")
        return root_real, []
    parts = relative.split(os.sep)
    if any(part in ("", ".", "..") for part in parts):
        raise FileSafetyError("invalid rooted path")
    return root_real, parts


def _directory_open_flags():
    return os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)


@contextlib.contextmanager
def open_rooted_directory(directory, root):
    """Pin a directory below root without following any path component symlink."""
    root_real, parts = _relative_parts(directory, root, allow_root=True)
    fd = None
    try:
        fd = os.open(root_real, _directory_open_flags())
        for part in parts:
            next_fd = os.open(part, _directory_open_flags(), dir_fd=fd)
            os.close(fd)
            fd = next_fd
    except OSError as exc:
        if fd is not None:
            os.close(fd)
        raise FileSafetyError("rooted directory could not be opened safely: %s" % exc)
    try:
        yield fd, root_real, parts
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


@contextlib.contextmanager
def open_rooted_parent(path, root, *, allow_root=False):
    root_real, parts = _relative_parts(path, root, allow_root=allow_root)
    if not parts:
        with open_rooted_directory(root_real, root_real) as (fd, _root, _parts):
            yield fd, "", root_real, []
        return
    parent_parts = parts[:-1]
    parent = os.path.join(root_real, *parent_parts) if parent_parts else root_real
    with open_rooted_directory(parent, root_real) as (fd, _root, _opened):
        yield fd, parts[-1], root_real, parent_parts


def resolve_child_path(directory, filename, root):
    """Return the display path for a validated child; mutations must use dirfd helpers."""
    _validate_upload_filename(filename)
    root_real, parts = _relative_parts(directory, root, allow_root=True)
    with open_rooted_directory(directory, root):
        pass
    target = os.path.join(root_real, *(parts + [filename]))
    if os.path.lexists(target) and os.path.islink(target):
        raise FileSafetyError("target symlink is not allowed")
    return target


def _write_all(fd, data):
    offset = 0
    while offset < len(data):
        written = os.write(fd, data[offset:])
        if written <= 0:
            raise OSError("short filesystem write")
        offset += written


def write_stream_atomic_at(
    stream,
    directory,
    filename,
    root,
    max_file_bytes,
    max_request_bytes,
    *,
    chunk_size=64 * 1024,
    require_existing_writable=False,
    replace_existing=True,
):
    """Atomically write one child through a pinned directory descriptor."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    _validate_upload_filename(filename)
    total = 0
    temp_name = ".%s.%s.upload" % (filename, uuid.uuid4().hex)
    with open_rooted_directory(directory, root) as (directory_fd, root_real, parts):
        fd = None
        try:
            fd = os.open(
                temp_name,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_CLOEXEC", 0)
                | getattr(os, "O_NOFOLLOW", 0),
                0o600,
                dir_fd=directory_fd,
            )
            while True:
                chunk = stream.read(chunk_size)
                if not chunk:
                    break
                if not isinstance(chunk, (bytes, bytearray)):
                    raise FileSafetyError("upload stream must produce bytes")
                total += len(chunk)
                if total > max_file_bytes or total > max_request_bytes:
                    raise FileSizeLimitError("upload exceeds configured size limit")
                _write_all(fd, bytes(chunk))
            os.fsync(fd)
            os.close(fd)
            fd = None
            try:
                existing = os.stat(filename, dir_fd=directory_fd, follow_symlinks=False)
            except FileNotFoundError:
                existing = None
            if existing is not None and not stat.S_ISREG(existing.st_mode):
                raise FileSafetyError("upload target must be a regular file")
            if existing is not None and not replace_existing:
                raise FileExistsError(filename)
            if existing is not None and require_existing_writable:
                euid = os.geteuid()
                if euid != 0:
                    if euid == existing.st_uid:
                        writable = bool(existing.st_mode & stat.S_IWUSR)
                    elif existing.st_gid in os.getgroups() or existing.st_gid == os.getegid():
                        writable = bool(existing.st_mode & stat.S_IWGRP)
                    else:
                        writable = bool(existing.st_mode & stat.S_IWOTH)
                    if not writable:
                        raise FileSafetyError("existing target is read-only")
            if replace_existing:
                os.replace(
                    temp_name,
                    filename,
                    src_dir_fd=directory_fd,
                    dst_dir_fd=directory_fd,
                )
            else:
                os.link(
                    temp_name,
                    filename,
                    src_dir_fd=directory_fd,
                    dst_dir_fd=directory_fd,
                    follow_symlinks=False,
                )
                os.unlink(temp_name, dir_fd=directory_fd)
            os.fsync(directory_fd)
        except Exception:
            if fd is not None:
                os.close(fd)
            try:
                os.unlink(temp_name, dir_fd=directory_fd)
            except FileNotFoundError:
                pass
            raise
    return os.path.join(root_real, *(parts + [filename])), total


def write_stream_atomic(stream, target, max_file_bytes, max_request_bytes, *, chunk_size=64 * 1024):
    """Compatibility wrapper for one target whose parent is the mutation root."""
    target_abs = os.path.abspath(os.fspath(target))
    result_path, total = write_stream_atomic_at(
        stream,
        os.path.dirname(target_abs) or ".",
        os.path.basename(target_abs),
        os.path.dirname(target_abs) or ".",
        max_file_bytes,
        max_request_bytes,
        chunk_size=chunk_size,
    )
    del result_path
    return total


def write_bytes_atomic_rooted(path, data, root, max_bytes, *, require_existing_writable=False):
    if not isinstance(data, (bytes, bytearray)):
        raise FileSafetyError("file content must be bytes")
    with open_rooted_parent(path, root) as (_fd, leaf, root_real, parent_parts):
        parent = os.path.join(root_real, *parent_parts) if parent_parts else root_real
    result, written = write_stream_atomic_at(
        io.BytesIO(bytes(data)), parent, leaf, root, max_bytes, max_bytes,
        require_existing_writable=require_existing_writable,
    )
    return result, written


def _remove_tree_at(parent_fd, name):
    child_fd = os.open(name, _directory_open_flags(), dir_fd=parent_fd)
    try:
        for entry in os.listdir(child_fd):
            info = os.stat(entry, dir_fd=child_fd, follow_symlinks=False)
            if stat.S_ISDIR(info.st_mode):
                _remove_tree_at(child_fd, entry)
            else:
                os.unlink(entry, dir_fd=child_fd)
    finally:
        os.close(child_fd)
    os.rmdir(name, dir_fd=parent_fd)


def delete_rooted_path(path, root):
    with open_rooted_parent(path, root) as (parent_fd, leaf, _root, _parts):
        try:
            info = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            raise
        if stat.S_ISDIR(info.st_mode):
            _remove_tree_at(parent_fd, leaf)
        else:
            os.unlink(leaf, dir_fd=parent_fd)
        os.fsync(parent_fd)


def rename_rooted_path(path, new_name, root):
    _validate_upload_filename(new_name)
    with open_rooted_parent(path, root) as (parent_fd, leaf, root_real, parent_parts):
        os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
        try:
            destination = os.stat(new_name, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            destination = None
        if destination is not None and stat.S_ISDIR(destination.st_mode):
            raise FileSafetyError("rename destination is a directory")
        os.replace(leaf, new_name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        os.fsync(parent_fd)
    return os.path.join(root_real, *(parent_parts + [new_name]))


def mkdir_rooted_path(path, root):
    with open_rooted_parent(path, root) as (parent_fd, leaf, root_real, parent_parts):
        try:
            os.mkdir(leaf, 0o755, dir_fd=parent_fd)
        except FileExistsError:
            info = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
            if not stat.S_ISDIR(info.st_mode):
                raise FileSafetyError("existing target is not a directory")
        os.fsync(parent_fd)
    return os.path.join(root_real, *(parent_parts + [leaf]))


def _file_identity(info):
    return int(info.st_dev), int(info.st_ino)


def _entry_matches_identity(parent_fd, name, identity):
    try:
        current = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    except FileNotFoundError:
        return False
    return _file_identity(current) == tuple(identity)


def _rename_noreplace(source_fd, source_name, destination_fd, destination_name):
    """Linux renameat2(RENAME_NOREPLACE), descriptor-relative on both sides."""
    libc = ctypes.CDLL(None, use_errno=True)
    renameat2 = getattr(libc, "renameat2", None)
    if renameat2 is None:
        raise FileSafetyError("atomic no-overwrite rename is unavailable")
    renameat2.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    renameat2.restype = ctypes.c_int
    result = renameat2(
        source_fd,
        os.fsencode(source_name),
        destination_fd,
        os.fsencode(destination_name),
        1,
    )
    if result == 0:
        return
    error_number = ctypes.get_errno()
    if error_number == errno.EEXIST:
        raise FileExistsError(destination_name)
    if error_number in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP):
        raise FileSafetyError("atomic no-overwrite rename is unavailable")
    raise OSError(error_number, os.strerror(error_number), destination_name)


def _count_transfer_entry(info, counters, max_entries, max_input_bytes):
    counters["entries"] += 1
    if counters["entries"] > max_entries:
        raise FileSafetyError("transfer entry limit exceeded")
    if stat.S_ISREG(info.st_mode):
        counters["input_bytes"] += int(info.st_size)
        if counters["input_bytes"] > max_input_bytes:
            raise FileSafetyError("transfer input size limit exceeded")


def _inspect_transfer_fd(entry_fd, info, counters, depth, max_entries, max_input_bytes, max_depth):
    if depth > max_depth:
        raise FileSafetyError("transfer recursion depth limit exceeded")
    if stat.S_ISLNK(info.st_mode):
        raise FileSafetyError("symlinks cannot be transferred")
    if not stat.S_ISREG(info.st_mode) and not stat.S_ISDIR(info.st_mode):
        raise FileSafetyError("special files cannot be transferred")
    _count_transfer_entry(info, counters, max_entries, max_input_bytes)
    if stat.S_ISREG(info.st_mode):
        return
    for child_name in os.listdir(entry_fd):
        child_info = os.stat(child_name, dir_fd=entry_fd, follow_symlinks=False)
        if stat.S_ISLNK(child_info.st_mode):
            raise FileSafetyError("symlinks cannot be transferred")
        if stat.S_ISDIR(child_info.st_mode):
            child_fd = os.open(child_name, _directory_open_flags(), dir_fd=entry_fd)
        elif stat.S_ISREG(child_info.st_mode):
            child_fd = os.open(
                child_name,
                os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0),
                dir_fd=entry_fd,
            )
        else:
            raise FileSafetyError("special files cannot be transferred")
        try:
            actual = os.fstat(child_fd)
            if _file_identity(actual) != _file_identity(child_info):
                raise FileSafetyError("transfer source changed during preflight")
            _inspect_transfer_fd(
                child_fd, actual, counters, depth + 1,
                max_entries, max_input_bytes, max_depth,
            )
        finally:
            os.close(child_fd)


def _copy_transfer_fd(
    source_fd,
    source_info,
    target_parent_fd,
    target_name,
    counters,
    depth,
    max_entries,
    max_input_bytes,
    max_depth,
    defer_directory_mode=False,
):
    """Copy one pinned entry into a private staging directory."""
    if depth > max_depth:
        raise FileSafetyError("transfer recursion depth limit exceeded")
    if not stat.S_ISREG(source_info.st_mode) and not stat.S_ISDIR(source_info.st_mode):
        raise FileSafetyError("special files cannot be transferred")
    counters["entries"] += 1
    if counters["entries"] > max_entries:
        raise FileSafetyError("transfer entry limit exceeded")

    if stat.S_ISREG(source_info.st_mode):
        target_fd = os.open(
            target_name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_CLOEXEC", 0)
            | getattr(os, "O_NOFOLLOW", 0),
            0o600,
            dir_fd=target_parent_fd,
        )
        try:
            os.lseek(source_fd, 0, os.SEEK_SET)
            while True:
                chunk = os.read(source_fd, 256 * 1024)
                if not chunk:
                    break
                counters["input_bytes"] += len(chunk)
                if counters["input_bytes"] > max_input_bytes:
                    raise FileSafetyError("transfer input size limit exceeded")
                _write_all(target_fd, chunk)
            os.fchmod(target_fd, source_info.st_mode & 0o777)
            os.fsync(target_fd)
        finally:
            os.close(target_fd)
        return None

    os.mkdir(target_name, 0o700, dir_fd=target_parent_fd)
    target_fd = os.open(target_name, _directory_open_flags(), dir_fd=target_parent_fd)
    try:
        for child_name in os.listdir(source_fd):
            child_info = os.stat(child_name, dir_fd=source_fd, follow_symlinks=False)
            if stat.S_ISLNK(child_info.st_mode):
                raise FileSafetyError("symlinks cannot be transferred")
            if stat.S_ISDIR(child_info.st_mode):
                child_fd = os.open(child_name, _directory_open_flags(), dir_fd=source_fd)
            elif stat.S_ISREG(child_info.st_mode):
                child_fd = os.open(
                    child_name,
                    os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0),
                    dir_fd=source_fd,
                )
            else:
                raise FileSafetyError("special files cannot be transferred")
            try:
                actual = os.fstat(child_fd)
                if _file_identity(actual) != _file_identity(child_info):
                    raise FileSafetyError("transfer source changed during copy")
                _copy_transfer_fd(
                    child_fd, actual, target_fd, child_name, counters, depth + 1,
                    max_entries, max_input_bytes, max_depth,
                )
            finally:
                os.close(child_fd)
        retained_fd = os.dup(target_fd) if defer_directory_mode else None
        if not defer_directory_mode:
            os.fchmod(target_fd, source_info.st_mode & 0o777)
        os.fsync(target_fd)
    finally:
        os.close(target_fd)
    return retained_fd


def _transfer_items(records, committed, failed_name=None, error=""):
    items = []
    for record in records:
        if record["name"] in committed:
            status_value = "moved" if record["mode"] == "move" else "copied"
        elif record["name"] == failed_name:
            status_value = "failed"
        else:
            status_value = "not_attempted"
        item = {
            "source": record["path"],
            "path": record["destination_path"],
            "status": status_value,
        }
        if status_value == "failed":
            item["error"] = error
        items.append(item)
    return items


def transfer_rooted_paths(
    source_paths,
    destination,
    root,
    *,
    operation,
    max_entries=10000,
    max_input_bytes=1024 * 1024 * 1024,
    max_depth=64,
):
    """Copy through private staging or atomically rename a same-filesystem move."""
    if operation not in ("copy", "move"):
        raise FileSafetyError("unsupported transfer operation")
    if not isinstance(source_paths, (list, tuple)) or not source_paths:
        raise FileSafetyError("at least one source path is required")
    if len(source_paths) > 100:
        raise FileSafetyError("too many transfer sources")
    if max_entries < 1 or max_input_bytes < 0 or max_depth < 0:
        raise ValueError("invalid transfer limits")

    root_real, destination_parts = _relative_parts(destination, root, allow_root=True)
    source_records = []
    source_fds = []
    preflight_counters = {"entries": 0, "input_bytes": 0}
    names = set()

    try:
        with open_rooted_directory(destination, root) as (destination_fd, _root, _parts):
            destination_info = os.fstat(destination_fd)
            destination_abs = os.path.join(root_real, *destination_parts) if destination_parts else root_real

            for source_path in source_paths:
                source_root, source_parts = _relative_parts(source_path, root, allow_root=False)
                source_abs = os.path.join(source_root, *source_parts)
                source_name = source_parts[-1]
                if source_name in names:
                    raise FileSafetyError("transfer sources have colliding names")
                names.add(source_name)
                with open_rooted_parent(source_path, root) as (parent_fd, leaf, _src_root, _src_parts):
                    source_info = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
                    if stat.S_ISLNK(source_info.st_mode):
                        raise FileSafetyError("symlinks cannot be transferred")
                    if stat.S_ISDIR(source_info.st_mode):
                        source_fd = os.open(leaf, _directory_open_flags(), dir_fd=parent_fd)
                    elif stat.S_ISREG(source_info.st_mode):
                        source_fd = os.open(
                            leaf,
                            os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0),
                            dir_fd=parent_fd,
                        )
                    else:
                        raise FileSafetyError("special files cannot be transferred")
                    retained_parent_fd = os.dup(parent_fd)
                actual = os.fstat(source_fd)
                if _file_identity(actual) != _file_identity(source_info):
                    os.close(source_fd)
                    os.close(retained_parent_fd)
                    raise FileSafetyError("transfer source changed during preflight")
                try:
                    _inspect_transfer_fd(
                        source_fd, actual, preflight_counters, 0,
                        max_entries, max_input_bytes, max_depth,
                    )
                except Exception:
                    os.close(source_fd)
                    os.close(retained_parent_fd)
                    raise
                try:
                    os.stat(source_name, dir_fd=destination_fd, follow_symlinks=False)
                except FileNotFoundError:
                    pass
                else:
                    os.close(source_fd)
                    os.close(retained_parent_fd)
                    raise FileExistsError(source_name)
                if stat.S_ISDIR(actual.st_mode):
                    if os.path.commonpath((source_abs, destination_abs)) == source_abs:
                        os.close(source_fd)
                        os.close(retained_parent_fd)
                        raise FileSafetyError("transfer destination cannot be inside a source directory")
                record = {
                    "path": source_abs,
                    "name": source_name,
                    "parent_fd": retained_parent_fd,
                    "source_fd": source_fd,
                    "identity": _file_identity(actual),
                    "info": actual,
                    "is_dir": stat.S_ISDIR(actual.st_mode),
                    "destination_path": os.path.join(destination_abs, source_name),
                    "mode": operation,
                }
                source_records.append(record)
                source_fds.extend((source_fd, retained_parent_fd))

            for index, source in enumerate(source_records):
                for other in source_records[index + 1:]:
                    if source["is_dir"] and os.path.commonpath((source["path"], other["path"])) == source["path"]:
                        raise FileSafetyError("transfer source directories cannot overlap")
                    if other["is_dir"] and os.path.commonpath((other["path"], source["path"])) == other["path"]:
                        raise FileSafetyError("transfer source directories cannot overlap")

            if operation == "move":
                if any(record["identity"][0] != int(destination_info.st_dev) for record in source_records):
                    raise FileSafetyError("cross-filesystem move is not supported safely; copy instead")
                committed = []
                failed_name = None
                failure = None
                for record in source_records:
                    try:
                        if not _entry_matches_identity(record["parent_fd"], record["name"], record["identity"]):
                            raise FileSafetyError("transfer source changed before atomic move")
                        _rename_noreplace(
                            record["parent_fd"], record["name"], destination_fd, record["name"],
                        )
                        committed.append(record["name"])
                    except Exception as exc:
                        failed_name = record["name"]
                        failure = exc
                        break
                if failure is not None:
                    status_value = "partial" if committed else "failed"
                    return {
                        "status": status_value,
                        "error": str(failure) or "atomic move failed",
                        "items": _transfer_items(source_records, set(committed), failed_name, str(failure)),
                        "summary": {
                            "mode": operation, "sources": len(source_records),
                            "succeeded": len(committed), "failed": 1,
                            "not_attempted": len(source_records) - len(committed) - 1,
                            "entries": preflight_counters["entries"],
                            "input_bytes": preflight_counters["input_bytes"],
                            "status": status_value,
                        },
                        "recovery": {
                            "message": "Completed destination paths are authoritative; retry only remaining sources.",
                            "completed_paths": [
                                record["destination_path"] for record in source_records
                                if record["name"] in committed
                            ],
                        },
                    }
                return {
                    "status": "ok",
                    "items": _transfer_items(source_records, set(committed)),
                    "summary": {
                        "mode": operation, "sources": len(source_records),
                        "succeeded": len(committed), "failed": 0, "not_attempted": 0,
                        "entries": preflight_counters["entries"],
                        "input_bytes": preflight_counters["input_bytes"], "status": "ok",
                    },
                }

            stage_name = ".dashboard-transfer-%s" % uuid.uuid4().hex
            os.mkdir(stage_name, 0o700, dir_fd=destination_fd)
            stage_fd = os.open(stage_name, _directory_open_flags(), dir_fd=destination_fd)
            stage_identity = _file_identity(os.fstat(stage_fd))
            stage_path = os.path.join(destination_abs, stage_name)
            copy_counters = {"entries": 0, "input_bytes": 0}
            staged_identities = {}
            deferred_mode_fds = {}
            failed_name = None
            failure = None
            try:
                for record in source_records:
                    try:
                        deferred_fd = _copy_transfer_fd(
                            record["source_fd"], record["info"], stage_fd, record["name"],
                            copy_counters, 0, max_entries, max_input_bytes, max_depth,
                            defer_directory_mode=record["is_dir"],
                        )
                        if deferred_fd is not None:
                            deferred_mode_fds[record["name"]] = deferred_fd
                        staged = os.stat(record["name"], dir_fd=stage_fd, follow_symlinks=False)
                        staged_identities[record["name"]] = _file_identity(staged)
                    except Exception as exc:
                        failed_name = record["name"]
                        failure = exc
                        break

                committed = []
                if failure is None:
                    for record in source_records:
                        try:
                            if not _entry_matches_identity(
                                stage_fd, record["name"], staged_identities[record["name"]]
                            ):
                                raise FileSafetyError("staged transfer entry was replaced before commit")
                            _rename_noreplace(stage_fd, record["name"], destination_fd, record["name"])
                            committed.append(record["name"])
                            deferred_fd = deferred_mode_fds.pop(record["name"], None)
                            if deferred_fd is not None:
                                try:
                                    os.fchmod(deferred_fd, record["info"].st_mode & 0o777)
                                    os.fsync(deferred_fd)
                                finally:
                                    os.close(deferred_fd)
                        except Exception as exc:
                            failed_name = None if record["name"] in committed else record["name"]
                            failure = exc
                            break

                if failure is not None:
                    status_value = "partial" if committed else "failed"
                    failed_count = 1 if failed_name is not None else 0
                    return {
                        "status": status_value,
                        "error": str(failure) or "copy failed",
                        "items": _transfer_items(source_records, set(committed), failed_name, str(failure)),
                        "summary": {
                            "mode": operation, "sources": len(source_records),
                            "succeeded": len(committed), "failed": failed_count,
                            "not_attempted": len(source_records) - len(committed) - failed_count,
                            "entries": copy_counters["entries"],
                            "input_bytes": copy_counters["input_bytes"],
                            "status": status_value,
                        },
                        "recovery": {
                            "message": "Uncommitted staged data was preserved for inspection; no destination entry was rolled back.",
                            "staging_path": stage_path,
                        },
                    }

                warning = None
                if _entry_matches_identity(destination_fd, stage_name, stage_identity):
                    try:
                        os.rmdir(stage_name, dir_fd=destination_fd)
                    except OSError as exc:
                        warning = "empty staging directory could not be removed: %s" % exc
                else:
                    warning = "staging directory identity changed and was left untouched"
                result = {
                    "status": "ok",
                    "items": _transfer_items(source_records, set(committed)),
                    "summary": {
                        "mode": operation, "sources": len(source_records),
                        "succeeded": len(committed), "failed": 0, "not_attempted": 0,
                        "entries": copy_counters["entries"],
                        "input_bytes": copy_counters["input_bytes"], "status": "ok",
                    },
                }
                if warning:
                    result["warning"] = warning
                    result["recovery"] = {"staging_path": stage_path}
                return result
            finally:
                for deferred_fd in deferred_mode_fds.values():
                    try:
                        os.close(deferred_fd)
                    except OSError:
                        pass
                os.close(stage_fd)
    finally:
        for descriptor in source_fds:
            try:
                os.close(descriptor)
            except OSError:
                pass


def _archive_output_exceeded(archive, maximum):
    position = archive.fp.tell() if archive.fp is not None else 0
    return position > maximum


def create_limited_zip_rooted(
    folder_path,
    zip_path,
    root,
    *,
    max_files,
    max_input_bytes,
    max_output_bytes,
    max_depth,
):
    """Archive through pinned descriptors, skipping all symlinks."""
    zip_path = os.fspath(zip_path)
    folder_name = os.path.basename(os.path.abspath(os.fspath(folder_path)).rstrip(os.sep)) or "archive"
    counters = {"files": 0, "input": 0}

    def add_directory(archive, directory_fd, relative_parts, depth):
        if depth > max_depth:
            raise ZipLimitError("archive recursion depth limit exceeded")
        for name in sorted(os.listdir(directory_fd)):
            info = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
            if stat.S_ISLNK(info.st_mode):
                continue
            if stat.S_ISDIR(info.st_mode):
                child_fd = os.open(name, _directory_open_flags(), dir_fd=directory_fd)
                try:
                    add_directory(archive, child_fd, relative_parts + [name], depth + 1)
                finally:
                    os.close(child_fd)
                continue
            if not stat.S_ISREG(info.st_mode):
                continue
            file_fd = os.open(
                name,
                os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0),
                dir_fd=directory_fd,
            )
            try:
                actual = os.fstat(file_fd)
                if not stat.S_ISREG(actual.st_mode):
                    continue
                counters["files"] += 1
                if counters["files"] > max_files:
                    raise ZipLimitError("archive file count limit exceeded")
                arcname = "/".join([folder_name] + relative_parts + [name])
                with os.fdopen(file_fd, "rb", closefd=False) as source:
                    with archive.open(arcname, "w") as destination:
                        while True:
                            chunk = source.read(64 * 1024)
                            if not chunk:
                                break
                            counters["input"] += len(chunk)
                            if counters["input"] > max_input_bytes:
                                raise ZipLimitError("archive input size limit exceeded")
                            destination.write(chunk)
                            if _archive_output_exceeded(archive, max_output_bytes):
                                raise ZipLimitError("archive output size limit exceeded")
            finally:
                os.close(file_fd)

    try:
        with open_rooted_directory(folder_path, root) as (folder_fd, _root, _parts):
            with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as archive:
                add_directory(archive, folder_fd, [], 0)
        if os.path.getsize(zip_path) > max_output_bytes:
            raise ZipLimitError("archive output size limit exceeded")
        return zip_path
    except Exception:
        try:
            os.unlink(zip_path)
        except FileNotFoundError:
            pass
        raise


def create_limited_zip(folder_path, zip_path, *, max_files, max_input_bytes, max_output_bytes, max_depth):
    """Compatibility wrapper rooted at the selected folder itself."""
    folder_real = _real(folder_path)
    return create_limited_zip_rooted(
        folder_real,
        zip_path,
        folder_real,
        max_files=max_files,
        max_input_bytes=max_input_bytes,
        max_output_bytes=max_output_bytes,
        max_depth=max_depth,
    )
