"""Resolve scheduler filename patterns without touching the filesystem."""

from __future__ import annotations

import posixpath
import re


def expand_log_path(
    pattern: str, *, job_id: str, raw_job_id: str, work_dir: str, name: str, user: str
) -> str:
    if not pattern or pattern in {"(null)", "N/A", "Unknown"} or "\\" in pattern:
        return ""
    array = re.fullmatch(r"(\d+)_(\d+)", job_id)
    values = {
        "%": "%",
        "j": raw_job_id,
        "x": name,
        "u": user,
        "A": array[1] if array else raw_job_id,
        "a": array[2] if array else "4294967294",
    }
    unresolved = False

    def replace(match: re.Match[str]) -> str:
        nonlocal unresolved
        width, key = match.groups()
        value = values.get(key)
        if value is None or not value:
            unresolved = True
            return ""
        return value.zfill(min(int(width or 0), 10)) if value.isdigit() else value

    # Node/task/step-dependent tokens cannot identify a unique batch log here.
    path = re.sub(r"%(\d*)(.?)", replace, pattern)
    if unresolved:
        return ""
    if not path.startswith("/"):
        if not work_dir.startswith("/"):
            return ""
        path = posixpath.join(work_dir, path)
    return path
