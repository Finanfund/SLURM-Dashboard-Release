#!/usr/bin/env python3
"""Assemble, but never stage or submit, a self-contained offline bundle."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import stat
import tarfile
import tempfile
from pathlib import Path, PurePosixPath


def _copy_tree(source: Path, destination: Path) -> None:
    if not source.is_dir():
        raise ValueError(f"missing input directory: {source}")
    shutil.copytree(source, destination, symlinks=True)


def _digest_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _safe_archive_path(value: str, *, relative_to: PurePosixPath | None = None) -> bool:
    path = PurePosixPath(value)
    if path.is_absolute():
        return False
    parts = list(relative_to.parts if relative_to is not None else ())
    for part in path.parts:
        if part in {"", "."}:
            continue
        if part == "..":
            if not parts:
                return False
            parts.pop()
        else:
            parts.append(part)
    return bool(parts)


def _extract_runtime_archive(source: Path, destination: Path) -> str:
    if not source.is_file() or not tarfile.is_tarfile(source):
        raise ValueError(f"python runtime must be a directory or tar archive: {source}")
    with tempfile.TemporaryDirectory(prefix="slurm-dashboard-runtime-") as temporary_name:
        temporary = Path(temporary_name)
        with tarfile.open(source, mode="r:*") as archive:
            members = archive.getmembers()
            if not members:
                raise ValueError("python runtime archive is empty")
            for member in members:
                member_path = PurePosixPath(member.name)
                if not _safe_archive_path(member.name):
                    raise ValueError(f"unsafe python runtime archive path: {member.name}")
                if not (member.isfile() or member.isdir() or member.issym() or member.islnk()):
                    raise ValueError(f"unsupported python runtime archive entry: {member.name}")
                if member.issym() and not _safe_archive_path(
                    member.linkname, relative_to=member_path.parent
                ):
                    raise ValueError(f"unsafe python runtime symlink: {member.name}")
                if member.islnk() and not _safe_archive_path(member.linkname):
                    raise ValueError(f"unsafe python runtime hard link: {member.name}")
            archive.extractall(temporary, filter="fully_trusted")
        roots = sorted({PurePosixPath(member.name).parts[0] for member in members})
        if len(roots) != 1:
            raise ValueError("python runtime archive must contain one top-level directory")
        extracted = temporary / roots[0]
        if not (extracted / "bin" / "python3").is_file():
            raise ValueError("python runtime archive is missing bin/python3")
        shutil.copytree(extracted, destination, symlinks=True)
    return _digest_file(source)


def _install_runtime(source: Path, destination: Path) -> dict[str, str]:
    if source.is_dir():
        _copy_tree(source, destination)
        return {"kind": "directory", "sha256": ""}
    return {"kind": "tar-archive", "sha256": _extract_runtime_archive(source, destination)}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app", type=Path, required=True, help="prepared slurm_dashboard app tree")
    parser.add_argument(
        "--vendor", type=Path, required=True, help="offline dependency site-packages tree"
    )
    parser.add_argument(
        "--python-runtime",
        type=Path,
        required=True,
        help="embedded CPython runtime tree or trusted .tar archive",
    )
    parser.add_argument("--launcher", type=Path, required=True)
    parser.add_argument(
        "--verifier",
        type=Path,
        required=True,
        help="stdlib-only target manifest verifier copied into the bundle",
    )
    parser.add_argument("--release-id", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    output = args.output.resolve()
    if output.exists():
        raise ValueError(f"output already exists; refusing to overwrite: {output}")
    for source in (args.app, args.vendor, args.python_runtime, args.launcher, args.verifier):
        if "/share/" in source.resolve().as_posix():
            raise ValueError(f"bundle inputs must be copied from a local build workspace: {source}")

    output.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix=f".{output.name}.partial-", dir=output.parent
    ) as build_name:
        build = Path(build_name)
        _copy_tree(args.app.resolve(), build / "app")
        _copy_tree(args.vendor.resolve(), build / "vendor")
        runtime_input = _install_runtime(args.python_runtime.resolve(), build / "runtime")
        launcher = build / "bin" / "slurm-dashboard-agent"
        launcher.parent.mkdir(mode=0o755)
        shutil.copy2(args.launcher.resolve(), launcher)
        launcher.chmod(launcher.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
        verifier = build / "bin" / "verify-bundle.py"
        shutil.copy2(args.verifier.resolve(), verifier)
        (build / "RELEASE.json").write_text(
            json.dumps(
                {
                    "release_id": args.release_id,
                    "format": "slurm-dashboard-local-release-v1",
                    "python_runtime_input": runtime_input,
                },
                sort_keys=True,
            )
            + "\n",
            encoding="utf-8",
        )
        build.rename(output)
    print(f"assembled offline bundle at {output}; create its manifest before transfer")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
