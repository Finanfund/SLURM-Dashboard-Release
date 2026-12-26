#!/usr/bin/env python3
"""Verify an immutable offline cluster bundle using only SHA-256 and stdlib."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

FORMAT = "slurm-dashboard-local-manifest-v1"


def digest_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def verify_manifest(root: Path, manifest_path: Path) -> list[str]:
    """Return all validation errors; an empty list is a verified bundle."""

    root = root.resolve()
    manifest_path = manifest_path.resolve()
    errors: list[str] = []
    try:
        document = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        return [f"cannot read manifest: {error}"]
    if document.get("format") != FORMAT:
        errors.append("unsupported manifest format")
    files = document.get("files")
    if not isinstance(files, list):
        return [*errors, "manifest files must be a list"]
    expected: set[str] = set()
    for item in files:
        if not isinstance(item, dict):
            errors.append("manifest has a non-object file entry")
            continue
        relative = item.get("path")
        if (
            not isinstance(relative, str)
            or not relative
            or relative.startswith("/")
            or ".." in Path(relative).parts
        ):
            errors.append(f"unsafe manifest path: {relative!r}")
            continue
        expected.add(relative)
        path = root / relative
        if not path.is_file():
            errors.append(f"missing file: {relative}")
            continue
        if path.stat().st_size != item.get("bytes"):
            errors.append(f"size mismatch: {relative}")
        if digest_file(path) != item.get("sha256"):
            errors.append(f"sha256 mismatch: {relative}")
    actual = {
        path.relative_to(root).as_posix()
        for path in root.rglob("*")
        if path.is_file() and path != manifest_path and not path.name.endswith(".partial")
    }
    for extra in sorted(actual - expected):
        errors.append(f"unmanifested file: {extra}")
    required = (
        "app",
        "vendor",
        "runtime/bin/python3",
        "bin/slurm-dashboard-agent",
        "bin/verify-bundle.py",
        "RELEASE.json",
    )
    for required_path in required:
        if not (root / required_path).exists():
            errors.append(f"bundle layout missing: {required_path}")
    return errors


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, default=None)
    args = parser.parse_args()
    root = args.root.resolve()
    manifest = (args.manifest or root / "manifest.json").resolve()
    errors = verify_manifest(root, manifest)
    if errors:
        for error in errors:
            print(f"ERROR: {error}")
        return 1
    print(f"verified {manifest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
