#!/usr/bin/env python3
"""Create a deterministic SHA-256 manifest for an offline cluster bundle.

This uses only the standard library and deliberately has no network, Conda,
or home-directory dependency.  It creates metadata only; it does not stage,
activate, or submit a bundle.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

FORMAT = "slurm-dashboard-local-manifest-v1"


def digest_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def manifest_entries(root: Path, manifest_path: Path) -> list[dict[str, object]]:
    entries: list[dict[str, object]] = []
    for candidate in sorted(root.rglob("*")):
        if not candidate.is_file() or candidate == manifest_path:
            continue
        relative = candidate.relative_to(root).as_posix()
        if relative.endswith(".partial"):
            continue
        entries.append(
            {"path": relative, "bytes": candidate.stat().st_size, "sha256": digest_file(candidate)}
        )
    return entries


def create_manifest(root: Path, manifest_path: Path) -> dict[str, object]:
    root = root.resolve()
    manifest_path = manifest_path.resolve()
    if manifest_path.parent != root:
        raise ValueError("manifest must live at the bundle root")
    required = (
        "app",
        "vendor",
        "runtime/bin/python3",
        "bin/slurm-dashboard-agent",
        "bin/verify-bundle.py",
        "RELEASE.json",
    )
    missing = [name for name in required if not (root / name).exists()]
    if missing:
        raise ValueError(f"bundle layout is incomplete: {', '.join(missing)}")
    return {
        "format": FORMAT,
        "created_at": datetime.now(UTC).isoformat(),
        "files": manifest_entries(root, manifest_path),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, default=None)
    args = parser.parse_args()
    root = args.root.resolve()
    manifest = (args.manifest or root / "manifest.json").resolve()
    document = create_manifest(root, manifest)
    manifest.write_text(json.dumps(document, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {manifest} with {len(document['files'])} file entries")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
