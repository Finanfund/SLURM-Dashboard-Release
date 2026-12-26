#!/usr/bin/env python3
"""Create a deterministic gzip-compressed tar stream from a verified bundle."""

from __future__ import annotations

import argparse
import gzip
import tarfile
from pathlib import Path, PurePosixPath


def _normalized(info: tarfile.TarInfo) -> tarfile.TarInfo:
    """Normalize metadata, including POSIX modes lost on a Windows build host."""

    info.uid = 0
    info.gid = 0
    info.uname = ""
    info.gname = ""
    info.mtime = 0
    path = PurePosixPath(info.name)
    if info.isdir():
        info.mode = 0o755
    elif info.isfile():
        executable = path.parts[:1] == ("bin",) or path.parts[:2] == (
            "runtime",
            "bin",
        )
        info.mode = 0o755 if executable else 0o644
    elif info.issym() or info.islnk():
        info.mode = 0o777
    return info


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = args.root.resolve(strict=True)
    output = args.output.resolve()
    if output.exists():
        raise ValueError(f"output already exists; refusing to overwrite: {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    with (
        output.open("xb") as raw,
        gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as compressed,
        tarfile.open(fileobj=compressed, mode="w", format=tarfile.PAX_FORMAT) as archive,
    ):
        for candidate in sorted(root.iterdir(), key=lambda path: path.name):
            archive.add(
                candidate,
                arcname=candidate.name,
                recursive=True,
                filter=_normalized,
            )
    print(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
