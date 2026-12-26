"""One-time, restart-safe import of a Dashboard v3 history cache snapshot."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import shutil
import tarfile
import tempfile
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .history_projection import LocalHistoryProjection

_BATCH_RE = re.compile(r"^cache_(\d+)(?:_.*)?\.json$")
_CHECKPOINT_RE = re.compile(r"^history_checkpoint_(\d+)_[0-9a-f]+\.jsonl\.gz$")
_CHECKPOINT_SCHEMA = 1
_CHECKPOINT_CHUNK_POINTS = 10_000


class LegacyHistoryImportError(RuntimeError):
    """The source snapshot is incomplete, corrupt, or incompatible."""


@dataclass(frozen=True, slots=True)
class CheckpointDescriptor:
    path: Path
    covered_batch: str
    node_points: int
    job_points: int


def import_legacy_archive(
    archive_path: str | Path,
    database_path: str | Path,
) -> dict[str, Any]:
    """Build a new projection database without extracting the 2+ GiB source tree."""

    archive = Path(archive_path).resolve()
    database = Path(database_path).resolve()
    if not archive.is_file():
        raise LegacyHistoryImportError(f"legacy history archive not found: {archive}")
    if database.exists():
        raise LegacyHistoryImportError(f"refusing to overwrite history index: {database}")
    database.parent.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    source_sha256 = _file_sha256(archive)

    with tempfile.TemporaryDirectory(
        prefix="legacy-history-import-", dir=database.parent
    ) as temp_name:
        temp_root = Path(temp_name)
        checkpoint_path, archived_jobs = _stage_control_files(archive, temp_root)
        descriptor = _scan_checkpoint(checkpoint_path)
        staging_database = temp_root / "projection.sqlite3"
        projection = LocalHistoryProjection(staging_database).open()
        try:
            chunks = _iter_import_chunks(archive, descriptor)
            imported = projection.import_legacy(chunks, archived_jobs)
            compaction = projection.compact_chunks()
            stats = projection.stats()
        finally:
            projection.close()
        database_sha256 = _file_sha256(staging_database)
        database_bytes = staging_database.stat().st_size
        os.replace(staging_database, database)

    return {
        "format": "slurm-dashboard-legacy-history-import-v1",
        "source_archive": str(archive),
        "source_sha256": source_sha256,
        "checkpoint": descriptor.path.name,
        "covered_batch": descriptor.covered_batch,
        "checkpoint_node_points": descriptor.node_points,
        "checkpoint_job_points": descriptor.job_points,
        "imported_chunks": imported["chunks"],
        "imported_points": imported["points"],
        "imported_archived_jobs": imported["archived_jobs"],
        "compaction": compaction,
        "index_stats": stats,
        "database": str(database),
        "database_bytes": database_bytes,
        "database_sha256": database_sha256,
        "elapsed_seconds": round(time.perf_counter() - started, 3),
    }


def write_import_report(report: Mapping[str, Any], path: str | Path) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    temporary.write_text(
        json.dumps(dict(report), ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, target)


def _stage_control_files(
    archive: Path,
    temp_root: Path,
) -> tuple[Path, Mapping[str, object]]:
    checkpoint: tuple[int, Path] | None = None
    archived_jobs: Mapping[str, object] | None = None
    try:
        with tarfile.open(archive, mode="r|gz") as stream:
            for member in stream:
                if not member.isfile():
                    continue
                basename = Path(member.name).name
                source = stream.extractfile(member)
                if source is None:
                    raise LegacyHistoryImportError(
                        f"cannot read archive member {member.name}"
                    )
                checkpoint_match = _CHECKPOINT_RE.fullmatch(basename)
                if checkpoint_match:
                    candidate = temp_root / basename
                    with candidate.open("wb") as destination:
                        shutil.copyfileobj(source, destination, length=1024 * 1024)
                    key = int(checkpoint_match.group(1))
                    if checkpoint is None or key > checkpoint[0]:
                        if checkpoint is not None:
                            checkpoint[1].unlink(missing_ok=True)
                        checkpoint = (key, candidate)
                    else:
                        candidate.unlink(missing_ok=True)
                elif basename == "archived_jobs.json":
                    value = json.load(source)
                    if not isinstance(value, dict):
                        raise LegacyHistoryImportError(
                            "archived_jobs.json must contain an object"
                        )
                    archived_jobs = value
    except (OSError, tarfile.TarError, json.JSONDecodeError) as exc:
        raise LegacyHistoryImportError(f"cannot read legacy history archive: {exc}") from exc
    if checkpoint is None:
        raise LegacyHistoryImportError("legacy history archive has no checkpoint")
    if archived_jobs is None:
        raise LegacyHistoryImportError("legacy history archive has no archived_jobs.json")
    return checkpoint[1], archived_jobs


def _iter_import_chunks(
    archive: Path,
    descriptor: CheckpointDescriptor,
) -> Iterator[tuple[str, str, list[dict[str, Any]], str]]:
    yield from _checkpoint_chunks(descriptor.path)
    covered_key = _batch_key(descriptor.covered_batch)
    try:
        with tarfile.open(archive, mode="r|gz") as stream:
            for member in stream:
                if not member.isfile():
                    continue
                basename = Path(member.name).name
                match = _BATCH_RE.fullmatch(basename)
                if match is None or _batch_key(basename) <= covered_key:
                    continue
                source = stream.extractfile(member)
                if source is None:
                    raise LegacyHistoryImportError(
                        f"cannot read archive member {member.name}"
                    )
                try:
                    batch = json.load(source)
                except (OSError, json.JSONDecodeError) as exc:
                    raise LegacyHistoryImportError(
                        f"invalid history batch {basename}: {exc}"
                    ) from exc
                if not isinstance(batch, dict):
                    raise LegacyHistoryImportError(
                        f"history batch {basename} must contain an object"
                    )
                yield from _batch_chunks(batch, basename)
    except (OSError, tarfile.TarError) as exc:
        raise LegacyHistoryImportError(f"cannot stream legacy history archive: {exc}") from exc


def _checkpoint_chunks(
    path: Path,
) -> Iterator[tuple[str, str, list[dict[str, Any]], str]]:
    digest = hashlib.sha256()
    header: dict[str, Any] | None = None
    footer: dict[str, Any] | None = None
    counts = {"node": 0, "job": 0}
    index = 0
    try:
        with gzip.open(path, "rb") as stream:
            for raw in stream:
                if footer is not None:
                    raise LegacyHistoryImportError(
                        "checkpoint contains data after its footer"
                    )
                try:
                    record = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise LegacyHistoryImportError(
                        f"invalid checkpoint JSON: {exc}"
                    ) from exc
                if not isinstance(record, dict):
                    raise LegacyHistoryImportError("checkpoint record must be an object")
                record_type = record.get("type")
                if header is None:
                    if (
                        record_type != "header"
                        or record.get("schema") != _CHECKPOINT_SCHEMA
                    ):
                        raise LegacyHistoryImportError(
                            "checkpoint header is missing or unsupported"
                        )
                    _batch_key(str(record.get("covered_batch", "")))
                    header = record
                    digest.update(raw)
                    continue
                if record_type == "footer":
                    footer = record
                    continue
                if record_type not in counts:
                    raise LegacyHistoryImportError(
                        "checkpoint contains an unknown record type"
                    )
                key = record.get("key")
                points = record.get("points")
                if not isinstance(key, str) or not key or not isinstance(points, list):
                    raise LegacyHistoryImportError(
                        "checkpoint history chunk is malformed"
                    )
                copied = [_point(value) for value in points]
                digest.update(raw)
                counts[record_type] += len(copied)
                index += 1
                yield (
                    record_type,
                    key,
                    copied,
                    f"checkpoint:{path.name}:{index}",
                )
    except LegacyHistoryImportError:
        raise
    except (EOFError, OSError) as exc:
        raise LegacyHistoryImportError(f"cannot read checkpoint {path.name}: {exc}") from exc
    if header is None or footer is None:
        raise LegacyHistoryImportError("checkpoint is incomplete")
    if (
        footer.get("schema") != _CHECKPOINT_SCHEMA
        or footer.get("sha256") != digest.hexdigest()
        or footer.get("node_points") != counts["node"]
        or footer.get("job_points") != counts["job"]
    ):
        raise LegacyHistoryImportError("checkpoint footer verification failed")


def _scan_checkpoint(
    path: Path,
    on_chunk: Callable[[str, str, list[dict[str, Any]]], None] | None = None,
) -> CheckpointDescriptor:
    digest = hashlib.sha256()
    header: dict[str, Any] | None = None
    footer: dict[str, Any] | None = None
    counts = {"node": 0, "job": 0}
    try:
        with gzip.open(path, "rb") as stream:
            for raw in stream:
                if footer is not None:
                    raise LegacyHistoryImportError(
                        "checkpoint contains data after its footer"
                    )
                try:
                    record = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise LegacyHistoryImportError(
                        f"invalid checkpoint JSON: {exc}"
                    ) from exc
                if not isinstance(record, dict):
                    raise LegacyHistoryImportError("checkpoint record must be an object")
                record_type = record.get("type")
                if header is None:
                    if (
                        record_type != "header"
                        or record.get("schema") != _CHECKPOINT_SCHEMA
                    ):
                        raise LegacyHistoryImportError(
                            "checkpoint header is missing or unsupported"
                        )
                    _batch_key(str(record.get("covered_batch", "")))
                    header = record
                    digest.update(raw)
                    continue
                if record_type == "footer":
                    footer = record
                    continue
                if record_type not in counts:
                    raise LegacyHistoryImportError(
                        "checkpoint contains an unknown record type"
                    )
                key = record.get("key")
                points = record.get("points")
                if not isinstance(key, str) or not key or not isinstance(points, list):
                    raise LegacyHistoryImportError(
                        "checkpoint history chunk is malformed"
                    )
                copied = [_point(value) for value in points]
                digest.update(raw)
                counts[record_type] += len(copied)
                if on_chunk is not None:
                    on_chunk(record_type, key, copied)
    except LegacyHistoryImportError:
        raise
    except (EOFError, OSError) as exc:
        raise LegacyHistoryImportError(f"cannot read checkpoint {path.name}: {exc}") from exc
    if header is None or footer is None:
        raise LegacyHistoryImportError("checkpoint is incomplete")
    if (
        footer.get("schema") != _CHECKPOINT_SCHEMA
        or footer.get("sha256") != digest.hexdigest()
        or footer.get("node_points") != counts["node"]
        or footer.get("job_points") != counts["job"]
    ):
        raise LegacyHistoryImportError("checkpoint footer verification failed")
    return CheckpointDescriptor(
        path=path,
        covered_batch=str(header["covered_batch"]),
        node_points=counts["node"],
        job_points=counts["job"],
    )


def _batch_chunks(
    batch: Mapping[str, object],
    basename: str,
) -> Iterator[tuple[str, str, list[dict[str, Any]], str]]:
    for kind, field_name in (("node", "node_history"), ("job", "job_history")):
        histories = batch.get(field_name, {})
        if not isinstance(histories, dict):
            raise LegacyHistoryImportError(
                f"history batch field {field_name} is invalid: {basename}"
            )
        for raw_key, raw_points in histories.items():
            if not isinstance(raw_key, str) or not isinstance(raw_points, list):
                raise LegacyHistoryImportError(
                    f"history batch series is invalid: {basename}"
                )
            for index in range(0, len(raw_points), _CHECKPOINT_CHUNK_POINTS):
                points = [
                    _point(value)
                    for value in raw_points[index : index + _CHECKPOINT_CHUNK_POINTS]
                ]
                if points:
                    yield (
                        kind,
                        raw_key,
                        points,
                        f"batch:{basename}:{kind}:{raw_key}:{index}",
                    )


def _point(value: object) -> dict[str, Any]:
    if not isinstance(value, dict) or not isinstance(value.get("t"), int | float):
        raise LegacyHistoryImportError("history point has no valid timestamp")
    return dict(value)


def _batch_key(name: str) -> tuple[int, str]:
    basename = Path(name).name
    match = _BATCH_RE.fullmatch(basename)
    if match is None:
        raise LegacyHistoryImportError(f"invalid covered history batch: {basename}")
    return int(match.group(1)), basename


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(4 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
