from __future__ import annotations

import gzip
import hashlib
import json
import tarfile
from pathlib import Path
from typing import Any

from slurm_dashboard.windows_host.history_projection import LocalHistoryProjection
from slurm_dashboard.windows_host.legacy_history_import import import_legacy_archive


def _line(value: dict[str, Any]) -> bytes:
    return (
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    ).encode()


def _write_checkpoint(path: Path) -> None:
    records = [
        {"type": "header", "schema": 1, "covered_batch": "cache_10.json"},
        {"type": "node", "key": "svc01", "points": [{"t": 10, "cpu": 10}]},
        {
            "type": "job",
            "key": "42",
            "points": [{"t": 10, "cpu": 20, "mem": 1, "num_cpus": 1}],
        },
    ]
    digest = hashlib.sha256()
    with path.open("wb") as raw_stream, gzip.GzipFile(
        fileobj=raw_stream, mode="wb", mtime=0
    ) as stream:
        for record in records:
            raw = _line(record)
            digest.update(raw)
            stream.write(raw)
        stream.write(
            _line(
                {
                    "type": "footer",
                    "schema": 1,
                    "sha256": digest.hexdigest(),
                    "node_points": 1,
                    "job_points": 1,
                }
            )
        )


def _source_archive(tmp_path: Path) -> Path:
    cache = tmp_path / "source" / ".cache"
    cache.mkdir(parents=True)
    checkpoint = cache / ("history_checkpoint_20_" + "a" * 32 + ".jsonl.gz")
    _write_checkpoint(checkpoint)
    (cache / "cache_10.json").write_text(
        json.dumps(
            {
                "node_history": {"svc01": [{"t": 5, "cpu": 5}]},
                "job_history": {},
            }
        ),
        encoding="utf-8",
    )
    (cache / "cache_20.json").write_text(
        json.dumps(
            {
                "node_history": {"svc01": [{"t": 20, "cpu": 30}]},
                "job_history": {
                    "42": [{"t": 20, "cpu": 40, "mem": 2, "num_cpus": 1}]
                },
            }
        ),
        encoding="utf-8",
    )
    (cache / "archived_jobs.json").write_text(
        json.dumps(
            {
                "42": {
                    "job": {
                        "job_id": "42",
                        "name": "legacy",
                        "user": "alex",
                        "state": "COMPLETED",
                    },
                    "end_time": 20,
                }
            }
        ),
        encoding="utf-8",
    )
    archive = tmp_path / "legacy.tar.gz"
    with tarfile.open(archive, "w:gz") as stream:
        for path in sorted(cache.iterdir()):
            stream.add(path, arcname=f".cache/{path.name}")
    return archive


def test_legacy_archive_import_skips_checkpoint_covered_batches(tmp_path: Path) -> None:
    archive = _source_archive(tmp_path)
    database = tmp_path / "history" / "projection.sqlite3"

    report = import_legacy_archive(archive, database)

    assert report["checkpoint_node_points"] == 1
    assert report["checkpoint_job_points"] == 1
    assert report["imported_points"] == 4
    assert report["imported_archived_jobs"] == 1
    assert report["compaction"]["after_chunks"] == 2
    with LocalHistoryProjection(database) as projection:
        assert projection.get_node_history("svc01") == [
            {"t": 10, "cpu": 10},
            {"t": 20, "cpu": 30},
        ]
        assert projection.get_job_history("42", points=1)[0]["cpu"] == 40
        archived = projection.archived_jobs_payload(
            limit=100, history_track_users="alex"
        )
        assert archived["total"] == 1
        assert archived["jobs"][0]["name"] == "legacy"
