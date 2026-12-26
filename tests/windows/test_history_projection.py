from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from slurm_dashboard.shared.protocol import BatchEnvelope, Cursor, EventKind, EventRecord
from slurm_dashboard.windows_host import history_projection as history_module
from slurm_dashboard.windows_host.history_projection import (
    HistoryProjectionError,
    HistoryQueryTooLarge,
    LocalHistoryProjection,
)
from slurm_dashboard.windows_host.persistence import SegmentStore


def _sample(
    sequence: int,
    *,
    timestamp: float,
    jobs: list[dict[str, Any]],
    node_point: Mapping[str, Any] | None = None,
    job_point: Mapping[str, Any] | None = None,
) -> EventRecord:
    history_nodes = {"svc01": dict(node_point)} if node_point is not None else {}
    history_jobs = {"42": dict(job_point)} if job_point is not None else {}
    return EventRecord(
        cursor=Cursor("dataset", "epoch-1", sequence),
        kind=EventKind.DATA,
        name="cluster_snapshot",
        occurred_at_ns=int(timestamp * 1_000_000_000),
        payload={
            "format": "cluster-history-sample-v1",
            "snapshot": {"timestamp": timestamp, "nodes": [], "jobs": jobs},
            "history": {"nodes": history_nodes, "jobs": history_jobs},
        },
    )


def test_durable_missing_range_breaks_node_and_job_curves_after_restart(tmp_path: Path) -> None:
    first = _sample(
        1, timestamp=10, jobs=[], node_point={"t": 10, "cpu": 25},
        job_point={"t": 10, "cpu": 50},
    )
    fourth = _sample(
        4, timestamp=40, jobs=[], node_point={"t": 40, "cpu": 35},
        job_point={"t": 40, "cpu": 60},
    )
    path = tmp_path / "projection.sqlite3"
    with SegmentStore(tmp_path / "store") as store:
        store.ingest(BatchEnvelope.from_records([first]).to_wire())
        assert store.last_record_timestamp(first.cursor) == 10_000_000_000
        store.record_gap(
            first_cursor=Cursor("dataset", "epoch-1", 2),
            last_cursor=Cursor("dataset", "epoch-1", 3),
            tail_batch_sha256="a" * 64, decision_id="b" * 64,
            reason="verified local rollback", first_occurred_at_ns=10_000_000_001,
            last_occurred_at_ns=39_999_999_999,
        )
        store.ingest(BatchEnvelope.from_records([fourth]).to_wire())
        with LocalHistoryProjection(path) as projection:
            projection.apply(store.iter_durable_records())
        # App startup reloads gap metadata independently of its projection cursor.
        with LocalHistoryProjection(path) as projection:
            projection.set_gap_markers(store.gap_markers())
            nodes = projection.get_node_history("svc01")
            jobs = projection.get_job_history("42")
            assert [point["t"] for point in nodes] == [10, 25, 40]
            assert [point["cpu"] for point in nodes if not point.get("_gap")] == [25, 35]
            assert nodes[1] == {
                "t": 25, "_gap": True, "_gap_reason": "verified local rollback",
            }
            assert jobs[1] == nodes[1]
            assert projection.get_node_history("svc01", since=20) == [nodes[-1]]
            assert projection.get_node_history("svc01", points=2) == nodes[-2:]
            assert not projection.get_node_history("never-sampled")


def test_log_paths_survive_partial_snapshots_archive_replay_and_restart(tmp_path: Path) -> None:
    path = tmp_path / "projection.sqlite3"
    job = {"job_id": "42", "name": "test", "user": "alex", "state": "RUNNING",
           "submit_time": "2026-09-08", "stdout_path": "/logs/42.out",
           "stderr_path": "/logs/42.err"}
    first = _sample(1, timestamp=10, jobs=[job])
    partial = {**job, "stdout_path": "", "stderr_path": ""}
    second = _sample(2, timestamp=20, jobs=[partial])
    completed = {**partial, "state": "COMPLETED"}
    third = _sample(3, timestamp=30, jobs=[completed])
    projection = LocalHistoryProjection(path)
    projection.apply([first, second, third, first])
    projection.close()

    projection = LocalHistoryProjection(path)
    fourth = _sample(4, timestamp=40, jobs=[completed])
    projection.preview([fourth])
    assert projection.get_job("42")["stdout_path"] == "/logs/42.out"
    projection.apply([third, fourth])
    archived = projection.get_job("42")
    assert archived is not None
    assert archived["stdout_path"] == "/logs/42.out"
    assert archived["stderr_path"] == "/logs/42.err"
    projection.apply([_sample(5, timestamp=50, jobs=[{**partial, "submit_time": "new"}])])
    assert not projection.get_job("42")["stdout_path"]
    projection.close()


def test_exact_incremental_points_are_indexed_and_cursor_idempotent() -> None:
    projection = LocalHistoryProjection()
    first = _sample(
        1,
        timestamp=10,
        jobs=[{"job_id": "42", "user": "alex", "state": "RUNNING"}],
        node_point={"t": 10, "cpu": 25, "mem_used": 8, "mem_total": 32},
        job_point={
            "t": 10,
            "cpu": 50,
            "mem": 8,
            "num_cpus": 4,
            "numa_local": 6,
            "numa_remote": 2,
        },
    )
    second = _sample(
        2,
        timestamp=20,
        jobs=[
            {
                "job_id": "42",
                "user": "alex",
                "state": "COMPLETED",
                "end_timestamp": 20,
            }
        ],
        node_point={"t": 20, "cpu": 30, "mem_used": 9, "mem_total": 32},
    )

    projection.apply([first, first, second])

    assert projection.get_node_history("svc01", points=1) == [
        {"t": 20, "cpu": 30, "mem_used": 9, "mem_total": 32}
    ]
    assert projection.get_node_history("svc01", points=0, since=10) == [
        {"t": 10, "cpu": 25, "mem_used": 8, "mem_total": 32},
        {"t": 20, "cpu": 30, "mem_used": 9, "mem_total": 32},
    ]
    assert projection.get_job_history("42")[0]["numa_local"] == 6
    hidden = projection.archived_jobs_payload(limit=100, history_track_users="other")
    assert hidden["jobs"] == []
    assert hidden["total"] == 0
    assert hidden["tracked_users"] == ["other"]
    archived = projection.archived_jobs_payload(limit=100, history_track_users="alex")
    assert archived["total"] == 1
    assert archived["jobs"][0]["job_id"] == "42"
    assert archived["jobs"][0]["end_time"]
    assert archived["tracked_users"] == ["alex"]
    assert projection.stats()["node_points"] == 2


def test_projection_preserves_optional_job_memory_breakdown_and_legacy_points() -> None:
    projection = LocalHistoryProjection()
    legacy = _sample(
        1,
        timestamp=10,
        jobs=[{"job_id": "42", "user": "alex", "state": "RUNNING"}],
        job_point={"t": 10, "cpu": 50, "mem": 8, "num_cpus": 4},
    )
    split = _sample(
        2,
        timestamp=20,
        jobs=[
            {
                "job_id": "42",
                "user": "alex",
                "state": "RUNNING",
                "mem_rss_gb": 0.25,
                "mem_file_cache_gb": 7.5,
            }
        ],
        job_point={
            "t": 20,
            "cpu": 55,
            "mem": 8.25,
            "num_cpus": 4,
            "mem_rss": 0.25,
            "mem_file_cache": 7.5,
        },
    )

    projection.apply([legacy, split])

    assert projection.get_job_history("42") == [
        {"t": 10, "cpu": 50, "mem": 8, "num_cpus": 4},
        {
            "t": 20,
            "cpu": 55,
            "mem": 8.25,
            "num_cpus": 4,
            "mem_rss": 0.25,
            "mem_file_cache": 7.5,
        },
    ]


def test_projection_rebuild_streams_only_durable_catalog_records(tmp_path: Path) -> None:
    event = _sample(
        1,
        timestamp=10,
        jobs=[{"job_id": "42", "user": "alex", "state": "RUNNING"}],
        job_point={"t": 10, "cpu": 50, "mem": 8, "num_cpus": 4},
    )
    batch = BatchEnvelope.from_records([event], producer_instance_id="agent")
    projection = LocalHistoryProjection()

    with SegmentStore(tmp_path) as store:
        store.ingest(batch.to_wire())
        projection.rebuild(store.iter_durable_records())

    assert projection.get_job_history("42") == [
        {"t": 10, "cpu": 50, "mem": 8, "num_cpus": 4}
    ]
    active = projection.archived_jobs_payload(limit=100, history_track_users="alex")
    assert active["jobs"][0]["state"] == "RUNNING"
    assert active["jobs"][0]["end_timestamp"] == 0


def test_projection_restart_catches_up_without_replaying_indexed_records(
    tmp_path: Path,
) -> None:
    database = tmp_path / "projection.sqlite3"
    event = _sample(
        1,
        timestamp=10,
        jobs=[{"job_id": "42", "user": "alex", "state": "RUNNING"}],
        node_point={"t": 10, "cpu": 25},
    )

    with LocalHistoryProjection(database) as projection:
        projection.catch_up([event])
        assert projection.applied_cursors() == {("dataset", "epoch-1"): 1}
    with LocalHistoryProjection(database) as projection:
        projection.catch_up([event])
        assert projection.get_node_history("svc01") == [{"t": 10, "cpu": 25}]
        assert projection.stats()["applied_epochs"] == 1
        assert projection.applied_cursors() == {("dataset", "epoch-1"): 1}


def test_projection_persists_full_uint64_cursor(tmp_path: Path) -> None:
    database = tmp_path / "projection.sqlite3"
    event = _sample(
        1 << 63,
        timestamp=10,
        jobs=[],
        node_point={"t": 10, "cpu": 25},
    )

    with LocalHistoryProjection(database) as projection:
        projection.apply([event])
    with LocalHistoryProjection(database) as projection:
        projection.apply([event])
        assert projection.get_node_history("svc01") == [{"t": 10, "cpu": 25}]


def test_received_tail_is_visible_then_removed_after_durable_apply() -> None:
    event = _sample(
        1,
        timestamp=10,
        jobs=[{"job_id": "42", "user": "alex", "state": "RUNNING"}],
        node_point={"t": 10, "cpu": 25},
    )
    projection = LocalHistoryProjection()

    projection.preview([event])
    assert projection.get_node_history("svc01") == [{"t": 10, "cpu": 25}]
    projection.apply([event])

    assert projection.get_node_history("svc01") == [{"t": 10, "cpu": 25}]
    assert projection.stats()["node_points"] == 1


def test_job_manifest_counts_exact_points_and_explains_unrecoverable_history(
    tmp_path: Path,
) -> None:
    database = tmp_path / "projection.sqlite3"
    with LocalHistoryProjection(database) as projection:
        projection.import_legacy(
            [
                (
                    "job",
                    "42",
                    [{"t": 10, "cpu": 25}, {"t": 20, "cpu": 50}],
                    "legacy:job:42",
                )
            ],
            {
                "7": {
                    "job": {
                        "job_id": "7",
                        "name": "older-than-metrics",
                        "stdout_path": "/logs/7.out",
                    },
                    "end_time": 5,
                }
            },
        )

        available = projection.job_manifest("42", since=15)
        unavailable = projection.job_manifest("7", since=0)
        stats = projection.stats()

    assert available["total_points"] == 1
    assert available["first_timestamp"] == 20
    assert available["last_timestamp"] == 20
    assert available["unavailable_reason"] is None
    assert unavailable["total_points"] == 0
    assert unavailable["archived"]["stdout_path"] == "/logs/7.out"
    assert unavailable["history_coverage_start"] == 10
    assert unavailable["unavailable_reason"] == "before_metric_coverage"
    assert stats["chunk_count"] == 1
    assert stats["database_bytes"] > 0
    assert stats["first_timestamp"] == 10
    assert stats["last_timestamp"] == 20


def test_stats_and_manifest_do_not_scan_unrelated_chunk_payloads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with LocalHistoryProjection() as projection:
        projection.import_legacy([
            ("job", "42", [{"t": 10}, {"t": 20}], "a"),
            ("job", "42", [{"t": 30}, {"t": 40}], "b"),
            ("job", "99", [{"t": 1}], "unrelated"),
            ("node", "svc01", [{"t": 3}], "node"),
        ], {})
        statements: list[str] = []
        connection = projection._connection_or_open()
        connection.set_trace_callback(statements.append)
        stats = projection.stats()
        assert not any("history_chunks" in sql for sql in statements)
        assert (stats["job_points"], stats["chunk_count"]) == (5, 4)
        assert (stats["first_timestamp"], stats["last_timestamp"]) == (1, 40)

        decoded: list[bytes] = []
        original = history_module._decode_points

        def decode(payload: bytes) -> list[dict[str, Any]]:
            decoded.append(payload)
            return original(payload)

        monkeypatch.setattr(history_module, "_decode_points", decode)
        assert projection.job_manifest("42")["total_points"] == 4
        assert not decoded
        manifest = projection.job_manifest("42", since=15)
        assert manifest["total_points"] == 3
        assert manifest["first_timestamp"] == 20
        assert manifest["history_coverage_start"] == 1
        assert len(decoded) == 1
        plan = connection.execute(
            "EXPLAIN QUERY PLAN SELECT chunk_id, first_timestamp, last_timestamp, point_count "
            "FROM history_chunks INDEXED BY history_chunks_metadata "
            "WHERE kind = 'job' AND series_id = '42' AND last_timestamp >= 15"
        ).fetchall()
        assert any("COVERING INDEX history_chunks_metadata" in row[3] for row in plan)


def test_metadata_migration_restart_compaction_and_rebuild(tmp_path: Path) -> None:
    import sqlite3

    path = tmp_path / "projection.sqlite3"
    chunks = [("job", "42", [{"t": t}], f"chunk-{t}") for t in (30, 10, 20)]
    with LocalHistoryProjection(path) as projection:
        projection.import_legacy(chunks, {})
    with sqlite3.connect(path) as connection:
        connection.execute("DROP INDEX history_chunks_metadata")
    with LocalHistoryProjection(path) as projection:
        assert projection.stats()["job_points"] == 3
        assert projection.import_legacy(chunks, {})["chunks"] == 0
        projection.compact_chunks(target_points=100)
        assert projection.stats()["chunk_count"] == 1
        assert projection.stats()["job_points"] == 3
        assert [point["t"] for point in projection.get_job_history("42")] == [10, 20, 30]
        projection.rebuild([_sample(1, timestamp=50, jobs=[], job_point={"t": 50})])
        assert projection.stats()["job_points"] == 1
        assert projection.stats()["first_timestamp"] == 50
        assert projection.get_job_history("42") == [{"t": 50}]
    with LocalHistoryProjection(path) as projection:
        assert projection.stats()["job_points"] == 1
        assert projection.applied_cursors() == {("dataset", "epoch-1"): 1}


def test_chunk_cache_is_bounded_isolated_and_rollback_safe() -> None:
    with LocalHistoryProjection(chunk_cache_bytes=650) as projection:
        chunks = [("job", "42", [{"t": t}], f"chunk-{t}") for t in (10, 20, 30, 40)]
        projection.import_legacy(chunks, {})
        assert projection.stats()["chunk_cache"]["bytes"] <= 650
        first = projection.get_job_history("42", points=1)
        first[0]["t"] = -100
        assert projection.get_job_history("42", points=1) == [{"t": 40}]
        with pytest.raises(HistoryProjectionError):
            projection.import_legacy([
                ("job", "rolled-back", [{"t": 100}], "valid"),
                ("job", "bad", [], "invalid"),
            ], {})
        assert projection.stats()["job_points"] == 4
        assert projection.get_job_history("rolled-back") == []
        projection.import_legacy([("job", "new", [{"t": 200}], "replacement")], {})
        assert projection.get_job_history("new") == [{"t": 200}]
        assert projection.stats()["job_points"] == 5


def test_warm_chunk_reads_do_not_select_payload_again() -> None:
    with LocalHistoryProjection() as projection:
        projection.import_legacy([("job", "42", [{"t": 10}], "a")], {})
        projection._chunks.clear()
        assert projection.get_job_history("42") == [{"t": 10}]
        statements: list[str] = []
        projection._connection_or_open().set_trace_callback(statements.append)
        assert projection.get_job_history("42") == [{"t": 10}]
        assert not any("SELECT payload" in sql for sql in statements)


def test_archive_pagination_decodes_only_selected_jobs_and_preserves_hot_overlay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with LocalHistoryProjection() as projection:
        projection.import_legacy([], {
            str(i): {"job": {"job_id": str(i), "user": "alex", "state": "COMPLETED"},
                     "end_time": i}
            for i in range(100)
        })
        # Active state supersedes the archived record, without duplicate counts.
        projection.preview([_sample(1, timestamp=200, jobs=[
            {"job_id": "99", "user": "other", "state": "RUNNING"},
            {"job_id": "42", "user": "alex", "state": "RUNNING"},
        ])])
        original = history_module._decode_job
        decoded: list[str] = []

        def decode(payload: str) -> dict[str, Any]:
            decoded.append(payload)
            return original(payload)

        monkeypatch.setattr(history_module, "_decode_job", decode)
        result = projection.archived_jobs_payload(limit=3, history_track_users="alex")
        assert result["total"] == 99
        assert [job["job_id"] for job in result["jobs"]] == ["42", "98", "97"]
        assert len(decoded) == 3


def test_query_budget_rejects_excess_points_without_silent_truncation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(history_module, "_MAX_QUERY_POINTS", 3)
    with LocalHistoryProjection() as projection:
        projection.import_legacy([
            ("job", "42", [{"t": 1}, {"t": 2}], "a"),
            ("job", "43", [{"t": 1}, {"t": 2}], "b"),
            ("node", "svc01", [{"t": t} for t in range(4)], "node"),
        ], {})
        with pytest.raises(HistoryQueryTooLarge):
            projection.get_history_batch(None, ["42", "43"], points=0, since=0)
        with pytest.raises(HistoryQueryTooLarge):
            projection.get_node_history("svc01")
        assert len(projection.get_node_history("svc01", points=0, since=2)) == 2
