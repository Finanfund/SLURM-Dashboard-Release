from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from slurm_dashboard.cluster_agent.job_log_paths import expand_log_path
from slurm_dashboard.cluster_agent.legacy_collector import (
    ClusterSnapshot,
    DataCollector,
    JobInfo,
    QueryResult,
)


@pytest.mark.parametrize(
    ("pattern", "expected"),
    [
        ("/logs/%x_%j.out", "/logs/my job_123.out"),
        ("logs/%06j-%%.out", "/work/logs/000123-%.out"),
        ("/dev/null", "/dev/null"),
        ("(null)", ""),
        ("/logs/%N.out", ""),
        ("/logs/%t.out", ""),
        ("/logs/trailing%", ""),
        ("/logs/%%%", ""),
    ],
)
def test_scheduler_log_patterns(pattern: str, expected: str) -> None:
    assert (
        expand_log_path(
            pattern, job_id="123", raw_job_id="123", work_dir="/work", name="my job", user="alex"
        )
        == expected
    )


def test_array_paths_use_raw_job_id_and_array_identity() -> None:
    assert (
        expand_log_path(
            "/logs/%A_%03a_%j.out",
            job_id="100_7",
            raw_job_id="123",
            work_dir="/work",
            name="array",
            user="alex",
        )
        == "/logs/100_007_123.out"
    )


def make_job(job_id: str = "123", **kwargs: str) -> JobInfo:
    return JobInfo(
        job_id=job_id,
        name="my job",
        user="alex",
        state="RUNNING",
        work_dir="/work",
        submit_time="2026-09-08T00:00:00",
        **kwargs,
    )


async def test_metadata_capture_serializes_paths_without_reading_log_files() -> None:
    collector = object.__new__(DataCollector)
    collector._job_log_paths = {}
    collector._run_cmd_result = AsyncMock(
        return_value=QueryResult.ok("123\x1f123\x1f/logs/%j.out\x1f/dev/null")
    )
    job = make_job()
    await collector._capture_job_log_paths({"123": job}, {"alex"})
    payload = collector._job_to_dict(job)
    assert payload["stdout_path"] == "/logs/123.out"
    assert payload["stderr_path"] == "/dev/null"
    assert collector._run_cmd_result.call_args.args[0].startswith("squeue -h -j 123 -O ")
    assert "JobArrayID:0\x1f,JobID:0\x1f" in collector._run_cmd_result.call_args.args[0]
    assert collector._run_cmd_result.call_args.kwargs == {"timeout": 5}

    fresh_job = make_job()
    await collector._capture_job_log_paths({"123": fresh_job}, {"alex"})
    assert fresh_job.stdout_path == "/logs/123.out"
    assert collector._run_cmd_result.await_count == 1
    fresh_job.start_time = "requeued-start"
    await collector._capture_job_log_paths({"123": fresh_job}, {"alex"})
    assert collector._run_cmd_result.await_count == 2
    await collector._capture_job_log_paths({}, {"alex"})
    assert collector._job_log_paths == {}


async def test_metadata_capture_is_bounded_and_failed_queries_retry() -> None:
    collector = object.__new__(DataCollector)
    collector._job_log_paths = {}
    collector._run_cmd_result = AsyncMock(return_value=QueryResult.failed("", "unavailable"))
    jobs = {str(jid): make_job(str(jid)) for jid in range(1, 300)}
    await collector._capture_job_log_paths(jobs, {"other"})
    collector._run_cmd_result.assert_not_awaited()
    await collector._capture_job_log_paths(jobs, {"alex"})
    command = collector._run_cmd_result.call_args.args[0]
    assert len(command.split(" -j ")[1].split(" -O ")[0].split(",")) == 128
    assert collector._job_log_paths == {}
    await collector._capture_job_log_paths(jobs, {"alex"})
    assert collector._run_cmd_result.await_count == 2


async def test_finished_path_lookup_is_emitted_on_the_next_snapshot() -> None:
    collector = DataCollector()
    job = make_job()
    job.state = "COMPLETED"
    collector._recently_finished = {"123": (job, 10)}
    collector._archived_jobs = {"123": (job, 10)}
    collector.get_job_details = AsyncMock(
        return_value={
            "StdOut": "/archive/123.out",
            "StdErr": "/archive/123.err",
        }
    )
    snapshot = ClusterSnapshot(timestamp=20, nodes={}, jobs={}, partitions={})
    try:
        assert collector.snapshot_to_dict(snapshot)["jobs"][0]["stdout_path"] == ""
        await collector._fetch_finished_log_paths(["123"])
        emitted = collector.snapshot_to_dict(snapshot)["jobs"][0]
        assert emitted["stdout_path"] == "/archive/123.out"
        assert emitted["stderr_path"] == "/archive/123.err"
    finally:
        collector.close()
