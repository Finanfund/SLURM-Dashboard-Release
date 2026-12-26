"""Array identity and bounded delayed-sample regression coverage."""

from __future__ import annotations

import asyncio
import copy
import time
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import pytest

from slurm_dashboard.cluster_agent import legacy_collector as c
from slurm_dashboard.shared.job_ids import JOB_ID_RE


@pytest.mark.parametrize(
    "job_id",
    [
        "120101",
        "120100_491",
        "120100_[497-599%32]",
        "120100_[1,3,5-99:2%8]",
        "42+1",
    ],
)
def test_display_job_ids(job_id: str) -> None:
    assert JOB_ID_RE.fullmatch(job_id)


@pytest.mark.parametrize("job_id", ["42_[1-2%]", "42_[]", "42_%2", "42;id", "42_[1-3]x"])
def test_invalid_job_ids(job_id: str) -> None:
    assert not JOB_ID_RE.fullmatch(job_id)


def test_squeue_reads_raw_identity_and_throttled_pending_record() -> None:
    instance = object.__new__(c.DataCollector)
    ids = [("120100_491", "120101", "RUNNING"), ("120100_[497-599%32]", "120100", "PENDING")]
    rows = [
        c._SQUEUE_SEPARATOR.join(
            [
                jid,
                "ensemble",
                "user",
                state,
                "debughigh",
                "debug01",
                "16",
                "1",
                "0:10",
                "20-00:00:00",
                "N/A",
                "N/A",
                "/work",
                "python a.py",
                "N/A",
                "40G",
                raw,
            ]
        )
        for jid, raw, state in ids
    ]

    async def query(command: str, timeout: int = 10) -> c.QueryResult:
        assert "%A" in command
        return c.QueryResult.ok("\n".join(rows))

    instance._run_cmd_result = query
    result = asyncio.run(instance._get_slurm_jobs())
    assert result.diagnostics["rows_skipped"] == 0
    assert result.data["120100_491"].raw_job_id == "120101"
    assert "120100_[497-599%32]" in result.data


def test_array_alias_is_exact_unique_and_node_scoped() -> None:
    jobs = {
        "120100_491": c.JobInfo(raw_job_id="120101"),
        "120100_492": c.JobInfo(raw_job_id="120102"),
    }
    match = c.DataCollector._matching_node_jobs
    assert match("120101", list(jobs), jobs) == ["120100_491"]
    assert match("120100", list(jobs), jobs) == []
    assert match("120101", ["120100_492"], jobs) == []
    jobs["120100_492"].raw_job_id = "120101"
    assert match("120101", list(jobs), jobs) == []


def test_array_cpu_memory_gpu_and_history_keep_display_id() -> None:
    instance = c.DataCollector()
    jid = "120100_491"
    job = c.JobInfo(
        job_id=jid,
        raw_job_id="120101",
        state="RUNNING",
        nodes="debug01",
        node_list=["debug01"],
        num_cpus=16,
    )
    instance._get_slurm_nodes = lambda: asyncio.sleep(
        0,
        result=c.QueryResult.ok(
            {
                "debug01": c.NodeInfo(name="debug01", state="allocated", cpus_total=256),
            }
        ),
    )
    instance._get_slurm_jobs = lambda: asyncio.sleep(
        0, result=c.QueryResult.ok({jid: copy.copy(job)})
    )
    instance._get_partitions = lambda: asyncio.sleep(0, result=c.QueryResult.empty({}))
    sample = {
        "cpu_stat": "cpu 100 0 0 900 0 0 0",
        "meminfo": "MemTotal: 10000 kB\nMemFree: 5000 kB",
        "job_cgroups": {"120101": {"cpu_ns": 1_000_000_000, "mem_bytes": 3 * 1024**3}},
        "gpu": {
            "jobs": {
                "120101": {
                    "gpu_util_percent": 30,
                    "gpu_count": 1,
                    "gpu_mem_used_gb": 2,
                    "gpu_mem_total_gb": 8,
                }
            }
        },
        "_sampled_at": 100.0,
        "_cached": False,
    }
    instance._get_all_nodes_realtime_batch = lambda _names: asyncio.sleep(
        0, result={"debug01": copy.deepcopy(sample)}
    )
    instance._claim_archive_reconcile = lambda *_args: False
    instance._capture_job_log_paths = lambda *_args: asyncio.sleep(0)
    with mock.patch.object(c, "HAS_PARAMIKO", False):
        first = asyncio.run(instance.collect(record_history=False))
        assert not first.jobs[jid].metrics_available
        sample["_sampled_at"] = 110.0
        sample["cpu_stat"] = "cpu 200 0 0 1800 0 0 0"
        sample["job_cgroups"]["120101"]["cpu_ns"] = 21_000_000_000
        result = asyncio.run(instance.collect(record_history=False))
    measured = result.jobs[jid]
    assert measured.metrics_available
    assert measured.cpu_percent == 200.0
    assert measured.mem_used_gb == 3.0
    assert measured.gpu_mem_used_gb == 2.0
    assert result.nodes["debug01"].jobs == [jid]
    points = instance.history_points(result)
    assert set(points["jobs"]) == {jid}
    assert points["jobs"][jid]["t"] == 110.0
    assert points["nodes"]["debug01"]["t"] == 110.0
    assert not c.DataCollector._matching_node_jobs("120102", [jid], {jid: measured})
    instance.close()


def test_cpu_delta_uses_acquisition_time_and_ignores_repeats_resets() -> None:
    instance = c.DataCollector()
    assert instance._compute_job_cpu_pct("42:debug01", 10**9, 256, 100) == -1
    assert instance._compute_job_cpu_pct("42:debug01", 3 * 10**9, 256, 102) == 100
    assert instance._compute_job_cpu_pct("42:debug01", 3 * 10**9, 256, 102) == -1
    assert instance._compute_job_cpu_pct("42:debug01", 2 * 10**9, 256, 101) == -1
    assert instance._compute_job_cpu_pct("42:debug01", 5 * 10**9, 256, 104) == 100
    assert instance._compute_job_cpu_pct("42:debug01", 1, 256, 106) == -1


def test_job_cpu_delta_uses_remote_monotonic_time_across_transport_delay() -> None:
    instance = c.DataCollector()
    # The local completion timestamps are deliberately irregular; the remote
    # counter interval remains one second and represents 16 continuously busy CPUs.
    assert instance._compute_job_cpu_pct(
        "42:debug01", 100 * 10**9, 256, sampled_at=100.0, sampled_mono_ns=10 * 10**9
    ) == -1
    assert instance._compute_job_cpu_pct(
        "42:debug01", 116 * 10**9, 256, sampled_at=103.0, sampled_mono_ns=11 * 10**9
    ) == 1600
    # A shorter local completion interval must not change the remote-rate result.
    assert instance._compute_job_cpu_pct(
        "42:debug01", 132 * 10**9, 256, sampled_at=103.1, sampled_mono_ns=12 * 10**9
    ) == 1600


def test_job_cpu_delta_ignores_duplicate_and_old_samples_without_poisoning_baseline() -> None:
    instance = c.DataCollector()
    assert instance._compute_job_cpu_pct(
        "42:debug01", 100 * 10**9, 256, sampled_at=100.0, sampled_mono_ns=10 * 10**9
    ) == -1
    assert instance._compute_job_cpu_pct(
        "42:debug01", 116 * 10**9, 256, sampled_at=101.0, sampled_mono_ns=11 * 10**9
    ) == 1600
    assert instance._compute_job_cpu_pct(
        "42:debug01", 999 * 10**9, 256, sampled_at=101.0, sampled_mono_ns=11 * 10**9
    ) == -1
    assert instance._compute_job_cpu_pct(
        "42:debug01", 900 * 10**9, 256, sampled_at=100.5, sampled_mono_ns=10.5 * 10**9
    ) == -1
    assert instance._compute_job_cpu_pct(
        "42:debug01", 132 * 10**9, 256, sampled_at=102.0, sampled_mono_ns=12 * 10**9
    ) == 1600


def test_job_cpu_delta_reanchors_only_for_remote_reboot_counter_reset() -> None:
    instance = c.DataCollector()
    assert instance._compute_job_cpu_pct(
        "42:debug01", 100 * 10**9, 256, sampled_mono_ns=10 * 10**9
    ) == -1
    assert instance._compute_job_cpu_pct(
        "42:debug01", 116 * 10**9, 256, sampled_mono_ns=11 * 10**9
    ) == 1600
    assert instance._compute_job_cpu_pct(
        "42:debug01", 2 * 10**9, 256, sampled_mono_ns=2 * 10**9
    ) == -1
    assert instance._compute_job_cpu_pct(
        "42:debug01", 18 * 10**9, 256, sampled_mono_ns=3 * 10**9
    ) == 1600


def test_job_cpu_delta_does_not_mix_legacy_wall_and_remote_monotonic_baselines() -> None:
    instance = c.DataCollector()
    assert instance._compute_job_cpu_pct("42:debug01", 100 * 10**9, 256, sampled_at=100.0) == -1
    assert instance._compute_job_cpu_pct(
        "42:debug01", 116 * 10**9, 256, sampled_at=103.0, sampled_mono_ns=10 * 10**9
    ) == -1
    assert instance._compute_job_cpu_pct(
        "42:debug01", 132 * 10**9, 256, sampled_at=104.0, sampled_mono_ns=11 * 10**9
    ) == 1600


def test_realtime_parser_preserves_remote_monotonic_sample_time() -> None:
    instance = c.DataCollector()
    parsed = instance._parse_realtime_output(
        "cpu 1 2 3 4 5 6 7\n===SEP===\nMemTotal: 10 kB\n===SEP===\n"
        "MONO_NS:123456789\nJOB:42:100:200"
    )
    assert parsed is not None
    assert parsed["_sampled_mono_ns"] == 123456789
    assert parsed["job_cgroups"]["42"]["cpu_ns"] == 100


@pytest.mark.asyncio
async def test_slow_probe_singleflight_consumes_completion_once_and_expires(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    instance = c.DataCollector()
    instance._ssh_pool = mock.Mock()
    monkeypatch.setattr(c, "HAS_PARAMIKO", True)
    monkeypatch.setattr(c, "_NODE_BATCH_TIMEOUT", 0.01)
    release = asyncio.Event()
    calls = []

    async def sample(node: str, _cmd: str, _script: str) -> None:
        calls.append(node)
        await release.wait()
        instance._last_node_data[node] = {"_sampled_at": time.time(), "job_cgroups": {}}

    instance._sample_node_paramiko = sample
    try:
        first = await instance._get_all_nodes_realtime_paramiko(["debug01"])
        second = await instance._get_all_nodes_realtime_paramiko(["debug01"])
        assert calls == ["debug01"]
        assert first["debug01"]["_cached"] and second["debug01"]["_cached"]
        assert second["debug01"]["_sample_error"] == "sample in progress"
        release.set()
        await instance._node_probe_tasks["debug01"]
        timestamp = instance._last_node_data["debug01"]["_sampled_at"]
        release.clear()
        completed = await instance._get_all_nodes_realtime_paramiko(["debug01"])
        assert not completed["debug01"]["_cached"]
        assert completed["debug01"]["_sampled_at"] == timestamp
        repeat = await instance._get_all_nodes_realtime_paramiko(["debug01"])
        assert repeat["debug01"]["_cached"]
        assert calls == ["debug01", "debug01"]
        # Even a never-consumed completion must not be relabeled fresh after expiry.
        instance._consumed_node_samples.clear()
        instance._last_node_data["debug01"]["_sampled_at"] = time.time() - 60
        expired = await instance._get_all_nodes_realtime_paramiko(["debug01"])
        assert expired["debug01"]["_cached"]
        assert "expired" in expired["debug01"]["_sample_error"]
        assert not instance._prev_job_cpu and not instance._prev_cpu_stats
    finally:
        instance.close()
        await asyncio.gather(*instance._node_probe_tasks.values(), return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "output",
    [None, "invalid", "cpu 1 0 0 1 0 0 0\n===SEP===\nMemTotal: 10 kB\n===SEP===\nJOB:120101:1:2"],
)
async def test_probe_completion_only_stores_raw_data(output: str | None) -> None:
    instance = c.DataCollector()
    with ThreadPoolExecutor(max_workers=1) as pool:
        instance._ssh_pool = mock.Mock(_executor=pool)
        instance._ssh_pool.exec_cmd.return_value = output
        await instance._sample_node_paramiko("debug01", "cmd", "script")
        if output and "===SEP===" in output:
            assert "120101" in instance._last_node_data["debug01"]["job_cgroups"]
            assert "debug01" not in instance._node_probe_errors
        else:
            assert "failed" in instance._node_probe_errors["debug01"]
        assert not instance._prev_job_cpu and not instance._prev_cpu_stats
    instance._ssh_pool = None
