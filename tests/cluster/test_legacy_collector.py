"""Behavioral locks for the minimally migrated v3 collector.

These tests deliberately exercise the legacy algorithms directly.  They prevent
the adapter layer from silently changing metric freshness, indexed history, GPU
ownership, or login-process identity semantics.
"""

from __future__ import annotations

import asyncio
import os
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest import mock

from slurm_dashboard.cluster_agent import legacy_collector as collector
from slurm_dashboard.cluster_agent.slurm import SlurmSnapshot


class SliceOnlyList(list[dict[str, float]]):
    def __iter__(self):  # type: ignore[no-untyped-def]
        raise AssertionError("tail query must not materialize the full history")


def test_ssh_pool_enables_tcp_nodelay_on_persistent_connections() -> None:
    fake_socket = mock.Mock()
    fake_transport = mock.Mock(sock=fake_socket)
    fake_client = mock.Mock()
    fake_client.get_transport.return_value = fake_transport
    fake_paramiko = mock.Mock()
    fake_paramiko.SSHClient.return_value = fake_client
    pool = collector.SSHPool(max_workers=1)

    try:
        with mock.patch.object(collector, "paramiko", fake_paramiko, create=True):
            assert pool._get_conn("mgmt") is fake_client
    finally:
        pool.close_all()

    fake_socket.setsockopt.assert_called_once_with(
        socket.IPPROTO_TCP,
        socket.TCP_NODELAY,
        1,
    )


def test_collector_start_prewarms_the_login_node_connection() -> None:
    instance = object.__new__(collector.DataCollector)
    instance._io_executor = None
    instance._ssh_pool = None
    pool = mock.Mock()

    with (
        mock.patch.object(collector, "HAS_PARAMIKO", True),
        mock.patch.object(collector, "SSHPool", return_value=pool),
    ):
        instance.start()

    pool.warm.assert_called_once_with("mgmt")
    instance.close()


def _history_collector() -> collector.DataCollector:
    instance = object.__new__(collector.DataCollector)
    points = SliceOnlyList({"t": float(index), "cpu": float(index)} for index in range(10_000))
    instance._node_history = {"n1": points}
    instance._job_history = {"42": points}
    instance._node_history_times = {"n1": list(range(10_000))}
    instance._job_history_times = {"42": list(range(10_000))}
    return instance


def test_history_tail_query_is_indexed() -> None:
    result = _history_collector().get_node_history("n1", last_n=3, since=0)
    assert [point["t"] for point in result] == [9997.0, 9998.0, 9999.0]


def test_history_since_and_points_use_intersection_semantics() -> None:
    instance = _history_collector()
    result = instance.get_job_history("42", last_n=3, since=9995)
    assert [point["t"] for point in result] == [9997.0, 9998.0, 9999.0]
    all_since = instance.get_job_history("42", last_n=0, since=9995)
    assert [point["t"] for point in all_since] == [9995.0, 9996.0, 9997.0, 9998.0, 9999.0]


def test_live_history_is_trimmed_to_the_configured_hot_window() -> None:
    instance = object.__new__(collector.DataCollector)
    old_points = [{"t": float(index)} for index in range(4096)]
    instance._node_history = {"n1": [*old_points, {"t": 10_000.0}, {"t": 10_001.0}]}
    instance._node_history_times = {"n1": [*map(float, range(4096)), 10_000.0, 10_001.0]}
    instance._job_history = {"old": [{"t": 0.0}]}
    instance._job_history_times = {"old": [0.0]}
    instance._archived_jobs = {
        "expired": (object(), 1.0),
        "active": (object(), 0.0),
        "recent": (object(), 10_000.0),
    }
    instance._user_settings_cache = {"historyDurationMin": 1}
    instance._next_history_trim_at = 0.0

    instance._trim_live_history(10_001.0)

    assert instance._node_history == {"n1": [{"t": 10_000.0}, {"t": 10_001.0}]}
    assert instance._node_history_times == {"n1": [10_000.0, 10_001.0]}
    assert instance._job_history == {}
    assert instance._job_history_times == {}
    assert set(instance._archived_jobs) == {"active", "recent"}


def test_gpu_processes_are_attributed_to_distinct_slurm_jobs() -> None:
    instance = object.__new__(collector.DataCollector)
    parsed = instance._parse_gpu_section(
        "\n".join(
            [
                "GPU:0, NVIDIA A100, GPU-A, 80, 12000, 40960",
                "GPU:1, NVIDIA V100, GPU-B, 40, 4000, 16384",
                "GPUPROC:1001, GPU-A, 12000",
                "GPUPROC:2002, GPU-B, 4000",
                "GPUTASK:42:1001",
                "GPUTASK:43:2002",
            ]
        )
    )
    assert parsed is not None
    assert parsed["gpu_count"] == 2
    assert set(parsed["jobs"]) == {"42", "43"}
    assert parsed["jobs"]["42"]["gpu_count"] == 1
    assert parsed["jobs"]["42"]["gpu_mem_used_gb"] == 11.719
    assert parsed["jobs"]["43"]["gpu_util_percent"] == 40.0


def test_gpu_parser_retains_device_identity_when_memory_field_is_invalid() -> None:
    instance = object.__new__(collector.DataCollector)
    parsed = instance._parse_gpu_section(
        "\n".join(
            [
                "GPU:0, NVIDIA A100, GPU-A, 80, invalid, 40960",
                "GPUPROC:1001, GPU-A, 1024",
                "GPUPROC:1002, GPU-A, NaN",
                "GPUTASK:42:1001",
                "GPUTASK:42:1002",
            ]
        )
    )
    assert parsed is not None
    assert parsed["gpu_count"] == 1
    assert parsed["gpus"][0]["mem_total_gb"] == 40.0
    assert parsed["jobs"]["42"]["gpu_mem_used_gb"] == 1.0
    assert parsed["jobs"]["42"]["gpu_mem_total_gb"] == 40.0


def test_gpu_parser_ignores_processes_for_unknown_gpu_uuids() -> None:
    instance = object.__new__(collector.DataCollector)
    parsed = instance._parse_gpu_section(
        "\n".join(
            [
                "GPU:0, NVIDIA A100, GPU-A, 80, 2048, 40960",
                "GPUPROC:1001, GPU-A, 1024",
                "GPUPROC:1002, GPU-STALE, 999999",
                "GPUTASK:42:1001",
                "GPUTASK:42:1002",
            ]
        )
    )
    assert parsed is not None
    assert parsed["jobs"]["42"]["gpu_mem_used_gb"] == 1.0
    assert parsed["jobs"]["42"]["gpu_count"] == 1


def test_gpu_probe_job_matching_does_not_cross_array_or_heterogeneous_components() -> None:
    match = collector.DataCollector._matching_node_jobs

    assert match("120000", ["120000"]) == ["120000"]
    assert match("120000", ["120000_1", "120000_2"]) == []
    assert match("120000", ["120000+0", "120000+1"]) == []
    assert match("120000", ["120000+1"]) == ["120000+1"]
    assert match("120000+0", ["120000+0", "120000+1"]) == ["120000+0"]


def test_squeue_parser_keeps_valid_mixed_resource_rows_when_one_row_is_malformed() -> None:
    instance = object.__new__(collector.DataCollector)
    separator = "\x1f"

    def row(*fields: str) -> str:
        return separator.join(fields)

    output = "\n".join(
        [
            row(
                "120000",
                "simulation",
                "sampleuser",
                "RUNNING",
                "cpulow",
                "cpu02",
                "8",
                "1",
                "7:01",
                "1-00:00:00",
                "2026-08-06T10:00:00",
                "2026-08-06T10:01:00",
                "/work",
                "python example.py",
                "N/A",
                "750000M",
            ),
            "not-a-valid-squeue-row",
            row(
                "120000+1",
                "simulation",
                "sampleuser",
                "RUNNING",
                "accelerated",
                "accel01",
                "8",
                "1",
                "7:01",
                "1-00:00:00",
                "2026-08-06T10:00:00",
                "2026-08-06T10:01:00",
                "/work",
                "python example.py",
                "gres/gpu:V100:1",
                "0",
            ),
        ]
    )

    async def run_command(_command: str, timeout: int = 10) -> collector.QueryResult:
        assert timeout == 10
        assert "squeue -a -h -o" in _command
        return collector.QueryResult.ok(output)

    instance._run_cmd_result = run_command
    result = asyncio.run(instance._get_slurm_jobs())

    assert result.succeeded
    assert set(result.data) == {"120000", "120000+1"}
    assert result.diagnostics["rows_seen"] == 3
    assert result.diagnostics["rows_skipped"] == 1
    assert result.data["120000"].partitions == ["cpulow"]
    assert result.data["120000"].gpu_allocated_count == 0
    assert result.data["120000"].mem_limit_gb == 732.422
    assert result.data["120000+1"].partitions == ["accelerated"]
    assert result.data["120000+1"].gpu_allocated_count == 1


def test_squeue_node_column_preserves_pending_reasons_without_allocating_nodes() -> None:
    instance = object.__new__(collector.DataCollector)
    displays = ["(Dependency)", "(Resources)", "(QOSMaxCpuPerUserLimit)", "batch[05-06]"]
    rows = []
    for index, display in enumerate(displays):
        rows.append(collector._SQUEUE_SEPARATOR.join([
            str(42 + index), "job", "alex", "PENDING" if index < 3 else "RUNNING",
            "batchlow", display, "2", "2", "0:00", "1:00:00",
            "2026-09-11T10:00:00", "N/A", "/work", "python run.py", "N/A", "4G",
        ]))

    async def run_command(command: str, timeout: int = 10) -> collector.QueryResult:
        assert "%R" in command
        assert "%N" not in command
        return collector.QueryResult.ok("\n".join(rows))

    instance._run_cmd_result = run_command
    result = asyncio.run(instance._get_slurm_jobs())

    assert result.succeeded
    for index, display in enumerate(displays):
        job = result.data[str(42 + index)]
        assert job.nodes == display
        assert job.node_list == ([] if index < 3 else ["batch05", "batch06"])
        assert instance._expand_nodelist(job.nodes) == job.node_list
    assert instance._expand_nodelist("(ReqNodeNotAvail, UnavailableNodes:batch05)") == []


def test_squeue_pipe_fallback_keeps_command_pipes_in_legacy_rows() -> None:
    instance = object.__new__(collector.DataCollector)
    output = "|".join(
        [
            "42",
            "pipe-job",
            "sampleuser",
            "RUNNING",
            "cpulow",
            "cpu02",
            "1",
            "1",
            "0:01",
            "1-00:00:00",
            "2026-08-06T10:00:00",
            "2026-08-06T10:01:00",
            "/work",
            "bash -lc 'echo a|cat'",
        ]
    )

    async def run_command(_command: str, timeout: int = 10) -> collector.QueryResult:
        assert timeout == 10
        return collector.QueryResult.ok(output)

    instance._run_cmd_result = run_command
    result = asyncio.run(instance._get_slurm_jobs())

    assert result.succeeded
    assert result.data["42"].command == "bash -lc 'echo a|cat'"


def test_primary_slurm_queries_include_all_flag() -> None:
    instance = object.__new__(collector.DataCollector)
    commands: list[str] = []

    async def run_command(command: str, timeout: int = 10) -> collector.QueryResult:
        commands.append(command)
        return collector.QueryResult.empty("")

    instance._run_cmd_result = run_command
    asyncio.run(instance._get_slurm_nodes())
    asyncio.run(instance._get_partitions())

    assert "sinfo -a -N -h -o" in commands[0]
    assert "sinfo -a -h -o" in commands[1]


def test_unmapped_gpu_process_reduces_mapped_job_util_share() -> None:
    instance = object.__new__(collector.DataCollector)
    parsed = instance._parse_gpu_section(
        "\n".join(
            [
                "GPU:0, NVIDIA A100, GPU-A, 80, 2048, 40960",
                "GPUPROC:1001, GPU-A, 1024",
                "GPUPROC:9999, GPU-A, 1024",
                "GPUTASK:42:1001",
            ]
        )
    )
    assert parsed is not None
    assert parsed["jobs"]["42"]["gpu_util_percent"] == 40.0


def test_fresh_zero_cpu_is_recorded_and_stale_sample_is_skipped() -> None:
    instance = object.__new__(collector.DataCollector)
    instance._node_history = {"n1": [{"t": 1.0, "cpu": 77.0}]}
    instance._node_history_times = {"n1": [1.0]}
    instance._job_history = {}
    instance._job_history_times = {}
    snapshot = collector.ClusterSnapshot(
        timestamp=2,
        nodes={
            "n1": collector.NodeInfo(
                name="n1", cpu_percent=0.0, stale=False, metrics_available=True
            ),
            "n2": collector.NodeInfo(name="n2", cpu_percent=88.0, stale=True),
        },
    )

    instance._update_history(snapshot)

    assert instance._node_history["n1"][-1]["cpu"] == 0.0
    assert "n2" not in instance._node_history


def test_history_point_producer_omits_unavailable_metrics_and_numa_fields() -> None:
    instance = object.__new__(collector.DataCollector)
    instance._node_history = {}
    instance._node_history_times = {}
    instance._job_history = {}
    instance._job_history_times = {}
    snapshot = collector.ClusterSnapshot(
        timestamp=12,
        jobs={
            "42": collector.JobInfo(
                job_id="42",
                state="RUNNING",
                mem_used_gb=8,
                mem_rss_gb=1.25,
                mem_file_cache_gb=6.5,
                num_cpus=4,
                cpu_percent=75,
                stale=False,
                metrics_available=True,
            )
        },
    )

    expected = instance.history_points(snapshot)
    instance._update_history(snapshot)

    assert "numa_local" not in expected["jobs"]["42"]
    assert "numa_remote" not in expected["jobs"]["42"]
    assert expected["jobs"]["42"]["mem_rss"] == 1.25
    assert expected["jobs"]["42"]["mem_file_cache"] == 6.5
    job_payload = instance._job_to_dict(snapshot.jobs["42"])
    assert job_payload["mem_rss_gb"] == 1.25
    assert job_payload["mem_file_cache_gb"] == 6.5
    assert instance._job_history["42"] == [expected["jobs"]["42"]]


def test_scheduler_visible_job_without_probe_keeps_resources_but_not_history() -> None:
    instance = object.__new__(collector.DataCollector)
    snapshot = collector.ClusterSnapshot(
        timestamp=13,
        jobs={
            "99": collector.JobInfo(
                job_id="99",
                state="RUNNING",
                partition="cpuhigh",
                nodes="cpu03",
                num_cpus=64,
                mem_limit_gb=256,
                stale=True,
                metrics_available=False,
            )
        },
    )

    point = instance.history_points(snapshot)

    assert snapshot.jobs["99"].num_cpus == 64
    assert snapshot.jobs["99"].mem_limit_gb == 256
    assert point["jobs"] == {}


def test_collect_requires_complete_fresh_probe_for_job_metrics() -> None:
    instance = collector.DataCollector(settings={"gpuMonitorEnabled": False})
    instance._load_user_settings_cached = lambda: {"gpuMonitorEnabled": False, "nodeVisibility": {}}
    instance._get_slurm_nodes = lambda: asyncio.sleep(
        0,
        result=collector.QueryResult.ok(
            {
                name: collector.NodeInfo(name=name, state="idle", cpus_total=8)
                for name in ("n1", "n2")
            }
        ),
    )
    job = collector.JobInfo(
        job_id="42",
        state="RUNNING",
        nodes="n[1-2]",
        node_list=["n1", "n2"],
        num_cpus=8,
        mem_limit_gb=16,
    )
    instance._get_slurm_jobs = lambda: asyncio.sleep(
        0, result=collector.QueryResult.ok({"42": job})
    )
    instance._get_partitions = lambda: asyncio.sleep(0, result=collector.QueryResult.empty({}))
    instance._get_all_nodes_realtime_batch = lambda _names: asyncio.sleep(
        0,
        result={
            name: {
                "cpu_stat": "",
                "meminfo": "",
                "job_cgroups": {
                    "42": {
                        "cpu_ns": 100,
                        "mem_bytes": 1024,
                        "rss_bytes": 512,
                        "file_cache_bytes": 512,
                    }
                },
                "_sampled_at": 1,
                "_cached": False,
            }
            for name in ("n1", "n2")
        },
    )
    instance._parse_meminfo = lambda _raw: {"MemTotal": 1024, "MemFree": 256}
    instance._compute_node_cpu_pct = lambda *_args: 10.0
    instance._compute_job_cpu_pct = lambda *_args: 20.0
    instance._capture_job_log_paths = lambda *_args: asyncio.sleep(0)
    instance._reconcile_job_lifecycle = lambda *_args: ([], False)
    instance._claim_archive_reconcile = lambda *_args: False
    instance._update_history = lambda *_args: None
    with mock.patch.object(collector, "HAS_PARAMIKO", False):
        complete = asyncio.run(instance.collect(record_history=False))
    assert complete.jobs["42"].metrics_available is True

    # One missing node must invalidate the entire multi-node sample.
    instance._get_all_nodes_realtime_batch = lambda _names: asyncio.sleep(
        0,
        result={
            "n1": {
                "cpu_stat": "",
                "meminfo": "",
                "job_cgroups": {
                    "42": {
                        "cpu_ns": 200,
                        "mem_bytes": 1024,
                        "rss_bytes": 512,
                        "file_cache_bytes": 512,
                    }
                },
                "_sampled_at": 2,
                "_cached": False,
            }
        },
    )
    partial = asyncio.run(instance.collect(record_history=False))
    assert partial.jobs["42"].metrics_available is False

    # A first CPU observation has no delta, so it cannot enter history.
    instance._get_all_nodes_realtime_batch = lambda _names: asyncio.sleep(
        0,
        result={
            name: {
                "cpu_stat": "",
                "meminfo": "",
                "job_cgroups": {
                    "42": {
                        "cpu_ns": 300,
                        "mem_bytes": 1024,
                        "rss_bytes": 512,
                        "file_cache_bytes": 512,
                    }
                },
                "_sampled_at": 3,
                "_cached": False,
            }
            for name in ("n1", "n2")
        },
    )
    instance._compute_job_cpu_pct = lambda *_args: -1.0
    warmup = asyncio.run(instance.collect(record_history=False))
    assert warmup.jobs["42"].metrics_available is False

    # Failed scheduler queries reuse the previous objects, but availability is reset.
    instance._get_slurm_nodes = lambda: asyncio.sleep(
        0, result=collector.QueryResult.failed({}, "nodes")
    )
    instance._get_slurm_jobs = lambda: asyncio.sleep(
        0, result=collector.QueryResult.failed({}, "jobs")
    )
    instance._get_partitions = lambda: asyncio.sleep(
        0, result=collector.QueryResult.failed({}, "partitions")
    )
    instance._get_all_nodes_realtime_batch = lambda _names: asyncio.sleep(0, result={})
    failed = asyncio.run(instance.collect(record_history=False))
    assert failed.jobs["42"].metrics_available is False


def test_stale_nodes_are_excluded_from_memory_and_gpu_aggregates() -> None:
    instance = object.__new__(collector.DataCollector)
    instance._load_user_settings_cached = lambda: {"nodeVisibility": {}}
    instance._recently_finished = {}
    snapshot = collector.ClusterSnapshot(
        timestamp=101,
        nodes={
            "n1": collector.NodeInfo(
                name="n1",
                cpus_total=8,
                mem_total_gb=32,
                mem_used_gb=8,
                gpu_count=1,
                gpu_mem_total_gb=40,
                gpu_mem_used_gb=10,
                sampled_at=100,
                stale=False,
            ),
            "n2": collector.NodeInfo(
                name="n2",
                cpus_total=8,
                mem_total_gb=32,
                mem_used_gb=30,
                gpu_count=1,
                gpu_mem_total_gb=16,
                gpu_mem_used_gb=15,
                sampled_at=90,
                stale=True,
                sample_error="ssh timeout",
            ),
        },
    )

    data = instance.snapshot_to_dict(snapshot)

    assert data["summary"]["used_mem_gb"] == 8
    assert data["summary"]["total_gpus"] == 1
    assert data["summary"]["sampled_nodes"] == 1
    assert data["summary"]["stale_nodes"] == 1


def test_typed_snapshot_preserves_the_exact_legacy_payload() -> None:
    payload = {
        "timestamp": 10,
        "summary": {"total_nodes": 7, "custom": "preserved"},
        "nodes": [],
        "jobs": [
            {
                "job_id": "42",
                "state": "COMPLETED",
                "end_timestamp": 10,
            }
        ],
        "partitions": [],
        "all_nodes": ["svc01"],
    }
    snapshot = SlurmSnapshot(10, legacy_payload=payload)

    assert snapshot.to_legacy_dict() == payload


def test_login_probe_parser_preserves_process_start_identity() -> None:
    instance = object.__new__(collector.DataCollector)
    output = """__HOSTNAME__
mgmt
__PS__
alex 123 S 00:01 1 0.5 0.1 1000 python task.py
__START_TICKS__
123 987654
"""
    result = instance._login_node_snapshot_from_probe_output(output, exclude_root=True)
    assert result["_all_processes"][0]["start_ticks"] == 987654


def test_forced_remote_login_sample_reuses_command_line_enrichment_cache() -> None:
    instance = object.__new__(collector.DataCollector)
    details: list[bool] = []
    instance._normalize_login_node_monitor_target = lambda target: str(target)
    instance._should_collect_login_node_locally = lambda _target: False
    instance._collect_remote_login_node_snapshot_sync = lambda detailed, *_args: (
        details.append(detailed) or {"hostname": "mgmt", "cpus": 192, "command_detail": detailed}
    )

    snapshot = instance._collect_login_node_snapshot_sync(
        detailed_commands=True,
        exclude_root=False,
        monitor_target="mgmt",
        force_refresh=True,
        sort_by="cpu_pct",
        limit=50,
    )

    assert details == [False]
    assert snapshot["command_detail"] is False


def test_remote_command_line_enrichment_reuses_persistent_ssh_pool() -> None:
    instance = object.__new__(collector.DataCollector)
    pool = mock.Mock()
    pool.exec_cmd.return_value = "__PID__123\tpython task.py\n"
    instance._ssh_pool = pool

    with mock.patch.object(collector, "HAS_PARAMIKO", True):
        result = instance._read_remote_process_cmdlines_batch([123, 123, -1])

    assert result == {123: "python task.py"}
    pool.exec_cmd.assert_called_once()
    node, command = pool.exec_cmd.call_args.args
    assert node == "mgmt"
    assert command == "bash -s -- 123"
    assert pool.exec_cmd.call_args.kwargs["timeout"] == 4
    assert "/proc/$pid/cmdline" in pool.exec_cmd.call_args.kwargs["stdin_data"]


def test_command_line_cache_keys_pid_reuse_by_process_start_time() -> None:
    instance = collector.DataCollector()
    instance._io_executor = collector.ThreadPoolExecutor(max_workers=1)
    instance._login_node_cmdline_cache[("mgmt", 123, 111)] = ("old command", time.time())
    instance._should_skip_login_cmdline_detail = lambda _process: False
    instance._should_collect_login_node_locally = lambda _target: False
    instance._read_remote_process_cmdlines_batch = lambda _pids: {123: "new command"}

    try:
        selected, fallback = asyncio.run(
            instance._enrich_login_process_cmdlines(
                [{"pid": 123, "start_ticks": 222, "cmd": "python"}],
                "mgmt",
            )
        )
    finally:
        instance._io_executor.shutdown(wait=True)

    assert fallback is False
    assert selected[0]["cmd"] == "new command"
    assert instance._login_node_cmdline_cache[("mgmt", 123, 222)][0] == "new command"


def test_command_line_cache_remains_bounded_to_two_thousand_entries() -> None:
    instance = collector.DataCollector()
    instance._io_executor = collector.ThreadPoolExecutor(max_workers=1)
    now = time.time()
    instance._login_node_cmdline_cache = {
        ("mgmt", pid, pid): ("command", now - (2001 - pid) / 1000) for pid in range(1, 2002)
    }
    instance._should_skip_login_cmdline_detail = lambda _process: False
    instance._should_collect_login_node_locally = lambda _target: False
    instance._read_remote_process_cmdlines_batch = lambda _pids: {3000: "latest command"}

    try:
        asyncio.run(
            instance._enrich_login_process_cmdlines(
                [{"pid": 3000, "start_ticks": 3000, "cmd": "python"}],
                "mgmt",
            )
        )
    finally:
        instance._io_executor.shutdown(wait=True)

    assert len(instance._login_node_cmdline_cache) == 2000
    assert instance._login_node_cmdline_cache[("mgmt", 3000, 3000)][0] == "latest command"


def test_local_kill_rejects_reused_pid_before_signal() -> None:
    instance = object.__new__(collector.DataCollector)
    instance._get_login_node_monitor_target = lambda: "mgmt"
    instance._should_collect_login_node_locally = lambda _target: True
    with (
        mock.patch.object(instance, "_read_proc_start_ticks", return_value=222),
        mock.patch.object(os, "kill") as kill,
    ):
        result = asyncio.run(instance.kill_process(123, 111, target="mgmt"))
    assert result["success"] is False
    kill.assert_not_called()


def test_probe_assets_retain_cgroup_and_start_tick_protocols() -> None:
    probe_dir = Path(collector.PROBE_DIR)
    node_probe = (probe_dir / "_node_collect.sh").read_text(encoding="utf-8")
    login_probe = (probe_dir / "scripts" / "login_node_probe.sh").read_text(encoding="utf-8")
    assert "GPUTASK:" in node_probe
    assert "system.slice/slurmstepd.scope" in node_probe
    assert "/sys/fs/cgroup/cpuacct/slurm_" in node_probe
    assert "total_rss" in node_probe
    assert "total_cache" in node_probe
    assert "JOB:${jid}:${cpu}:${mem}:${rss}:${file_cache}" in node_probe
    assert "echo __START_TICKS__" in login_probe


def test_job_cgroup_probe_protocol_accepts_legacy_and_breakdown_rows() -> None:
    instance = object.__new__(collector.DataCollector)

    assert instance._parse_job_cgroup_line("JOB:42:100:200") == (
        "42",
        {"cpu_ns": 100, "mem_bytes": 200},
    )
    assert instance._parse_job_cgroup_line("JOB:43:101:201:31:151") == (
        "43",
        {
            "cpu_ns": 101,
            "mem_bytes": 201,
            "rss_bytes": 31,
            "file_cache_bytes": 151,
        },
    )
    assert instance._parse_job_cgroup_line("JOB:44:102:202:bad:-1") == (
        "44",
        {"cpu_ns": 102, "mem_bytes": 202},
    )


def test_job_cgroup_breakdown_is_summed_only_when_all_samples_are_complete() -> None:
    instance = object.__new__(collector.DataCollector)
    complete = {
        "mem_bytes": 0,
        "rss_bytes": 0,
        "file_cache_bytes": 0,
        "rss_complete": True,
        "file_cache_complete": True,
    }
    instance._accumulate_job_cgroup_memory(
        complete,
        {"mem_bytes": 100, "rss_bytes": 20, "file_cache_bytes": 70},
    )
    instance._accumulate_job_cgroup_memory(
        complete,
        {"mem_bytes": 200, "rss_bytes": 30, "file_cache_bytes": 150},
    )
    assert complete == {
        "mem_bytes": 300,
        "rss_bytes": 50,
        "file_cache_bytes": 220,
        "rss_complete": True,
        "file_cache_complete": True,
    }

    partial = {
        "mem_bytes": 0,
        "rss_bytes": 0,
        "file_cache_bytes": 0,
        "rss_complete": True,
        "file_cache_complete": True,
    }
    instance._accumulate_job_cgroup_memory(
        partial,
        {"mem_bytes": 100, "rss_bytes": 20, "file_cache_bytes": 70},
    )
    instance._accumulate_job_cgroup_memory(partial, {"mem_bytes": 200})
    assert partial["mem_bytes"] == 300
    assert partial["rss_complete"] is False
    assert partial["file_cache_complete"] is False


def test_node_probe_is_streamed_without_a_remote_filesystem_path() -> None:
    instance = object.__new__(collector.DataCollector)
    instance._load_user_settings_cached = lambda: {"gpuMonitorEnabled": True}
    calls: list[tuple[str, str, str | None]] = []

    async def fake_ssh(
        node: str,
        command: str,
        stdin_data: str | None = None,
    ) -> str:
        calls.append((node, command, stdin_data))
        return "\n".join(
            [
                "cpu 1 2 3 4 5 6 7",
                "===SEP===",
                "MemTotal: 1024 kB",
                "===SEP===",
                "JOB:41:100:200",
                "JOB:42:101:201:31:151",
            ]
        )

    instance._ssh_cmd = fake_ssh
    result = asyncio.run(instance._get_node_realtime("cpu01"))

    assert result is not None
    assert result["job_cgroups"]["41"] == {"cpu_ns": 100, "mem_bytes": 200}
    assert result["job_cgroups"]["42"] == {
        "cpu_ns": 101,
        "mem_bytes": 201,
        "rss_bytes": 31,
        "file_cache_bytes": 151,
    }
    assert calls[0][0:2] == ("cpu01", "DASHBOARD_GPU_MONITOR=1 bash -s")
    assert calls[0][2] is not None
    assert "/proc/stat" in calls[0][2]
    assert str(collector.PROBE_DIR) not in calls[0][1]


def test_compute_process_probe_streams_packaged_script_and_reports_total_failure() -> None:
    probe_output = "\n".join(
        [
            "__HOSTNAME__",
            "cpu03",
            "__LOADAVG__",
            "1.0 2.0 3.0 1/100 123",
            "__CPUS__",
            "192",
            "__MEMINFO__",
            "MemTotal: 1024 kB",
            "MemFree: 256 kB",
            "MemAvailable: 768 kB",
            "__UPTIME__",
            "3600.0 0.0",
            "__PROCESS_COUNT__",
            "1",
            "__ROOT_PROCESS_COUNT__",
            "0",
            "__PS__",
            "PROC\t42\t123\talice\tR\t00:01\t1\t5.0\t1.0\t100\tpython",
        ]
    )

    instance = object.__new__(collector.DataCollector)
    pool = mock.Mock()
    pool._executor = ThreadPoolExecutor(max_workers=1)
    pool.exec_cmd.side_effect = [probe_output, None]
    instance._ssh_pool = pool
    instance._load_user_settings_cached = lambda: {"nodeProcessMonitorEnabled": True}

    async def nodes() -> collector.QueryResult:
        return collector.QueryResult.ok(
            {
                "cpu03": collector.NodeInfo(
                    name="cpu03",
                    state="allocated",
                    partitions="cpuhigh,cpulow",
                )
            }
        )

    instance._get_slurm_nodes = nodes
    try:
        with mock.patch.object(collector, "HAS_PARAMIKO", True):
            result = asyncio.run(
                instance.get_compute_node_process_info(
                    limit=20,
                    exclude_root=False,
                    target_node="cpu03",
                )
            )
            failed = asyncio.run(
                instance.get_compute_node_process_info(
                    limit=20,
                    exclude_root=False,
                    target_node="cpu03",
                )
            )
    finally:
        pool._executor.shutdown(wait=True)

    node, command, timeout, stdin_data = pool.exec_cmd.call_args_list[0].args
    assert node == "cpu03"
    assert command.endswith("bash -s")
    assert str(collector.PROBE_DIR) not in command
    assert timeout == collector.SSH_TIMEOUT + 4
    assert stdin_data is not None
    assert "echo __PROCESS_COUNT__" in stdin_data
    assert result["sampled_node_count"] == 1
    assert result["cpus"] == 192
    assert result["processes"][0]["pid"] == 123
    assert failed["sampled_node_count"] == 0
    assert failed["error"] == "计算节点采样失败: 目标节点未返回探针数据"


def test_cached_timeout_sample_is_stale_with_original_sample_time() -> None:
    node = collector.NodeInfo(name="n1")
    collector.DataCollector._apply_sample_freshness(
        node,
        {
            "_cached": True,
            "_sampled_at": 123.0,
            "_sample_error": "ssh timeout",
        },
        now=time.time(),
    )
    assert node.stale is True
    assert node.sampled_at == 123.0
    assert node.sample_error == "ssh timeout"
