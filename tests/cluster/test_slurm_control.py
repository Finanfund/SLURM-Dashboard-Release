from __future__ import annotations

import pytest

from slurm_dashboard.cluster_agent.control import (
    FakeProcessIdentityController,
    ProcfsProcessIdentityController,
    SlurmControlService,
    _parse_numa,
)
from slurm_dashboard.cluster_agent.slurm import (
    CommandOutput,
    FakeCommandRunner,
    SlurmSnapshot,
)


def _output(argv: tuple[str, ...], stdout: str, *, returncode: int = 0) -> CommandOutput:
    return CommandOutput(argv, returncode, stdout, "failure" if returncode else "")


def _service(
    runner: FakeCommandRunner,
    identity: FakeProcessIdentityController | None = None,
) -> tuple[SlurmControlService, FakeProcessIdentityController]:
    fake_identity = identity or FakeProcessIdentityController()
    return (
        SlurmControlService(
            runner,
            fake_identity,
            login_host="mgmt",
            local_node="svc01",
            account_user="alex",
        ),
        fake_identity,
    )


def test_grouped_array_is_readable_but_cannot_cancel_multiple_tasks() -> None:
    runner = FakeCommandRunner({})
    service, _ = _service(runner)
    job_id = "120100_[497-599%32]"
    capability = service.job_control_capability({
        "job_id": job_id, "user": "alex", "state": "PENDING",
    })
    assert capability["control_reason"] == "grouped_array_pending"
    assert not capability["can_cancel"] and not capability["can_force_cancel"]
    assert not service.cancel_job(job_id)["success"]
    assert not service.force_cancel_job(job_id, "ensemble")["success"]
    assert runner.calls == []
    concrete = service.job_control_capability({
        "job_id": "120100_491", "user": "alex", "state": "RUNNING",
    })
    assert concrete["can_cancel"] and concrete["can_force_cancel"]


def test_job_details_cancel_and_log_use_validated_exact_argv() -> None:
    details_argv = ("scontrol", "show", "job", "-o", "123")
    cancel_argv = ("scancel", "123")
    runner = FakeCommandRunner(
        {
            details_argv: _output(
                details_argv,
                "JobId=123 JobName=demo UserId=alex(1000) NodeList=node[001-002] "
                "StdOut=/logs/123.out StdErr=/logs/123.err Command='python train.py'\n",
            ),
            cancel_argv: _output(cancel_argv, "job 123 cancelled\n"),
        }
    )
    service, _ = _service(runner)

    details = service.job_details("123")
    stdout_path = service.job_log_path("123", "stdout")
    stderr_path = service.job_log_path("123", "stderr")
    cancelled = service.cancel_job("123")

    assert details == {
        "JobId": "123",
        "JobName": "demo",
        "UserId": "alex(1000)",
        "NodeList": "node[001-002]",
        "StdOut": "/logs/123.out",
        "StdErr": "/logs/123.err",
        "Command": "python train.py",
    }
    assert stdout_path == "/logs/123.out"
    assert stderr_path == "/logs/123.err"
    assert cancelled == {
        "success": True,
        "message": "Cancel signal sent for job 123. job 123 cancelled",
    }
    assert [call[:2] for call in runner.calls] == [
        (details_argv, 10),
        (details_argv, 10),
        (details_argv, 10),
        (details_argv, 10),
        (cancel_argv, 10),
    ]

    before = list(runner.calls)
    with pytest.raises(ValueError, match="invalid Slurm job id"):
        service.cancel_job("123; touch /tmp/x")
    assert runner.calls == before


def test_normal_cancel_rejects_a_fresh_non_owned_job_without_scancel() -> None:
    details_argv = ("scontrol", "show", "job", "-o", "123")
    runner = FakeCommandRunner(
        {
            details_argv: _output(
                details_argv,
                "JobId=123 JobName=other UserId=someone_else(1001)\n",
            ),
        }
    )
    service, _ = _service(runner)

    result = service.cancel_job("123")

    assert result == {
        "success": False,
        "message": "Job 123 is not owned by the configured Cluster account",
    }
    assert [call[0] for call in runner.calls] == [details_argv]


NUMA_OUTPUT = """\
===NUMA_TOPO===
node0:0-3
node1:4-7
===CPUSET===
2-5
===CGROUP_NUMA===
hierarchical_total=N0=256 N1=512
===CGROUP_USAGE===
3145728
"""


def test_numa_parser_preserves_first_and_subsequent_numa_totals() -> None:
    parsed = _parse_numa(NUMA_OUTPUT, "node001", "123")

    assert parsed == {
        "node": "node001",
        "job_id": "123",
        "numa_nodes": [
            {"node_id": 0, "total_mb": 1.0, "cpus": "0-3"},
            {"node_id": 1, "total_mb": 2.0, "cpus": "4-7"},
        ],
        "local_numa_nodes": [0, 1],
        "cpuset": "2-5",
        "cgroup_usage_mb": 3.0,
    }


def test_job_numa_uses_config_independent_ssh_and_parses_probe() -> None:
    details_argv = ("scontrol", "show", "job", "-o", "123")
    ssh_argv = (
        "ssh",
        "-F",
        "/dev/null",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=5",
        "node001",
        "bash -s -- 123",
    )
    runner = FakeCommandRunner(
        {
            details_argv: _output(details_argv, "JobId=123 NodeList=node[001-002]\n"),
            ssh_argv: _output(ssh_argv, NUMA_OUTPUT),
        }
    )
    service, _ = _service(runner)

    result = service.job_numa("123")

    assert result["node"] == "node001"
    assert result["local_numa_nodes"] == [0, 1]
    assert result["numa_nodes"][0]["node_id"] == 0
    assert runner.calls[1][:2] == (ssh_argv, 20)
    assert runner.calls[1][2] is not None


def _probe_output(
    host: str,
    *,
    load: str,
    processes: list[tuple[int, int, str, float, float, int, int, int, str]],
) -> str:
    rows = [
        f"__HOST__\t{host}",
        f"__LOAD__\t{load}",
        "__CPU__\t8",
        "__MEM__\t64000\t8000\t16000",
        "__UPTIME__\t90061",
        "__USERS__\t2",
    ]
    rows.extend(
        "__PROC__\t"
        + "\t".join(
            (
                str(pid),
                str(ppid),
                user,
                str(cpu),
                str(mem),
                str(rss),
                str(elapsed),
                str(start_ticks),
                command,
            )
        )
        for pid, ppid, user, cpu, mem, rss, elapsed, start_ticks, command in processes
    )
    rows.append("__PROC__\tmalformed")
    return "\n".join(rows)


def _node_ssh(host: str) -> tuple[str, ...]:
    return (
        "ssh",
        "-F",
        "/dev/null",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=5",
        host,
        "bash -s",
    )


def test_compute_process_probes_are_merged_filtered_and_sorted() -> None:
    n01_argv = _node_ssh("n01")
    n03_argv = _node_ssh("n03")
    runner = FakeCommandRunner(
        {
            n01_argv: _output(
                n01_argv,
                _probe_output(
                    "n01",
                    load="1.5 1.0 0.5",
                    processes=[
                        (100, 1, "root", 99.0, 3.0, 9000, 100, 1000, "/sbin/rootd --x"),
                        (101, 1, "alice", 5.0, 1.0, 3000, 20, 1001, "python a.py"),
                    ],
                ),
            ),
            n03_argv: _output(
                n03_argv,
                _probe_output(
                    "n03",
                    load="0.5 0.25 0.1",
                    processes=[
                        (201, 1, "bob", 4.0, 2.0, 8000, 50, 2001, "python b.py"),
                        (202, 1, "eve", 3.0, 0.5, 1000, 80, 2002, "sleep 30"),
                    ],
                ),
            ),
        }
    )
    service, _ = _service(runner)
    snapshot = SlurmSnapshot(
        1.0,
        nodes={
            "n01": {"state": "idle"},
            "n02": {"state": "down"},
            "n03": {"state": "allocated"},
        },
    )

    result = service.login_info(
        snapshot,
        target="compute",
        sort_by="rss_kb",
        limit=2,
        detailed_commands=False,
        exclude_root=True,
    )

    assert [process["pid"] for process in result["processes"]] == [201, 101]
    assert [process["node"] for process in result["processes"]] == ["n03", "n01"]
    assert [process["command"] for process in result["processes"]] == ["python", "python"]
    assert result["load_1"] == 1.0
    assert result["cpus"] == 16
    assert result["mem_total"] == 128000
    assert result["mem_used"] == 96000
    assert result["node_count"] == 2
    assert result["sampled_node_count"] == 2
    assert result["process_count_total"] == 3
    assert result["process_count_unfiltered"] == 4
    assert result["root_process_count"] == 1
    assert [call[0] for call in runner.calls] == [n01_argv, n03_argv]
    assert all(call[2] is not None for call in runner.calls)


def test_mgmt_process_target_is_windows_owned_and_never_uses_ssh() -> None:
    runner = FakeCommandRunner()
    service, identity = _service(runner)
    targets = service.login_targets(
        SlurmSnapshot(1.0, nodes={"n01": {"state": "idle", "partitions": "high"}})
    )

    assert targets["targets"][0] == {
        "target": "mgmt",
        "kind": "login",
        "label": "mgmt 登录节点",
        "owner": "windows",
        "available": False,
    }
    with pytest.raises(ValueError, match="Windows-owned"):
        service.login_info(None, target="mgmt")
    assert service.kill_process(123, 999, target="mgmt")["success"] is False
    assert runner.calls == []
    assert identity.calls == []


def test_single_node_probe_uses_clean_ssh_and_kill_forwards_exact_identity() -> None:
    ssh_argv = _node_ssh("node001")
    runner = FakeCommandRunner(
        {
            ssh_argv: _output(
                ssh_argv,
                _probe_output(
                    "node001",
                    load="0.1 0.2 0.3",
                    processes=[(4321, 1, "alice", 1.0, 0.2, 100, 5, 987654, "python job.py")],
                ),
            )
        }
    )
    service, identity = _service(runner)

    result = service.login_info(None, target="node:node001", detailed_commands=True)
    killed = service.kill_process(4321, 987654, target="node:node001")

    assert result["processes"][0]["command"] == "python job.py"
    assert runner.calls[0][0] == ssh_argv
    assert killed["success"] is True
    assert identity.calls == [(4321, 987654, "node:node001")]


def test_remote_identity_kill_uses_clean_ssh_and_carries_pid_plus_start_ticks() -> None:
    identity = ProcfsProcessIdentityController(FakeCommandRunner())
    account = identity._account_user()
    ssh_argv = (
        "ssh",
        "-F",
        "/dev/null",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=5",
        "node001",
        f"bash -s -- 4321 987654 {account} TERM",
    )
    runner = FakeCommandRunner({ssh_argv: _output(ssh_argv, "ok\tterminated\n")})
    identity = ProcfsProcessIdentityController(runner)

    result = identity.kill_if_match(4321, 987654, target="node:node001")

    assert result == {"success": True, "message": "terminated"}
    assert runner.calls[0][:2] == (ssh_argv, 8)
    assert runner.calls[0][2] is not None


def test_remote_identity_force_kill_uses_fixed_signal_and_owner_fence() -> None:
    identity = ProcfsProcessIdentityController(FakeCommandRunner())
    account = identity._account_user()
    ssh_argv = (
        "ssh",
        "-F",
        "/dev/null",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=5",
        "node001",
        f"bash -s -- 4321 987654 {account} KILL",
    )
    runner = FakeCommandRunner({ssh_argv: _output(ssh_argv, "ok\tSIGKILL sent\n")})
    identity = ProcfsProcessIdentityController(runner)

    result = identity.force_kill_if_match(4321, 987654, target="node:node001")

    assert result == {"success": True, "message": "SIGKILL sent"}
    assert "expected_user=$3" in runner.calls[0][2]
    assert 'signal_name=$4' in runner.calls[0][2]


@pytest.mark.parametrize(("pid", "start_ticks"), ((0, 1), (1, 0), (-1, 9)))
def test_invalid_process_identity_is_rejected_before_command(
    pid: int,
    start_ticks: int,
) -> None:
    runner = FakeCommandRunner()
    identity = ProcfsProcessIdentityController(runner)

    assert identity.kill_if_match(pid, start_ticks, target="node:node001")["success"] is False
    assert runner.calls == []
