"""Slurm control, NUMA probes, and identity-safe login-node process actions."""
# ruff: noqa: E501, RUF001

from __future__ import annotations

import getpass
import os
import re
import shlex
import signal
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Protocol

from ..shared.job_ids import is_grouped_array
from .slurm import (
    CommandRunner,
    SlurmSnapshot,
    validate_job_id,
    validate_node_name,
)

_PROCESS_PROBE = r"""
printf '__HOST__\t%s\n' "$(hostname -s 2>/dev/null || hostname)"
printf '__LOAD__\t'; cut -d ' ' -f 1-3 /proc/loadavg 2>/dev/null || printf '0 0 0'; printf '\n'
printf '__CPU__\t%s\n' "$(getconf _NPROCESSORS_ONLN 2>/dev/null || printf '0')"
awk '/^MemTotal:/ {t=$2} /^MemFree:/ {f=$2} /^MemAvailable:/ {a=$2} END {printf "__MEM__\t%s\t%s\t%s\n",t+0,f+0,a+0}' /proc/meminfo
printf '__UPTIME__\t'; cut -d ' ' -f 1 /proc/uptime 2>/dev/null || printf '0'; printf '\n'
printf '__USERS__\t%s\n' "$(who 2>/dev/null | awk '{print $1}' | sort -u | wc -l)"
ps -eo pid=,ppid=,user=,pcpu=,pmem=,rss=,etimes=,args= --no-headers 2>/dev/null | while read -r pid ppid user cpu mem rss elapsed command; do
  [ -r "/proc/$pid/stat" ] || continue
  stat_line=$(cat "/proc/$pid/stat" 2>/dev/null) || continue
  rest=${stat_line##*) }
  set -- $rest
  shift 19 || continue
  start_ticks=$1
  command=$(printf '%s' "$command" | tr '\t\r\n' '   ' | cut -c 1-8192)
  printf '__PROC__\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$pid" "$ppid" "$user" "$cpu" "$mem" "$rss" "$elapsed" "$start_ticks" "$command"
done
"""


_IDENTITY_SIGNAL_SCRIPT = r"""
pid=$1
expected=$2
expected_user=$3
signal_name=$4
[ "$signal_name" = "TERM" ] || [ "$signal_name" = "KILL" ] ||
  { printf 'invalid\t不支持的进程控制方式\n'; exit 5; }
[ -r "/proc/$pid/stat" ] || { printf 'stale\t进程已退出或PID已被复用，请刷新后重试\n'; exit 3; }
stat_line=$(cat "/proc/$pid/stat" 2>/dev/null) || exit 3
rest=${stat_line##*) }
set -- $rest
shift 19 || exit 3
actual=$1
[ "$actual" = "$expected" ] || { printf 'stale\t进程已退出或PID已被复用，请刷新后重试\n'; exit 3; }
actual_user=$(stat -c %U "/proc/$pid" 2>/dev/null) ||
  { printf 'stale\t进程已退出或PID已被复用，请刷新后重试\n'; exit 3; }
[ "$actual_user" = "$expected_user" ] ||
  { printf 'denied\t进程所有者已变化，请刷新后重试\n'; exit 4; }
if kill -"$signal_name" "$pid" 2>/dev/null; then
  printf 'ok\t已发送 %s 到进程 %s\n' "$signal_name" "$pid"
else
  printf 'denied\t无法控制进程 %s（可能无权限）\n' "$pid"
  exit 4
fi
"""


_NUMA_PROBE = r"""
job_id=$1
echo '===NUMA_TOPO==='
for item in /sys/devices/system/node/node*/cpulist; do
  [ -r "$item" ] || continue
  printf '%s:%s\n' "$(basename "$(dirname "$item")")" "$(cat "$item")"
done
echo '===CPUSET==='
cat /sys/fs/cgroup/cpuset/slurm_"$(hostname -s)"/uid_*/job_"$job_id"/cpuset.cpus 2>/dev/null || echo 'N/A'
echo '===CGROUP_NUMA==='
cat /sys/fs/cgroup/memory/slurm_"$(hostname -s)"/uid_*/job_"$job_id"/memory.numa_stat 2>/dev/null || echo 'N/A'
echo '===CGROUP_USAGE==='
cat /sys/fs/cgroup/memory/slurm_"$(hostname -s)"/uid_*/job_"$job_id"/memory.usage_in_bytes 2>/dev/null || echo '0'
"""


class ProcessIdentityController(Protocol):
    def kill_if_match(self, pid: int, start_ticks: int, *, target: str) -> dict[str, Any]:
        """Send SIGTERM only if the process identity still matches."""

    def force_kill_if_match(
        self,
        pid: int,
        start_ticks: int,
        *,
        target: str,
    ) -> dict[str, Any]:
        """Send SIGKILL only if the process identity and owner still match."""


class ProcfsProcessIdentityController:
    """Local/SSH procfs identity fence; injected runner makes it fully testable."""

    def __init__(self, runner: CommandRunner, *, login_host: str = "mgmt") -> None:
        self._runner = runner
        self._login_host = validate_node_name(login_host)

    def kill_if_match(self, pid: int, start_ticks: int, *, target: str) -> dict[str, Any]:
        return self._signal_if_match(pid, start_ticks, target=target, force=False)

    def force_kill_if_match(
        self,
        pid: int,
        start_ticks: int,
        *,
        target: str,
    ) -> dict[str, Any]:
        return self._signal_if_match(pid, start_ticks, target=target, force=True)

    def _signal_if_match(
        self,
        pid: int,
        start_ticks: int,
        *,
        target: str,
        force: bool,
    ) -> dict[str, Any]:
        if pid <= 0 or start_ticks <= 0:
            return {"success": False, "message": "无效或过期的进程标识，请刷新后重试"}
        if target == "backend":
            if pid in {1, os.getpid(), os.getppid()}:
                return {"success": False, "message": "该进程受 Agent 生命周期保护"}
            actual = _read_proc_start_ticks(pid)
            if actual != start_ticks:
                return {"success": False, "message": "进程已退出或PID已被复用，请刷新后重试"}
            try:
                getuid = getattr(os, "getuid", None)
                if getuid is None:
                    return {"success": False, "message": "当前平台无法校验进程所有者"}
                if os.stat(f"/proc/{pid}").st_uid != getuid():
                    return {"success": False, "message": "进程所有者已变化，请刷新后重试"}
                selected_signal = getattr(signal, "SIGKILL", None) if force else signal.SIGTERM
                if selected_signal is None:
                    return {"success": False, "message": "当前平台不支持 SIGKILL"}
                os.kill(pid, selected_signal)
            except OSError as error:
                return {"success": False, "message": f"无法终止进程 {pid}（{error}）"}
            name = "SIGKILL" if force else "SIGTERM"
            return {"success": True, "message": f"已发送 {name} 到进程 {pid}"}
        host = self._host_for_target(target)
        signal_name = "KILL" if force else "TERM"
        command = (
            "ssh",
            "-F",
            "/dev/null",
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=5",
            host,
            f"bash -s -- {pid} {start_ticks} {shlex.quote(self._account_user())} {signal_name}",
        )
        result = self._runner.run(
            command,
            timeout_seconds=8,
            input_text=_IDENTITY_SIGNAL_SCRIPT,
        )
        status, _, message = result.stdout.strip().partition("\t")
        return {
            "success": result.returncode == 0 and status == "ok",
            "message": message or result.stderr.strip() or "进程终止请求失败",
        }

    @staticmethod
    def _account_user() -> str:
        return (os.environ.get("USER") or getpass.getuser() or "").strip()

    def _host_for_target(self, target: str) -> str:
        if target in {"mgmt", "login"}:
            raise ValueError("management login-node control is Windows-owned")
        if target.startswith("node:"):
            return validate_node_name(target.split(":", 1)[1])
        raise ValueError("process target does not identify one host")


class FakeProcessIdentityController:
    def __init__(self, result: Mapping[str, Any] | None = None) -> None:
        self.result = dict(result or {"success": True, "message": "terminated"})
        self.calls: list[tuple[int, int, str]] = []
        self.force_calls: list[tuple[int, int, str]] = []

    def kill_if_match(self, pid: int, start_ticks: int, *, target: str) -> dict[str, Any]:
        self.calls.append((pid, start_ticks, target))
        return dict(self.result)

    def force_kill_if_match(
        self,
        pid: int,
        start_ticks: int,
        *,
        target: str,
    ) -> dict[str, Any]:
        self.force_calls.append((pid, start_ticks, target))
        return dict(self.result)


class SlurmControlService:
    """Concrete job and process control operations behind validated argv boundaries."""

    def __init__(
        self,
        runner: CommandRunner,
        process_identity: ProcessIdentityController,
        *,
        login_host: str = "mgmt",
        local_node: str,
        account_user: str | None = None,
    ) -> None:
        self._runner = runner
        self._process_identity = process_identity
        self.login_host = validate_node_name(login_host)
        self.local_node = validate_node_name(local_node)
        self.account_user = (
            account_user or os.environ.get("USER") or getpass.getuser() or ""
        ).strip()

    def job_details(self, job_id: str) -> dict[str, str] | None:
        job_id = validate_job_id(job_id)
        result = self._runner.run(("scontrol", "show", "job", "-o", job_id), timeout_seconds=10)
        if result.returncode != 0 or not result.stdout.strip():
            return None
        details: dict[str, str] = {}
        for token in shlex.split(result.stdout.replace("\n", " ")):
            key, separator, value = token.partition("=")
            if separator and key:
                details[key] = value
        return details or None

    def cancel_job(self, job_id: str) -> dict[str, Any]:
        job_id = validate_job_id(job_id)
        if is_grouped_array(job_id):
            return {"success": False, "message": "Select a concrete array task, not a grouped record"}
        details, error = self._owned_job_details(job_id)
        if details is None:
            return {"success": False, "message": error}
        result = self._runner.run(("scancel", job_id), timeout_seconds=10)
        detail = (result.stdout or result.stderr).strip()
        if result.returncode != 0:
            return {"success": False, "message": detail or f"Unable to cancel job {job_id}"}
        message = f"Cancel signal sent for job {job_id}. {detail}".strip()
        return {"success": True, "message": message}

    def force_cancel_job(self, job_id: str, confirm_name: str) -> dict[str, Any]:
        """Send fixed SIGKILL argv after fresh ownership and name checks."""
        job_id = validate_job_id(job_id)
        if is_grouped_array(job_id):
            return {"success": False, "message": "Select a concrete array task, not a grouped record"}
        details, error = self._owned_job_details(job_id)
        if details is None:
            return {"success": False, "message": error}
        actual_name = str(details.get("JobName", "")).strip()
        if not confirm_name or confirm_name != actual_name:
            return {
                "success": False,
                "message": "Force-stop confirmation no longer matches the live job",
            }
        result = self._runner.run(
            ("scancel", "--signal=KILL", "--full", job_id),
            timeout_seconds=10,
        )
        detail = (result.stdout or result.stderr).strip()
        if result.returncode != 0:
            return {
                "success": False,
                "message": detail or f"Unable to force stop job {job_id}",
            }
        return {
            "success": True,
            "message": f"SIGKILL submitted for job {job_id}. {detail}".strip(),
        }

    def _owned_job_details(
        self,
        job_id: str,
    ) -> tuple[dict[str, str] | None, str]:
        details = self.job_details(job_id)
        if details is None:
            return None, f"Job {job_id} was not found"
        owner = str(details.get("UserId", "")).split("(", 1)[0].strip()
        if not self.account_user or owner != self.account_user:
            return (
                None,
                f"Job {job_id} is not owned by the configured Cluster account",
            )
        return details, ""

    def job_control_capability(self, job: Mapping[str, Any]) -> dict[str, Any]:
        if is_grouped_array(str(job.get("job_id") or job.get("JobId") or "")):
            return {
                "can_cancel": False, "can_force_cancel": False,
                "control_reason": "grouped_array_pending",
            }
        owner = str(job.get("user") or job.get("UserId") or "").split("(", 1)[0].strip()
        state = str(job.get("state") or job.get("JobState") or "").split("+", 1)[0].upper()
        if not owner:
            return {
                "can_cancel": False,
                "can_force_cancel": False,
                "control_reason": "unknown_owner",
            }
        if not self.account_user or owner != self.account_user:
            return {
                "can_cancel": False,
                "can_force_cancel": False,
                "control_reason": "not_owned",
            }
        if state not in {"RUNNING", "PENDING", "CONFIGURING", "COMPLETING", "SUSPENDED"}:
            return {
                "can_cancel": False,
                "can_force_cancel": False,
                "control_reason": "terminal_state",
            }
        return {
            "can_cancel": True,
            "can_force_cancel": True,
            "control_reason": (
                "owned_active_job_metrics_stale"
                if job.get("stale") is True
                else "owned_active_job"
            ),
        }

    def job_log_path(self, job_id: str, log_type: str) -> str | None:
        details = self.job_details(job_id)
        if details is None:
            return None
        return details.get("StdErr" if log_type == "stderr" else "StdOut")

    def job_numa(self, job_id: str) -> dict[str, Any]:
        details = self.job_details(job_id)
        if details is None:
            return {"error": f"作业 {job_id} 未找到（可能已结束且无法查询 scontrol）"}
        node_field = details.get("NodeList", "")
        node = _first_node(node_field)
        if not node:
            return {"error": "无法确定作业运行节点"}
        result = self._runner.run(
            (
                "ssh",
                "-F",
                "/dev/null",
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                node,
                f"bash -s -- {validate_job_id(job_id)}",
            ),
            timeout_seconds=20,
            input_text=_NUMA_PROBE,
        )
        if result.returncode != 0 or not result.stdout.strip():
            return {"error": f"SSH 到节点 {node} 失败或超时"}
        return _parse_numa(result.stdout, node, job_id)

    def login_targets(self, snapshot: SlurmSnapshot | None) -> dict[str, Any]:
        targets: list[dict[str, Any]] = [
            {
                "target": "mgmt",
                "kind": "login",
                "label": "mgmt 登录节点",
                "owner": "windows",
                "available": False,
            },
            {"target": "backend", "kind": "backend", "label": "当前后端节点"},
            {"target": "compute", "kind": "all_compute", "label": "所有计算节点"},
        ]
        if snapshot is not None:
            for node_name, node in sorted(snapshot.nodes.items(), key=lambda item: item[0]):
                partitions = [
                    part.strip().rstrip("*")
                    for part in str(node.get("partitions", "")).split(",")
                    if part.strip()
                ]
                preferred = next((part for part in partitions if "high" in part.lower()), "")
                preferred = preferred or (partitions[0] if partitions else "")
                targets.append(
                    {
                        "target": f"node:{node_name}",
                        "kind": "node",
                        "node": node_name,
                        "label": f"{preferred}-{node_name}" if preferred else node_name,
                        "partition": preferred,
                        "partitions": partitions,
                        "state": str(node.get("state", "")),
                    }
                )
        return {"targets": targets}

    def login_info(
        self,
        snapshot: SlurmSnapshot | None,
        *,
        sort_by: str = "cpu_pct",
        limit: int = 50,
        detailed_commands: bool = False,
        exclude_root: bool = True,
        target: str = "backend",
    ) -> dict[str, Any]:
        target = _normalise_monitor_target(target)
        hosts: list[tuple[str, str]]
        if target == "compute":
            hosts = [
                (f"node:{node}", node)
                for node, data in (snapshot.nodes.items() if snapshot else ())
                if "down" not in str(data.get("state", "")).lower()
            ]
        elif target.startswith("node:"):
            host = validate_node_name(target.split(":", 1)[1])
            hosts = [(target, host)]
        elif target == "mgmt":
            raise ValueError("management login-node monitoring is Windows-owned")
        else:
            hosts = [("backend", self.local_node)]
        samples = [self._probe_host(target_id, host) for target_id, host in hosts]
        result = _merge_process_samples(
            samples,
            target=target,
            sort_by=sort_by,
            limit=limit,
            detailed_commands=detailed_commands,
            exclude_root=exclude_root,
        )
        self._decorate_process_capabilities(result, target)
        return result

    def kill_process(
        self,
        pid: int,
        start_ticks: int,
        *,
        target: str,
        force: bool = False,
    ) -> dict[str, Any]:
        target = _normalise_monitor_target(target)
        if target == "compute":
            return {"success": False, "message": "请先选择单个节点后再终止进程"}
        if target == "mgmt":
            return {"success": False, "message": "mgmt 登录节点进程由 Windows 主机管理"}
        if force:
            return self._process_identity.force_kill_if_match(
                pid,
                start_ticks,
                target=target,
            )
        return self._process_identity.kill_if_match(pid, start_ticks, target=target)

    def _decorate_process_capabilities(
        self,
        payload: dict[str, Any],
        monitor_target: str,
    ) -> None:
        exact_target = monitor_target == "backend" or monitor_target.startswith("node:")
        for process in payload.get("processes", []):
            owner = str(process.get("user") or "")
            process_id = int(process.get("pid") or 0)
            identity_ready = int(process.get("start_ticks") or 0) > 0
            is_dashboard_backend = monitor_target == "backend" and process_id == os.getpid()
            protected = (
                process_id <= 1
                or (
                    monitor_target == "backend"
                    and process_id in {os.getpid(), os.getppid()}
                )
            )
            owned = bool(self.account_user) and owner == self.account_user
            allowed = exact_target and identity_ready and owned and not protected
            reason = (
                "owned"
                if allowed
                else "aggregate_target"
                if not exact_target
                else "missing_identity"
                if not identity_ready
                else "protected_process"
                if protected
                else "not_owned"
            )
            process.update(
                {
                    "target_id": monitor_target,
                    "can_terminate": allowed,
                    "can_force_kill": allowed,
                    "control_reason": reason,
                    "is_dashboard_backend": is_dashboard_backend,
                }
            )

    def _probe_host(self, target: str, host: str) -> dict[str, Any]:
        command: tuple[str, ...]
        if target == "backend":
            command = ("bash", "-s")
        else:
            command = (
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
        result = self._runner.run(command, timeout_seconds=15, input_text=_PROCESS_PROBE)
        if result.returncode != 0:
            return {"hostname": host, "ok": False, "error": result.stderr.strip(), "processes": []}
        return _parse_process_probe(result.stdout, host)


def _read_proc_start_ticks(pid: int) -> int | None:
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except OSError:
        return None
    separator = raw.rfind(")")
    if separator < 0:
        return None
    fields = raw[separator + 2 :].split()
    try:
        return int(fields[19])
    except (IndexError, ValueError):
        return None


def _first_node(value: str) -> str:
    match = re.match(r"^([A-Za-z_.-]*)(?:\[(\d+)|([0-9]+))", value)
    if match:
        prefix, bracketed, plain = match.groups()
        return validate_node_name(f"{prefix}{bracketed or plain}")
    candidate = value.split(",", 1)[0].strip()
    return validate_node_name(candidate) if candidate else ""


def _parse_numa(raw: str, node: str, job_id: str) -> dict[str, Any]:
    sections: dict[str, list[str]] = {}
    current = ""
    for line in raw.splitlines():
        if line.startswith("===") and line.endswith("==="):
            current = line.strip("=")
            sections[current] = []
        elif current:
            sections[current].append(line)
    topology: dict[int, str] = {}
    for line in sections.get("NUMA_TOPO", []):
        name, separator, cpu_range = line.partition(":")
        if separator and name.removeprefix("node").isdigit():
            topology[int(name.removeprefix("node"))] = cpu_range.strip()
    cpuset = "\n".join(sections.get("CPUSET", [])).strip()
    local_cpus = _parse_cpu_range(cpuset)
    local_nodes = sorted(
        node_id
        for node_id, cpu_range in topology.items()
        if local_cpus & _parse_cpu_range(cpu_range)
    )
    usage = next(
        (int(line.strip()) for line in sections.get("CGROUP_USAGE", []) if line.strip().isdigit()),
        0,
    )
    result: dict[str, Any] = {
        "node": node,
        "job_id": job_id,
        "numa_nodes": [],
        "local_numa_nodes": local_nodes,
        "cpuset": "" if cpuset == "N/A" else cpuset,
        "cgroup_usage_mb": round(usage / 1_048_576, 1),
    }
    numa_text = "\n".join(sections.get("CGROUP_NUMA", []))
    if numa_text.strip() == "N/A":
        result["error"] = "未找到作业 cgroup 信息（可能已结束）"
        return result
    totals: dict[int, int] = {}
    for line in sections.get("CGROUP_NUMA", []):
        if not line.strip().startswith("hierarchical_total"):
            continue
        _, _, total_fields = line.partition("=")
        for token in total_fields.split():
            name, separator, value = token.partition("=")
            if separator and name.startswith("N") and name[1:].isdigit() and value.isdigit():
                totals[int(name[1:])] = int(value)
        break
    if not totals:
        result["error"] = "无法解析 cgroup NUMA 内存数据"
        return result
    result["numa_nodes"] = [
        {
            "node_id": node_id,
            "total_mb": round(pages * 4096 / 1_048_576, 1),
            "cpus": topology.get(node_id, ""),
        }
        for node_id, pages in sorted(totals.items())
    ]
    return result


def _parse_cpu_range(value: str) -> set[int]:
    result: set[int] = set()
    for item in value.split(","):
        item = item.strip()
        if item.isdigit():
            result.add(int(item))
        elif "-" in item:
            start, end = item.split("-", 1)
            if start.isdigit() and end.isdigit() and int(end) >= int(start):
                result.update(range(int(start), int(end) + 1))
    return result


def _parse_process_probe(raw: str, fallback_host: str) -> dict[str, Any]:
    result: dict[str, Any] = {
        "hostname": fallback_host,
        "load_1": 0.0,
        "load_5": 0.0,
        "load_15": 0.0,
        "cpus": 0,
        "mem_total": 0,
        "mem_used": 0,
        "mem_free": 0,
        "mem_available": 0,
        "uptime": "-",
        "online_users": 0,
        "processes": [],
        "ok": True,
    }
    for line in raw.splitlines():
        if not line.startswith("__") or "\t" not in line:
            continue
        marker, *fields = line.split("\t")
        try:
            if marker == "__HOST__":
                result["hostname"] = fields[0]
            elif marker == "__LOAD__":
                loads = fields[0].split()
                result.update(
                    {
                        "load_1": float(loads[0]),
                        "load_5": float(loads[1]),
                        "load_15": float(loads[2]),
                    }
                )
            elif marker == "__CPU__":
                result["cpus"] = int(fields[0])
            elif marker == "__MEM__":
                total, free, available = (int(value) for value in fields[:3])
                result.update(
                    {
                        "mem_total": total,
                        "mem_free": free,
                        "mem_available": available,
                        "mem_used": max(0, total - available),
                    }
                )
            elif marker == "__UPTIME__":
                result["uptime"] = _format_uptime(float(fields[0]))
            elif marker == "__USERS__":
                result["online_users"] = int(fields[0])
            elif marker == "__PROC__" and len(fields) >= 9:
                result["processes"].append(
                    {
                        "pid": int(fields[0]),
                        "ppid": int(fields[1]),
                        "user": fields[2],
                        "cpu_pct": float(fields[3]),
                        "mem_pct": float(fields[4]),
                        "rss_kb": int(fields[5]),
                        "elapsed_seconds": int(fields[6]),
                        "start_ticks": int(fields[7]),
                        "cmd": fields[8],
                        "command": fields[8],
                    }
                )
        except (IndexError, ValueError):
            continue
    return result


def _merge_process_samples(
    samples: list[dict[str, Any]],
    *,
    target: str,
    sort_by: str,
    limit: int,
    detailed_commands: bool,
    exclude_root: bool,
) -> dict[str, Any]:
    sort_key = {
        "cpu_pct": "cpu_pct",
        "rss_kb": "rss_kb",
        "mem_pct": "mem_pct",
        "elapsed": "elapsed_seconds",
        "pid": "pid",
    }.get(sort_by, "cpu_pct")
    limit = 0 if limit == 0 else max(1, min(int(limit), 500))
    processes: list[dict[str, Any]] = []
    root_count = 0
    nodes: list[dict[str, Any]] = []
    for sample in samples:
        host = str(sample.get("hostname", ""))
        raw_processes = list(sample.get("processes", []))
        root_count += sum(item.get("user") == "root" for item in raw_processes)
        for process in raw_processes:
            if exclude_root and process.get("user") == "root":
                continue
            item = dict(process)
            if not detailed_commands:
                item["command"] = str(item.get("cmd", "")).split(" ", 1)[0]
            item["node"] = host
            item["hostname"] = host
            processes.append(item)
        node = {key: value for key, value in sample.items() if key != "processes"}
        node["process_count"] = len(raw_processes)
        nodes.append(node)
    processes.sort(key=lambda item: (item.get(sort_key, 0), item.get("pid", 0)), reverse=True)
    selected = processes if limit == 0 else processes[:limit]
    sampled = [sample for sample in samples if sample.get("ok")]
    divisor = max(1, len(sampled))
    return {
        "hostname": str(samples[0].get("hostname", target)) if len(samples) == 1 else target,
        "monitor_target": target,
        "monitor_target_host": target,
        "load_1": sum(float(sample.get("load_1", 0)) for sample in sampled) / divisor,
        "load_5": sum(float(sample.get("load_5", 0)) for sample in sampled) / divisor,
        "load_15": sum(float(sample.get("load_15", 0)) for sample in sampled) / divisor,
        "cpus": sum(int(sample.get("cpus", 0)) for sample in sampled),
        "mem_total": sum(int(sample.get("mem_total", 0)) for sample in sampled),
        "mem_used": sum(int(sample.get("mem_used", 0)) for sample in sampled),
        "mem_free": sum(int(sample.get("mem_free", 0)) for sample in sampled),
        "mem_available": sum(int(sample.get("mem_available", 0)) for sample in sampled),
        "uptime": str(samples[0].get("uptime", "-")) if len(samples) == 1 else "-",
        "online_users": sum(int(sample.get("online_users", 0)) for sample in sampled),
        "processes": selected,
        "process_count_total": len(processes),
        "process_count_unfiltered": len(processes) + (root_count if exclude_root else 0),
        "root_process_count": root_count,
        "command_detail": detailed_commands,
        "detail_fallback": False,
        "exclude_root": exclude_root,
        "process_sort": sort_by,
        "process_limit": limit,
        "sampled_at": time.time(),
        "cache_age_sec": None,
        "stale": False,
        "refreshing": False,
        "nodes": nodes,
        "node_count": len(samples),
        "sampled_node_count": len(sampled),
    }


def _normalise_monitor_target(value: str) -> str:
    lowered = str(value or "backend").strip().lower()
    if lowered in {"mgmt", "login", "login-node", "login_node"}:
        return "mgmt"
    if lowered in {"backend", "local", "current"}:
        return "backend"
    if lowered in {"compute", "compute-nodes", "nodes", "all-compute"}:
        return "compute"
    if lowered.startswith("node:"):
        return f"node:{validate_node_name(lowered.split(':', 1)[1])}"
    return "backend"


def _format_uptime(seconds: float) -> str:
    total = max(0, int(seconds))
    days, remainder = divmod(total, 86_400)
    hours, remainder = divmod(remainder, 3600)
    minutes, _ = divmod(remainder, 60)
    return f"{days}d {hours:02d}:{minutes:02d}" if days else f"{hours:02d}:{minutes:02d}"
