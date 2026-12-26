"""Minimally migrated v3 Slurm, metric and process collector.

The algorithms originate in the frozen ``legacy_v3/collector.py`` baseline.
Legacy NFS persistence and file-browser code are deliberately excluded.
"""
import asyncio
import bisect
import copy
import logging
import math
import os
import re
import shlex
import signal
import socket
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Dict, List, Optional

from ..shared.job_ids import JOB_ID_RE
from . import legacy_config as config
from .job_log_paths import expand_log_path
from .legacy_config import PROBE_DIR, SSH_OPTIONS, SSH_TIMEOUT

logger = logging.getLogger("slurm_dashboard.cluster_agent.collector")

_SQUEUE_SEPARATOR = "\x1f"
_SQUEUE_FIELDS = (
    "%i", "%j", "%u", "%T", "%P", "%R", "%C", "%D", "%M", "%l",
    "%V", "%S", "%Z", "%o", "%b", "%m", "%A",
)
_NODE_BATCH_TIMEOUT = 1.5
_HISTORY_COMPACT_POINTS = 4096

# ── 持久 SSH 连接池（paramiko） ──────────────────────────────────────
try:
    import paramiko
    HAS_PARAMIKO = True
    # 抑制 paramiko 的 verbose 日志（每次连接都输出 Authentication successful 等）
    logging.getLogger("paramiko").setLevel(logging.WARNING)
except ImportError:
    HAS_PARAMIKO = False
    logger.debug("paramiko not installed, falling back to subprocess SSH")


class SSHPool:
    """SSH 持久连接池：复用到各计算节点的 TCP 连接，避免重复握手和 LDAP 查询"""

    def __init__(self, max_workers: int = 20):
        self._conns: Dict[str, 'paramiko.SSHClient'] = {}
        self._lock = threading.Lock()
        self._executor = ThreadPoolExecutor(max_workers=max_workers)
        # 每节点并发限制：防止多个采集周期同时在同一连接上打开过多通道
        self._node_sems: Dict[str, threading.Semaphore] = {}

    def _get_conn(self, node: str) -> Optional['paramiko.SSHClient']:
        """获取或创建到节点的持久连接"""
        with self._lock:
            client = self._conns.get(node)
            if client:
                transport = client.get_transport()
                if transport and transport.is_active():
                    return client
                # 连接已断开，清理
                try:
                    client.close()
                except Exception:
                    pass
                del self._conns[node]
        # 在锁外创建新连接（避免阻塞其他节点）
        try:
            client = paramiko.SSHClient()
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            client.connect(node, timeout=5, banner_timeout=5, auth_timeout=5)
            transport = client.get_transport()
            if transport is not None:
                try:
                    transport.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                except (AttributeError, OSError):
                    logger.debug("SSH pool: TCP_NODELAY is unavailable for %s", node)
            with self._lock:
                self._conns[node] = client
            return client
        except Exception as e:
            logger.debug(f"SSH pool: connect to {node} failed: {e}")
            return None

    def exec_cmd(
        self,
        node: str,
        cmd: str,
        timeout: int = SSH_TIMEOUT,
        stdin_data: str | None = None,
    ) -> Optional[str]:
        """在节点上执行命令（阻塞调用，应在 executor 中使用）"""
        # 节点级并发限制：每节点最多2个并发命令，防止通道饱和
        with self._lock:
            if node not in self._node_sems:
                self._node_sems[node] = threading.Semaphore(2)
        sem = self._node_sems[node]
        if not sem.acquire(timeout=1.0):
            logger.debug(f"SSH pool: {node} channel busy, skipping")
            return None
        try:
            client = self._get_conn(node)
            if not client:
                return None
            try:
                stdin, stdout, stderr = client.exec_command(cmd, timeout=timeout)
                if stdin_data is not None:
                    stdin.write(stdin_data)
                    stdin.flush()
                    stdin.channel.shutdown_write()
                return stdout.read().decode('utf-8', errors='replace').strip()
            except Exception as e:
                logger.debug(f"SSH pool: exec on {node} failed: {e}")
                # 标记连接为失效
                with self._lock:
                    self._conns.pop(node, None)
                try:
                    client.close()
                except Exception:
                    pass
                return None
        finally:
            sem.release()

    def close_all(self):
        """关闭所有连接"""
        with self._lock:
            for node, client in self._conns.items():
                try:
                    client.close()
                except Exception:
                    pass
            self._conns.clear()
        self._executor.shutdown(wait=False, cancel_futures=True)

    def warm(self, node: str) -> bool:
        """Establish one known-hot connection before the first interactive request."""
        return self._get_conn(node) is not None

    @property
    def active_count(self) -> int:
        with self._lock:
            return sum(1 for c in self._conns.values()
                       if c.get_transport() and c.get_transport().is_active())

@dataclass
class JobInfo:
    job_id: str = ""
    raw_job_id: str = ""
    name: str = ""
    user: str = ""
    state: str = ""
    partition: str = ""
    partitions: List[str] = field(default_factory=list)
    nodes: str = ""
    node_list: List[str] = field(default_factory=list)
    num_cpus: int = 0
    num_nodes: int = 0
    time_used: str = ""
    time_limit: str = ""
    submit_time: str = ""
    start_time: str = ""
    work_dir: str = ""
    command: str = ""
    stdout_path: str = ""
    stderr_path: str = ""
    cpu_percent: float = 0.0
    # cgroup v1 total charge plus optional hierarchical memory.stat breakdown.
    mem_used_gb: float = 0.0
    mem_rss_gb: Optional[float] = None
    mem_file_cache_gb: Optional[float] = None
    mem_limit_gb: float = 0.0
    allocated_tres: str = ""
    gpu_allocated_count: Optional[int] = None
    gpu_util_percent: float = 0.0
    gpu_mem_used_gb: float = 0.0
    # This is the physical capacity of observed devices, not a Slurm limit.
    gpu_mem_total_gb: float = 0.0
    gpu_mem_observed_total_gb: float = 0.0
    gpu_count: int = 0
    sampled_at: float = 0.0
    stale: bool = True
    sample_error: str = ""
    metrics_available: bool = False


@dataclass
class NodeInfo:
    name: str = ""
    state: str = ""
    cpus_total: int = 0
    cpus_alloc: int = 0
    cpus_idle: int = 0
    mem_total_gb: float = 0.0
    mem_used_gb: float = 0.0
    mem_free_gb: float = 0.0
    cpu_percent: float = 0.0
    gpu_util_percent: float = 0.0
    gpu_mem_used_gb: float = 0.0
    gpu_mem_total_gb: float = 0.0
    gpu_count: int = 0
    gpus: List[dict] = field(default_factory=list)
    partitions: str = ""
    jobs: List[str] = field(default_factory=list)
    sampled_at: float = 0.0
    stale: bool = True
    sample_error: str = ""
    metrics_available: bool = False


@dataclass
class PartitionInfo:
    name: str = ""
    state: str = ""
    nodes_total: int = 0
    nodes_idle: int = 0
    nodes_alloc: int = 0
    nodes_down: int = 0
    cpus_total: int = 0
    cpus_alloc: int = 0
    timelimit: str = ""
    node_list: List[str] = field(default_factory=list)


@dataclass
class ClusterSnapshot:
    timestamp: float = 0.0
    nodes: Dict[str, NodeInfo] = field(default_factory=dict)
    jobs: Dict[str, JobInfo] = field(default_factory=dict)
    partitions: Dict[str, PartitionInfo] = field(default_factory=dict)


@dataclass(frozen=True)
class QueryResult:
    state: str
    data: Any
    error: str = ""
    diagnostics: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def ok(cls, data: Any, diagnostics: Optional[Dict[str, Any]] = None):
        return cls("ok", data, diagnostics=diagnostics or {})

    @classmethod
    def empty(cls, data: Any, diagnostics: Optional[Dict[str, Any]] = None):
        return cls("empty", data, diagnostics=diagnostics or {})

    @classmethod
    def failed(
        cls,
        data: Any,
        error: str,
        diagnostics: Optional[Dict[str, Any]] = None,
    ):
        return cls("failed", data, error, diagnostics or {})

    @property
    def succeeded(self) -> bool:
        return self.state in ("ok", "empty")


CommandResult = QueryResult


class DataCollector:
    def __init__(self, *, settings: Optional[dict] = None, runtime_dir: Optional[str] = None):
        self._ssh_pool: SSHPool | None = None
        self._prev_cpu_stats: Dict[str, tuple] = {}
        self._prev_job_cpu: Dict[str, tuple] = {}
        self._node_history: Dict[str, List[dict]] = {}
        self._job_history: Dict[str, List[dict]] = {}
        self._node_history_times: Dict[str, List[float]] = {}
        self._job_history_times: Dict[str, List[float]] = {}
        self._next_history_trim_at = 0.0
        self._lock = asyncio.Lock()
        self._last_snapshot: Optional[ClusterSnapshot] = None
        self._paused = False
        self._collect_count = 0
        self._last_save_time = 0.0
        # 节点数据缓存：慢节点超时后沿用上次成功采集的数据
        self._last_node_data: Dict[str, dict] = {}
        self._node_probe_tasks: Dict[str, asyncio.Task] = {}
        self._node_probe_errors: Dict[str, str] = {}
        self._consumed_node_samples: Dict[str, float] = {}
        # 计算后的 metrics 缓存（CPU%/内存等），供 cached 节点直接使用
        self._last_node_metrics: Dict[str, dict] = {}
        self._last_job_metrics: Dict[str, dict] = {}
        # 最近结束的任务跟踪：{job_id: (JobInfo, end_timestamp)}
        self._recently_finished: Dict[str, tuple] = {}
        # 归档任务（持久化跟踪指定用户的所有历史任务）：{job_id: (JobInfo, end_timestamp)}
        self._archived_jobs: Dict[str, tuple] = {}
        # 实时 stdout/stderr 采集缓存：{job_id: {"stdout": str, "stderr": str, "ts": float}}
        self._job_log_cache: Dict[str, dict] = {}
        # 任务日志文件路径缓存（避免重复 scontrol 查询）：{job_id: {"stdout": path, "stderr": path}}
        self._job_log_paths: Dict[str, dict] = {}
        # SSH退化检测：连续全缓存周期计数
        self._consecutive_all_cached: int = 0
        # 登录节点信息短时缓存，避免频繁全量扫描 /proc 与 ps
        self._login_node_info_cache: Dict[str, Any] = {}
        self._login_node_info_cache_ts: float = 0.0
        self._login_node_info_cache_key: tuple = ()
        self._login_node_snapshot_cache: Dict[tuple, Dict[str, Any]] = {}
        self._login_node_snapshot_cache_ts: Dict[tuple, float] = {}
        self._login_node_refresh_futures: Dict[tuple, Any] = {}
        self._login_node_force_locks: Dict[str, asyncio.Lock] = {}
        self._login_node_cmdline_cache: Dict[tuple[str, int, int], tuple[str, float]] = {}
        self._login_node_probe_script = self._login_node_probe_script_content()
        self._LOGIN_NODE_CACHE_TTL = 10.0
        self._LOGIN_NODE_STALE_TTL = 180.0
        self._LOGIN_NODE_INITIAL_WAIT = 8.0
        self._LOGIN_NODE_FORCE_WAIT = 15.0
        self._LOGIN_NODE_CMDLINE_TTL = 600.0
        self._LOGIN_NODE_PROBE_STALE_TTL = 30.0
        # IO 线程池：用于不阻塞事件循环的文件系统操作
        self._io_executor: ThreadPoolExecutor | None = None
        # 用户设置缓存：事件循环只读内存，磁盘刷新在线程池中执行，避免 NFS 卡住全站
        self._user_settings_cache: dict = dict(config.DEFAULT_USER_SETTINGS)
        if settings:
            self._user_settings_cache.update(settings)
        # 单飞任务句柄：避免周期任务堆叠造成抖动
        self._task_collect_logs = None
        self._task_reconcile_archived = None
        self._archive_reconcile_started = False
        self._task_fetch_finished_paths = None
        self._slurm_query_status: Dict[str, dict] = {}
        self._runtime_dir = runtime_dir or "/var/tmp/slurm-dashboard-agent-runtime"

    @property
    def paused(self):
        return self._paused

    def set_paused(self, val: bool):
        self._paused = val

    def start(self) -> None:
        if self._io_executor is None:
            self._io_executor = ThreadPoolExecutor(max_workers=4)
        if HAS_PARAMIKO and self._ssh_pool is None:
            self._ssh_pool = SSHPool()
            login_host = getattr(config, "LOGIN_NODE_HOST", "mgmt") or "mgmt"
            self._ssh_pool.warm(login_host)

    @property
    def _executor(self) -> ThreadPoolExecutor:
        if self._io_executor is None:
            raise RuntimeError("legacy collector is not started")
        return self._io_executor

    def close(self) -> None:
        for task in getattr(self, "_node_probe_tasks", {}).values():
            task.cancel()
        if self._ssh_pool is not None:
            self._ssh_pool.close_all()
            self._ssh_pool = None
        if self._io_executor is not None:
            self._io_executor.shutdown(wait=False, cancel_futures=True)
            self._io_executor = None

    def _load_user_settings_cached(self) -> dict:
        """Return the Windows-supplied settings held only in Agent memory."""
        return dict(self._user_settings_cache)

    def update_user_settings_cache(self, settings: dict):
        merged = dict(config.DEFAULT_USER_SETTINGS)
        if settings:
            merged.update(settings)
        self._user_settings_cache = merged

    def _start_singleflight_task(self, attr_name: str, coro, task_name: str):
        """Start task only if previous one completed."""
        running = getattr(self, attr_name, None)
        if running and not running.done():
            logger.debug(f"Skip {task_name}: previous task still running")
            close = getattr(coro, "close", None)
            if close:
                close()
            return None
        task = asyncio.create_task(coro)
        setattr(self, attr_name, task)

        def _clear(_):
            if getattr(self, attr_name, None) is task:
                setattr(self, attr_name, None)
        task.add_done_callback(_clear)
        return task

    async def _run_cmd_result(self, cmd: str, timeout: int = 10) -> CommandResult:
        proc = None
        try:
            proc = await asyncio.create_subprocess_shell(
                cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
            )
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
            text = stdout.decode("utf-8", errors="replace").strip()
            if proc.returncode == 0:
                return CommandResult.ok(text) if text else CommandResult.empty("")
            error = stderr.decode("utf-8", errors="replace").strip()
            message = error or f"command exited with status {proc.returncode}"
            logger.debug(f"Command failed: {cmd[:80]}... rc={proc.returncode}")
            return CommandResult.failed("", message)
        except asyncio.CancelledError:
            if proc is not None and proc.returncode is None:
                proc.kill()
                await proc.wait()
            raise
        except asyncio.TimeoutError:
            logger.warning(f"Command timeout: {cmd[:80]}...")
            try:
                if proc is not None:
                    proc.kill()
                    await proc.wait()
            except Exception:
                pass
            return CommandResult.failed("", f"command timed out after {timeout}s")
        except Exception as e:
            logger.error(f"Command error: {e}")
            return CommandResult.failed("", str(e))

    async def _run_cmd(self, cmd: str, timeout: int = 10) -> Optional[str]:
        result = await self._run_cmd_result(cmd, timeout=timeout)
        return result.data if result.succeeded else None

    async def _ssh_cmd(
        self,
        node: str,
        remote_cmd: str,
        stdin_data: str | None = None,
    ) -> Optional[str]:
        # Bypass user ssh config for non-interactive probes; bad local config should
        # not disable the dashboard's subprocess fallback path.
        ssh_args = ["ssh", "-F", "/dev/null"] + list(SSH_OPTIONS) + [node, remote_cmd]
        proc = None
        try:
            proc = await asyncio.create_subprocess_exec(
                *ssh_args,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(
                    stdin_data.encode("utf-8") if stdin_data is not None else None
                ),
                timeout=SSH_TIMEOUT,
            )
            if proc.returncode == 0:
                return stdout.decode("utf-8", errors="replace").strip()
            else:
                logger.debug(f"SSH to {node} failed: rc={proc.returncode}")
                return None
        except asyncio.CancelledError:
            if proc is not None and proc.returncode is None:
                proc.kill()
                await proc.wait()
            raise
        except asyncio.TimeoutError:
            logger.warning(f"SSH to {node} timeout")
            try:
                if proc is not None:
                    proc.kill()
                    await proc.wait()
            except Exception:
                pass
            return None
        except Exception as e:
            logger.error(f"SSH to {node} error: {e}")
            return None

    async def _get_slurm_nodes(self) -> QueryResult:
        command = await self._run_cmd_result(
            "sinfo -a -N -h -o '%N|%T|%C|%m|%e|%P' 2>/dev/null"
        )
        nodes = {}
        if not command.succeeded:
            return QueryResult.failed(nodes, command.error)
        if command.state == "empty":
            return QueryResult.empty(nodes)
        out = command.data
        for line in out.strip().split("\n"):
            parts = line.strip().split("|")
            if len(parts) != 6:
                return QueryResult.failed({}, "sinfo returned a malformed node row")
            name = parts[0].strip()
            state = parts[1].strip()
            cpus = parts[2].strip()
            mem_total = parts[3].strip()
            mem_free = parts[4].strip()
            partition = parts[5].strip()
            try:
                cpu_parts = cpus.split("/")
                cpus_alloc = int(cpu_parts[0])
                cpus_idle = int(cpu_parts[1])
                cpus_total = int(cpu_parts[3])
            except (ValueError, IndexError):
                return QueryResult.failed({}, "sinfo returned invalid node CPU fields")
            try:
                mt = float(mem_total) / 1024.0
                mf = float(mem_free) / 1024.0
            except ValueError:
                return QueryResult.failed({}, "sinfo returned invalid node memory fields")
            if not all((name, state, partition)):
                return QueryResult.failed({}, "sinfo returned missing node fields")
            if name in nodes:
                nodes[name].partitions += "," + partition
            else:
                nodes[name] = NodeInfo(
                    name=name, state=state,
                    cpus_total=cpus_total, cpus_alloc=cpus_alloc, cpus_idle=cpus_idle,
                    mem_total_gb=round(mt, 2), mem_used_gb=round(mt - mf, 2), mem_free_gb=round(mf, 2),
                    partitions=partition
                )
        if not nodes:
            return QueryResult.failed({}, "sinfo returned no parseable node rows")
        return QueryResult.ok(nodes)

    async def _get_slurm_jobs(self) -> QueryResult:
        # Use an ASCII unit separator so a pipe in a command/job name cannot
        # shift every field after it. Keep a pipe fallback for old fixtures.
        fmt = _SQUEUE_SEPARATOR.join(_SQUEUE_FIELDS)
        command = await self._run_cmd_result(f"squeue -a -h -o '{fmt}' 2>/dev/null")
        jobs = {}
        if not command.succeeded:
            return QueryResult.failed(jobs, command.error)
        if command.state == "empty":
            return QueryResult.empty(jobs, {"rows_seen": 0, "rows_skipped": 0})
        out = command.data
        delimiter = _SQUEUE_SEPARATOR if _SQUEUE_SEPARATOR in out else "|"
        rows_seen = 0
        rows_skipped = 0
        warnings: List[str] = []
        for line_number, line in enumerate(out.splitlines(), start=1):
            if not line.strip():
                continue
            rows_seen += 1
            # The unit-separator format includes the raw numeric JobID. The pipe fallback is
            # only for the historical 14-field fixture/probe format; keep
            # the command as its final field when it contains a pipe.
            maxsplit = len(_SQUEUE_FIELDS) - 1 if delimiter == _SQUEUE_SEPARATOR else 13
            parts = line.strip().split(delimiter, maxsplit)
            if len(parts) < 14:
                rows_skipped += 1
                warnings.append(f"line {line_number}: expected at least 14 fields")
                continue
            jid = parts[0].strip()
            if not JOB_ID_RE.fullmatch(jid):
                rows_skipped += 1
                warnings.append(f"line {line_number}: unsupported job ID {jid[:120]!r}")
                continue
            if not all(parts[index].strip() for index in (1, 2, 3, 4)):
                rows_skipped += 1
                warnings.append(f"line {line_number}: job {jid}: missing required field")
                continue
            partition = parts[4].strip()
            nodes = parts[5].strip()
            allocated_tres = parts[14].strip() if len(parts) > 14 else ""
            mem_limit_gb = self._parse_slurm_memory_gb(
                parts[15].strip() if len(parts) > 15 else ""
            )
            jobs[jid] = JobInfo(
                job_id=jid, name=parts[1].strip(), user=parts[2].strip(),
                raw_job_id=parts[16].strip() if len(parts) > 16 else "",
                state=parts[3].strip(), partition=partition,
                partitions=self._split_partition_list(partition),
                nodes=nodes, node_list=self._expand_nodelist(nodes),
                num_cpus=int(parts[6]) if parts[6].strip().isdigit() else 0,
                num_nodes=int(parts[7]) if parts[7].strip().isdigit() else 0,
                time_used=parts[8].strip(), time_limit=parts[9].strip(),
                submit_time=parts[10].strip(), start_time=parts[11].strip(),
                work_dir=parts[12].strip(), command=parts[13].strip(),
                mem_limit_gb=mem_limit_gb or 0.0,
                allocated_tres=allocated_tres,
                gpu_allocated_count=self._parse_gpu_tres_count(allocated_tres),
                # stdout_path/stderr_path 通过 scontrol 获取，不从 squeue 解析
            )
        if not jobs:
            if rows_seen == 0:
                return QueryResult.empty(
                    jobs,
                    {"rows_seen": 0, "rows_skipped": 0, "delimiter": delimiter},
                )
            return QueryResult.failed(
                jobs,
                "squeue returned no parseable job rows",
                {
                    "rows_seen": rows_seen,
                    "rows_skipped": rows_skipped,
                    "parse_warnings": warnings[:8],
                    "delimiter": delimiter,
                },
            )
        diagnostics = {
            "rows_seen": rows_seen,
            "rows_skipped": rows_skipped,
            "parse_warnings": warnings[:8],
            "delimiter": delimiter,
        }
        if rows_skipped:
            logger.warning(
                "squeue skipped %d malformed rows while retaining %d jobs",
                rows_skipped,
                len(jobs),
            )
        return QueryResult.ok(jobs, diagnostics)

    @staticmethod
    def _split_partition_list(partitions: str) -> List[str]:
        return [part.strip() for part in str(partitions or "").split(",") if part.strip()]

    @staticmethod
    def _parse_slurm_memory_gb(value: str) -> Optional[float]:
        raw = str(value or "").strip().upper()
        if not raw or raw in {"0", "N/A", "UNLIMITED", "INFINITE"}:
            return None
        match = re.fullmatch(r"(\d+(?:\.\d+)?)([KMGT]?)", raw)
        if not match:
            return None
        amount = float(match.group(1))
        unit_bytes = {
            "": 1024**2,
            "K": 1024,
            "M": 1024**2,
            "G": 1024**3,
            "T": 1024**4,
        }
        return round(amount * unit_bytes[match.group(2)] / 1024**3, 3)

    @staticmethod
    def _parse_gpu_tres_count(tres: str) -> int:
        total = 0
        for raw_token in re.split(r"[,\s]+", str(tres or "")):
            token = raw_token.split("(", 1)[0]
            match = re.search(
                r"(?:^|gres/)gpu(?::[^,:=]+)?:(\d+)$|(?:^|gres/)gpu=(\d+)$",
                token,
            )
            if match:
                total += int(match.group(1) or match.group(2))
        return total

    async def _get_partitions(self) -> QueryResult:
        command = await self._run_cmd_result(
            "sinfo -a -h -o '%P|%a|%D|%F|%C|%l|%N' 2>/dev/null"
        )
        partitions = {}
        if not command.succeeded:
            return QueryResult.failed(partitions, command.error)
        if command.state == "empty":
            return QueryResult.empty(partitions)
        out = command.data
        for line in out.strip().split("\n"):
            parts = line.strip().split("|")
            if len(parts) != 7:
                return QueryResult.failed({}, "sinfo returned a malformed partition row")
            name = parts[0].strip().rstrip("*")
            try:
                node_states = parts[3].split("/")
                n_alloc = int(node_states[0])
                n_idle = int(node_states[1])
                n_other = int(node_states[2])
                n_total = int(node_states[3])
            except (ValueError, IndexError):
                return QueryResult.failed({}, "sinfo returned invalid partition node fields")
            try:
                cpu_states = parts[4].split("/")
                c_alloc = int(cpu_states[0])
                c_total = int(cpu_states[3])
            except (ValueError, IndexError):
                return QueryResult.failed({}, "sinfo returned invalid partition CPU fields")
            if not all((name, parts[1].strip(), parts[5].strip())):
                return QueryResult.failed({}, "sinfo returned missing partition fields")
            node_list_str = parts[6].strip()
            node_list = self._expand_nodelist(node_list_str) if node_list_str else []
            partitions[name] = PartitionInfo(
                name=name, state=parts[1].strip(),
                nodes_total=n_total, nodes_idle=n_idle,
                nodes_alloc=n_alloc, nodes_down=n_other,
                cpus_total=c_total, cpus_alloc=c_alloc,
                timelimit=parts[5].strip(),
                node_list=node_list
            )
        if not partitions:
            return QueryResult.failed({}, "sinfo returned no parseable partition rows")
        return QueryResult.ok(partitions)

    def _get_node_process_limit(self) -> int:
        settings = self._load_user_settings_cached()
        try:
            proc_limit = int(settings.get(
                "nodeProcessLimit",
                config.DEFAULT_NODE_PROCESS_LIMIT,
            ))
        except (TypeError, ValueError):
            proc_limit = config.DEFAULT_NODE_PROCESS_LIMIT
        proc_limit = max(
            config.MIN_NODE_PROCESS_LIMIT,
            min(config.MAX_NODE_PROCESS_LIMIT, proc_limit),
        )
        return proc_limit

    @staticmethod
    def _parse_job_cgroup_line(line: str) -> Optional[tuple[str, dict]]:
        """Parse the additive JOB probe format while accepting legacy rows."""
        line = line.strip()
        if not line.startswith("JOB:"):
            return None
        parts = line.split(":")
        if len(parts) < 4:
            return None
        try:
            metrics = {
                "cpu_ns": int(parts[2]),
                "mem_bytes": int(parts[3]),
            }
        except ValueError:
            return None
        for metric_name, index in (("rss_bytes", 4), ("file_cache_bytes", 5)):
            if len(parts) <= index:
                continue
            try:
                value = int(parts[index])
            except ValueError:
                continue
            if value >= 0:
                metrics[metric_name] = value
        return parts[1], metrics

    @staticmethod
    def _accumulate_job_cgroup_memory(accum: dict, sample: dict) -> None:
        mem_bytes = sample.get("mem_bytes", -1)
        if mem_bytes >= 0:
            accum["mem_bytes"] += mem_bytes
        for sample_key, total_key, complete_key in (
            ("rss_bytes", "rss_bytes", "rss_complete"),
            ("file_cache_bytes", "file_cache_bytes", "file_cache_complete"),
        ):
            value = sample.get(sample_key)
            if value is None or value < 0:
                accum[complete_key] = False
            else:
                accum[total_key] += value

    async def _get_node_realtime(self, node_name: str) -> Optional[dict]:
        remote_cmd, script = self._node_probe_invocation()
        out = await self._ssh_cmd(
            node_name,
            remote_cmd,
            stdin_data=script,
        )
        if not out:
            return None
        sections = out.split("===SEP===")
        if len(sections) < 3:
            return None
        result = {"cpu_stat": sections[0].strip(), "meminfo": sections[1].strip(), "job_cgroups": {}}
        remote_mono_ns = self._parse_remote_mono_ns(sections[2])
        if remote_mono_ns is not None:
            result["_sampled_mono_ns"] = remote_mono_ns
        for line in sections[2].strip().split("\n"):
            parsed = self._parse_job_cgroup_line(line)
            if parsed is not None:
                jid, metrics = parsed
                result["job_cgroups"][jid] = metrics
        if len(sections) >= 4:
            gpu_metrics = self._parse_gpu_section(sections[3])
            if gpu_metrics:
                result["gpu"] = gpu_metrics
        result.update({"_sampled_at": time.time(), "_cached": False, "_sample_error": ""})
        return result

    @staticmethod
    def _parse_remote_mono_ns(text: str) -> Optional[int]:
        for line in text.splitlines():
            if line.startswith("MONO_NS:"):
                value = line.split(":", 1)[1].strip()
                try:
                    parsed = int(value)
                except ValueError:
                    return None
                return parsed if parsed > 0 else None
        return None

    def _parse_proc_stat(self, stat_line: str) -> Optional[tuple]:
        parts = stat_line.split()
        if len(parts) < 8 or parts[0] != "cpu":
            return None
        try:
            values = [int(x) for x in parts[1:8]]
            idle = values[3] + values[4]
            total = sum(values)
            return (idle, total)
        except ValueError:
            return None

    def _parse_meminfo(self, meminfo_text: str) -> dict:
        result = {}
        for line in meminfo_text.split("\n"):
            parts = line.split()
            if len(parts) >= 2:
                key = parts[0].rstrip(":")
                try:
                    result[key] = int(parts[1])
                except ValueError:
                    pass
        return result

    def _compute_node_cpu_pct(self, node_name: str, stat_line: str) -> float:
        current = self._parse_proc_stat(stat_line)
        if not current:
            logger.warning(f"CPU: {node_name} stat parse failed: '{stat_line[:80]}'")
            return -1.0  # 返回 -1 表示解析失败（区别于计算出的 0%）
        prev = self._prev_cpu_stats.get(node_name)
        self._prev_cpu_stats[node_name] = current
        if not prev:
            return -1.0  # 首次无 prev，返回 -1
        idle_diff = current[0] - prev[0]
        total_diff = current[1] - prev[1]
        if total_diff <= 0:
            logger.warning(f"CPU: {node_name} total_diff={total_diff} idle_diff={idle_diff} "
                           f"cur={current} prev={prev}")
            return -1.0
        pct = round((1.0 - idle_diff / total_diff) * 100.0, 2)
        if pct < 0:
            logger.warning(f"CPU: {node_name} negative pct={pct}, clamping to 0")
            return 0.0
        return pct

    def _compute_job_cpu_pct(
        self, job_id: str, cpu_ns: int, node_cpus: int, sampled_at: Optional[float] = None,
        sampled_mono_ns: Optional[int] = None,
    ) -> float:
        if sampled_mono_ns is not None and sampled_mono_ns > 0:
            now = int(sampled_mono_ns)
            domain = "remote_mono_ns"
        else:
            now = time.time() if sampled_at is None else sampled_at
            domain = "wall_seconds"
        prev = self._prev_job_cpu.get(job_id)
        if prev and len(prev) >= 3 and prev[2] != domain:
            self._prev_job_cpu[job_id] = (cpu_ns, now, domain)
            return -1.0
        if prev and now <= prev[1]:
            # Ignore duplicates and out-of-order delivery. A remote clock and
            # counter moving backwards together is the one recoverable reboot
            # signal; re-anchor only for that case.
            counter_reset = cpu_ns < prev[0]
            remote_reboot = domain == "remote_mono_ns" and now < prev[1] and counter_reset
            if remote_reboot:
                self._prev_job_cpu[job_id] = (cpu_ns, now, domain)
            return -1.0
        self._prev_job_cpu[job_id] = (cpu_ns, now, domain)
        if not prev or node_cpus <= 0:
            return -1.0  # 首次无 prev
        dt = now - prev[1]
        dt_ns = dt if domain == "remote_mono_ns" else dt * 1e9
        if dt_ns < 0.5e9:
            return -1.0  # 间隔太短
        dns = cpu_ns - prev[0]
        if dns < 0:
            return -1.0
        pct = (dns / dt_ns) * 100.0
        return round(min(pct, node_cpus * 100.0), 2)

    def history_points(self, snapshot: ClusterSnapshot) -> dict:
        """Build the exact v3 history delta without mutating live history."""
        ts = snapshot.timestamp
        node_points = {}
        job_points = {}
        for name, node in snapshot.nodes.items():
            if node.stale or not node.metrics_available:
                continue
            point = {
                "t": node.sampled_at or ts, "cpu": node.cpu_percent,
                "mem_used": node.mem_used_gb, "mem_total": node.mem_total_gb
            }
            if node.gpu_count > 0 or node.gpu_mem_total_gb > 0:
                point.update({
                    "gpu": node.gpu_util_percent,
                    "gpu_mem_used": node.gpu_mem_used_gb,
                    "gpu_mem_total": node.gpu_mem_total_gb,
                    "gpu_count": node.gpu_count,
                    "gpu_mem_unit": "GiB",
                })
            node_points[name] = point
        for jid, job in snapshot.jobs.items():
            if job.state != "RUNNING" or job.stale or not job.metrics_available:
                continue
            point = {
                "t": job.sampled_at or ts, "cpu": job.cpu_percent, "mem": job.mem_used_gb,
                "num_cpus": job.num_cpus
            }
            if job.mem_rss_gb is not None:
                point["mem_rss"] = job.mem_rss_gb
            if job.mem_file_cache_gb is not None:
                point["mem_file_cache"] = job.mem_file_cache_gb
            if job.gpu_count > 0 or job.gpu_mem_total_gb > 0 or job.gpu_mem_used_gb > 0:
                point.update({
                    "gpu": job.gpu_util_percent,
                    "gpu_mem": job.gpu_mem_used_gb,
                    "gpu_mem_total": job.gpu_mem_total_gb,
                    "gpu_count": job.gpu_count,
                    "gpu_mem_unit": "GiB",
                })
            job_points[jid] = point
        return {"nodes": node_points, "jobs": job_points}

    def _update_history(self, snapshot: ClusterSnapshot):
        if not hasattr(self, "_node_history_times"):
            self._node_history_times = {}
        if not hasattr(self, "_job_history_times"):
            self._job_history_times = {}
        delta = self.history_points(snapshot)
        for name, point in delta["nodes"].items():
            if name not in self._node_history:
                self._node_history[name] = []
                self._node_history_times[name] = []
            self._node_history[name].append(point)
            self._node_history_times.setdefault(name, []).append(point["t"])
        for jid, point in delta["jobs"].items():
            if jid not in self._job_history:
                self._job_history[jid] = []
                self._job_history_times[jid] = []
            self._job_history[jid].append(point)
            self._job_history_times.setdefault(jid, []).append(point["t"])
        self._trim_live_history(snapshot.timestamp)

    def _trim_live_history(self, timestamp: float) -> None:
        """Keep only the browser-visible hot tail; Windows stores full history."""
        next_trim = float(getattr(self, "_next_history_trim_at", 0.0) or 0.0)
        if timestamp < next_trim:
            return
        self._next_history_trim_at = timestamp + 60.0
        settings = getattr(self, "_user_settings_cache", config.DEFAULT_USER_SETTINGS)
        try:
            retention_minutes = int(settings.get("historyDurationMin", 60))
        except (AttributeError, TypeError, ValueError):
            retention_minutes = 60
        retention_minutes = max(1, min(1440, retention_minutes))
        cutoff = timestamp - retention_minutes * 60
        self._trim_history_mapping(self._node_history, self._node_history_times, cutoff)
        self._trim_history_mapping(self._job_history, self._job_history_times, cutoff)
        archived_jobs = getattr(self, "_archived_jobs", {})
        for job_id, (_job, end_timestamp) in tuple(archived_jobs.items()):
            if end_timestamp > 0 and end_timestamp < cutoff:
                archived_jobs.pop(job_id, None)

    @staticmethod
    def _trim_history_mapping(
        histories: Dict[str, List[dict]],
        timestamps: Dict[str, List[float]],
        cutoff: float,
    ) -> None:
        for key in tuple(histories):
            series_times = timestamps.get(key, [])
            trim_at = bisect.bisect_left(series_times, cutoff)
            if trim_at >= len(histories[key]):
                histories.pop(key, None)
                timestamps.pop(key, None)
            elif trim_at >= _HISTORY_COMPACT_POINTS:
                del histories[key][:trim_at]
                del series_times[:trim_at]











    @staticmethod
    def _node_collect_script_content() -> str:
        source_path = PROBE_DIR / "_node_collect.sh"
        try:
            with open(source_path, "r", encoding="utf-8") as stream:
                return stream.read()
        except OSError:
            logger.error("Node probe source is missing: %s", source_path)
            return "#!/bin/bash\nexit 1\n"


        # 注：残留 RUNNING 状态的修正在第一次采集时异步执行（_reconcile_stale_running_archived）
        # 这样可以对比当前真正运行中的任务，避免误修正



    def get_archived_jobs_list(self) -> list:
        """返回归档任务列表（用于前端历史任务栏目）"""
        active_states = {"PENDING", "CONFIGURING", "RUNNING", "COMPLETING"}
        result = []
        # 包含归档任务（已结束的）
        for jid, (ji, end_t) in self._archived_jobs.items():
            d = self._job_to_dict(ji)
            d["end_time"] = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(end_t)) if end_t > 0 else ""
            d["end_timestamp"] = end_t
            result.append(d)
        # 包含当前正在运行且被追踪的用户的任务
        if self._last_snapshot:
            try:
                _us = self._load_user_settings_cached()
                default_users = config.DEFAULT_USER_SETTINGS.get("historyTrackUsers", "")
                track_users = set(u.strip() for u in _us.get("historyTrackUsers", default_users).split(",") if u.strip())
            except Exception:
                default_users = config.DEFAULT_USER_SETTINGS.get("historyTrackUsers", "")
                track_users = set(u.strip() for u in default_users.split(",") if u.strip())
            for jid, ji in self._last_snapshot.jobs.items():
                if ji.user in track_users and ji.state in active_states and jid not in self._archived_jobs:
                    d = self._job_to_dict(ji)
                    d["end_time"] = ""  # 仍在运行
                    d["end_timestamp"] = 0
                    result.append(d)

        def _history_sort_key(item: dict) -> tuple:
            try:
                jid_num = int(str(item.get("job_id", "0")).split("_", 1)[0])
            except (TypeError, ValueError):
                jid_num = 0
            active_rank = 1 if item.get("state") in active_states else 0
            return (active_rank, float(item.get("end_timestamp", 0) or 0), jid_num)

        result.sort(key=_history_sort_key, reverse=True)
        return result


    async def _get_all_nodes_realtime_batch(self, node_names: list) -> Dict[str, dict]:
        """单子进程批量并行 SSH 查询所有节点（利用 ControlMaster 连接复用，比 asyncio 多进程快 ~10 倍）"""
        if not node_names:
            return {}
        script_path = self._ensure_collect_script()
        # 构建 bash 并行 SSH 命令（每个节点 SSH 在后台运行，sed 添加节点前缀）
        ssh_parts = []
        remote_cmd, _script = self._node_probe_invocation()
        for node in sorted(node_names):
            ssh_parts.append(
                f'ssh -F /dev/null -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes '
                f'{node} "{remote_cmd}" '
                f'< {shlex.quote(script_path)} 2>/dev/null | sed "s/^/{node}: /" &'
            )
        bash_cmd = "\n".join(ssh_parts) + "\nwait"
        t0 = time.time()
        try:
            proc = await asyncio.create_subprocess_shell(
                f'bash -c \'{bash_cmd}\'',
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
            )
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=SSH_TIMEOUT + 5)
            out = stdout.decode("utf-8", errors="replace").strip()
        except asyncio.TimeoutError:
            logger.warning("batch SSH query timeout")
            return {}
        except Exception as e:
            logger.warning(f"batch SSH error: {e}")
            return {}
        elapsed = time.time() - t0
        if not out:
            logger.info(f"batch SSH returned empty output ({elapsed:.2f}s)")
            return {}
        # 按节点名分组输出（格式: "node_name: line_content"）
        node_lines: Dict[str, list] = {}
        for line in out.split("\n"):
            if ": " not in line:
                continue
            node, content = line.split(": ", 1)
            node = node.strip()
            if node not in node_lines:
                node_lines[node] = []
            node_lines[node].append(content)
        # 解析每个节点的数据
        results = {}
        for node_name, lines in node_lines.items():
            raw = "\n".join(lines)
            sections = raw.split("===SEP===")
            if len(sections) < 3:
                continue
            result = {"cpu_stat": sections[0].strip(), "meminfo": sections[1].strip(), "job_cgroups": {}}
            remote_mono_ns = self._parse_remote_mono_ns(sections[2])
            if remote_mono_ns is not None:
                result["_sampled_mono_ns"] = remote_mono_ns
            for jline in sections[2].strip().split("\n"):
                parsed = self._parse_job_cgroup_line(jline)
                if parsed is not None:
                    jid, metrics = parsed
                    result["job_cgroups"][jid] = metrics
            if len(sections) >= 4:
                gpu_metrics = self._parse_gpu_section(sections[3])
                if gpu_metrics:
                    result["gpu"] = gpu_metrics
            results[node_name] = result
        logger.info(f"batch SSH: {len(results)}/{len(node_names)} nodes in {elapsed:.2f}s")
        return results

    def _ensure_collect_script(self) -> str:
        """Return the immutable node-local probe bundled with the Agent."""
        script_path = PROBE_DIR / "_node_collect.sh"
        if not script_path.is_file():
            raise RuntimeError(f"missing bundled probe: {script_path}")
        return str(script_path)

    def _node_probe_invocation(self) -> tuple[str, str]:
        """Return one path-independent remote command and its stdin payload."""
        gpu_flag = (
            "1"
            if self._load_user_settings_cached().get("gpuMonitorEnabled", True)
            else "0"
        )
        return (
            f"DASHBOARD_GPU_MONITOR={gpu_flag} bash -s",
            self._node_collect_script_content(),
        )

    def _parse_realtime_output(self, out: str) -> Optional[dict]:
        """解析节点采集脚本输出为结构化数据"""
        sections = out.split("===SEP===")
        if len(sections) < 3:
            return None
        result = {"cpu_stat": sections[0].strip(), "meminfo": sections[1].strip(), "job_cgroups": {}}
        remote_mono_ns = self._parse_remote_mono_ns(sections[2])
        if remote_mono_ns is not None:
            result["_sampled_mono_ns"] = remote_mono_ns
        for line in sections[2].strip().split("\n"):
            parsed = self._parse_job_cgroup_line(line)
            if parsed is not None:
                jid, metrics = parsed
                result["job_cgroups"][jid] = metrics
        if len(sections) >= 4:
            gpu_metrics = self._parse_gpu_section(sections[3])
            if gpu_metrics:
                result["gpu"] = gpu_metrics
        result.update({"_sampled_at": time.time(), "_cached": False, "_sample_error": ""})
        return result

    def _parse_gpu_section(self, text: str) -> Optional[dict]:
        """Parse optional nvidia-smi output and map GPU PIDs back to Slurm job IDs."""
        gpus = []
        proc_rows = []
        pid_to_jid = {}
        if not text:
            return None
        for raw in text.splitlines():
            line = raw.strip()
            if not line:
                continue
            if line.startswith("GPU:"):
                parts = [p.strip() for p in line[4:].split(",")]
                if len(parts) < 6:
                    continue
                try:
                    idx = int(parts[0])
                    util = float(parts[3])
                except ValueError:
                    continue
                if not parts[2]:
                    continue
                util = min(100.0, max(0.0, util)) if math.isfinite(util) else 0.0
                try:
                    mem_used_mb = float(parts[4])
                except ValueError:
                    mem_used_mb = 0.0
                try:
                    mem_total_mb = float(parts[5])
                except ValueError:
                    mem_total_mb = 0.0
                if not math.isfinite(mem_used_mb) or mem_used_mb < 0:
                    mem_used_mb = 0.0
                if not math.isfinite(mem_total_mb) or mem_total_mb < 0:
                    mem_total_mb = 0.0
                if mem_total_mb > 0:
                    mem_used_mb = min(mem_used_mb, mem_total_mb)
                gpus.append({
                    "index": idx,
                    "name": parts[1],
                    "uuid": parts[2],
                    "util_percent": util,
                    "mem_used_gb": round(mem_used_mb / 1024.0, 3),
                    "mem_total_gb": round(mem_total_mb / 1024.0, 3),
                    "memory_unit": "GiB",
                })
            elif line.startswith("GPUPROC:"):
                parts = [p.strip() for p in line[8:].split(",")]
                if len(parts) < 3:
                    continue
                try:
                    pid = int(parts[0])
                    mem_mb = float(parts[2])
                except ValueError:
                    continue
                if not math.isfinite(mem_mb) or mem_mb < 0:
                    continue
                proc_rows.append({
                    "pid": pid,
                    "uuid": parts[1],
                    "mem_gb": round(mem_mb / 1024.0, 3),
                })
            elif line.startswith("GPUTASK:") or line.startswith("TASK:"):
                parts = line.split(":")
                if len(parts) >= 3:
                    try:
                        pid_to_jid[int(parts[2])] = parts[1]
                    except ValueError:
                        pass
        if not gpus:
            return None

        uuid_to_gpu = {g["uuid"]: g for g in gpus}
        job_mem_by_gpu: Dict[str, Dict[str, float]] = {}
        total_proc_mem_by_gpu: Dict[str, float] = {}
        for proc in proc_rows:
            uuid = proc["uuid"]
            mem = proc["mem_gb"]
            total_proc_mem_by_gpu[uuid] = total_proc_mem_by_gpu.get(uuid, 0.0) + mem
            jid = pid_to_jid.get(proc["pid"])
            if not jid:
                continue
            if jid not in job_mem_by_gpu:
                job_mem_by_gpu[jid] = {}
            job_mem_by_gpu[jid][uuid] = job_mem_by_gpu[jid].get(uuid, 0.0) + mem

        job_metrics = {}
        for jid, per_gpu in job_mem_by_gpu.items():
            mem_used = sum(per_gpu.values())
            util_sum = 0.0
            mem_total = 0.0
            gpu_count = 0
            for uuid, job_gpu_mem in per_gpu.items():
                gpu = uuid_to_gpu.get(uuid)
                if not gpu:
                    continue
                gpu_count += 1
                mem_total += gpu.get("mem_total_gb", 0.0)
                total_proc_mem = total_proc_mem_by_gpu.get(uuid, 0.0)
                if total_proc_mem > 0 and job_gpu_mem > 0:
                    util_sum += gpu.get("util_percent", 0.0) * min(1.0, job_gpu_mem / total_proc_mem)
            # A process listing can contain stale UUIDs, rounding, or duplicate
            # rows. Attribute only devices confirmed in this sample and never
            # report more than the physical used memory of one device.
            for uuid, gpu_mem in list(per_gpu.items()):
                gpu = uuid_to_gpu.get(uuid)
                if not gpu:
                    del per_gpu[uuid]
                elif gpu.get("mem_used_gb", 0.0) > 0:
                    per_gpu[uuid] = min(gpu_mem, gpu["mem_used_gb"])
            mem_used = sum(per_gpu.values())
            job_metrics[jid] = {
                "gpu_util_percent": round(util_sum / gpu_count, 2) if gpu_count > 0 else 0.0,
                "gpu_mem_used_gb": round(mem_used, 3),
                "gpu_mem_total_gb": round(mem_total, 3),
                "gpu_mem_observed_total_gb": round(mem_total, 3),
                "gpu_count": gpu_count,
            }

        total_mem = sum(g.get("mem_used_gb", 0.0) for g in gpus)
        total_mem_cap = sum(g.get("mem_total_gb", 0.0) for g in gpus)
        avg_util = sum(g.get("util_percent", 0.0) for g in gpus) / len(gpus)
        return {
            "gpus": sorted(gpus, key=lambda g: g.get("index", 0)),
            "gpu_count": len(gpus),
            "gpu_util_percent": round(avg_util, 2),
            "gpu_mem_used_gb": round(total_mem, 3),
            "gpu_mem_total_gb": round(total_mem_cap, 3),
            "gpu_mem_observed_total_gb": round(total_mem_cap, 3),
            "gpu_memory_unit": "GiB",
            "jobs": job_metrics,
        }

    def _parse_node_process_section(self, text: str, exclude_root: bool = True) -> tuple:
        """Parse Slurm cgroup process rows emitted by the node probe script."""
        processes = []
        seen_pids = set()
        root_process_count = 0
        if not text:
            return processes, root_process_count
        for raw in text.splitlines():
            line = raw.strip()
            if line.startswith("PROC\t"):
                parts = line.split("\t", 10)
            elif line.startswith("PROC|"):
                parts = line.split("|", 10)
            else:
                continue
            if len(parts) < 11:
                continue
            try:
                pid = int(parts[2])
                if pid in seen_pids:
                    continue
                seen_pids.add(pid)
                user = parts[3]
                if user == "root":
                    root_process_count += 1
                    if exclude_root:
                        continue
                processes.append({
                    "job_id": parts[1],
                    "pid": pid,
                    "user": user,
                    "state": parts[4],
                    "elapsed": parts[5],
                    "elapsed_seconds": int(float(parts[6])),
                    "cpu_pct": float(parts[7]),
                    "mem_pct": float(parts[8]),
                    "rss_kb": int(float(parts[9])),
                    "cmd": parts[10] or "-",
                })
            except (ValueError, IndexError):
                continue
        processes.sort(key=lambda p: (p.get("cpu_pct", 0), p.get("rss_kb", 0)), reverse=True)
        return processes, root_process_count

    @staticmethod
    def _apply_node_gpu_metrics(node: NodeInfo, gpu: Optional[dict]):
        if not gpu:
            return
        node.gpus = list(gpu.get("gpus") or [])
        node.gpu_count = int(gpu.get("gpu_count") or len(node.gpus) or 0)
        node.gpu_util_percent = float(gpu.get("gpu_util_percent") or 0.0)
        node.gpu_mem_used_gb = float(gpu.get("gpu_mem_used_gb") or 0.0)
        node.gpu_mem_total_gb = float(gpu.get("gpu_mem_total_gb") or 0.0)

    @staticmethod
    def _apply_job_gpu_metrics(job: JobInfo, gpu: Optional[dict]):
        if not gpu:
            return
        job.gpu_util_percent = float(gpu.get("gpu_util_percent") or 0.0)
        job.gpu_mem_used_gb = float(gpu.get("gpu_mem_used_gb") or 0.0)
        job.gpu_mem_total_gb = float(gpu.get("gpu_mem_total_gb") or 0.0)
        job.gpu_mem_observed_total_gb = float(
            gpu.get("gpu_mem_observed_total_gb", job.gpu_mem_total_gb) or 0.0
        )
        job.gpu_count = int(gpu.get("gpu_count") or 0)

    @staticmethod
    def _apply_sample_freshness(node: NodeInfo, result: dict, now: Optional[float] = None):
        cached = bool(result.get("_cached"))
        sampled_at = result.get("_sampled_at")
        if not isinstance(sampled_at, (int, float)) or sampled_at <= 0:
            sampled_at = 0.0 if cached else (time.time() if now is None else now)
        node.sampled_at = float(sampled_at)
        node.stale = cached
        node.sample_error = str(result.get("_sample_error") or "")

    def _remember_node_metrics(
        self, node: NodeInfo, cpu_sample_valid: bool, gpu_enabled: bool
    ):
        old = self._last_node_metrics.get(node.name, {})
        self._last_node_metrics[node.name] = {
            "cpu_percent": node.cpu_percent if cpu_sample_valid else old.get("cpu_percent", 0),
            "mem_total_gb": node.mem_total_gb,
            "mem_used_gb": node.mem_used_gb,
            "mem_free_gb": node.mem_free_gb,
            "gpu_util_percent": node.gpu_util_percent if gpu_enabled else 0,
            "gpu_mem_used_gb": node.gpu_mem_used_gb if gpu_enabled else 0,
            "gpu_mem_total_gb": node.gpu_mem_total_gb if gpu_enabled else 0,
            "gpu_count": node.gpu_count if gpu_enabled else 0,
            "gpus": node.gpus if gpu_enabled else [],
            "sampled_at": node.sampled_at,
            "stale": node.stale,
            "sample_error": node.sample_error,
        }

    async def _sample_node_paramiko(self, node: str, cmd: str, script: str) -> None:
        try:
            loop = asyncio.get_running_loop()
            out = await loop.run_in_executor(
                self._ssh_pool._executor, self._ssh_pool.exec_cmd,
                node, cmd, SSH_TIMEOUT, script,
            )
            parsed = self._parse_realtime_output(out) if out else None
            if parsed is None:
                self._node_probe_errors[node] = "node probe failed or returned invalid data"
                return
            # Completion only stores raw data. The collect phase owns all CPU deltas.
            self._last_node_data[node] = parsed
            self._node_probe_errors.pop(node, None)
        except Exception as exc:
            self._node_probe_errors[node] = f"node probe failed: {type(exc).__name__}"
            logger.debug("node probe %s failed: %s", node, exc)

    async def _get_all_nodes_realtime_paramiko(self, node_names: list) -> Dict[str, dict]:
        if not HAS_PARAMIKO or not self._ssh_pool or not node_names:
            return {}
        cmd, script = self._node_probe_invocation()
        # One in-flight request per node, using the existing bounded SSH executor.
        for node, task in tuple(self._node_probe_tasks.items()):
            if task.done():
                self._node_probe_tasks.pop(node)
        for node in node_names:
            if node not in self._node_probe_tasks:
                self._node_probe_tasks[node] = asyncio.create_task(
                    self._sample_node_paramiko(node, cmd, script)
                )
        await asyncio.wait(
            [self._node_probe_tasks[node] for node in node_names],
            timeout=_NODE_BATCH_TIMEOUT,
        )

        now = time.time()
        max_age = max(30.0, 2.0 * float(self._user_settings_cache.get("refreshIntervalSec", 10)))
        results = {}
        for node in node_names:
            raw = self._last_node_data.get(node, {})
            sampled_at = float(raw.get("_sampled_at", 0) or 0)
            unconsumed = sampled_at > self._consumed_node_samples.get(node, 0)
            recent = 0 <= now - sampled_at <= max_age
            if unconsumed and recent:
                results[node] = dict(raw, _cached=False, _sample_error="")
                self._consumed_node_samples[node] = sampled_at
                continue
            error = self._node_probe_errors.get(node)
            if not error:
                error = ("sample in progress" if not self._node_probe_tasks[node].done()
                         else "awaiting next completed sample")
            if sampled_at and not recent:
                error = "sample expired; " + error
            results[node] = dict(raw, _cached=True, _sampled_at=sampled_at, _sample_error=error)
        fresh = sum(not result["_cached"] for result in results.values())
        logger.info("paramiko pool: %d/%d fresh samples; %d pending probes",
                    fresh, len(node_names),
                    sum(not task.done() for task in self._node_probe_tasks.values()))
        return results

    def _reconcile_job_lifecycle(
        self,
        previous_jobs: Dict[str, JobInfo],
        jobs_result: QueryResult,
        track_users: set,
        now: float,
    ) -> tuple:
        """Apply disappear/reappear transitions only after a valid squeue query."""
        if not jobs_result.succeeded:
            return [], False

        jobs = jobs_result.data
        newly_finished = []
        archive_changed = False
        terminal_states = {"TIMEOUT", "CANCELLED", "FAILED", "PREEMPTED"}
        disappearing_states = terminal_states | {"RUNNING", "COMPLETING"}
        for jid, previous in previous_jobs.items():
            if previous.state not in disappearing_states or jid in jobs:
                continue
            final_state = previous.state if previous.state in terminal_states else "COMPLETED"
            finished = replace(previous, state=final_state)
            self._recently_finished[jid] = (finished, now)
            newly_finished.append(jid)
            logger.info(f"Job {jid} ({previous.name}) finished, tracking for display")
            if previous.user in track_users:
                self._archived_jobs[jid] = (finished, now)
                archive_changed = True
                logger.info(f"Job {jid} archived for user {previous.user}")

        for jid, job in jobs.items():
            self._recently_finished.pop(jid, None)
            if jid in self._archived_jobs:
                old_job, old_end = self._archived_jobs[jid]
                if old_end != 0 or old_job != job:
                    self._archived_jobs[jid] = (job, 0)
                    archive_changed = True
                    logger.info(f"Job {jid} is active again; cleared archived end time")

        return newly_finished, archive_changed

    @staticmethod
    def _query_data_or_previous(
        result: QueryResult,
        previous: dict,
        clear_node_jobs: bool = False,
    ) -> dict:
        if result.succeeded:
            return result.data
        selected = copy.deepcopy(previous)
        if clear_node_jobs:
            for node in selected.values():
                node.jobs = []
        return selected

    @staticmethod
    def _query_status_payload(result: QueryResult) -> dict:
        payload = {"state": result.state, "error": result.error}
        payload.update(result.diagnostics)
        return payload

    @staticmethod
    def _matching_node_jobs(
        probe_job_id: str, node_job_ids: List[str], jobs: Optional[Dict[str, JobInfo]] = None,
    ) -> List[str]:
        """Match probe IDs without assigning parent/array metrics by prefix.

        Heterogeneous components may be emitted as ``123+0`` while a cgroup
        probe can expose the base ``123``. A base fallback is safe only when
        one component is present on that node. Array children such as
        ``123_1`` are deliberately never treated as descendants of ``123``.
        """
        probe = str(probe_job_id or "").strip()
        candidates = [str(item) for item in node_job_ids if str(item).strip()]
        if jobs is not None:
            aliases = [item for item in candidates
                       if item in jobs and jobs[item].raw_job_id == probe]
            if aliases:
                return aliases if len(aliases) == 1 else []
        exact = [item for item in candidates if item == probe]
        probe_base = re.sub(r"\+\d+$", "", probe)
        same_family = [
            item for item in candidates
            if re.sub(r"\+\d+$", "", item) == probe_base
        ]
        if exact:
            return exact
        if len(same_family) == 1:
            return same_family
        return []

    def _claim_archive_reconcile(self, jobs_result: QueryResult) -> bool:
        if not jobs_result.succeeded or self._archive_reconcile_started:
            return False
        self._archive_reconcile_started = True
        return True

    async def collect(self, *, record_history: bool = True) -> ClusterSnapshot:
        """采集集群数据，I/O阶段无锁（支持流水线并发），状态更新阶段加锁"""
        if self._paused:
            return self._last_snapshot or ClusterSnapshot(timestamp=time.time())

        # Phase 1: I/O 操作（无锁，可并发）
        nodes_task = self._get_slurm_nodes()
        jobs_task = self._get_slurm_jobs()
        parts_task = self._get_partitions()
        nodes_result, jobs_result, partitions_result = await asyncio.gather(
            nodes_task, jobs_task, parts_task
        )
        previous_snapshot = self._last_snapshot
        nodes = self._query_data_or_previous(
            nodes_result,
            previous_snapshot.nodes if previous_snapshot else {},
            clear_node_jobs=True,
        )
        jobs = self._query_data_or_previous(
            jobs_result, previous_snapshot.jobs if previous_snapshot else {}
        )
        partitions = self._query_data_or_previous(
            partitions_result, previous_snapshot.partitions if previous_snapshot else {}
        )
        # A scheduler query may reuse the previous object after a failed
        # query. Probe availability is strictly per-cycle and must not leak
        # from that previous snapshot.
        for node in nodes.values():
            node.metrics_available = False
        for job in jobs.values():
            job.metrics_available = False
        self._slurm_query_status = {
            "nodes": self._query_status_payload(nodes_result),
            "jobs": self._query_status_payload(jobs_result),
            "partitions": self._query_status_payload(partitions_result),
        }

        running_nodes = set()
        for jid, job in jobs.items():
            if job.state == "RUNNING" and job.nodes:
                expanded = self._expand_nodelist(job.nodes)
                for n in expanded:
                    running_nodes.add(n)
                    if n in nodes:
                        nodes[n].jobs.append(jid)

        # 获取节点实时数据：SSH 到所有非 down 节点（包括 idle 节点）以获取准确内存数据
        # 注意：SLURM sinfo 的 free_mem 等于 /proc/meminfo 的 MemFree，不扣除 buffers/caches，
        # 导致 idle 节点也可能显示很高的"已用"内存（实际大部分是可回收的磁盘缓存）。
        # 因此必须 SSH 到所有节点，通过 /proc/meminfo 读取 MemFree+Buffers+Cached 来正确计算。
        query_nodes = [n for n in nodes if "down" not in nodes[n].state.lower()]

        # 节点记录过滤：用户设置中 record=false 的节点不进行 SSH 采集
        _settings = self._load_user_settings_cached()
        _node_vis = _settings.get("nodeVisibility", {})
        _gpu_monitor_enabled = bool(_settings.get("gpuMonitorEnabled", True))
        if _node_vis:
            query_nodes = [n for n in query_nodes if _node_vis.get(n, {}).get("record", True)]
        rt_results = {}
        if query_nodes:
            # 方案 1: paramiko 持久连接池（最快，无进程创建开销）
            pool_enabled = HAS_PARAMIKO and self._ssh_pool is not None
            if pool_enabled:
                rt_results = await self._get_all_nodes_realtime_paramiko(query_nodes)
            # 方案 2: 单子进程 bash 并行 SSH
            if not rt_results and not pool_enabled:
                rt_results = await self._get_all_nodes_realtime_batch(query_nodes)
            # 方案 3: asyncio 逐节点 SSH（最慢但最稳定）
            if not rt_results and not pool_enabled:
                logger.info("All batch methods failed, falling back to per-node SSH")
                realtime_tasks = {n: self._get_node_realtime(n) for n in query_nodes}
                results = await asyncio.gather(*realtime_tasks.values(), return_exceptions=True)
                for node_name, result in zip(realtime_tasks.keys(), results):
                    if not isinstance(result, Exception) and result is not None:
                        rt_results[node_name] = result

        # Phase 2: 状态更新（加锁保证一致性）
        async with self._lock:
            for node_name, node in nodes.items():
                if node_name in rt_results:
                    continue
                previous_metrics = self._last_node_metrics.get(node_name, {})
                node.sampled_at = float(previous_metrics.get("sampled_at", 0) or 0)
                node.stale = True
                node.metrics_available = False
                if "down" in node.state.lower():
                    node.sample_error = "node is down"
                elif node_name not in query_nodes:
                    node.sample_error = "realtime sampling disabled"
                else:
                    node.sample_error = "realtime sample unavailable"
            # ── 第一遍：更新节点级 metrics + 收集 job cgroup 原始数据（不直接写 job） ──
            # job_cg_accum holds cgroup totals plus optional complete breakdowns.
            _job_cg_accum: Dict[str, dict] = {}
            _node_cpu_valid = set()
            _job_cpu_valid = set()

            for node_name, result in rt_results.items():
                if node_name not in nodes:
                    continue
                node = nodes[node_name]
                self._apply_sample_freshness(node, result)

                if result.get("_cached"):
                    # ── 缓存数据：直接沿用上次计算的 metrics，不做 delta 计算 ──
                    saved = self._last_node_metrics.get(node_name, {})
                    if saved:
                        node.cpu_percent = saved.get("cpu_percent", 0)
                        node.mem_total_gb = saved.get("mem_total_gb", 0)
                        node.mem_used_gb = saved.get("mem_used_gb", 0)
                        node.mem_free_gb = saved.get("mem_free_gb", 0)
                        if _gpu_monitor_enabled:
                            node.gpu_util_percent = saved.get("gpu_util_percent", 0)
                            node.gpu_mem_used_gb = saved.get("gpu_mem_used_gb", 0)
                            node.gpu_mem_total_gb = saved.get("gpu_mem_total_gb", 0)
                            node.gpu_count = saved.get("gpu_count", 0)
                            node.gpus = saved.get("gpus", [])
                    # 缓存节点上的 job：沿用上次汇总后的 job metrics（不参与本轮累加）
                    for jid in node.jobs:
                        if jid in jobs:
                            saved_job = self._last_job_metrics.get(jid, {})
                            if saved_job:
                                # 只在 job 尚未被其他新鲜节点设置时才回退缓存
                                if jid not in _job_cg_accum:
                                    jobs[jid].cpu_percent = saved_job.get("cpu_percent", 0)
                                    jobs[jid].mem_used_gb = saved_job.get("mem_used_gb", 0)
                                    jobs[jid].mem_rss_gb = saved_job.get("mem_rss_gb")
                                    jobs[jid].mem_file_cache_gb = saved_job.get("mem_file_cache_gb")
                                    jobs[jid].sampled_at = float(saved_job.get("sampled_at", node.sampled_at) or 0)
                                    jobs[jid].stale = True
                                    jobs[jid].sample_error = node.sample_error or "cached node sample"
                                    if _gpu_monitor_enabled:
                                        self._apply_job_gpu_metrics(jobs[jid], saved_job)
                            else:
                                # 冷启动兜底：单 job 节点用节点级内存近似
                                if len(node.jobs) == 1 and node.mem_used_gb > 0:
                                    jobs[jid].mem_used_gb = node.mem_used_gb
                else:
                    # ── 新鲜数据：正常 delta 计算 ──
                    cpu_pct = self._compute_node_cpu_pct(node_name, result["cpu_stat"])
                    if cpu_pct >= 0:
                        node.cpu_percent = cpu_pct
                        _node_cpu_valid.add(node_name)
                    elif cpu_pct < 0:
                        fallback_cpu = self._last_node_metrics.get(node_name, {}).get("cpu_percent", 0)
                        if fallback_cpu > 0:
                            node.cpu_percent = fallback_cpu
                    mi = self._parse_meminfo(result["meminfo"])
                    if mi:
                        total_kb = mi.get("MemTotal", 0)
                        free_kb = mi.get("MemFree", 0)
                        buffers_kb = mi.get("Buffers", 0)
                        cached_kb = mi.get("Cached", 0)
                        used_kb = total_kb - free_kb - buffers_kb - cached_kb
                        node.mem_total_gb = round(total_kb / 1048576.0, 2)
                        node.mem_used_gb = round(max(0, used_kb) / 1048576.0, 2)
                        node.mem_free_gb = round(node.mem_total_gb - node.mem_used_gb, 2)
                    node.metrics_available = (
                        bool(mi and mi.get("MemTotal", 0) > 0)
                        and node_name in _node_cpu_valid
                    )
                    gpu = result.get("gpu") if _gpu_monitor_enabled else None
                    if gpu:
                        self._apply_node_gpu_metrics(node, gpu)
                    # ── 收集 job cgroup 数据到累加器（不直接覆盖 job 对象） ──
                    for jid, cg in result["job_cgroups"].items():
                        matched_jobs = self._matching_node_jobs(jid, node.jobs, jobs)
                        for mj in matched_jobs:
                            if mj not in jobs:
                                continue
                            if mj not in _job_cg_accum:
                                _job_cg_accum[mj] = {
                                    "mem_bytes": 0,
                                    "rss_bytes": 0,
                                    "file_cache_bytes": 0,
                                    "rss_complete": True,
                                "file_cache_complete": True,
                                "cpu_per_node": {},
                                "probe_nodes": set(),
                                "negative_mem": False,
                            }
                            jobs[mj].sampled_at = max(jobs[mj].sampled_at, node.sampled_at)
                            jobs[mj].stale = False
                            jobs[mj].sample_error = ""
                            jobs[mj].metrics_available = True
                            _job_cg_accum[mj]["probe_nodes"].add(node_name)
                            if cg.get("mem_bytes", -1) < 0:
                                _job_cg_accum[mj]["negative_mem"] = True
                            self._accumulate_job_cgroup_memory(_job_cg_accum[mj], cg)
                            if cg["cpu_ns"] >= 0:
                                _job_cg_accum[mj]["cpu_per_node"][node_name] = (
                                    cg["cpu_ns"], node.cpus_total, node.sampled_at,
                                    result.get("_sampled_mono_ns"),
                                )
                    if gpu:
                        for jid, gpu_job in gpu.get("jobs", {}).items():
                            matched_jobs = self._matching_node_jobs(jid, node.jobs, jobs)
                            for mj in matched_jobs:
                                if mj not in jobs:
                                    continue
                                jobs[mj].sampled_at = max(jobs[mj].sampled_at, node.sampled_at)
                                jobs[mj].stale = False
                                jobs[mj].sample_error = ""
                                old_job_gpu = {
                                    "gpu_util_percent": jobs[mj].gpu_util_percent,
                                    "gpu_mem_used_gb": jobs[mj].gpu_mem_used_gb,
                                    "gpu_mem_total_gb": jobs[mj].gpu_mem_total_gb,
                                    "gpu_mem_observed_total_gb": jobs[mj].gpu_mem_observed_total_gb,
                                    "gpu_count": jobs[mj].gpu_count,
                                }
                                old_weighted_util = old_job_gpu["gpu_util_percent"] * old_job_gpu["gpu_count"]
                                new_count = old_job_gpu["gpu_count"] + gpu_job.get("gpu_count", 0)
                                new_weighted_util = old_weighted_util + gpu_job.get("gpu_util_percent", 0) * gpu_job.get("gpu_count", 0)
                                self._apply_job_gpu_metrics(jobs[mj], {
                                    "gpu_util_percent": (new_weighted_util / new_count) if new_count > 0 else 0,
                                    "gpu_mem_used_gb": old_job_gpu["gpu_mem_used_gb"] + gpu_job.get("gpu_mem_used_gb", 0),
                                    "gpu_mem_total_gb": old_job_gpu["gpu_mem_total_gb"] + gpu_job.get("gpu_mem_total_gb", 0),
                                    "gpu_mem_observed_total_gb": old_job_gpu["gpu_mem_observed_total_gb"] + gpu_job.get(
                                        "gpu_mem_observed_total_gb", gpu_job.get("gpu_mem_total_gb", 0)
                                    ),
                                    "gpu_count": new_count,
                                })
                    self._remember_node_metrics(
                        node, node_name in _node_cpu_valid, _gpu_monitor_enabled
                    )

            # ── 第二遍：汇总所有节点的 cgroup 数据后设置 job metrics ──
            for jid, accum in _job_cg_accum.items():
                if jid not in jobs:
                    continue
                # 内存：所有节点的 cgroup 内存之和
                if accum["mem_bytes"] > 0:
                    jobs[jid].mem_used_gb = round(accum["mem_bytes"] / (1024**3), 3)
                if accum["rss_complete"]:
                    jobs[jid].mem_rss_gb = round(accum["rss_bytes"] / (1024**3), 3)
                if accum["file_cache_complete"]:
                    jobs[jid].mem_file_cache_gb = round(
                        accum["file_cache_bytes"] / (1024**3), 3
                    )
                # CPU%：每个节点独立做 delta 计算，然后求和
                total_cpu_pct = 0.0
                valid_count = 0
                valid_cpu_nodes = set()
                for nd_name, (cpu_ns, nd_cpus, sampled_at, sampled_mono_ns) in accum["cpu_per_node"].items():
                    per_node_key = f"{jobs[jid].raw_job_id or jid}:{nd_name}"
                    pct = self._compute_job_cpu_pct(
                        per_node_key, cpu_ns, nd_cpus, sampled_at, sampled_mono_ns
                    )
                    if pct >= 0:
                        total_cpu_pct += pct
                        valid_count += 1
                        valid_cpu_nodes.add(nd_name)
                if valid_count > 0:
                    jobs[jid].cpu_percent = round(total_cpu_pct, 2)
                    _job_cpu_valid.add(jid)
                else:
                    fallback = self._last_job_metrics.get(jid, {}).get("cpu_percent", 0)
                    if fallback > 0:
                        jobs[jid].cpu_percent = fallback
                expected_nodes = set(jobs[jid].node_list or self._expand_nodelist(jobs[jid].nodes))
                if accum["cpu_per_node"]:
                    jobs[jid].sampled_at = min(value[2] for value in accum["cpu_per_node"].values())
                sampled_nodes = set(accum["probe_nodes"])
                cpu_complete = expected_nodes.issubset(valid_cpu_nodes)
                metrics_complete = (
                    bool(expected_nodes)
                    and expected_nodes.issubset(sampled_nodes)
                    and cpu_complete
                    and not accum["negative_mem"]
                )
                jobs[jid].metrics_available = metrics_complete
                if not metrics_complete:
                    jobs[jid].stale = True
                    jobs[jid].sample_error = "incomplete job probe sample"
                # 更新 job metrics 缓存
                old_job = self._last_job_metrics.get(jid, {})
                self._last_job_metrics[jid] = {
                    "cpu_percent": jobs[jid].cpu_percent if jid in _job_cpu_valid else old_job.get("cpu_percent", 0),
                    "mem_used_gb": jobs[jid].mem_used_gb if jobs[jid].mem_used_gb > 0 else old_job.get("mem_used_gb", 0),
                    "mem_rss_gb": jobs[jid].mem_rss_gb,
                    "mem_file_cache_gb": jobs[jid].mem_file_cache_gb,
                    "gpu_util_percent": jobs[jid].gpu_util_percent if _gpu_monitor_enabled else old_job.get("gpu_util_percent", 0),
                    "gpu_mem_used_gb": jobs[jid].gpu_mem_used_gb if _gpu_monitor_enabled else old_job.get("gpu_mem_used_gb", 0),
                    "gpu_mem_total_gb": jobs[jid].gpu_mem_total_gb if _gpu_monitor_enabled else old_job.get("gpu_mem_total_gb", 0),
                    "gpu_mem_observed_total_gb": jobs[jid].gpu_mem_observed_total_gb if _gpu_monitor_enabled else old_job.get(
                        "gpu_mem_observed_total_gb", old_job.get("gpu_mem_total_gb", 0)
                    ),
                    "gpu_count": jobs[jid].gpu_count if _gpu_monitor_enabled else old_job.get("gpu_count", 0),
                    "sampled_at": jobs[jid].sampled_at,
                    "stale": jobs[jid].stale,
                    "sample_error": jobs[jid].sample_error,
                }

            # ── 最终兜底：有活跃任务但 CPU=0% 的节点，用上一轮 snapshot 的数据替代 ──
            for job in jobs.values():
                if job.state == "RUNNING" and not job.metrics_available and not job.sample_error:
                    job.stale = True
                    job.sample_error = "job cgroup sample unavailable or unmatched"

            # 这发生在 warm-up 首轮（无 delta）或 backfill 尚未完成时
            if self._last_snapshot:
                for node_name, node in nodes.items():
                    if (node_name not in _node_cpu_valid and node.jobs
                            and "down" not in node.state.lower()):
                        prev_node = self._last_snapshot.nodes.get(node_name)
                        if prev_node and prev_node.cpu_percent > 0:
                            node.cpu_percent = prev_node.cpu_percent
                        # 同样修复内存（如果未被实时数据覆盖可能是 SLURM 粗略值）
                        if node.mem_used_gb == 0 and prev_node and prev_node.mem_used_gb > 0:
                            node.mem_total_gb = prev_node.mem_total_gb
                            node.mem_used_gb = prev_node.mem_used_gb
                            node.mem_free_gb = prev_node.mem_free_gb
                # 同样修复 job CPU 和内存
                for jid, job in jobs.items():
                    if job.state == "RUNNING":
                        prev_job = self._last_snapshot.jobs.get(jid)
                        if prev_job:
                            if jid not in _job_cpu_valid and prev_job.cpu_percent > 0:
                                job.cpu_percent = prev_job.cpu_percent
                            if job.mem_used_gb == 0 and prev_job.mem_used_gb > 0:
                                job.mem_used_gb = prev_job.mem_used_gb
                                job.mem_rss_gb = prev_job.mem_rss_gb
                                job.mem_file_cache_gb = prev_job.mem_file_cache_gb

            # ── 检测最近结束的任务：上一轮存在但本轮消失的 RUNNING 任务 ──
            now = time.time()
            _newly_finished_jids = []
            # 加载追踪用户设置（使用缓存，避免每次采集都读 NFS）
            _us = self._load_user_settings_cached()
            _cluster_user = _us.get("clusterUsername") or config.DEFAULT_USER_SETTINGS.get("clusterUsername", "")
            default_users = config.DEFAULT_USER_SETTINGS.get("historyTrackUsers", "")
            track_users = set(u.strip() for u in _us.get("historyTrackUsers", default_users).split(",") if u.strip())
            retain_sec = _us.get("historyDurationMin", 60) * 60
            previous_jobs = self._last_snapshot.jobs if self._last_snapshot else {}
            if jobs_result.succeeded:
                await self._capture_job_log_paths(jobs, track_users | {_cluster_user})
            _newly_finished_jids, _archive_changed = self._reconcile_job_lifecycle(
                previous_jobs, jobs_result, track_users, now
            )
            if _archive_changed:
                logger.debug("archived job set changed")

            # 清理过期的已结束任务（超过历史保留时间）
            expired = [jid for jid, (_, end_t) in self._recently_finished.items()
                       if now - end_t > retain_sec]
            for jid in expired:
                del self._recently_finished[jid]

            snapshot = ClusterSnapshot(
                timestamp=time.time(), nodes=nodes, jobs=jobs, partitions=partitions
            )
            # 诊断：检查哪些有任务的节点仍然显示 0% CPU
            zero_cpu_active = [
                n for n, nd in nodes.items()
                if nd.cpu_percent == 0 and nd.jobs and "down" not in nd.state.lower()
            ]
            if zero_cpu_active:
                logger.warning(f"0%CPU with active jobs: {','.join(sorted(zero_cpu_active))} "
                               f"(collect #{self._collect_count})")
            if record_history:
                self._update_history(snapshot)
            self._last_snapshot = snapshot
            self._collect_count += 1

            # 异步获取新结束任务的 stdout/stderr 路径（通过 scontrol，不阻塞主流程）
            if _newly_finished_jids:
                self._start_singleflight_task(
                    "_task_fetch_finished_paths",
                    self._fetch_finished_log_paths(_newly_finished_jids),
                    "fetch_finished_log_paths"
                )

            # 第一次有效 squeue 结果后，异步修正离线期间结束的归档任务。
            if self._claim_archive_reconcile(jobs_result):
                self._start_singleflight_task(
                    "_task_reconcile_archived",
                    self._reconcile_stale_running_archived({
                        jid for jid, job in jobs.items()
                        if job.state in ("PENDING", "CONFIGURING", "RUNNING", "COMPLETING")
                    }),
                    "reconcile_stale_running_archived"
                )

            return snapshot

    def commit_history(self, snapshot: ClusterSnapshot) -> None:
        """Publish one collected snapshot to the authoritative RAM history."""
        self._update_history(snapshot)

    async def _reconcile_stale_running_archived(self, current_running_jids: set):
        """服务重启后，修正归档中状态仍为 RUNNING 但实际已结束的任务。
        通过 sacct 查询真实最终状态（TIMEOUT/CANCELLED/FAILED/COMPLETED）。
        仅在第一次采集时触发一次，避免离线期间结束的任务永久显示为 RUNNING。
        """
        async with self._lock:
            stale = [
                jid for jid, (ji, _) in self._archived_jobs.items()
                if ji.state == "RUNNING" and jid not in current_running_jids
            ]
        if not stale:
            return
        logger.info(f"检测到 {len(stale)} 个归档任务状态残留 RUNNING，正在用 sacct 修正：{stale}")
        try:
            jids_str = ",".join(stale)
            cmd = f"sacct -j {jids_str} --format=JobID,State --noheader --parsable2 2>/dev/null"
            result = await self._run_cmd_result(cmd, timeout=15)
            if not result.succeeded or result.state == "empty":
                if not result.succeeded:
                    logger.warning(f"sacct reconciliation skipped: {result.error}")
                return
            out = result.data
            # 解析 sacct 输出：jobid|state（可能有 .batch .extern 步骤，只取无点的行）
            sacct_states: Dict[str, str] = {}
            for line in out.strip().splitlines():
                parts = line.strip().split("|")
                if len(parts) >= 2 and "." not in parts[0]:
                    raw_state = parts[1].split(" ")[0]  # 去掉 by xxx 后缀
                    sacct_states[parts[0]] = raw_state
            changed = False
            async with self._lock:
                for jid in stale:
                    final = sacct_states.get(jid)
                    if final and jid in self._archived_jobs:
                        ji, end_t = self._archived_jobs[jid]
                        ji.state = final
                        self._archived_jobs[jid] = (ji, end_t)
                        changed = True
                        logger.info(f"归档任务 {jid} 状态修正：RUNNING -> {final}")
                if changed:
                    logger.debug("archived job states reconciled")
        except Exception as e:
            logger.warning(f"_reconcile_stale_running_archived 失败：{e}")

    async def _fetch_finished_log_paths(self, job_ids: list):
        """异步获取已结束任务的 stdout/stderr 文件路径（通过 scontrol）"""
        for jid in job_ids:
            try:
                details = await self.get_job_details(jid)
                if not details:
                    logger.debug(f"scontrol 已无法查询 job {jid}，跳过路径获取")
                    continue
                stdout_path = details.get("StdOut", "")
                stderr_path = details.get("StdErr", "")
                # 更新 _recently_finished 中的路径
                if jid in self._recently_finished:
                    fj = self._recently_finished[jid][0]
                    fj.stdout_path = stdout_path
                    fj.stderr_path = stderr_path
                # 更新 _archived_jobs 中的路径并持久化
                if jid in self._archived_jobs:
                    aj = self._archived_jobs[jid][0]
                    aj.stdout_path = stdout_path
                    aj.stderr_path = stderr_path
                logger.info(f"Job {jid} log paths: stdout={stdout_path}, stderr={stderr_path}")
            except Exception as e:
                logger.warning(f"获取 job {jid} 日志路径失败: {e}")

    async def _capture_job_log_paths(self, jobs: Dict[str, 'JobInfo'], users: set):
        """One bounded scheduler metadata query; log contents remain on-demand."""
        cache = self._job_log_paths
        for jid in list(cache):
            job = jobs.get(jid)
            if job is None or cache[jid].get("identity") != (job.submit_time, job.name, job.work_dir, job.state, job.start_time):
                del cache[jid]
        targets = [jid for jid, job in jobs.items()
                   if job.user in users and jid not in cache
                   and re.fullmatch(r"\d+(?:_\d+)?(?:\+\d+)?", jid)][:128]
        if targets and len(cache) < 4096:
            # Slurm 23.11 calls the display ID JobArrayID and the numeric ID JobID.
            fmt = f"JobArrayID:0{_SQUEUE_SEPARATOR},JobID:0{_SQUEUE_SEPARATOR},StdOut:0{_SQUEUE_SEPARATOR},StdErr:0"
            result = await self._run_cmd_result(
                f"squeue -h -j {shlex.quote(','.join(targets))} -O {shlex.quote(fmt)}", timeout=5
            )
            if result.succeeded:
                for line in result.data.splitlines():
                    parts = line.split(_SQUEUE_SEPARATOR)
                    if len(parts) != 4 or parts[0].strip() not in targets:
                        continue
                    jid, raw_id = parts[0].strip(), parts[1].strip()
                    if not raw_id.isdigit():
                        continue
                    job = jobs[jid]
                    cache[jid] = {
                        "identity": (job.submit_time, job.name, job.work_dir, job.state, job.start_time),
                        **{kind: expand_log_path(
                            pattern.strip(), job_id=jid, raw_job_id=raw_id,
                            work_dir=job.work_dir, name=job.name, user=job.user
                        ) for kind, pattern in zip(("stdout", "stderr"), parts[2:])},
                    }
                    if len(cache) >= 4096:
                        break
        for jid, job in jobs.items():
            paths = cache.get(jid, {})
            job.stdout_path = paths.get("stdout", "") or job.stdout_path
            job.stderr_path = paths.get("stderr", "") or job.stderr_path

    def _expand_nodelist(self, nodelist: str) -> List[str]:
        # squeue %R returns a parenthesized reason for unallocated jobs.
        if not nodelist or (nodelist.startswith("(") and nodelist.endswith(")")):
            return []
        try:
            result = []
            for part in re.findall(r'([a-zA-Z]+)(\[[\d,\-]+\]|\d+)', nodelist):
                prefix = part[0]
                suffix = part[1]
                if suffix.startswith("[") and suffix.endswith("]"):
                    ranges = suffix[1:-1].split(",")
                    for r in ranges:
                        if "-" in r:
                            start, end = r.split("-", 1)
                            width = len(start)
                            for i in range(int(start), int(end) + 1):
                                result.append(f"{prefix}{str(i).zfill(width)}")
                        else:
                            result.append(f"{prefix}{r}")
                else:
                    result.append(f"{prefix}{suffix}")
            if not result:
                result = [nodelist]
            return result
        except Exception:
            return [nodelist]

    async def get_job_details(self, job_id: str) -> Optional[dict]:
        out = await self._run_cmd(f"scontrol show job {job_id} 2>/dev/null")
        if not out:
            return None
        info = {}
        for token in re.split(r'\s+', out):
            if "=" in token:
                k, v = token.split("=", 1)
                info[k] = v
        return info

    async def cancel_job(self, job_id: str) -> dict:
        out = await self._run_cmd(f"scancel {job_id} 2>&1")
        if out is None:
            out = ""
        return {"success": True, "message": f"Cancel signal sent for job {job_id}. {out}".strip()}

    async def get_job_numa_analysis(self, job_id: str) -> dict:
        """按需获取作业 NUMA 内存分布分析（通过 SSH 到计算节点读取 cgroup memory.numa_stat）"""
        # 1. 获取作业详情
        details = await self.get_job_details(job_id)
        if not details:
            return {"error": f"作业 {job_id} 未找到（可能已结束且无法查询 scontrol）"}

        node_list_str = details.get("NodeList", "")
        if not node_list_str:
            return {"error": "无法确定作业运行节点"}

        # 取第一个节点（多节点作业只分析第一个）
        node = node_list_str.split(",")[0].strip()
        if "[" in node:
            import re
            m = re.match(r'([a-zA-Z]+)\[(\d+)', node)
            if m:
                node = m.group(1) + m.group(2)

        # 2. 构建 SSH 命令：读取 cgroup memory.numa_stat + cpuset + NUMA 拓扑
        numa_script = f"""
echo "===NUMA_TOPO==="
for n in /sys/devices/system/node/node*/cpulist; do
    nname=$(dirname "$n" | xargs basename)
    echo "$nname:$(cat $n)"
done
echo "===CPUSET==="
cat /sys/fs/cgroup/cpuset/slurm_$(hostname -s)/uid_*/job_{job_id}/cpuset.cpus 2>/dev/null || echo "N/A"
echo "===CGROUP_NUMA==="
cat /sys/fs/cgroup/memory/slurm_$(hostname -s)/uid_*/job_{job_id}/memory.numa_stat 2>/dev/null || echo "N/A"
echo "===CGROUP_USAGE==="
cat /sys/fs/cgroup/memory/slurm_$(hostname -s)/uid_*/job_{job_id}/memory.usage_in_bytes 2>/dev/null || echo "0"
"""
        # 3. 通过 paramiko 连接池执行命令
        out = None
        if HAS_PARAMIKO and self._ssh_pool:
            loop = asyncio.get_event_loop()
            try:
                out = await asyncio.wait_for(
                    loop.run_in_executor(
                        self._ssh_pool._executor,
                        self._ssh_pool.exec_cmd,
                        node,
                        numa_script,
                        15,
                    ),
                    timeout=20
                )
            except asyncio.TimeoutError:
                logger.warning(f"NUMA分析 job {job_id} on {node}: asyncio超时(20s)")
                out = None
            except Exception as e:
                logger.warning(f"NUMA分析 job {job_id} on {node}: 执行异常 {e}")
                out = None
        else:
            try:
                out = await self._ssh_cmd(node, numa_script)
            except Exception as e:
                logger.warning(f"NUMA分析 job {job_id} on {node}: _ssh_cmd异常 {e}")

        if not out:
            return {"error": f"SSH 到节点 {node} 失败或超时"}

        # 4. 解析结果
        return self._parse_numa_output(out, node, job_id)

    def _parse_numa_output(self, raw_output: str, node: str, job_id: str) -> dict:
        """解析 NUMA 分析脚本的结构化输出（基于 cgroup memory.numa_stat）"""
        result = {"node": node, "job_id": job_id, "numa_nodes": [], "local_numa_nodes": []}
        sections = {}
        current_section = None
        current_lines = []
        for line in raw_output.split("\n"):
            if line.startswith("===") and line.endswith("==="):
                if current_section:
                    sections[current_section] = current_lines
                current_section = line.strip("=")
                current_lines = []
            else:
                current_lines.append(line)
        if current_section:
            sections[current_section] = current_lines

        # 解析 NUMA 拓扑：nodeN:cpulist
        numa_topo = {}  # node_id -> cpu_list_str
        for line in sections.get("NUMA_TOPO", []):
            if ":" in line:
                parts = line.split(":", 1)
                nid = parts[0].replace("node", "").strip()
                cpus = parts[1].strip()
                try:
                    numa_topo[int(nid)] = cpus
                except ValueError:
                    pass

        # 解析 cpuset
        cpuset_str = "\n".join(sections.get("CPUSET", [])).strip()
        result["cpuset"] = cpuset_str if cpuset_str != "N/A" else ""

        # 解析 cgroup usage_in_bytes（用于显示总内存参考值）
        usage_bytes = 0
        for line in sections.get("CGROUP_USAGE", []):
            line = line.strip()
            if line.isdigit():
                usage_bytes = int(line)
                break
        result["cgroup_usage_mb"] = round(usage_bytes / 1048576, 1)

        # 确定哪些 NUMA 节点是"本地"的
        local_nodes = set()
        if cpuset_str and cpuset_str != "N/A":
            cpuset_cpus = self._parse_cpu_range(cpuset_str)
            for nid, cpu_range_str in numa_topo.items():
                node_cpus = self._parse_cpu_range(cpu_range_str)
                if cpuset_cpus & node_cpus:
                    local_nodes.add(nid)
        result["local_numa_nodes"] = sorted(local_nodes)

        # 解析 cgroup memory.numa_stat
        # 格式: hierarchical_total=1221604 N0=572744 N1=648860
        cgroup_numa_lines = sections.get("CGROUP_NUMA", [])
        cgroup_numa_text = "\n".join(cgroup_numa_lines)
        if "N/A" in cgroup_numa_text and len(cgroup_numa_text.strip()) <= 3:
            result["error"] = "未找到作业 cgroup 信息（可能已结束）"
            return result

        per_node_pages = {}
        for line in cgroup_numa_lines:
            stripped = line.strip()
            if stripped.startswith("hierarchical_total"):
                for token in stripped.split():
                    if token.startswith("N") and "=" in token:
                        try:
                            nid_str, val_str = token.split("=", 1)
                            nid = int(nid_str[1:])  # N0 → 0
                            per_node_pages[nid] = int(val_str)
                        except ValueError:
                            pass
                break

        if per_node_pages:
            sorted_nids = sorted(per_node_pages.keys())
            for nid in sorted_nids:
                pages = per_node_pages[nid]
                mb = pages * 4096 / 1048576
                cpus_str = numa_topo.get(nid, "")
                result["numa_nodes"].append({
                    "node_id": nid,
                    "total_mb": round(mb, 1),
                    "cpus": cpus_str
                })
        else:
            result["error"] = "无法解析 cgroup NUMA 内存数据"
            return result

        # 如果所有 NUMA 节点都是"本地"的，使用启发式
        if local_nodes and len(local_nodes) == len(numa_topo) and len(result["numa_nodes"]) > 1:
            max_mem = 0
            max_nid = 0
            for nn in result["numa_nodes"]:
                if nn["total_mb"] > max_mem:
                    max_mem = nn["total_mb"]
                    max_nid = nn["node_id"]
            result["local_numa_nodes"] = [max_nid]

        return result

    @staticmethod
    def _parse_cpu_range(range_str: str) -> set:
        """解析 CPU 范围字符串（如 '0-95,96-191'）为 CPU ID 集合"""
        cpus = set()
        for part in range_str.split(","):
            part = part.strip()
            if "-" in part:
                try:
                    start, end = part.split("-", 1)
                    cpus.update(range(int(start), int(end) + 1))
                except ValueError:
                    pass
            elif part.isdigit():
                cpus.add(int(part))
        return cpus

    async def get_job_log(self, job_id: str, log_type: str = "stdout", tail: int = 200) -> Optional[str]:
        """获取任务日志，优先使用周期采集缓存，回退到 scontrol → recently_finished → archived_jobs"""
        # 优先从周期采集缓存读取（运行中的作业，数据更新鲜）
        cached = self._job_log_cache.get(job_id)
        if cached:
            content = cached.get(log_type, "")
            if content:
                return content

        details = await self.get_job_details(job_id)
        if not details:
            # scontrol 找不到任务，依次从 recently_finished 和 archived_jobs 提取路径
            finished = self._recently_finished.get(job_id)
            if not finished:
                finished = self._archived_jobs.get(job_id)
            if finished:
                fj = finished[0]
                path = fj.stderr_path if log_type == "stderr" else fj.stdout_path
                if path and path != "/dev/null":
                    out = await self._run_cmd(f"tail -n {tail} '{path}' 2>&1", timeout=5)
                    return out if out else f"Cannot read {path}"
            return None
        if log_type == "stderr":
            path = details.get("StdErr", "")
        else:
            path = details.get("StdOut", "")
        if not path or path == "/dev/null":
            return f"No {log_type} file configured for job {job_id}"
        out = await self._run_cmd(f"tail -n {tail} '{path}' 2>&1", timeout=5)
        return out if out else f"Cannot read {path}"



    def _normalize_login_process_options(self, sort_by: str = "cpu_pct", limit: int = 50) -> tuple:
        sort_map = {
            "cpu_pct": "cpu_pct",
            "rss_kb": "rss_kb",
            "mem_pct": "mem_pct",
            "elapsed": "elapsed_seconds",
            "pid": "pid",
        }
        sort_by = sort_by if sort_by in sort_map else "cpu_pct"
        try:
            limit = int(limit)
        except (TypeError, ValueError):
            limit = 50
        limit = 0 if limit == 0 else max(1, min(limit, 500))
        return sort_by, limit, sort_map[sort_by]

    def _normalize_login_node_monitor_target(self, target: Optional[str] = None) -> str:
        val = str(target or "").strip().lower()
        if val in ("mgmt", "login", "login-node", "login_node"):
            return "mgmt"
        if val in ("backend", "local", "current"):
            return "backend"
        if val in ("compute", "compute-nodes", "compute_nodes", "nodes", "all-compute", "all_compute"):
            return "compute"
        if val.startswith("node:"):
            node = self._sanitize_slurm_node_name(val.split(":", 1)[1])
            if node:
                return f"node:{node}"
        return "mgmt"

    @staticmethod
    def _sanitize_slurm_node_name(node: Optional[str]) -> str:
        val = str(node or "").strip().split(".", 1)[0]
        if re.fullmatch(r"[A-Za-z0-9_.-]+", val):
            return val
        return ""

    @staticmethod
    def _natural_node_sort_key(name: str) -> list:
        return [int(part) if part.isdigit() else part.lower()
                for part in re.split(r"(\d+)", str(name or ""))]

    @staticmethod
    def _split_node_partitions(partitions: str) -> List[str]:
        seen = set()
        result = []
        for raw in str(partitions or "").split(","):
            name = raw.strip().rstrip("*")
            if not name or name in seen:
                continue
            seen.add(name)
            result.append(name)
        return result

    @classmethod
    def _preferred_node_partition(cls, partitions: str) -> str:
        parts = cls._split_node_partitions(partitions)
        if not parts:
            return ""

        def score(name: str) -> tuple:
            lowered = name.lower()
            if "high" in lowered:
                return (0, lowered)
            return (1, lowered)

        return sorted(parts, key=score)[0]

    @classmethod
    def _node_target_label(cls, node: str, info: Optional[NodeInfo] = None) -> str:
        partition = cls._preferred_node_partition(info.partitions if info else "")
        return f"{partition}-{node}" if partition else node

    @classmethod
    def _node_target_payload(cls, node: str, info: NodeInfo) -> dict:
        parts = cls._split_node_partitions(info.partitions)
        preferred = cls._preferred_node_partition(info.partitions)
        return {
            "target": f"node:{node}",
            "kind": "node",
            "node": node,
            "label": cls._node_target_label(node, info),
            "partition": preferred,
            "partitions": parts,
            "state": info.state,
        }

    async def get_login_node_targets(self) -> dict:
        result = await self._get_slurm_nodes()
        nodes = result.data if result.succeeded else {}
        node_targets = [
            self._node_target_payload(name, info)
            for name, info in sorted(nodes.items(), key=lambda item: self._natural_node_sort_key(item[0]))
        ]
        return {
            "targets": [
                {"target": "mgmt", "kind": "login", "label": "mgmt 登录节点"},
                {"target": "backend", "kind": "backend", "label": "当前后端节点"},
                {"target": "compute", "kind": "all_compute", "label": "所有计算节点"},
            ] + node_targets
        }

    def _get_login_node_monitor_target(self) -> str:
        settings = self._load_user_settings_cached()
        return self._normalize_login_node_monitor_target(
            settings.get("loginNodeMonitorTarget", "mgmt")
        )

    def _should_collect_login_node_locally(self, target: str) -> bool:
        target = self._normalize_login_node_monitor_target(target)
        if target == "backend":
            return True
        login_host = (getattr(config, "LOGIN_NODE_HOST", "mgmt") or "mgmt").split(".", 1)[0].lower()
        try:
            local_host = os.uname().nodename.split(".", 1)[0].lower()
        except Exception:
            local_host = ""
        return login_host in ("localhost", "127", "127.0.0.1", local_host)

    def _login_node_ssh_args(self) -> List[str]:
        return [
            "ssh", "-F", "/dev/null",
            "-o", "ConnectTimeout=5",
            "-o", "StrictHostKeyChecking=no",
            "-o", "BatchMode=yes",
            "-o", "LogLevel=ERROR",
            getattr(config, "LOGIN_NODE_HOST", "mgmt") or "mgmt",
        ]

    @staticmethod
    def _node_process_probe_script_content() -> str:
        path = PROBE_DIR / "_node_process_probe.sh"
        try:
            with open(path, "r", encoding="utf-8") as f:
                return f.read()
        except OSError as exc:
            raise RuntimeError(f"missing bundled probe: {path}") from exc

    @staticmethod
    def _login_node_probe_script_content() -> str:
        path = PROBE_DIR / "scripts" / "login_node_probe.sh"
        try:
            with open(path, "r", encoding="utf-8") as handle:
                return handle.read()
        except Exception:
            return "#!/usr/bin/env bash\nexit 1\n"

    async def get_compute_node_process_info(self, sort_by: str = "cpu_pct", limit: int = 50,
                                            sort_key: str = "cpu_pct",
                                            detailed_commands: bool = False,
                                            exclude_root: bool = True,
                                            target_node: Optional[str] = None,
                                            progress_callback: Optional[Callable[[int, int, str], None]] = None) -> dict:
        target_node = self._sanitize_slurm_node_name(target_node)
        monitor_target = f"node:{target_node}" if target_node else "compute"
        monitor_target_host = target_node or "all compute nodes"
        settings = self._load_user_settings_cached()
        if not settings.get("nodeProcessMonitorEnabled", True):
            self._report_login_progress(progress_callback, 1, 1, "计算节点进程监控已关闭")
            return {
                "hostname": monitor_target_host,
                "monitor_target": monitor_target,
                "monitor_target_host": monitor_target_host,
                "load_1": 0.0, "load_5": 0.0, "load_15": 0.0,
                "cpus": 0,
                "mem_total": 0, "mem_used": 0, "mem_free": 0, "mem_available": 0,
                "uptime": "-",
                "online_users": 0,
                "processes": [],
                "process_count_total": 0,
                "process_count_unfiltered": 0,
                "root_process_count": 0,
                "command_detail": bool(detailed_commands),
                "detail_fallback": False,
                "exclude_root": bool(exclude_root),
                "process_sort": sort_by,
                "process_limit": limit,
                "sampled_at": time.time(),
                "cache_age_sec": None,
                "stale": False,
                "refreshing": False,
                "nodes": [],
                "node_count": 0,
                "sampled_node_count": 0,
                "disabled": True,
            }
        result = await self._get_slurm_nodes()
        nodes = result.data if result.succeeded else {}
        if target_node:
            target_info = nodes.get(target_node)
            monitor_target_host = self._node_target_label(target_node, target_info)
            node_names = (
                [target_node]
                if target_info and "down" not in (target_info.state or "").lower()
                else []
            )
        else:
            node_names = sorted(
                (name for name, info in nodes.items()
                 if "down" not in (info.state or "").lower()),
                key=self._natural_node_sort_key,
            )
        if not node_names:
            self._report_login_progress(progress_callback, 1, 1, "没有可采样的计算节点")
            return {
                "hostname": monitor_target_host,
                "monitor_target": monitor_target,
                "monitor_target_host": monitor_target_host,
                "load_1": 0.0, "load_5": 0.0, "load_15": 0.0,
                "cpus": 0,
                "mem_total": 0, "mem_used": 0, "mem_free": 0, "mem_available": 0,
                "uptime": "-",
                "online_users": 0,
                "processes": [],
                "process_count_total": 0,
                "process_count_unfiltered": 0,
                "root_process_count": 0,
                "command_detail": bool(detailed_commands),
                "detail_fallback": False,
                "exclude_root": bool(exclude_root),
                "process_sort": sort_by,
                "process_limit": limit,
                "sampled_at": time.time(),
                "cache_age_sec": None,
                "stale": False,
                "refreshing": False,
                "nodes": [],
                "node_count": 1 if target_node else 0,
                "sampled_node_count": 0,
            }

        probe_script = self._node_process_probe_script_content()
        # A global Top-K can be assembled exactly from each node's local Top-K.
        per_node_limit = limit
        detail_flag = "1" if detailed_commands else "0"
        exclude_root_flag = "1" if exclude_root else "0"
        cmd = (
            f"DASHBOARD_NODE_PROC_LIMIT={per_node_limit} "
            f"DASHBOARD_NODE_PROC_DETAIL={detail_flag} "
            f"DASHBOARD_NODE_PROC_SORT={shlex.quote(sort_by)} "
            f"DASHBOARD_NODE_PROC_EXCLUDE_ROOT={exclude_root_flag} "
            "bash -s"
        )

        loop = asyncio.get_event_loop()
        outputs: Dict[str, Optional[str]] = {}
        completed_count = 0
        total_count = len(node_names)
        self._report_login_progress(
            progress_callback, 0, total_count,
            f"正在采样计算节点 0/{total_count}",
        )
        if HAS_PARAMIKO and self._ssh_pool:
            async def _one_paramiko(node: str):
                try:
                    output = await loop.run_in_executor(
                        self._ssh_pool._executor,
                        self._ssh_pool.exec_cmd,
                        node,
                        cmd,
                        SSH_TIMEOUT + 4,
                        probe_script,
                    )
                except Exception:
                    output = None
                return node, output

            tasks = {
                node: asyncio.ensure_future(_one_paramiko(node))
                for node in node_names
            }
        else:
            async def _one(node: str):
                try:
                    output = await self._ssh_cmd(node, cmd, probe_script)
                except Exception:
                    output = None
                return node, output

            tasks = {
                node: asyncio.ensure_future(_one(node))
                for node in node_names
            }

        try:
            for completed_task in asyncio.as_completed(
                    list(tasks.values()), timeout=SSH_TIMEOUT + 6):
                node, output = await completed_task
                outputs[node] = output
                completed_count += 1
                self._report_login_progress(
                    progress_callback, completed_count, total_count,
                    f"正在采样计算节点 {completed_count}/{total_count}",
                )
        except asyncio.TimeoutError:
            pass
        finally:
            for node, task in tasks.items():
                if node not in outputs:
                    outputs[node] = None
                if not task.done():
                    task.cancel()
            if completed_count < total_count:
                self._report_login_progress(
                    progress_callback, total_count, total_count,
                    f"节点采样结束，{total_count - completed_count} 个超时",
                )

        all_processes = []
        node_summaries = []
        root_process_count = 0
        eligible_process_count = 0
        total_mem = used_mem = free_mem = avail_mem = 0
        total_cpus = 0
        load_1_sum = load_5_sum = load_15_sum = 0.0
        sampled = 0
        for node in node_names:
            stdout = outputs.get(node)
            slurm_info = nodes.get(node)
            node_label = self._node_target_label(node, slurm_info)
            if not stdout:
                node_summaries.append({
                    "node": node, "hostname": node, "label": node_label,
                    "partition": self._preferred_node_partition(slurm_info.partitions if slurm_info else ""),
                    "partitions": self._split_node_partitions(slurm_info.partitions if slurm_info else ""),
                    "ok": False, "process_count": 0,
                })
                continue
            sampled += 1
            sections = self._split_login_node_probe_sections(stdout)
            hostname = self._first_probe_line(sections.get("hostname", [])) or node
            node_info = {
                "node": node, "hostname": hostname, "label": node_label,
                "partition": self._preferred_node_partition(slurm_info.partitions if slurm_info else ""),
                "partitions": self._split_node_partitions(slurm_info.partitions if slurm_info else ""),
                "ok": True, "process_count": 0,
            }
            load_line = self._first_probe_line(sections.get("loadavg", []))
            if load_line:
                parts = load_line.split()
                try:
                    node_info["load_1"] = float(parts[0])
                    node_info["load_5"] = float(parts[1])
                    node_info["load_15"] = float(parts[2])
                    load_1_sum += node_info["load_1"]
                    load_5_sum += node_info["load_5"]
                    load_15_sum += node_info["load_15"]
                except (ValueError, IndexError):
                    pass
            cpu_line = self._first_probe_line(sections.get("cpus", []))
            if cpu_line:
                try:
                    node_info["cpus"] = int(cpu_line)
                    total_cpus += node_info["cpus"]
                except ValueError:
                    pass
            mem_result = {"mem_total": 0, "mem_used": 0, "mem_free": 0, "mem_available": 0}
            self._fill_login_node_meminfo_from_lines(mem_result, sections.get("meminfo", []))
            node_info.update(mem_result)
            total_mem += mem_result["mem_total"]
            used_mem += mem_result["mem_used"]
            free_mem += mem_result["mem_free"]
            avail_mem += mem_result["mem_available"]
            uptime_line = self._first_probe_line(sections.get("uptime", []))
            if uptime_line:
                try:
                    node_info["uptime"] = self._format_uptime_seconds(int(float(uptime_line.split()[0])))
                except (ValueError, IndexError):
                    pass
            processes, node_root_count = self._parse_node_process_section(
                "\n".join(sections.get("ps", [])),
                exclude_root=exclude_root,
            )
            process_count_line = self._first_probe_line(sections.get("process_count", []))
            root_count_line = self._first_probe_line(sections.get("root_process_count", []))
            try:
                node_process_count = int(process_count_line)
            except (TypeError, ValueError):
                node_process_count = len(processes)
            try:
                node_root_count = int(root_count_line)
            except (TypeError, ValueError):
                pass
            eligible_process_count += node_process_count
            root_process_count += node_root_count
            for proc_info in processes:
                proc_info["node"] = node
                proc_info["hostname"] = hostname
                proc_info["node_label"] = node_label
            node_info["process_count"] = node_process_count
            node_info["sampled_process_count"] = len(processes)
            all_processes.extend(processes)
            node_summaries.append(node_info)

        all_processes.sort(key=lambda p: (p.get(sort_key, 0), p.get("pid", 0)), reverse=True)
        selected = [dict(p) for p in (all_processes if limit == 0 else all_processes[:limit])]
        denom = sampled if sampled > 0 else 1
        result = {
            "hostname": monitor_target_host,
            "monitor_target": monitor_target,
            "monitor_target_host": monitor_target_host,
            "load_1": load_1_sum / denom,
            "load_5": load_5_sum / denom,
            "load_15": load_15_sum / denom,
            "cpus": total_cpus,
            "mem_total": total_mem,
            "mem_used": used_mem,
            "mem_free": free_mem,
            "mem_available": avail_mem,
            "uptime": "-",
            "online_users": 0,
            "processes": selected,
            "process_count_total": eligible_process_count,
            "process_count_unfiltered": (
                eligible_process_count + root_process_count
                if exclude_root else eligible_process_count
            ),
            "root_process_count": root_process_count,
            "command_detail": bool(detailed_commands),
            "detail_fallback": False,
            "exclude_root": bool(exclude_root),
            "process_sort": sort_by,
            "process_limit": limit,
            "sampled_at": time.time(),
            "cache_age_sec": None,
            "stale": False,
            "refreshing": False,
            "nodes": node_summaries,
            "node_count": len(node_names),
            "sampled_node_count": sampled,
        }
        if sampled == 0:
            result["error"] = "计算节点采样失败: 目标节点未返回探针数据"
        return result

    async def get_login_node_info(self, sort_by: str = "cpu_pct", limit: int = 50,
                                  detailed_commands: Optional[bool] = None,
                                  exclude_root: Optional[bool] = None,
                                  force_refresh: bool = False,
                                  target: Optional[str] = None,
                                  progress_callback: Optional[Callable[[int, int, str], None]] = None) -> dict:
        """获取登录节点系统信息和用户进程列表，优先返回缓存快照，慢采集在 IO 线程中执行。"""
        sort_by, limit, sort_key = self._normalize_login_process_options(sort_by, limit)
        monitor_target = (
            self._normalize_login_node_monitor_target(target)
            if target else self._get_login_node_monitor_target()
        )
        if detailed_commands is None or exclude_root is None:
            settings = self._load_user_settings_cached()
            if detailed_commands is None:
                detailed_commands = bool(settings.get("loginNodeDetailedCommands", False))
            if exclude_root is None:
                exclude_root = bool(settings.get("loginNodeExcludeRoot", True))
        detailed_commands = bool(detailed_commands)
        exclude_root = bool(exclude_root)
        if monitor_target == "compute":
            return await self.get_compute_node_process_info(
                sort_by=sort_by,
                limit=limit,
                sort_key=sort_key,
                detailed_commands=detailed_commands,
                exclude_root=exclude_root,
                progress_callback=progress_callback,
            )
        if monitor_target.startswith("node:"):
            return await self.get_compute_node_process_info(
                sort_by=sort_by,
                limit=limit,
                sort_key=sort_key,
                detailed_commands=detailed_commands,
                exclude_root=exclude_root,
                target_node=monitor_target.split(":", 1)[1],
                progress_callback=progress_callback,
            )
        snapshot_key = self._login_node_snapshot_key(
            detailed_commands, exclude_root, monitor_target, sort_by, limit
        )
        cache_key = (sort_by, limit, detailed_commands, exclude_root, monitor_target)
        now = time.time()

        self._consume_login_node_refreshes()
        if force_refresh:
            snapshot, sampled_ts = await self._force_login_node_refresh(
                detailed_commands, exclude_root, monitor_target, sort_by, limit,
                progress_callback
            )
            result = await self._format_login_node_snapshot(
                snapshot, sort_by, limit, sort_key, sampled_ts,
                stale=False, refreshing=False, detailed_commands=detailed_commands,
                monitor_target=monitor_target
            )
            self._login_node_info_cache = dict(result)
            self._login_node_info_cache_ts = time.time()
            self._login_node_info_cache_key = cache_key
            self._report_login_progress(progress_callback, 3, 3, "采样完成")
            return result

        if (not force_refresh and self._login_node_info_cache and self._login_node_info_cache_key == cache_key
                and now - self._login_node_info_cache_ts < 1.0):
            return dict(self._login_node_info_cache)

        cached = self._login_node_snapshot_cache.get(snapshot_key)
        cached_ts = self._login_node_snapshot_cache_ts.get(snapshot_key, 0.0)
        if not force_refresh and cached and now - cached_ts < self._LOGIN_NODE_CACHE_TTL:
            result = await self._format_login_node_snapshot(
                cached, sort_by, limit, sort_key, cached_ts,
                stale=False, refreshing=False, detailed_commands=detailed_commands,
                monitor_target=monitor_target
            )
            self._login_node_info_cache = dict(result)
            self._login_node_info_cache_ts = now
            self._login_node_info_cache_key = cache_key
            return result

        fut = self._schedule_login_node_refresh(
            detailed_commands, exclude_root, monitor_target, sort_by, limit,
            force_refresh=force_refresh
        )
        if not force_refresh and detailed_commands and not cached:
            fallback_key = self._login_node_snapshot_key(
                False, exclude_root, monitor_target, sort_by, limit
            )
            fallback_cached = self._login_node_snapshot_cache.get(fallback_key)
            fallback_ts = self._login_node_snapshot_cache_ts.get(fallback_key, 0.0)
            if fallback_cached and now - fallback_ts < self._LOGIN_NODE_STALE_TTL:
                result = await self._format_login_node_snapshot(
                    fallback_cached, sort_by, limit, sort_key, fallback_ts,
                    stale=True, refreshing=not fut.done(), detailed_commands=False,
                    monitor_target=monitor_target
                )
                result["detail_fallback"] = True
                self._login_node_info_cache = dict(result)
                self._login_node_info_cache_ts = now
                self._login_node_info_cache_key = cache_key
                return result

        if not cached:
            try:
                wrapped = asyncio.wrap_future(fut)
                snapshot = await asyncio.wait_for(asyncio.shield(wrapped), timeout=self._LOGIN_NODE_INITIAL_WAIT)
                self._store_login_node_snapshot(
                    detailed_commands, exclude_root, monitor_target, sort_by, limit, snapshot
                )
                cached = snapshot
                cached_ts = self._login_node_snapshot_cache_ts.get(snapshot_key, time.time())
            except asyncio.TimeoutError:
                logger.warning("login-node initial collection timed out; returning empty snapshot")
                return await self._format_login_node_snapshot(
                    self._empty_login_node_snapshot(detailed_commands, exclude_root, monitor_target),
                    sort_by, limit, sort_key, 0.0,
                    stale=True, refreshing=True, detailed_commands=False,
                    monitor_target=monitor_target
                )
            except Exception as e:
                logger.warning(f"login-node initial collection failed: {e}")
                return await self._format_login_node_snapshot(
                    self._empty_login_node_snapshot(detailed_commands, exclude_root, monitor_target),
                    sort_by, limit, sort_key, 0.0,
                    stale=True, refreshing=False, detailed_commands=False,
                    monitor_target=monitor_target
                )

        result = await self._format_login_node_snapshot(
            cached, sort_by, limit, sort_key, cached_ts,
            stale=True, refreshing=not fut.done(), detailed_commands=detailed_commands,
            monitor_target=monitor_target
        )
        self._login_node_info_cache = dict(result)
        self._login_node_info_cache_ts = now
        self._login_node_info_cache_key = cache_key
        return result

    def _consume_login_node_refreshes(self):
        for snapshot_key, fut in list(self._login_node_refresh_futures.items()):
            if not fut.done():
                continue
            try:
                detailed_commands, exclude_root, monitor_target, sort_by, limit = snapshot_key
                self._store_login_node_snapshot(
                    detailed_commands, exclude_root, monitor_target, sort_by, limit,
                    fut.result()
                )
            except Exception as e:
                logger.warning(f"login-node refresh failed: {e}")
            finally:
                self._login_node_refresh_futures.pop(snapshot_key, None)

    def _login_node_snapshot_key(self, detailed_commands: bool, exclude_root: bool,
                                 monitor_target: str = "mgmt",
                                 sort_by: str = "cpu_pct", limit: int = 50) -> tuple:
        return (
            bool(detailed_commands),
            bool(exclude_root),
            self._normalize_login_node_monitor_target(monitor_target),
            sort_by,
            int(limit),
        )

    def _schedule_login_node_refresh(self, detailed_commands: bool, exclude_root: bool,
                                     monitor_target: str, sort_by: str, limit: int,
                                     force_refresh: bool = False):
        monitor_target = self._normalize_login_node_monitor_target(monitor_target)
        snapshot_key = self._login_node_snapshot_key(
            detailed_commands, exclude_root, monitor_target, sort_by, limit
        )
        fut = self._login_node_refresh_futures.get(snapshot_key)
        if fut and not fut.done():
            return fut
        fut = self._executor.submit(
            self._collect_login_node_snapshot_sync, detailed_commands, exclude_root,
            monitor_target, force_refresh, sort_by, limit
        )
        self._login_node_refresh_futures[snapshot_key] = fut
        return fut

    @staticmethod
    def _report_login_progress(progress_callback, completed: int, total: int, stage: str):
        if not progress_callback:
            return
        try:
            progress_callback(completed, total, stage)
        except Exception:
            logger.debug("login-node progress callback failed", exc_info=True)

    async def _force_login_node_refresh(self, detailed_commands: bool, exclude_root: bool,
                                        monitor_target: str, sort_by: str, limit: int,
                                        progress_callback=None) -> tuple:
        """Run one new sample per forced request, serialized after any in-flight sample."""
        monitor_target = self._normalize_login_node_monitor_target(monitor_target)
        snapshot_key = self._login_node_snapshot_key(
            detailed_commands, exclude_root, monitor_target, sort_by, limit
        )
        lock = self._login_node_force_locks.setdefault(monitor_target, asyncio.Lock())
        self._report_login_progress(progress_callback, 0, 3, "等待采样队列")
        async with lock:
            active = [
                future
                for key, future in self._login_node_refresh_futures.items()
                if key[2] == monitor_target and not future.done()
            ]
            for previous in active:
                await asyncio.wait_for(
                    asyncio.shield(asyncio.wrap_future(previous)),
                    timeout=self._LOGIN_NODE_FORCE_WAIT,
                )
            self._consume_login_node_refreshes()
            self._report_login_progress(progress_callback, 1, 3, "正在执行节点探针")

            future = self._executor.submit(
                self._collect_login_node_snapshot_sync,
                detailed_commands,
                exclude_root,
                monitor_target,
                True,
                sort_by,
                limit,
            )
            self._login_node_refresh_futures[snapshot_key] = future
            try:
                snapshot = await asyncio.wait_for(
                    asyncio.shield(asyncio.wrap_future(future)),
                    timeout=self._LOGIN_NODE_FORCE_WAIT,
                )
            finally:
                if self._login_node_refresh_futures.get(snapshot_key) is future and future.done():
                    self._login_node_refresh_futures.pop(snapshot_key, None)
            self._report_login_progress(progress_callback, 2, 3, "正在整理采样结果")
            sampled_ts = time.time()
            snapshot["sampled_at"] = sampled_ts
            self._store_login_node_snapshot(
                detailed_commands, exclude_root, monitor_target, sort_by, limit,
                snapshot
            )
            return snapshot, sampled_ts

    def _store_login_node_snapshot(self, detailed_commands: bool, exclude_root: bool,
                                   monitor_target: str, sort_by: str, limit: int,
                                   snapshot: dict):
        snapshot.setdefault("sampled_at", time.time())
        monitor_target = self._normalize_login_node_monitor_target(
            snapshot.get("monitor_target", monitor_target)
        )
        actual_detail = bool(snapshot.get("command_detail", detailed_commands))
        snapshot_key = self._login_node_snapshot_key(
            actual_detail, exclude_root, monitor_target, sort_by, limit
        )
        self._login_node_snapshot_cache[snapshot_key] = snapshot
        self._login_node_snapshot_cache_ts[snapshot_key] = time.time()
        # A short-command snapshot can be enriched for a detailed request, but a
        # detailed snapshot must never populate the fast cache.
        if detailed_commands and not actual_detail:
            requested_key = self._login_node_snapshot_key(
                detailed_commands, exclude_root, monitor_target, sort_by, limit
            )
            self._login_node_snapshot_cache[requested_key] = snapshot
            self._login_node_snapshot_cache_ts[requested_key] = time.time()

    def _empty_login_node_snapshot(self, detailed_commands: bool = False,
                                   exclude_root: bool = True,
                                   monitor_target: str = "mgmt") -> dict:
        monitor_target = self._normalize_login_node_monitor_target(monitor_target)
        return {
            "hostname": "unknown",
            "monitor_target": monitor_target,
            "monitor_target_host": (
                getattr(config, "LOGIN_NODE_HOST", "mgmt") if monitor_target == "mgmt"
                else "backend"
            ),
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
            "_all_processes": [],
            "process_count_total": 0,
            "process_count_unfiltered": 0,
            "root_process_count": 0,
            "command_detail": bool(detailed_commands),
            "detail_fallback": False,
            "exclude_root": bool(exclude_root),
        }

    def _collect_login_node_snapshot_sync(self, detailed_commands: bool = False,
                                          exclude_root: bool = True,
                                          monitor_target: str = "mgmt",
                                          force_refresh: bool = False,
                                          sort_by: str = "cpu_pct",
                                          limit: int = 50) -> dict:
        monitor_target = self._normalize_login_node_monitor_target(monitor_target)
        if not self._should_collect_login_node_locally(monitor_target):
            # Forced UI refreshes should not wait on NFS metadata propagation
            # between the compute node and the mgmt-side watcher.  SSH carries
            # the same shared probe directly; the watcher remains a fallback.
            if force_refresh:
                snapshot = self._collect_remote_login_node_snapshot_sync(
                    False, exclude_root, monitor_target, sort_by, limit
                )
                if self._login_node_snapshot_is_usable(snapshot):
                    return snapshot
            if not force_refresh:
                snapshot = self._collect_login_node_snapshot_file_sync(
                    detailed_commands, exclude_root, monitor_target, sort_by, limit
                )
                if snapshot:
                    return snapshot
            snapshot = self._request_login_node_snapshot_file_sync(
                detailed_commands, exclude_root, monitor_target, sort_by, limit
            )
            if snapshot:
                return snapshot
            snapshot = self._collect_login_node_snapshot_file_sync(
                detailed_commands, exclude_root, monitor_target, sort_by, limit
            )
            if snapshot:
                return snapshot
            return self._collect_remote_login_node_snapshot_sync(
                detailed_commands, exclude_root, monitor_target, sort_by, limit
            )

        result = self._empty_login_node_snapshot(detailed_commands, exclude_root, monitor_target)
        try:
            result["hostname"] = os.uname().nodename
        except Exception:
            pass
        try:
            load1, load5, load15 = os.getloadavg()
            result["load_1"] = float(load1)
            result["load_5"] = float(load5)
            result["load_15"] = float(load15)
        except Exception:
            pass
        try:
            result["cpus"] = os.cpu_count() or 0
        except Exception:
            pass
        self._fill_login_node_meminfo_sync(result)
        self._fill_login_node_uptime_sync(result)
        result["online_users"] = self._collect_online_user_count_sync()
        processes, root_process_count, actual_detail, fallback, process_count_total = (
            self._collect_login_processes_sync(exclude_root, sort_by, limit)
        )
        result["_all_processes"] = processes
        result["process_count_total"] = process_count_total
        result["process_count_unfiltered"] = (
            process_count_total + root_process_count if exclude_root else process_count_total
        )
        result["root_process_count"] = root_process_count
        result["command_detail"] = bool(detailed_commands and actual_detail)
        result["detail_fallback"] = fallback
        result["exclude_root"] = bool(exclude_root)
        result["process_sort"] = sort_by
        result["sample_limit"] = limit
        result["sampled_process_count"] = len(processes)
        return result

    def _collect_remote_login_node_snapshot_sync(self, detailed_commands: bool = False,
                                                exclude_root: bool = True,
                                                monitor_target: str = "mgmt",
                                                sort_by: str = "cpu_pct",
                                                limit: int = 50) -> dict:
        try:
            stdout = self._collect_remote_login_node_probe_sync(
                detailed_commands, sort_by, limit, exclude_root
            )
        except subprocess.TimeoutExpired:
            logger.warning("Command timeout: ssh login-node probe")
            return self._empty_login_node_snapshot(detailed_commands, exclude_root, monitor_target)
        except Exception as e:
            logger.warning(f"ssh login-node probe failed: {e}")
            return self._empty_login_node_snapshot(detailed_commands, exclude_root, monitor_target)
        return self._login_node_snapshot_from_probe_output(
            stdout, detailed_commands, exclude_root, monitor_target,
            command_detail=detailed_commands
        )

    def _login_node_probe_snapshot_path(self, detailed_commands: bool) -> str:
        suffix = "detail" if detailed_commands else "fast"
        return os.path.join(self._runtime_dir, f"login_node_probe_{suffix}.txt")

    @staticmethod
    def _login_node_snapshot_is_usable(snapshot: Optional[dict]) -> bool:
        if not snapshot:
            return False
        hostname = str(snapshot.get("hostname") or "").strip().lower()
        return hostname not in ("", "unknown") or int(snapshot.get("cpus") or 0) > 0

    @staticmethod
    def _login_node_probe_matches(snapshot: dict, detailed_commands: bool,
                                  exclude_root: bool, sort_by: str, limit: int) -> bool:
        return (
            bool(snapshot.get("command_detail")) == bool(detailed_commands)
            and bool(snapshot.get("exclude_root")) == bool(exclude_root)
            and snapshot.get("process_sort") == sort_by
            and snapshot.get("sample_limit") == limit
        )

    def _request_login_node_snapshot_file_sync(self, detailed_commands: bool = False,
                                              exclude_root: bool = True,
                                              monitor_target: str = "mgmt",
                                              sort_by: str = "cpu_pct",
                                              limit: int = 50) -> Optional[dict]:
        runtime_dir = self._runtime_dir
        snapshot_path = self._login_node_probe_snapshot_path(detailed_commands)
        request_time = time.time()
        try:
            os.makedirs(runtime_dir, exist_ok=True)
            token = f"{int(request_time * 1000)}_{os.getpid()}"
            req = os.path.join(runtime_dir, f"login_node_probe_{token}.req")
            tmp = req + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(
                    f"{request_time}\t{1 if detailed_commands else 0}\t"
                    f"{sort_by}\t{limit}\t{1 if exclude_root else 0}\n"
                )
            os.replace(tmp, req)
            deadline = time.time() + 6.0
            while time.time() < deadline:
                try:
                    st = os.stat(snapshot_path)
                    if st.st_mtime >= request_time:
                        with open(snapshot_path, "r", encoding="utf-8", errors="replace") as f:
                            stdout = f.read()
                        try:
                            os.remove(req)
                        except OSError:
                            pass
                        snapshot = self._login_node_snapshot_from_probe_output(
                            stdout, detailed_commands, exclude_root, monitor_target,
                            command_detail=True
                        )
                        if self._login_node_probe_matches(
                                snapshot, detailed_commands, exclude_root, sort_by, limit):
                            return snapshot
                except OSError:
                    pass
                time.sleep(0.2)
            try:
                os.remove(req)
            except OSError:
                pass
        except Exception as e:
            logger.debug(f"login-node probe request failed: {e}")
        return None

    def _collect_login_node_snapshot_file_sync(self, detailed_commands: bool = False,
                                              exclude_root: bool = True,
                                              monitor_target: str = "mgmt",
                                              sort_by: str = "cpu_pct",
                                              limit: int = 50) -> Optional[dict]:
        paths = [
            self._login_node_probe_snapshot_path(detailed_commands),
            os.path.join(self._runtime_dir, "login_node_probe.txt"),
        ]
        for path in paths:
            try:
                st = os.stat(path)
                if time.time() - st.st_mtime > self._LOGIN_NODE_PROBE_STALE_TTL:
                    continue
                with open(path, "r", encoding="utf-8", errors="replace") as f:
                    stdout = f.read()
            except Exception:
                continue
            snapshot = self._login_node_snapshot_from_probe_output(
                stdout, detailed_commands, exclude_root, monitor_target,
                command_detail=True
            )
            if self._login_node_probe_matches(
                    snapshot, detailed_commands, exclude_root, sort_by, limit):
                return snapshot
        return None

    def _login_node_snapshot_from_probe_output(self, stdout: str,
                                              detailed_commands: bool = False,
                                              exclude_root: bool = True,
                                              monitor_target: str = "mgmt",
                                              command_detail: bool = False) -> dict:
        result = self._empty_login_node_snapshot(detailed_commands, exclude_root, monitor_target)
        sections = self._split_login_node_probe_sections(stdout)
        hostname = self._first_probe_line(sections.get("hostname", []))
        if hostname:
            result["hostname"] = hostname
        load_line = self._first_probe_line(sections.get("loadavg", []))
        if load_line:
            parts = load_line.split()
            try:
                result["load_1"] = float(parts[0])
                result["load_5"] = float(parts[1])
                result["load_15"] = float(parts[2])
            except (ValueError, IndexError):
                pass
        cpu_line = self._first_probe_line(sections.get("cpus", []))
        if cpu_line:
            try:
                result["cpus"] = int(cpu_line)
            except ValueError:
                pass
        self._fill_login_node_meminfo_from_lines(result, sections.get("meminfo", []))
        uptime_line = self._first_probe_line(sections.get("uptime", []))
        if uptime_line:
            try:
                result["uptime"] = self._format_uptime_seconds(int(float(uptime_line.split()[0])))
            except (ValueError, IndexError):
                pass
        who_line = self._first_probe_line(sections.get("who", []))
        if who_line:
            try:
                result["online_users"] = int(who_line)
            except ValueError:
                pass
        detail_line = self._first_probe_line(sections.get("command_detail", []))
        if detail_line in ("0", "1"):
            command_detail = detail_line == "1"
        sort_line = self._first_probe_line(sections.get("process_sort", []))
        limit_line = self._first_probe_line(sections.get("process_limit", []))
        exclude_line = self._first_probe_line(sections.get("exclude_root", []))
        count_line = self._first_probe_line(sections.get("process_count", []))
        root_count_line = self._first_probe_line(sections.get("root_process_count", []))
        if exclude_line in ("0", "1"):
            exclude_root = exclude_line == "1"
        processes, root_process_count = self._parse_login_process_output(
            "\n".join(sections.get("ps", [])),
            exclude_root,
        )
        start_ticks_by_pid = self._parse_probe_start_ticks(sections.get("start_ticks", []))
        cmdlines_by_pid = self._parse_probe_cmdlines(sections.get("cmdlines", []))
        for process in processes:
            process["start_ticks"] = start_ticks_by_pid.get(process["pid"])
            if process["pid"] in cmdlines_by_pid:
                process["cmd"] = cmdlines_by_pid[process["pid"]]
        try:
            process_count_total = int(count_line)
        except (TypeError, ValueError):
            process_count_total = len(processes)
        try:
            root_process_count = int(root_count_line)
        except (TypeError, ValueError):
            pass
        try:
            sample_limit = int(limit_line)
        except (TypeError, ValueError):
            sample_limit = None
        result["_all_processes"] = processes
        result["process_count_total"] = process_count_total
        result["process_count_unfiltered"] = (
            process_count_total + root_process_count if exclude_root else process_count_total
        )
        result["root_process_count"] = root_process_count
        result["command_detail"] = bool(command_detail)
        result["detail_fallback"] = False
        result["exclude_root"] = bool(exclude_root)
        result["process_sort"] = sort_line or None
        result["sample_limit"] = sample_limit
        result["sampled_process_count"] = len(processes)
        return result

    def _collect_remote_login_node_probe_sync(self, detailed_commands: bool = False,
                                              sort_by: str = "cpu_pct",
                                              limit: int = 50,
                                              exclude_root: bool = True) -> str:
        script = getattr(self, "_login_node_probe_script", None)
        if not script:
            script = self._login_node_probe_script_content()
        detail_flag = 1 if detailed_commands else 0
        exclude_root_flag = 1 if exclude_root else 0
        login_host = getattr(config, "LOGIN_NODE_HOST", "mgmt") or "mgmt"
        if HAS_PARAMIKO and self._ssh_pool:
            remote_cmd = "bash -c {} dashboard-login-probe {} {} {} {}".format(
                shlex.quote(script),
                detail_flag,
                shlex.quote(sort_by),
                int(limit),
                exclude_root_flag,
            )
            output = self._ssh_pool.exec_cmd(login_host, remote_cmd, timeout=6)
            if output is None:
                raise RuntimeError("persistent SSH login-node probe failed")
            return output
        remote_cmd = "bash -s -- {} {} {} {}".format(
            detail_flag,
            shlex.quote(sort_by),
            int(limit),
            exclude_root_flag,
        )
        return subprocess.check_output(
            self._login_node_ssh_args() + [remote_cmd],
            input=script,
            stderr=subprocess.DEVNULL,
            timeout=10,
            text=True,
            errors="replace",
        )

    @staticmethod
    def _split_login_node_probe_sections(stdout: str) -> Dict[str, List[str]]:
        markers = {
            "__HOSTNAME__": "hostname",
            "__LOADAVG__": "loadavg",
            "__CPUS__": "cpus",
            "__MEMINFO__": "meminfo",
            "__UPTIME__": "uptime",
            "__WHO__": "who",
            "__COMMAND_DETAIL__": "command_detail",
            "__PROCESS_SORT__": "process_sort",
            "__PROCESS_LIMIT__": "process_limit",
            "__EXCLUDE_ROOT__": "exclude_root",
            "__PROCESS_COUNT__": "process_count",
            "__ROOT_PROCESS_COUNT__": "root_process_count",
            "__PS__": "ps",
            "__START_TICKS__": "start_ticks",
            "__CMDLINES__": "cmdlines",
        }
        sections: Dict[str, List[str]] = {}
        current = None
        for line in stdout.splitlines():
            marker = line.strip()
            if marker in markers:
                current = markers[marker]
                sections.setdefault(current, [])
                continue
            if current:
                sections.setdefault(current, []).append(line)
        return sections

    @staticmethod
    def _parse_probe_start_ticks(lines: List[str]) -> Dict[int, int]:
        result = {}
        for line in lines:
            parts = line.split()
            if len(parts) != 2:
                continue
            try:
                pid = int(parts[0])
                start_ticks = int(parts[1])
            except ValueError:
                continue
            if pid > 0 and start_ticks > 0:
                result[pid] = start_ticks
        return result

    @staticmethod
    def _parse_probe_cmdlines(lines: List[str]) -> Dict[int, str]:
        result = {}
        for line in lines:
            if "\t" not in line:
                continue
            pid_text, command = line.split("\t", 1)
            try:
                pid = int(pid_text)
            except ValueError:
                continue
            command = command.strip()
            if pid > 0 and command:
                result[pid] = command
        return result

    @staticmethod
    def _read_proc_start_ticks(pid: int, proc_root: str = "/proc") -> Optional[int]:
        try:
            with open(os.path.join(proc_root, str(int(pid)), "stat"), "r", encoding="utf-8") as handle:
                line = handle.read()
            fields = line.rsplit(") ", 1)[1].split()
            if len(fields) <= 19:
                return None
            value = int(fields[19])
            return value if value > 0 else None
        except (OSError, ValueError, IndexError):
            return None

    @staticmethod
    def _first_probe_line(lines: List[str]) -> str:
        for line in lines:
            line = line.strip()
            if line:
                return line
        return ""

    def _fill_login_node_meminfo_from_lines(self, result: dict, lines: List[str]):
        meminfo = {}
        for line in lines:
            if ":" not in line:
                continue
            key, value = line.split(":", 1)
            token = value.strip().split()
            if token and token[0].isdigit():
                meminfo[key] = int(token[0]) * 1024
        mem_total = meminfo.get("MemTotal", 0)
        mem_free = meminfo.get("MemFree", 0)
        mem_available = meminfo.get("MemAvailable", mem_free)
        mem_used = max(mem_total - mem_available, 0)
        result["mem_total"] = mem_total
        result["mem_used"] = mem_used
        result["mem_free"] = mem_free
        result["mem_available"] = mem_available

    def _fill_login_node_meminfo_sync(self, result: dict):
        try:
            meminfo = {}
            with open("/proc/meminfo", "r", encoding="utf-8", errors="replace") as f:
                for line in f:
                    if ":" not in line:
                        continue
                    key, value = line.split(":", 1)
                    token = value.strip().split()
                    if token and token[0].isdigit():
                        meminfo[key] = int(token[0]) * 1024
            mem_total = meminfo.get("MemTotal", 0)
            mem_free = meminfo.get("MemFree", 0)
            mem_available = meminfo.get("MemAvailable", mem_free)
            mem_used = max(mem_total - mem_available, 0)
            result["mem_total"] = mem_total
            result["mem_used"] = mem_used
            result["mem_free"] = mem_free
            result["mem_available"] = mem_available
        except Exception:
            pass

    @staticmethod
    def _format_uptime_seconds(uptime_sec: int) -> str:
        days, rem = divmod(uptime_sec, 86400)
        hours, rem = divmod(rem, 3600)
        minutes, _ = divmod(rem, 60)
        parts = []
        if days:
            parts.append(f"{days}d")
        if hours:
            parts.append(f"{hours}h")
        if minutes or not parts:
            parts.append(f"{minutes}m")
        return " ".join(parts)

    def _fill_login_node_uptime_sync(self, result: dict):
        try:
            with open("/proc/uptime", "r", encoding="utf-8", errors="replace") as f:
                uptime_sec = int(float(f.read().split()[0]))
            result["uptime"] = self._format_uptime_seconds(uptime_sec)
        except Exception:
            pass

    def _collect_online_user_count_sync(self) -> int:
        try:
            out = subprocess.check_output(
                ["who"],
                stderr=subprocess.DEVNULL,
                timeout=2,
                text=True,
                errors="replace",
            )
            return sum(1 for line in out.splitlines() if line.strip())
        except Exception:
            return 0

    def _collect_login_processes_sync(self, exclude_root: bool = True,
                                      sort_by: str = "cpu_pct",
                                      limit: int = 50) -> tuple:
        try:
            stdout = self._collect_login_process_output_sync()
            processes, root_process_count = self._parse_login_process_output(stdout, exclude_root)
            sort_key = {
                "cpu_pct": "cpu_pct",
                "rss_kb": "rss_kb",
                "mem_pct": "mem_pct",
                "elapsed": "elapsed_seconds",
                "pid": "pid",
            }.get(sort_by, "cpu_pct")
            processes.sort(
                key=lambda process: (
                    process.get(sort_key, 0), process.get("pid", 0)
                ),
                reverse=True,
            )
            process_count_total = len(processes)
            selected = processes if limit == 0 else processes[:limit]
            for process in selected:
                process["start_ticks"] = self._read_proc_start_ticks(process["pid"])
            return selected, root_process_count, False, False, process_count_total
        except subprocess.TimeoutExpired:
            logger.warning("Command timeout: ps login-node process list")
            return [], 0, False, False, 0
        except Exception as e:
            logger.warning(f"ps login-node process list failed: {e}")
            return [], 0, False, False, 0

    def _collect_login_process_output_sync(self) -> str:
        return subprocess.check_output(
            ["ps", "-eo", "user:32,pid,stat,etime,etimes,pcpu,pmem,rss,comm", "--no-headers"],
            stderr=subprocess.DEVNULL,
            timeout=8,
            text=True,
            errors="replace",
        )

    def _parse_login_process_output(self, stdout: str, exclude_root: bool = True) -> tuple:
        processes = []
        root_process_count = 0
        for line in stdout.splitlines():
            parts = line.split(None, 8)
            if len(parts) < 9:
                continue
            user = parts[0]
            if user == "root":
                root_process_count += 1
                if exclude_root:
                    continue
            try:
                processes.append({
                    "user": user,
                    "pid": int(parts[1]),
                    "state": parts[2],
                    "elapsed": parts[3],
                    "elapsed_seconds": int(parts[4]),
                    "cpu_pct": float(parts[5]),
                    "mem_pct": float(parts[6]),
                    "rss_kb": int(parts[7]),
                    "cmd": parts[8] or "-",
                })
            except (ValueError, IndexError):
                continue
        return processes, root_process_count

    async def _format_login_node_snapshot(self, snapshot: dict, sort_by: str, limit: int,
                                          sort_key: str, cached_ts: float, stale: bool,
                                          refreshing: bool, detailed_commands: bool,
                                          monitor_target: str = "mgmt") -> dict:
        monitor_target = self._normalize_login_node_monitor_target(
            snapshot.get("monitor_target", monitor_target)
        )
        result = {k: v for k, v in snapshot.items() if k != "_all_processes"}
        result["monitor_target"] = monitor_target
        processes = list(snapshot.get("_all_processes", []))
        processes.sort(key=lambda p: (p.get(sort_key, 0), p.get("pid", 0)), reverse=True)
        selected = [dict(p) for p in (processes if limit == 0 else processes[:limit])]
        snapshot_has_detail = bool(snapshot.get("command_detail"))
        if detailed_commands and selected:
            if snapshot_has_detail:
                result["command_detail"] = True
                result["detail_fallback"] = False
            else:
                selected, detail_fallback = await self._enrich_login_process_cmdlines(selected, monitor_target)
                result["command_detail"] = True
                result["detail_fallback"] = detail_fallback
        else:
            if snapshot_has_detail:
                for process in selected:
                    process["cmd"] = self._fast_login_process_command(process.get("cmd"))
            result["command_detail"] = False
            result["detail_fallback"] = False
        result["requested_command_detail"] = bool(detailed_commands)
        result["processes"] = selected
        result["process_sort"] = sort_by
        result["process_limit"] = limit
        result["cache_age_sec"] = round(max(time.time() - cached_ts, 0), 2) if cached_ts else None
        result["stale"] = bool(stale)
        result["refreshing"] = bool(refreshing)
        self._decorate_process_capabilities(result, monitor_target)
        return result

    def _process_control_account(self) -> str:
        settings = self._load_user_settings_cached()
        return str(settings.get("clusterUsername") or os.environ.get("USER") or "").strip()

    def _decorate_process_capabilities(self, payload: dict, monitor_target: str) -> None:
        monitor_target = self._normalize_login_node_monitor_target(monitor_target)
        account_user = self._process_control_account()
        exact_target = monitor_target in {"mgmt", "backend"} or monitor_target.startswith("node:")
        for process in payload.get("processes", []):
            owner = str(process.get("user") or "")
            process_id = int(process.get("pid") or 0)
            identity_ready = int(process.get("start_ticks") or 0) > 0
            owned = bool(account_user) and owner == account_user
            is_dashboard_backend = monitor_target == "backend" and process_id == os.getpid()
            protected = process.get("control_protected") is True or (
                monitor_target == "backend"
                and process_id in {1, os.getpid(), os.getppid()}
            )
            allowed = (
                exact_target
                and identity_ready
                and owned
                and not protected
            )
            process.update(
                {
                    "target_id": monitor_target,
                    "can_terminate": allowed,
                    "can_force_kill": allowed and monitor_target != "mgmt",
                    "is_dashboard_backend": is_dashboard_backend,
                    "control_reason": (
                        "owned"
                        if allowed
                        else "aggregate_target"
                        if not exact_target
                        else "missing_identity"
                        if not identity_ready
                        else "protected_process"
                        if protected
                        else "not_owned"
                    ),
                }
            )

    @staticmethod
    def _fast_login_process_command(command) -> str:
        """Project a legacy detailed command line to its executable name."""
        value = str(command or "").strip()
        if not value:
            return "-"
        try:
            tokens = shlex.split(value)
        except ValueError:
            tokens = value.split()
        if not tokens:
            return "-"
        executable = tokens[0]
        if executable.startswith("[") and executable.endswith("]"):
            return executable
        return os.path.basename(executable.rstrip("/")) or executable

    async def _enrich_login_process_cmdlines(self, selected: List[dict],
                                             monitor_target: str = "mgmt") -> tuple:
        monitor_target = self._normalize_login_node_monitor_target(monitor_target)
        now = time.time()
        to_read = []
        skipped = False
        for idx, proc_info in enumerate(selected):
            pid = proc_info.get("pid")
            if not isinstance(pid, int):
                continue
            if self._should_skip_login_cmdline_detail(proc_info):
                skipped = True
                continue
            start_ticks = proc_info.get("start_ticks")
            process_identity = start_ticks if isinstance(start_ticks, int) and start_ticks > 0 else 0
            cache_key = (monitor_target, pid, process_identity)
            cached = self._login_node_cmdline_cache.get(cache_key)
            if cached and now - cached[1] < self._LOGIN_NODE_CMDLINE_TTL:
                proc_info["cmd"] = cached[0]
                continue
            to_read.append((idx, pid, proc_info.get("cmd", "-")))
        if not to_read:
            return selected, skipped

        loop = asyncio.get_event_loop()
        try:
            reader = (
                self._read_process_cmdlines_batch
                if self._should_collect_login_node_locally(monitor_target)
                else self._read_remote_process_cmdlines_batch
            )
            batch_cmds = await asyncio.wait_for(
                loop.run_in_executor(
                    self._executor,
                    reader,
                    [pid for _, pid, _ in to_read],
                ),
                timeout=4,
            )
        except asyncio.TimeoutError:
            logger.warning("login-node detailed command enrichment timed out")
            return selected, True

        fallback_used = False
        for idx, pid, fallback in to_read:
            cmd = batch_cmds.get(pid)
            if not cmd:
                cmd = fallback
                fallback_used = True
            selected[idx]["cmd"] = cmd
            if pid in batch_cmds:
                start_ticks = selected[idx].get("start_ticks")
                process_identity = (
                    start_ticks if isinstance(start_ticks, int) and start_ticks > 0 else 0
                )
                self._login_node_cmdline_cache[(monitor_target, pid, process_identity)] = (cmd, now)
        if len(self._login_node_cmdline_cache) > 2000:
            cutoff = now - self._LOGIN_NODE_CMDLINE_TTL
            for cache_key, (_, ts) in list(self._login_node_cmdline_cache.items()):
                if ts < cutoff:
                    self._login_node_cmdline_cache.pop(cache_key, None)
            overflow = len(self._login_node_cmdline_cache) - 2000
            if overflow > 0:
                oldest = sorted(
                    self._login_node_cmdline_cache,
                    key=lambda key: self._login_node_cmdline_cache[key][1],
                )
                for cache_key in oldest[:overflow]:
                    self._login_node_cmdline_cache.pop(cache_key, None)
        return selected, fallback_used or skipped

    @staticmethod
    def _should_skip_login_cmdline_detail(proc_info: dict) -> bool:
        user = str(proc_info.get("user") or "")
        cmd = str(proc_info.get("cmd") or "")
        system_users = {
            "root", "slurm", "mysql", "ldap", "influxdb", "nslcd", "icinga",
            "confluent", "polkitd", "dbus", "rpc", "chrony", "ntp",
        }
        system_commands = {
            "influxd", "mysqld", "slapd", "slurmctld", "slurmd", "nslcd",
            "icinga2", "confluent",
        }
        return user in system_users or cmd in system_commands

    def _read_process_cmdlines_batch(self, pids: List[int]) -> Dict[int, str]:
        if not pids:
            return {}
        result: Dict[int, str] = {}
        unique_pids = [pid for pid in dict.fromkeys(pids) if isinstance(pid, int) and pid > 0]
        if not unique_pids:
            return result
        for pid in unique_pids:
            try:
                with open(f"/proc/{pid}/cmdline", "rb") as f:
                    raw = f.read(8192)
                cmd = raw.replace(b"\0", b" ").decode("utf-8", errors="replace").strip()
                if cmd:
                    result[pid] = cmd
            except Exception as e:
                logger.debug(f"login-node cmdline read failed for pid {pid}: {e}")
        return result

    def _read_remote_process_cmdlines_batch(self, pids: List[int]) -> Dict[int, str]:
        if not pids:
            return {}
        unique_pids = [pid for pid in dict.fromkeys(pids) if isinstance(pid, int) and pid > 0]
        if not unique_pids:
            return {}
        script = r'''
for pid in "$@"; do
  if [ -r "/proc/$pid/cmdline" ]; then
    printf '__PID__%s\t' "$pid"
    tr '\000' ' ' < "/proc/$pid/cmdline" 2>/dev/null | head -c 8192
    printf '\n'
  fi
done
        '''
        remote_cmd = "bash -s -- " + " ".join(str(pid) for pid in unique_pids)
        try:
            if HAS_PARAMIKO and self._ssh_pool:
                login_host = getattr(config, "LOGIN_NODE_HOST", "mgmt") or "mgmt"
                stdout = self._ssh_pool.exec_cmd(
                    login_host,
                    remote_cmd,
                    timeout=4,
                    stdin_data=script,
                )
                if stdout is None:
                    return {}
            else:
                stdout = subprocess.check_output(
                    self._login_node_ssh_args() + [remote_cmd],
                    input=script,
                    stderr=subprocess.DEVNULL,
                    timeout=4,
                    text=True,
                    errors="replace",
                )
        except Exception as e:
            logger.debug(f"remote login-node cmdline batch failed: {e}")
            return {}
        result: Dict[int, str] = {}
        for line in stdout.splitlines():
            if not line.startswith("__PID__") or "\t" not in line:
                continue
            pid_text, cmd = line.split("\t", 1)
            try:
                pid = int(pid_text.replace("__PID__", "", 1))
            except ValueError:
                continue
            cmd = cmd.strip()
            if cmd:
                result[pid] = cmd
        return result

    def _read_process_cmdline(self, pid: int, fallback: str) -> str:
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                raw = f.read(8192)
            cmd = raw.replace(b"\0", b" ").decode("utf-8", errors="replace").strip()
            if cmd:
                return cmd
        except Exception:
            pass
        return fallback or "-"

    async def kill_process(
        self,
        pid: int,
        start_ticks: int,
        *,
        target: str,
        force: bool = False,
    ) -> dict:
        """终止登录节点上的指定进程（仅限当前用户的进程）"""
        if not isinstance(pid, int) or pid <= 0 or not isinstance(start_ticks, int) or start_ticks <= 0:
            return {"success": False, "message": "无效或过期的进程标识，请刷新后重试"}
        monitor_target = self._normalize_login_node_monitor_target(target)
        if monitor_target != "mgmt":
            return {
                "success": False,
                "message": "该目标必须由 Agent 精确主机控制器处理",
            }
        if force:
            return {
                "success": False,
                "message": "mgmt watcher 不支持 SIGKILL",
            }
        if not self._should_collect_login_node_locally(monitor_target):
            loop = asyncio.get_event_loop()
            success, message = await loop.run_in_executor(
                self._executor, self._request_login_node_kill_via_probe_sync, pid, start_ticks
            )
            return {"success": success, "message": message}
        actual_start = self._read_proc_start_ticks(pid)
        if actual_start != start_ticks:
            return {"success": False, "message": "进程已退出或PID已被复用，请刷新后重试"}
        owner = ""
        try:
            import pwd

            owner = pwd.getpwuid(os.stat(f"/proc/{pid}").st_uid).pw_name
        except (ImportError, KeyError, OSError):
            pass
        if owner != self._process_control_account():
            return {"success": False, "message": "只能终止当前 Cluster 用户自己的进程"}
        try:
            os.kill(pid, signal.SIGTERM)
            return {"success": True, "message": f"已发送终止信号到进程 {pid}"}
        except (OSError, PermissionError) as exc:
            return {"success": False, "message": f"无法终止进程 {pid}（{exc}）"}

    def _request_login_node_kill_via_probe_sync(self, pid: int, start_ticks: int) -> tuple:
        runtime_dir = self._runtime_dir
        try:
            os.makedirs(runtime_dir, exist_ok=True)
            token = f"{int(time.time() * 1000)}_{os.getpid()}_{int(pid)}"
            req = os.path.join(runtime_dir, f"login_node_kill_{token}.req")
            resp = os.path.join(runtime_dir, f"login_node_kill_{token}.resp")
            tmp = req + ".tmp"
            with open(resp, "w", encoding="utf-8"):
                pass
            os.chmod(resp, 0o600)
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(f"{int(pid)}|{int(start_ticks)}\n")
            os.replace(tmp, req)
            deadline = time.time() + 6.0
            while time.time() < deadline:
                try:
                    with open(resp, "r", encoding="utf-8", errors="replace") as f:
                        raw_content = f.read()
                except OSError:
                    raw_content = ""
                if raw_content.endswith("\n"):
                    content = raw_content.strip()
                    try:
                        os.remove(resp)
                    except OSError:
                        pass
                    status, _, message = content.partition("\t")
                    return status == "ok", message or content or "mgmt kill helper returned empty response"
                time.sleep(0.2)
            try:
                os.remove(req)
            except OSError:
                pass
            try:
                os.remove(resp)
            except OSError:
                pass
            return False, "mgmt kill helper 未响应，请确认隧道 watcher 正在运行"
        except Exception as e:
            return False, f"无法提交 mgmt 进程终止请求（{e}）"

    def _kill_remote_login_process_sync(self, pid: int) -> tuple:
        try:
            subprocess.check_output(
                self._login_node_ssh_args() + [f"kill {int(pid)} 2>&1"],
                stderr=subprocess.STDOUT,
                timeout=5,
                text=True,
                errors="replace",
            )
            return True, f"已在 mgmt 发送终止信号到进程 {pid}"
        except subprocess.CalledProcessError as e:
            out = (e.output or "").strip()
            if not out:
                out = "可能无权限或进程不存在"
            return False, f"无法终止 mgmt 上的进程 {pid}（{out}）"
        except Exception as e:
            return False, f"无法连接 mgmt 终止进程 {pid}（{e}）"














    @staticmethod
    def _history_query(history, timestamps, last_n: int, since: float) -> List[dict]:
        size = len(history)
        if size == 0:
            return []
        if len(timestamps) != size:
            timestamps = [history[index].get("t", 0) for index in range(size)]
        start = bisect.bisect_left(timestamps, since) if since > 0 else 0
        if last_n > 0:
            start = max(start, size - last_n)
        try:
            return list(history[start:])
        except TypeError:
            return [history[index] for index in range(start, size)]

    def get_node_history(self, node_name: str, last_n: int = 300, since: float = 0) -> List[dict]:
        history = self._node_history.get(node_name, [])
        timestamps = self._node_history_times.get(node_name, [])
        return self._history_query(history, timestamps, last_n, since)

    def get_job_history(self, job_id: str, last_n: int = 300, since: float = 0) -> List[dict]:
        history = self._job_history.get(job_id, [])
        timestamps = self._job_history_times.get(job_id, [])
        return self._history_query(history, timestamps, last_n, since)

    def get_history_batch(
        self, node_name: Optional[str], job_ids: List[str], last_n: int, since: float
    ) -> dict:
        node = None
        if node_name is not None:
            node = {
                "node": node_name,
                "data": self.get_node_history(node_name, last_n=last_n, since=since),
            }
        jobs = [
            {
                "job_id": job_id,
                "data": self.get_job_history(job_id, last_n=last_n, since=since),
            }
            for job_id in job_ids
        ]
        return {"node": node, "jobs": jobs, "points": last_n, "since": since}





    def snapshot_to_dict(self, snap: ClusterSnapshot) -> dict:
        _node_vis = self._load_user_settings_cached().get("nodeVisibility", {})

        nodes_list = []
        for n in snap.nodes.values():
            # 如果节点设置为不显示，则跳过
            vis = _node_vis.get(n.name, {})
            if vis and not vis.get("show", True):
                continue
            nodes_list.append({
                "name": n.name, "state": n.state,
                "cpus_total": n.cpus_total, "cpus_alloc": n.cpus_alloc, "cpus_idle": n.cpus_idle,
                "mem_total_gb": n.mem_total_gb, "mem_used_gb": n.mem_used_gb, "mem_free_gb": n.mem_free_gb,
                "cpu_percent": n.cpu_percent,
                "gpu_util_percent": n.gpu_util_percent,
                "gpu_mem_used_gb": n.gpu_mem_used_gb,
                "gpu_mem_total_gb": n.gpu_mem_total_gb,
                "gpu_count": n.gpu_count,
                "gpus": n.gpus,
                "sampled_at": n.sampled_at,
                "stale": n.stale,
                "metrics_available": n.metrics_available,
                "sample_error": n.sample_error,
                "partitions": n.partitions, "jobs": n.jobs
            })
        jobs_list = []
        for j in snap.jobs.values():
            jobs_list.append(self._job_to_dict(j))
        # 添加最近结束的任务（带 end_time 标记）
        for jid, (fj, end_t) in self._recently_finished.items():
            d = self._job_to_dict(fj)
            d["end_time"] = time.strftime("%H:%M:%S", time.localtime(end_t))
            d["end_timestamp"] = end_t
            jobs_list.append(d)
        parts_list = []
        visible_node_names = set(nd["name"] for nd in nodes_list)
        for p in snap.partitions.values():
            # 过滤分区内的节点列表，只保留可见节点
            filtered_node_list = [n for n in p.node_list if n in visible_node_names] if _node_vis else p.node_list
            parts_list.append({
                "name": p.name, "state": p.state,
                "nodes_total": p.nodes_total, "nodes_idle": p.nodes_idle,
                "nodes_alloc": p.nodes_alloc, "nodes_down": p.nodes_down,
                "cpus_total": p.cpus_total, "cpus_alloc": p.cpus_alloc,
                "timelimit": p.timelimit,
                "node_list": filtered_node_list
            })
        # Summary 使用可见节点统计
        visible_nodes = [snap.nodes[nd["name"]] for nd in nodes_list if nd["name"] in snap.nodes]
        fresh_visible_nodes = [node for node in visible_nodes if not node.stale]
        total_cpus = sum(n.cpus_total for n in visible_nodes)
        alloc_cpus = sum(n.cpus_alloc for n in visible_nodes)
        total_mem = sum(n.mem_total_gb for n in fresh_visible_nodes)
        used_mem = sum(n.mem_used_gb for n in fresh_visible_nodes)
        total_gpu = sum(n.gpu_count for n in fresh_visible_nodes)
        total_gpu_mem = sum(n.gpu_mem_total_gb for n in fresh_visible_nodes)
        used_gpu_mem = sum(n.gpu_mem_used_gb for n in fresh_visible_nodes)
        running = sum(1 for j in snap.jobs.values() if j.state == "RUNNING")
        pending = sum(1 for j in snap.jobs.values() if j.state == "PENDING")
        return {
            "timestamp": snap.timestamp,
            "summary": {
                "total_nodes": len(visible_nodes),
                "total_cpus": total_cpus, "alloc_cpus": alloc_cpus,
                "total_mem_gb": round(total_mem, 2), "used_mem_gb": round(used_mem, 2),
                "total_gpus": total_gpu,
                "total_gpu_mem_gb": round(total_gpu_mem, 2),
                "used_gpu_mem_gb": round(used_gpu_mem, 2),
                "sampled_nodes": len(fresh_visible_nodes),
                "stale_nodes": len(visible_nodes) - len(fresh_visible_nodes),
                "running_jobs": running, "pending_jobs": pending,
                "total_jobs": len(snap.jobs)
            },
            "nodes": sorted(nodes_list, key=lambda x: x["name"]),
            "jobs": sorted(jobs_list, key=lambda x: x["job_id"]),
            "partitions": sorted(parts_list, key=lambda x: x["name"]),
            "all_partitions": sorted([{
                "name": p.name, "node_list": p.node_list
            } for p in snap.partitions.values()], key=lambda x: x["name"]),
            "_slurm_query_status": copy.deepcopy(getattr(self, "_slurm_query_status", {})),
        }

    def _job_to_dict(self, j: JobInfo) -> dict:
        return {
            "job_id": j.job_id, "raw_job_id": j.raw_job_id, "name": j.name, "user": j.user,
            "state": j.state, "partition": j.partition,
            "partitions": list(j.partitions or self._split_partition_list(j.partition)),
            "nodes": j.nodes, "node_list": list(j.node_list or self._expand_nodelist(j.nodes)),
            "num_cpus": j.num_cpus, "num_nodes": j.num_nodes,
            "time_used": j.time_used, "time_limit": j.time_limit,
            "submit_time": j.submit_time, "start_time": j.start_time,
            "work_dir": j.work_dir, "cpu_percent": j.cpu_percent,
            "stdout_path": j.stdout_path, "stderr_path": j.stderr_path,
            "mem_used_gb": j.mem_used_gb,
            "mem_rss_gb": j.mem_rss_gb,
            "mem_file_cache_gb": j.mem_file_cache_gb,
            "mem_limit_gb": j.mem_limit_gb,
            "allocated_tres": j.allocated_tres,
            "gpu_allocated_count": j.gpu_allocated_count,
            "gpu_util_percent": j.gpu_util_percent,
            "gpu_mem_used_gb": j.gpu_mem_used_gb,
            "gpu_mem_total_gb": j.gpu_mem_total_gb,
            "gpu_mem_observed_total_gb": j.gpu_mem_observed_total_gb or j.gpu_mem_total_gb,
            "gpu_mem_unit": "GiB",
            "gpu_count": j.gpu_count,
            "sampled_at": j.sampled_at,
            "stale": j.stale,
            "metrics_available": j.metrics_available,
            "sample_error": j.sample_error,
        }
