"""Exact Slurm evidence used when an autonomous successor cannot take over."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime

_TERMINAL_STATES = {
    "BOOT_FAIL",
    "CANCELLED",
    "COMPLETED",
    "DEADLINE",
    "FAILED",
    "NODE_FAIL",
    "OUT_OF_MEMORY",
    "PREEMPTED",
    "TIMEOUT",
}
_UNUSABLE_NODE_STATES = {"down", "drain", "drained", "draining", "fail", "failing"}


def accounting_command(job_id: str) -> tuple[str, ...]:
    if not job_id.isdigit():
        raise ValueError("job_id must contain only decimal digits")
    return (
        "sacct",
        "--allocations",
        "--noheader",
        "--parsable2",
        "--duplicates",
        "--local",
        f"--jobs={job_id}",
        "--starttime=now-30days",
        "--endtime=now",
        "--format=JobIDRaw,JobName%128,Partition%128,State%32,ExitCode,Start,End,"
        "Reason%128,Comment%256,AllocCPUS,NodeList%128",
    )


@dataclass(frozen=True, slots=True)
class JobAccounting:
    state: str
    exit_code: str
    started_at: datetime | None
    ended_at: datetime
    reason: str
    comment: str
    allocated_cpus: int
    node_list: str

    @property
    def never_allocated(self) -> bool:
        return (
            self.allocated_cpus == 0
            and self.node_list in {"", "None", "None assigned", "(null)", "Unknown"}
            and (self.started_at is None or self.started_at == self.ended_at)
        )


def parse_terminal_accounting(
    output: str,
    *,
    job_id: str,
    job_name: str,
    partition: str,
    comments: set[str],
) -> JobAccounting | None:
    """Require one exact allocation row with a completed accounting record."""
    lines = [line for line in output.splitlines() if line.strip()]
    if len(lines) != 1:
        return None
    fields = [field.strip() for field in lines[0].split("|")]
    if len(fields) != 11:
        return None
    identity, name, part, raw_state, exit_code, start, end, reason, comment, cpus, nodes = fields
    state = (
        raw_state.split(" by ", 1)[0] if re.fullmatch(r"CANCELLED by \d+", raw_state) else raw_state
    )
    if (
        (identity, name, part) != (job_id, job_name, partition)
        or comment not in comments
        or state not in _TERMINAL_STATES
        or not re.fullmatch(r"\d+:\d+", exit_code)
        or not cpus.isdigit()
    ):
        return None
    try:
        started_at = (
            None if start in {"Unknown", "None"} else datetime.strptime(start, "%Y-%m-%dT%H:%M:%S")
        )
        ended_at = datetime.strptime(end, "%Y-%m-%dT%H:%M:%S")
    except ValueError:
        return None
    if started_at is not None and started_at > ended_at:
        return None
    return JobAccounting(state, exit_code, started_at, ended_at, reason, comment, int(cpus), nodes)


def is_resource_wait(reason: str) -> bool:
    reason = reason.strip()
    return (
        reason in {"Resources", "ReqNodeNotAvail", "Nodes required for job are DOWN or DRAINED"}
        or re.fullmatch(r"ReqNodeNotAvail,\s*UnavailableNodes:\s*[A-Za-z0-9.,_\[\]-]+", reason)
        is not None
    )


@dataclass(frozen=True, slots=True)
class RecoveryNode:
    state: str
    idle_cpus: int | None
    free_memory_mib: int | None

    @property
    def unavailable(self) -> bool:
        return self.state.rstrip("*") in _UNUSABLE_NODE_STATES

    @property
    def observed(self) -> bool:
        return (
            self.unavailable or self.state in {"allocated", "completing"}
            or (
                self.state in {"idle", "mixed"}
                and self.idle_cpus is not None
                and (self.idle_cpus == 0 or self.free_memory_mib is not None)
            )
        )

    def has_capacity(self, memory_mib: int) -> bool:
        return (
            self.state in {"idle", "mixed"}
            and self.idle_cpus is not None
            and self.idle_cpus >= 1
            and self.free_memory_mib is not None
            and self.free_memory_mib >= memory_mib
        )


def parse_recovery_nodes(output: str) -> dict[tuple[str, str], RecoveryNode | None]:
    records: dict[tuple[str, str], RecoveryNode | None] = {}
    for raw_line in output.splitlines():
        fields = [field.strip() for field in raw_line.split("|")]
        if len(fields) < 2:
            continue
        key = fields[0].rstrip("*"), fields[1]
        if key in records or len(fields) != 6:
            records[key] = None
            continue
        _, _, state, cpu_summary, free_memory, _ = fields
        cpu_parts = cpu_summary.split("/")
        idle_cpus = None
        if len(cpu_parts) == 4 and all(part.isdigit() for part in cpu_parts):
            allocated, idle, other, total = (int(part) for part in cpu_parts)
            if total > 0 and allocated + idle + other == total:
                idle_cpus = idle
        records[key] = RecoveryNode(
            state.lower(),
            idle_cpus,
            int(free_memory) if free_memory.isdigit() else None,
        )
    return records
