"""Allocate recorded Slurm job core-hours to local calendar bins."""

from __future__ import annotations

import math
import re
from bisect import bisect_left, bisect_right
from calendar import monthrange
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Literal, TypedDict, cast

from ..shared.job_ids import is_grouped_array

UsageGranularity = Literal["day", "week", "month"]

# The example uses fixed UTC+8 calendar boundaries for modern Slurm timestamps.
_SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")
_MAX_DAYS = 3_660
_MAX_JOBS = 250_000
_MAX_BIN_UPDATES = 1_000_000
_MAX_RESULT_BINS = 100_000
_ACTIVE_STATES = {"PENDING", "CONFIGURING", "RUNNING", "COMPLETING", "SUSPENDED"}
_TERMINAL_STATES = {
    "BOOT_FAIL", "CANCELLED", "COMPLETED", "DEADLINE", "FAILED", "NODE_FAIL",
    "OUT_OF_MEMORY", "PREEMPTED", "REVOKED", "SPECIAL_EXIT", "TIMEOUT",
}
_SLURM_DURATION = re.compile(r"(?:(\d{1,7})-(\d{1,2}):|(\d{1,7}):)?(\d{1,2}):(\d{2})")


def parse_granularity(value: str) -> UsageGranularity:
    if value not in {"day", "week", "month"}:
        raise ValueError("统计粒度须为 day、week 或 month。")
    return cast(UsageGranularity, value)


class HistoryUsageTooLarge(ValueError):
    """An exact usage query would exceed interactive work or response limits."""


class _UserUsage(TypedDict):
    user: str
    core_hours: float
    bins: dict[str, float]


@dataclass(frozen=True, slots=True)
class UsageRange:
    start: date
    end: date
    granularity: UsageGranularity

    @classmethod
    def parse(cls, start: str, end: str, granularity: str) -> UsageRange:
        try:
            first, last = date.fromisoformat(start), date.fromisoformat(end)
        except ValueError as exc:
            raise ValueError("开始和结束日期须使用 YYYY-MM-DD 格式。") from exc
        if first.isoformat() != start or last.isoformat() != end:
            raise ValueError("开始和结束日期须使用 YYYY-MM-DD 格式。")
        if first > last:
            raise ValueError("结束日期不能早于开始日期。")
        if last == date.max:
            raise ValueError("结束日期须早于 9999-12-31。")
        if (last - first).days >= _MAX_DAYS:
            raise ValueError(f"单次用量查询最长为 {_MAX_DAYS:,} 天。")
        return cls(first, last, parse_granularity(granularity))

    @classmethod
    def from_archive(
        cls,
        granularity: UsageGranularity,
        records: Iterable[tuple[float, object, object]],
    ) -> UsageRange | None:
        """Find the observed calendar extent without retaining job payloads."""
        first: date | None = None
        last: date | None = None
        for scanned, (end_timestamp, raw_start, raw_elapsed) in enumerate(records, start=1):
            _check_job_count(scanned)
            elapsed = _elapsed_seconds(raw_elapsed)
            start = _start_timestamp(raw_start) if elapsed != 0 else None
            end = start + elapsed if start is not None and elapsed else None
            if end is None or (end_timestamp > 0 and end > end_timestamp):
                end = end_timestamp if end_timestamp > 0 else None
            start_day = _archive_day(start)
            end_day = _archive_day(end, exclusive=True)
            for day in {start_day, end_day}:
                if day is None:
                    continue
                first = day if first is None else min(first, day)
                last = day if last is None else max(last, day)
        return cls(first, last, granularity) if first is not None and last is not None else None

    @property
    def start_timestamp(self) -> float:
        return _midnight(self.start)

    def bins(self) -> tuple[list[str], list[float]]:
        last = self.end + timedelta(days=1)
        cursor = self.start
        labels: list[str] = []
        boundaries: list[float] = []
        while cursor < last:
            if len(labels) == _MAX_DAYS:
                raise HistoryUsageTooLarge("归档日期跨度较长。请改用按周或按月。")
            labels.append(cursor.isoformat())
            boundaries.append(_midnight(cursor))
            days = 1
            if self.granularity == "week":
                days = 7 - cursor.weekday()
            elif self.granularity == "month":
                days = monthrange(cursor.year, cursor.month)[1] + 1 - cursor.day
            cursor += timedelta(days=min(days, (last - cursor).days))
        boundaries.append(_midnight(last))
        return labels, boundaries


def aggregate_usage(
    period: UsageRange | None,
    owners: Iterable[str],
    jobs: Iterable[tuple[str, float, Mapping[str, Any]]],
    *,
    archive_granularity: UsageGranularity | None = None,
) -> dict[str, Any]:
    labels, boundaries = period.bins() if period is not None else ([], [])
    first, last = (boundaries[0], boundaries[-1]) if boundaries else (0, 0)
    core_seconds: dict[str, dict[int, float]] = {owner: {} for owner in owners if owner}
    excluded = bin_updates = result_bins = 0

    for scanned, (job_id, end_timestamp, job) in enumerate(jobs, start=1):
        _check_job_count(scanned)

        state = str(job.get("state", "")).strip().split(" ", 1)[0].rstrip("+").upper()
        if state in _ACTIVE_STATES:
            continue
        elapsed = _elapsed_seconds(job.get("time_used"))
        # Queued jobs can carry requested cores and a predicted start. A zero
        # recorded runtime contributes zero even if the job is later archived.
        if elapsed == 0:
            continue

        start = _start_timestamp(job.get("start_time"))
        observed_end = end_timestamp if math.isfinite(end_timestamp) and end_timestamp > 0 else None
        end = start + elapsed if start is not None and elapsed is not None else None
        # %M is measured at the last Slurm observation. The archive end is
        # often when the collector noticed disappearance, which is later.
        if start is None or end is None or (observed_end is not None and end > observed_end):
            if archive_granularity is not None or _archive_overlaps(
                first, last, start, observed_end
            ):
                excluded += 1
            continue

        left, right = max(first, start), min(last, end)
        if left >= right:
            continue
        owner = job.get("user")
        cpus = job.get("num_cpus")
        if (
            state not in _TERMINAL_STATES
            or is_grouped_array(job_id)
            or not isinstance(owner, str)
            or owner.strip() not in core_seconds
            or type(cpus) is not int
            or not 0 < cpus < (1 << 32)
        ):
            excluded += 1
            continue

        totals = core_seconds[owner.strip()]
        begin = bisect_right(boundaries, left) - 1
        stop = bisect_left(boundaries, right)
        bin_updates += stop - begin
        if bin_updates > _MAX_BIN_UPDATES:
            raise HistoryUsageTooLarge("用量查询涉及的统计区间过多。请缩短范围或增大统计粒度。")
        for index in range(begin, stop):
            overlap = min(right, boundaries[index + 1]) - max(left, boundaries[index])
            if index not in totals:
                result_bins += 1
            totals[index] = totals.get(index, 0) + overlap * cpus
        if result_bins > _MAX_RESULT_BINS:
            raise HistoryUsageTooLarge("用量结果过大。请缩短范围或增大统计粒度。")

    users: list[_UserUsage] = [
        {
            "user": owner,
            "core_hours": math.fsum(core_seconds[owner].values()) / 3600,
            "bins": {
                labels[index]: seconds / 3600
                for index, seconds in core_seconds[owner].items()
            },
        }
        for owner in sorted(core_seconds)
    ]
    return {
        "start": period.start.isoformat() if period is not None else None,
        "end": period.end.isoformat() if period is not None else None,
        "granularity": period.granularity if period is not None else archive_granularity,
        "bins": labels,
        "users": users,
        "total_core_hours": math.fsum(user["core_hours"] for user in users),
        "excluded_jobs": excluded,
    }


def _midnight(day: date) -> float:
    return datetime.combine(day, time.min, _SHANGHAI).timestamp()


def _check_job_count(count: int) -> None:
    if count > _MAX_JOBS:
        raise HistoryUsageTooLarge("用量查询涉及的归档任务过多。请缩短时间范围。")


def _archive_day(timestamp: float | None, *, exclusive: bool = False) -> date | None:
    if timestamp is None:
        return None
    try:
        local = datetime.fromtimestamp(timestamp, _SHANGHAI)
        day = (local - timedelta(microseconds=1) if exclusive else local).date()
        return day if day < date.max else None
    except (OverflowError, OSError, ValueError):
        return None


def _archive_overlaps(first: float, last: float, start: float | None, end: float | None) -> bool:
    # Scope exclusions using the available archive timestamps when the recorded
    # runtime cannot be placed. An end at midnight belongs to the preceding day.
    if start is not None and end is not None and start < end:
        return start < last and end > first
    return (start is not None and first <= start < last) or (
        end is not None and first < end <= last
    )


def _start_timestamp(raw: object) -> float | None:
    if not isinstance(raw, str) or len(raw) < 19 or raw[10] not in {"T", " "}:
        return None
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=_SHANGHAI)).timestamp()


def _elapsed_seconds(raw: object) -> int | None:
    if not isinstance(raw, str):
        return None
    match = _SLURM_DURATION.fullmatch(raw)
    if not match:
        return None
    days, day_hours, hours, minutes, seconds = (int(value or 0) for value in match.groups())
    if day_hours >= 24 or minutes >= 60 or seconds >= 60:
        return None
    return ((days * 24 + day_hours + hours) * 60 + minutes) * 60 + seconds
