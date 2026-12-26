from __future__ import annotations

from datetime import datetime
from typing import Any

import pytest

from slurm_dashboard.windows_host.history_projection import LocalHistoryProjection
from slurm_dashboard.windows_host.history_usage import UsageRange, aggregate_usage


def _archive_job(
    user: str,
    start: str,
    elapsed: str,
    end: str = "",
    *,
    cpus: int = 4,
    state: str = "COMPLETED",
) -> dict[str, Any]:
    return {
        "end_time": datetime.fromisoformat(end).timestamp() if end else 0,
        "job": {
            "user": user,
            "start_time": start,
            "time_used": elapsed,
            "num_cpus": cpus,
            "state": state,
        },
    }


@pytest.mark.parametrize(
    ("granularity", "bins", "alex_bins", "alice_bins"),
    [
        (
            "day",
            ["2026-09-30", "2026-10-01", "2026-10-02", "2026-10-03", "2026-10-04", "2026-10-05"],
            {"2026-09-30": 4, "2026-10-01": 96, "2026-10-02": 4},
            {"2026-10-04": 2, "2026-10-05": 2},
        ),
        ("week", ["2026-09-30", "2026-10-05"], {"2026-09-30": 104},
         {"2026-09-30": 2, "2026-10-05": 2}),
        ("month", ["2026-09-30", "2026-10-01"], {"2026-09-30": 4, "2026-10-01": 100},
         {"2026-10-01": 4}),
    ],
)
def test_archive_usage_uses_reported_runtime_and_local_calendar_boundaries(
    granularity: str,
    bins: list[str],
    alex_bins: dict[str, float],
    alice_bins: dict[str, float],
) -> None:
    with LocalHistoryProjection() as projection:
        projection.import_legacy([], {
            # Recorded disappearance is much later than the last elapsed time.
            "100": _archive_job("alex", "2026-09-30T23:00:00", "1-02:00:00",
                                "2026-10-04T16:00:00Z"),
            "101_2": _archive_job("alice", "2026-10-04T15:00:00Z", "2:00:00",
                                  "2026-10-05T02:00:00+08:00", cpus=2, state="FAILED"),
            "102": _archive_job("former", "2026-09-29T23:00:00", "1:00:00",
                                "2026-09-30T00:00:00+08:00"),
        })
        payload = projection.archived_usage_payload(
            UsageRange.parse("2026-09-30", "2026-10-05", granularity),
        )

    assert payload == {
        "start": "2026-09-30",
        "end": "2026-10-05",
        "granularity": granularity,
        "bins": bins,
        "users": [
            {"user": "alex", "core_hours": 104, "bins": alex_bins},
            {"user": "alice", "core_hours": 4, "bins": alice_bins},
            {"user": "former", "core_hours": 0, "bins": {}},
        ],
        "total_core_hours": 108,
        "excluded_jobs": 0,
    }


def test_archive_usage_clips_runtime_and_scopes_incomplete_records() -> None:
    with LocalHistoryProjection() as projection:
        projection.import_legacy([], {
            "100": _archive_job("alex", "2026-09-30T23:00:00+08:00", "1-02:00:00"),
            "101": _archive_job("alex", "2026-10-01T22:00:00", "30:00",
                                "2026-10-01T22:40:00+08:00"),
            "102_[1-9]": _archive_job("alex", "2026-10-01T01:00:00", "0:00",
                                      "2026-10-01T02:00:00+08:00"),
            "103": _archive_job("alex", "N/A", "0:00", "2026-10-01T02:00:00+08:00"),
            "104": _archive_job("alex", "2026-10-01T01:00:00", "0:30",
                                "2026-10-01T01:00:05+08:00"),
            "105": _archive_job("alex", "2026-10-01T02:00:00", "1:00:00", cpus=0),
            "106": _archive_job("alice", "N/A", "2:00", "2026-10-01T03:00:00+08:00"),
            "107": _archive_job("alex", "2026-09-30T23:00:00", "invalid",
                                "2026-10-02T01:00:00+08:00"),
            "108_[1-9]": _archive_job("alex", "2026-10-01T03:00:00", "1:00:00"),
            "109": _archive_job("alex", "2026-10-02T04:00:00", "invalid"),
            "110": _archive_job("alex", "2026-10-01T04:00:00", "1:00:00", state="RUNNING"),
            "111": _archive_job("alice", "N/A", "2:00", "2026-10-01T00:00:00+08:00"),
        })
        payload = projection.archived_usage_payload(
            UsageRange.parse("2026-10-01", "2026-10-01", "day"),
        )

    assert payload["total_core_hours"] == 98
    assert payload["users"] == [
        {"user": "alex", "core_hours": 98, "bins": {"2026-10-01": 98}},
        {"user": "alice", "core_hours": 0, "bins": {}},
    ]
    assert payload["excluded_jobs"] == 5


def test_archive_usage_january_rollover_with_empty_archive() -> None:
    period = UsageRange.parse("2026-12-30", "2027-02-01", "month")
    payload = aggregate_usage(period, [], [])
    assert payload["bins"] == ["2026-12-30", "2027-01-01", "2027-02-01"]
    assert payload["users"] == []
    assert payload["total_core_hours"] == 0


def test_all_usage_uses_archive_dates_and_includes_unplaceable_records() -> None:
    with LocalHistoryProjection() as projection:
        projection.import_legacy([], {
            "100": _archive_job("alex", "2026-04-01T23:00:00+08:00", "1:00:00",
                                "2026-07-07T00:00:00+08:00"),
            "101": _archive_job("alex", "2026-11-30T23:00:00+08:00", "2:00:00"),
            "102": _archive_job("other", "N/A", "2:00:00"),
            "103": _archive_job("other", "2026-12-30T12:00:00+08:00", "0:00",
                                "2026-11-29T00:00:00+08:00"),
        })

        daily = projection.archived_usage_payload("day")
        monthly = projection.archived_usage_payload("month")

    assert daily["start"] == "2026-04-01"
    assert daily["end"] == "2026-12-01"
    assert daily["users"][0]["bins"] == {"2026-04-01": 4, "2026-11-30": 4, "2026-12-01": 4}
    assert daily["excluded_jobs"] == monthly["excluded_jobs"] == 1
    assert daily["total_core_hours"] == monthly["total_core_hours"] == 12


def test_all_usage_with_empty_archive_has_no_date_extent() -> None:
    with LocalHistoryProjection() as projection:
        payload = projection.archived_usage_payload("month")

    assert payload["start"] is payload["end"] is None
    assert payload["bins"] == payload["users"] == []
    assert payload["granularity"] == "month"
