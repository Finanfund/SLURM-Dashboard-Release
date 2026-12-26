"""Measure end-to-end protocol encoding and durable local ingestion."""

from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path
from statistics import quantiles
from time import perf_counter, time_ns

from slurm_dashboard.shared import BatchEnvelope, Cursor, EventKind, EventRecord
from slurm_dashboard.windows_host.persistence import ReceivedBatch, SegmentStore


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batches", type=int, default=100)
    parser.add_argument("--records-per-batch", type=int, default=100)
    parser.add_argument("--durability-group-size", type=int, default=1)
    parser.add_argument("--payload-bytes", type=int, default=512)
    parser.add_argument("--min-records-per-second", type=float, default=1_000.0)
    return parser.parse_args()


def percentile_95(samples: list[float]) -> float:
    if len(samples) < 2:
        return samples[0]
    return quantiles(samples, n=100, method="inclusive")[94]


def main() -> None:
    args = parse_args()
    if (
        args.batches <= 0
        or args.records_per_batch <= 0
        or args.durability_group_size <= 0
        or args.payload_bytes < 0
    ):
        raise SystemExit("batch, record and payload arguments must be positive")

    dataset_id = "benchmark-dataset"
    stream_epoch = "benchmark-epoch"
    sequence = 0
    wire_bytes = 0
    batch_latencies: list[float] = []
    durability_groups = 0
    segment_count = 0
    started = perf_counter()
    with (
        tempfile.TemporaryDirectory(prefix="slurm-dashboard-benchmark-") as directory,
        SegmentStore(Path(directory)) as store,
    ):
        received_group: list[ReceivedBatch] = []
        for batch_index in range(args.batches):
            records = []
            for record_index in range(args.records_per_batch):
                records.append(
                    EventRecord(
                        cursor=Cursor(dataset_id, stream_epoch, sequence),
                        kind=EventKind.DATA,
                        name="benchmark.sample",
                        occurred_at_ns=time_ns(),
                        payload={
                            "batch": batch_index,
                            "record": record_index,
                            "value": "x" * args.payload_bytes,
                        },
                    )
                )
                sequence += 1
            envelope = BatchEnvelope.from_records(
                records,
                producer_instance_id="benchmark-instance",
            )
            wire = envelope.to_wire()
            wire_bytes += len(wire)
            received_group.append(store.receive(wire))
            if len(received_group) >= args.durability_group_size:
                batch_started = perf_counter()
                result = store.make_durable_group(received_group)
                batch_latencies.append(perf_counter() - batch_started)
                durability_groups += 1
                if result.ack.cursor != envelope.last_cursor:
                    raise RuntimeError("durable cursor did not reach the group tail")
                received_group.clear()
        if received_group:
            batch_started = perf_counter()
            result = store.make_durable_group(received_group)
            batch_latencies.append(perf_counter() - batch_started)
            durability_groups += 1
            if result.ack.cursor.sequence != sequence - 1:
                raise RuntimeError("durable cursor did not reach the final group tail")
        if store.durable_cursor(dataset_id) != Cursor(
            dataset_id,
            stream_epoch,
            sequence - 1,
        ):
            raise RuntimeError("final durable cursor mismatch")
        segment_count = len(list(store.segments_dir.glob("*.segment")))
    elapsed = perf_counter() - started
    records_per_second = sequence / elapsed
    report = {
        "batch_count": args.batches,
        "durability_group_count": durability_groups,
        "durability_group_size": args.durability_group_size,
        "elapsed_seconds": round(elapsed, 6),
        "durable_group_p95_ms": round(percentile_95(batch_latencies) * 1_000, 3),
        "payload_bytes_per_record": args.payload_bytes,
        "records": sequence,
        "records_per_second": round(records_per_second, 3),
        "segment_count": segment_count,
        "wire_mebibytes_per_second": round(wire_bytes / elapsed / (1024 * 1024), 3),
    }
    print(json.dumps(report, sort_keys=True))
    if records_per_second < args.min_records_per_second:
        raise SystemExit(
            f"throughput {records_per_second:.1f} records/s is below "
            f"{args.min_records_per_second:.1f} records/s"
        )


if __name__ == "__main__":
    main()
