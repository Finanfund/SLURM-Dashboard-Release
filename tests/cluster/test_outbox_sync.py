"""Recovery and acknowledgement invariants for the node-local agent stream."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from slurm_dashboard.cluster_agent.checkpoint import WarmCheckpointStore
from slurm_dashboard.cluster_agent.config import AgentConfig
from slurm_dashboard.cluster_agent.history import (
    AgentOutbox,
    LiveHistory,
    OutboxCapacityExceeded,
    OutboxError,
)
from slurm_dashboard.cluster_agent.paths import RuntimePaths
from slurm_dashboard.cluster_agent.runtime import AgentRuntime
from slurm_dashboard.cluster_agent.slurm import SlurmSnapshot
from slurm_dashboard.shared import BatchEnvelope, Cursor, EventRecord
from slurm_dashboard.shared.protocol import durable_ack, received_ack

DATASET = "dataset"
EPOCH = "epoch-1"
INSTANCE = "agent-a"
RELEASE_SHA256 = "a" * 64
RELEASE_TOKEN = "release-token-at-least-16-characters"


def _auth_headers(*, token: str = RELEASE_TOKEN, instance: str = INSTANCE) -> dict[str, str]:
    return {
        "X-Slurm-Dashboard-Release-Token": token,
        "X-Slurm-Dashboard-Agent-Instance-Id": instance,
    }


def _outbox(root: Path, *, dataset: str = DATASET, epoch: str = EPOCH) -> AgentOutbox:
    outbox = AgentOutbox(
        root / "outbox",
        dataset_id=dataset,
        stream_epoch=epoch,
        producer_instance_id=INSTANCE,
        release_sha256=RELEASE_SHA256,
    )
    outbox.start()
    return outbox


def _history(root: Path) -> LiveHistory:
    return LiveHistory(dataset_id=DATASET, stream_epoch=EPOCH, outbox=_outbox(root))


def _snapshot(timestamp: float, *, job_id: str = "100") -> SlurmSnapshot:
    return SlurmSnapshot(
        collected_at=timestamp,
        nodes={
            "svc01": {
                "name": "svc01",
                "cpu_percent": 40.0,
                "mem_used_gb": 16.0,
                "mem_total_gb": 64.0,
            }
        },
        jobs={
            job_id: {
                "job_id": job_id,
                "state": "RUNNING",
                "cpu_percent": 20.0,
                "mem_used_gb": 2.0,
                "num_cpus": 4,
            }
        },
    )


def _event(sequence: int, *, dataset: str = DATASET, epoch: str = EPOCH) -> EventRecord:
    return EventRecord.audit(
        Cursor(dataset, epoch, sequence),
        "sample.recorded",
        {"sequence": sequence},
        occurred_at_ns=sequence + 1,
    )


def test_checkpoint_and_outbox_restart_continue_the_same_sequence_without_a_gap(
    tmp_path: Path,
) -> None:
    history = _history(tmp_path)
    first = history.record(_snapshot(1.0))
    second = history.record(_snapshot(2.0))
    checkpoints = WarmCheckpointStore(tmp_path / "checkpoints")
    checkpoints.start()
    checkpoint = checkpoints.create_from(history)

    # A renewed process opens the pre-existing Outbox before restoring its RAM
    # state.  Both sources of sequence truth must converge on the same next value.
    restarted = _history(tmp_path)
    assert checkpoints.restore_latest(restarted) == checkpoint
    third = restarted.record(_snapshot(3.0))

    assert [first.cursor.sequence, second.cursor.sequence, third.cursor.sequence] == [1, 2, 3]
    assert [batch.last_sequence for batch in restarted.outbox.pending()] == [1, 2, 3]
    assert restarted.get_node_history("svc01") == [
        {"t": 3.0, "cpu": 40.0, "mem_used": 16.0, "mem_total": 64.0}
    ]


def test_job_memory_breakdown_survives_history_and_checkpoint(tmp_path: Path) -> None:
    history = _history(tmp_path)
    snapshot = _snapshot(1.0)
    snapshot.jobs["100"].update(
        {
            "mem_rss_gb": 0.125,
            "mem_file_cache_gb": 1.75,
        }
    )

    event = history.record(snapshot)
    assert event.payload["jobs"][0]["mem_rss_gb"] == 0.125
    assert history.get_job_history("100") == [
        {
            "t": 1.0,
            "cpu": 20.0,
            "mem": 2.0,
            "num_cpus": 4,
            "mem_rss": 0.125,
            "mem_file_cache": 1.75,
        }
    ]

    restarted = _history(tmp_path)
    checkpoint = history.create_warm_checkpoint()
    document = json.loads(checkpoint)
    assert document["format"] == "slurm-dashboard-agent-state-v2"
    assert "job_history" not in document
    restarted.restore_warm_checkpoint(checkpoint)
    assert restarted.get_job_history("100") == []
    assert restarted.snapshot is not None
    restored_job = next(item for item in restarted.snapshot["jobs"] if item["job_id"] == "100")
    assert restored_job["mem_rss_gb"] == 0.125
    assert restored_job["mem_file_cache_gb"] == 1.75


def test_hot_history_pruning_also_releases_expired_archived_jobs(tmp_path: Path) -> None:
    history = _history(tmp_path)
    history.archived_jobs = {
        "expired": {"job_id": "expired", "end_timestamp": 1.0},
        "recent": {"job_id": "recent", "end_timestamp": 100_000.0},
    }

    history._trim_live_history(100_000.0)

    assert set(history.archived_jobs) == {"recent"}


def test_restore_reconciles_a_stale_checkpoint_with_the_durable_outbox_tail(tmp_path: Path) -> None:
    history = _history(tmp_path)
    history.record(_snapshot(1.0))
    checkpoint_payload = history.create_warm_checkpoint()
    history.record(_snapshot(2.0))

    restarted = _history(tmp_path)
    restarted.restore_warm_checkpoint(checkpoint_payload)
    event = restarted.record(_snapshot(3.0))

    assert event.cursor == Cursor(DATASET, EPOCH, 3)
    assert [batch.last_sequence for batch in restarted.outbox.pending()] == [1, 2, 3]


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        (b"not json", "not valid agent-state JSON"),
        (b'{"format":"wrong"}', "unsupported agent warm checkpoint format"),
    ],
)
def test_warm_checkpoint_rejects_corrupt_or_unknown_payloads(
    tmp_path: Path, payload: bytes, message: str
) -> None:
    with pytest.raises(OutboxError, match=message):
        _history(tmp_path).restore_warm_checkpoint(payload)


def test_outbox_start_rejects_corrupt_or_foreign_published_batches(tmp_path: Path) -> None:
    corrupt_root = tmp_path / "corrupt"
    corrupt = _outbox(corrupt_root)
    corrupt.append(_event(1))
    batch_path = next((corrupt_root / "outbox").glob("*.batch"))
    batch_path.write_bytes(b"truncated")
    with pytest.raises(OutboxError, match="corrupt Outbox batch"):
        _outbox(corrupt_root)

    foreign_root = tmp_path / "foreign"
    foreign = _outbox(foreign_root, epoch="epoch-foreign")
    foreign.append(_event(1, epoch="epoch-foreign"))
    with pytest.raises(OutboxError, match="foreign stream batch"):
        _outbox(foreign_root)


def test_received_ack_never_deletes_but_matching_durable_ack_deletes_complete_batches(
    tmp_path: Path,
) -> None:
    outbox = _outbox(tmp_path)
    first = outbox.append(_event(1))
    second = outbox.append(_event(2))

    # Received is only a parsing/flow-control signal.  Holding it must retain
    # every batch through a crash or reconnect.
    received = received_ack(first)
    assert received.cursor == first.last_cursor
    assert [batch.last_sequence for batch in outbox.pending()] == [1, 2]

    assert outbox.durable_ack(first.last_cursor, batch_sha256=first.payload_sha256) == 1
    assert [batch.last_sequence for batch in outbox.pending()] == [second.last_sequence]
    assert outbox.durable_ack(second.last_cursor, batch_sha256=second.payload_sha256) == 1
    assert outbox.pending() == []


def test_restart_finishes_cleanup_after_durable_ledger_publish(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    outbox = _outbox(tmp_path)
    first = outbox.append(_event(1))
    second = outbox.append(_event(2))
    first_path = next((tmp_path / "outbox").glob("event-00000000000000000001-*.batch"))
    original_unlink = Path.unlink
    failed = False

    def fail_first_batch_delete(path: Path, *args: object, **kwargs: object) -> None:
        nonlocal failed
        if path == first_path and not failed:
            failed = True
            raise OSError("simulated crash after durable ledger publish")
        original_unlink(path, *args, **kwargs)

    with monkeypatch.context() as scoped:
        scoped.setattr(Path, "unlink", fail_first_batch_delete)
        with pytest.raises(OSError, match="simulated crash"):
            outbox.durable_ack(first.last_cursor, batch_sha256=first.payload_sha256)

    restarted = _outbox(tmp_path)
    assert restarted.durable_cursor == first.last_cursor
    assert [batch.last_cursor for batch in restarted.pending()] == [second.last_cursor]


def test_replay_of_an_existing_event_is_idempotent_across_an_agent_restart(tmp_path: Path) -> None:
    first_process = _outbox(tmp_path)
    original = first_process.append(_event(1))

    restarted = _outbox(tmp_path)
    replay = restarted.append(_event(1))

    assert replay == original
    assert [batch.last_sequence for batch in restarted.pending()] == [1]
    assert restarted.highest_sequence() == 1


def test_conflicting_replay_for_an_existing_sequence_fails_closed(tmp_path: Path) -> None:
    outbox = _outbox(tmp_path)
    outbox.append(_event(1))
    conflicting = EventRecord.audit(
        Cursor(DATASET, EPOCH, 1),
        "sample.recorded",
        {"sequence": "different"},
        occurred_at_ns=2,
    )

    with pytest.raises(OutboxError, match="conflicting batch"):
        outbox.append(conflicting)


def test_outbox_start_rejects_a_missing_middle_sequence(tmp_path: Path) -> None:
    outbox = _outbox(tmp_path)
    outbox.append(_event(1))
    outbox.append(_event(2))
    outbox.append(_event(3))
    middle = next((tmp_path / "outbox").glob("event-00000000000000000002-*.batch"))
    middle.unlink()

    with pytest.raises(OutboxError, match="sequence gap"):
        _outbox(tmp_path)


def test_outbox_start_rejects_a_durable_ledger_without_digest(tmp_path: Path) -> None:
    outbox = _outbox(tmp_path)
    batch = outbox.append(_event(1))
    outbox.durable_ack(batch.last_cursor, batch_sha256=batch.payload_sha256)
    ledger = tmp_path / "outbox" / "durable-ack.json"
    document = json.loads(ledger.read_text(encoding="utf-8"))
    document.pop("batch_sha256")
    ledger.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(OutboxError, match="ledger batch digest is invalid"):
        _outbox(tmp_path)


def test_durable_ack_rejects_a_gap_and_requires_digest(tmp_path: Path) -> None:
    outbox = _outbox(tmp_path)
    first = outbox.append(_event(1))
    third = outbox.append(_event(2))
    outbox._sequence_index[3] = outbox._sequence_index.pop(2)
    outbox._paths[1] = outbox._paths[1].with_name(
        outbox._paths[1].name.replace("00000000000000000002", "00000000000000000003")
    )

    with pytest.raises(OutboxError, match="sequence gap"):
        outbox.durable_ack(Cursor(DATASET, EPOCH, 3), batch_sha256=third.payload_sha256)
    with pytest.raises(OutboxError, match="digest is required"):
        outbox.durable_ack(first.last_cursor)


def test_outbox_persists_and_acknowledges_sequence_zero_transition(tmp_path: Path) -> None:
    predecessor = Cursor(DATASET, "epoch-old", 41)
    outbox = _outbox(tmp_path)
    transition = EventRecord.epoch_transition(
        Cursor(DATASET, EPOCH, 0),
        predecessor,
        "explicit replacement",
        occurred_at_ns=1,
    )

    batch = outbox.append(transition)
    assert [item.first_sequence for item in outbox.pending()] == [0]
    assert outbox.durable_ack(batch.last_cursor, batch_sha256=batch.payload_sha256) == 1

    restarted = _outbox(tmp_path)
    assert restarted.pending() == []
    assert restarted.durable_cursor == Cursor(DATASET, EPOCH, 0)


def test_outbox_byte_ceiling_never_advances_ram_history_or_cursor(tmp_path: Path) -> None:
    probe = _history(tmp_path / "probe")
    probe.record(_snapshot(1.0))
    one_batch_limit = probe.outbox.pending_bytes() + 128
    outbox = AgentOutbox(
        tmp_path / "bounded" / "outbox",
        dataset_id=DATASET,
        stream_epoch=EPOCH,
        producer_instance_id=INSTANCE,
        release_sha256=RELEASE_SHA256,
        max_bytes=one_batch_limit,
    )
    outbox.start()
    history = LiveHistory(dataset_id=DATASET, stream_epoch=EPOCH, outbox=outbox)
    first = history.record(_snapshot(1.0))
    first_batch = outbox.pending()[0]

    with pytest.raises(OutboxCapacityExceeded, match="byte ceiling"):
        history.record(_snapshot(2.0))

    assert history.snapshot is not None
    assert history.snapshot["timestamp"] == 1.0
    assert history.next_sequence == 2
    assert [batch.last_sequence for batch in outbox.pending()] == [first.cursor.sequence]
    assert outbox.write_blocked

    assert outbox.durable_ack(first.cursor, batch_sha256=first_batch.payload_sha256) == 1
    assert not outbox.write_blocked
    second = history.record(_snapshot(2.0))
    assert second.cursor.sequence == 2


def test_started_outbox_uses_cached_bounded_path_index_not_repeated_globs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = _outbox(tmp_path)
    outbox.append(_event(1))

    def fail_glob(_path: Path, _pattern: str) -> list[Path]:
        raise AssertionError("steady-state Outbox operations must not rescan the directory")

    monkeypatch.setattr(Path, "glob", fail_glob)

    assert outbox.pending_bytes() > 0
    assert outbox.highest_sequence() == 1
    assert [batch.last_sequence for batch in outbox.pending(limit=1)] == [1]
    summary = outbox.backlog_summary()
    assert summary["pending_batches"] == 1
    assert summary["pending_records"] == 1
    assert summary["first_sequence"] == summary["last_sequence"] == 1


def test_pending_opens_only_batches_after_requested_cursor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = _outbox(tmp_path)
    for sequence in range(1, 65):
        outbox.append(_event(sequence))
    loaded: list[int] = []
    load_path = outbox._load_path

    def tracked_load(path: Path) -> BatchEnvelope:
        loaded.append(outbox._sequence_from_path(path))
        return load_path(path)

    monkeypatch.setattr(outbox, "_load_path", tracked_load)

    pending = outbox.pending(after_sequence=62, limit=1)

    assert [batch.last_sequence for batch in pending] == [63]
    assert loaded == [63]


def test_internal_sync_outbox_and_ack_require_release_and_instance_fences(tmp_path: Path) -> None:
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from slurm_dashboard.cluster_agent.api import create_internal_app

    runtime = AgentRuntime(
        AgentConfig(
            DATASET,
            "release",
            INSTANCE,
            RuntimePaths.from_root(tmp_path / "runtime"),
            "svc01",
            "123",
            release_token=RELEASE_TOKEN,
            release_sha256=RELEASE_SHA256,
        )
    )
    runtime.start()
    runtime.history.record(_snapshot(1.0))
    runtime.history.record(_snapshot(2.0))
    client = TestClient(create_internal_app(runtime))

    for path in ("/internal/sync/next", "/internal/outbox", "/internal/sync/backlog"):
        assert client.get(path).status_code == 403
        assert client.get(path, headers=_auth_headers(token="wrong-token")).status_code == 403
        assert client.get(path, headers=_auth_headers(instance="stale-agent")).status_code == 409

        response = client.get(path, headers=_auth_headers())
        assert response.status_code == 200
        if path == "/internal/sync/backlog":
            assert response.json()["pending_batches"] == 2
            assert response.json()["first_sequence"] == 1
            assert response.json()["last_sequence"] == 2
            assert response.json()["node_local_protected"] is True
            continue
        decoded = BatchEnvelope.from_wire(response.content)
        assert decoded.dataset_id == DATASET
        assert decoded.stream_epoch == EPOCH
        assert decoded.records[0].cursor == Cursor(DATASET, EPOCH, 1)

    second = client.get(
        "/internal/sync/next",
        headers=_auth_headers(),
        params={"after_sequence": 1},
    )
    assert BatchEnvelope.from_wire(second.content).last_sequence == 2


def test_internal_ack_keeps_received_batches_and_deletes_only_matching_durable_acks(
    tmp_path: Path,
) -> None:
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from slurm_dashboard.cluster_agent.api import create_internal_app

    runtime = AgentRuntime(
        AgentConfig(
            DATASET,
            "release",
            INSTANCE,
            RuntimePaths.from_root(tmp_path / "runtime"),
            "svc01",
            "123",
            release_token=RELEASE_TOKEN,
            release_sha256=RELEASE_SHA256,
        )
    )
    runtime.start()
    event = runtime.history.record(_snapshot(1.0))
    batch = runtime.outbox.pending()[0]
    client = TestClient(create_internal_app(runtime))

    received = received_ack(batch)
    received_document = {
        "stage": received.stage.value,
        "cursor": received.cursor.to_wire(),
        "batch_sha256": received.batch_sha256,
    }
    received_only = client.post(
        "/internal/sync/ack",
        headers=_auth_headers(),
        json={"received": received_document, "durable": None},
    )
    assert received_only.status_code == 200
    assert [item.last_sequence for item in runtime.outbox.pending()] == [event.cursor.sequence]

    durable = durable_ack(batch)
    durable_document = {
        "stage": durable.stage.value,
        "cursor": durable.cursor.to_wire(),
        "batch_sha256": durable.batch_sha256,
    }
    forged = dict(durable_document, batch_sha256="b" * 64)
    rejected = client.post(
        "/internal/sync/ack",
        headers=_auth_headers(),
        json={"received": received_document, "durable": forged},
    )
    assert rejected.status_code == 409
    assert runtime.outbox.pending(), "a rejected durable ACK must retain the batch"

    durable_response = client.post(
        "/internal/sync/ack",
        headers=_auth_headers(),
        json={"received": received_document, "durable": durable_document},
    )
    assert durable_response.status_code == 200
    assert runtime.outbox.pending() == []

    # The aliases must preserve identical authorization and deletion semantics.
    assert (
        client.post(
            "/internal/ack",
            headers=_auth_headers(instance="stale-agent"),
            json={"received": received_document, "durable": durable_document},
        ).status_code
        == 409
    )


def test_canonical_receive_and_durable_ack_stages_are_separate(tmp_path: Path) -> None:
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from slurm_dashboard.cluster_agent.api import create_internal_app

    runtime = AgentRuntime(
        AgentConfig(
            DATASET,
            "release",
            INSTANCE,
            RuntimePaths.from_root(tmp_path / "runtime"),
            "svc01",
            "123",
            release_token=RELEASE_TOKEN,
            release_sha256=RELEASE_SHA256,
        )
    )
    runtime.start()
    runtime.history.record(_snapshot(1.0))
    batch = runtime.outbox.pending()[0]
    client = TestClient(create_internal_app(runtime))
    received = {
        "stage": "received",
        "cursor": batch.last_cursor.to_wire(),
        "batch_sha256": batch.payload_sha256,
    }
    durable = {**received, "stage": "durable"}

    assert (
        client.post("/internal/sync/receive", headers=_auth_headers(), json=received).status_code
        == 200
    )
    assert runtime.outbox.pending(), "received-stage ACK must never delete"
    assert (
        client.post(
            "/internal/sync/durable",
            headers=_auth_headers(),
            json={**durable, "batch_sha256": "b" * 64},
        ).status_code
        == 409
    )
    assert runtime.outbox.pending(), "rejected durable ACK must retain the batch"
    assert (
        client.post("/internal/sync/durable", headers=_auth_headers(), json=durable).status_code
        == 200
    )
    assert runtime.outbox.pending() == []
