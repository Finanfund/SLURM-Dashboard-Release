from __future__ import annotations

from pathlib import Path

import pytest

from slurm_dashboard.cluster_agent.checkpoint import (
    CheckpointCapacityExceeded,
    WarmCheckpointStore,
)


class Source:
    def create_warm_checkpoint(self) -> bytes:
        return b"source-payload"


class Restorer:
    def __init__(self) -> None:
        self.payloads: list[bytes] = []

    def restore_warm_checkpoint(self, payload: bytes) -> None:
        self.payloads.append(payload)


def test_checkpoint_writes_atomically_and_recovers_previous_complete_generation(
    tmp_path: Path,
) -> None:
    store = WarmCheckpointStore(tmp_path / "checkpoints", retain_generations=2)
    store.start()
    first = store.create_from(Source())
    second = store.write_next(b"newer")

    # A partial/corrupt attempted successor must never replace a valid generation.
    (tmp_path / "checkpoints" / "checkpoint-00000000000000000003.json.partial").write_text("broken")
    (tmp_path / "checkpoints" / "checkpoint-00000000000000000003.json").write_text("broken")
    descriptor, payload = store.load_latest() or (None, None)

    assert first.generation == 1
    assert descriptor == second
    assert payload == b"newer"

    restorer = Restorer()
    restored = store.restore_latest(restorer)
    assert restored == second
    assert restorer.payloads == [b"newer"]


def test_checkpoint_store_keeps_the_configured_bounded_generation_count(tmp_path: Path) -> None:
    store = WarmCheckpointStore(tmp_path / "checkpoints", retain_generations=2)
    store.start()
    store.write_next(b"one")
    store.write_next(b"two")
    store.write_next(b"three")

    assert [path.name for path in sorted((tmp_path / "checkpoints").glob("checkpoint-*.json"))] == [
        "checkpoint-00000000000000000002.json",
        "checkpoint-00000000000000000003.json",
    ]


def test_checkpoint_payload_ceiling_preserves_the_last_good_generation(
    tmp_path: Path,
) -> None:
    store = WarmCheckpointStore(tmp_path / "checkpoints", max_payload_bytes=5)
    store.start()
    first = store.write_next(b"small")

    with pytest.raises(CheckpointCapacityExceeded, match="byte ceiling"):
        store.write_next(b"too-large")

    recovered = store.load_latest()
    assert recovered is not None
    assert recovered[0] == first
    assert recovered[1] == b"small"


def test_oversized_legacy_envelope_is_rejected_before_json_materialization(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = WarmCheckpointStore(tmp_path / "checkpoints", max_payload_bytes=8)
    store.start()
    expected = store.write_next(b"current")
    oversized = tmp_path / "checkpoints" / "checkpoint-00000000000000000002.json"
    oversized.write_bytes(b"x" * 8192)
    original = Path.read_text

    def guarded_read_text(path: Path, *args: object, **kwargs: object) -> str:
        if path == oversized:
            raise AssertionError("oversized checkpoint must not be read")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", guarded_read_text)

    recovered = store.load_latest()
    assert recovered is not None
    assert recovered[0] == expected
    assert recovered[1] == b"current"
