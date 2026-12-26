"""Atomic warm-checkpoint generation and recovery on node-local storage."""

from __future__ import annotations

import base64
import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .local_logs import _fsync_parent
from .protocols import WarmCheckpointRestorer, WarmCheckpointSource


class CheckpointCapacityExceeded(RuntimeError):
    """A warm checkpoint would exceed its explicit node-local byte ceiling."""


@dataclass(frozen=True)
class CheckpointDescriptor:
    generation: int
    path: Path
    sha256: str
    payload_bytes: int


class WarmCheckpointStore:
    """Keeps a bounded set of atomically-published checkpoint generations."""

    def __init__(
        self,
        directory: Path,
        *,
        retain_generations: int = 2,
        max_payload_bytes: int | None = None,
    ) -> None:
        if retain_generations < 1:
            raise ValueError("retain_generations must be at least one")
        if max_payload_bytes is not None and max_payload_bytes < 1:
            raise ValueError("max_payload_bytes must be positive")
        self._directory = directory
        self._retain_generations = retain_generations
        self._max_payload_bytes = max_payload_bytes
        self._started = False

    def start(self) -> None:
        self._directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self._started = True

    def create_from(self, source: WarmCheckpointSource) -> CheckpointDescriptor:
        return self.write_next(source.create_warm_checkpoint())

    def write_next(self, payload: bytes) -> CheckpointDescriptor:
        if not self._started:
            raise RuntimeError("warm checkpoint store has not been started")
        if self._max_payload_bytes is not None and len(payload) > self._max_payload_bytes:
            raise CheckpointCapacityExceeded("warm checkpoint payload exceeds its byte ceiling")
        generation = self._next_generation()
        digest = hashlib.sha256(payload).hexdigest()
        target = self._checkpoint_path(generation)
        envelope: dict[str, Any] = {
            "format": "slurm-dashboard-warm-checkpoint-v1",
            "generation": generation,
            "payload_b64": base64.b64encode(payload).decode("ascii"),
            "sha256": digest,
        }
        temporary = target.with_suffix(".json.partial")
        with temporary.open("w", encoding="utf-8", newline="\n") as handle:
            json.dump(envelope, handle, sort_keys=True, separators=(",", ":"))
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        _fsync_parent(target)
        self._trim_old_generations()
        return CheckpointDescriptor(generation, target, digest, len(payload))

    def load_latest(self) -> tuple[CheckpointDescriptor, bytes] | None:
        """Recover the newest valid complete generation, skipping corrupt tails."""

        if not self._directory.exists():
            return None
        for path in reversed(sorted(self._directory.glob("checkpoint-*.json"))):
            loaded = self._load_one(path)
            if loaded is not None:
                return loaded
        return None

    def restore_latest(self, restorer: WarmCheckpointRestorer) -> CheckpointDescriptor | None:
        recovered = self.load_latest()
        if recovered is None:
            return None
        descriptor, payload = recovered
        restorer.restore_warm_checkpoint(payload)
        return descriptor

    def _next_generation(self) -> int:
        generations = [
            self._generation_from_path(path) for path in self._directory.glob("checkpoint-*.json")
        ]
        return max(generations, default=0) + 1

    def _trim_old_generations(self) -> None:
        paths = sorted(self._directory.glob("checkpoint-*.json"))
        for path in paths[: -self._retain_generations]:
            path.unlink()
        if len(paths) > self._retain_generations:
            _fsync_parent(self._directory / "checkpoint-trim")

    @staticmethod
    def _generation_from_path(path: Path) -> int:
        return int(path.stem.removeprefix("checkpoint-"))

    def _checkpoint_path(self, generation: int) -> Path:
        return self._directory / f"checkpoint-{generation:020d}.json"

    def _load_one(self, path: Path) -> tuple[CheckpointDescriptor, bytes] | None:
        try:
            if self._max_payload_bytes is not None:
                # The envelope stores the payload as base64. Reject an oversized
                # legacy checkpoint before materializing its large JSON string.
                max_envelope_bytes = ((self._max_payload_bytes + 2) // 3) * 4 + 4096
                if path.stat().st_size > max_envelope_bytes:
                    return None
            envelope = json.loads(path.read_text(encoding="utf-8"))
            if envelope.get("format") != "slurm-dashboard-warm-checkpoint-v1":
                return None
            generation = envelope["generation"]
            if not isinstance(generation, int) or generation < 1:
                return None
            payload = base64.b64decode(envelope["payload_b64"], validate=True)
            if self._max_payload_bytes is not None and len(payload) > self._max_payload_bytes:
                return None
            digest = hashlib.sha256(payload).hexdigest()
            if digest != envelope.get("sha256"):
                return None
        except (KeyError, TypeError, ValueError, OSError, json.JSONDecodeError):
            return None
        return CheckpointDescriptor(generation, path, digest, len(payload)), payload
