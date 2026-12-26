"""Explicit capacity accounting for node-local agent durability."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class CapacityState(StrEnum):
    PROTECTED = "PROTECTED"
    UNPROTECTED_RAM_ONLY = "UNPROTECTED_RAM_ONLY"
    CAPACITY_EXHAUSTED = "CAPACITY_EXHAUSTED"


@dataclass(frozen=True)
class CapacityBudget:
    """Independent byte ceilings; values are deliberately explicit."""

    protected_root_reserve_bytes: int = 512 * 1024 * 1024
    outbox_limit_bytes: int = 2 * 1024 * 1024 * 1024
    checkpoint_limit_bytes: int = 64 * 1024 * 1024
    release_limit_bytes: int = 512 * 1024 * 1024
    raw_log_limit_bytes: int = 32 * 1024 * 1024
    staging_margin_bytes: int = 256 * 1024 * 1024
    ram_soft_watermark_bytes: int = 0
    ram_hard_watermark_bytes: int = 64 * 1024 * 1024 * 1024

    def __post_init__(self) -> None:
        if self.ram_soft_watermark_bytes == 0:
            object.__setattr__(
                self,
                "ram_soft_watermark_bytes",
                max(1, self.ram_hard_watermark_bytes * 3 // 4),
            )
        if any(value <= 0 for value in self.__dict__.values()):
            raise ValueError("all capacity budget values must be positive")
        if self.ram_soft_watermark_bytes >= self.ram_hard_watermark_bytes:
            raise ValueError("RAM soft watermark must be below the hard watermark")

    @property
    def required_free_bytes(self) -> int:
        """Free bytes required before launch, including two releases/checkpoints."""

        return (
            self.protected_root_reserve_bytes
            + self.outbox_limit_bytes
            + 2 * self.checkpoint_limit_bytes
            + 2 * self.release_limit_bytes
            + self.raw_log_limit_bytes
            + self.staging_margin_bytes
        )


@dataclass(frozen=True)
class CapacitySnapshot:
    free_bytes: int
    outbox_bytes: int
    ram_bytes: int
    persistence_available: bool = True

    def __post_init__(self) -> None:
        if self.free_bytes < 0 or self.outbox_bytes < 0 or self.ram_bytes < 0:
            raise ValueError("capacity measurements cannot be negative")


@dataclass(frozen=True)
class CapacityDecision:
    previous: CapacityState
    current: CapacityState
    reason: str

    @property
    def sampling_allowed(self) -> bool:
        return self.current is not CapacityState.CAPACITY_EXHAUSTED


class CapacityManager:
    """Durable state machine; it never deletes old Outbox data to recover."""

    def __init__(
        self, budget: CapacityBudget, initial: CapacityState = CapacityState.PROTECTED
    ) -> None:
        self._budget = budget
        self._state = initial
        self._last_reason = "initial"

    @property
    def state(self) -> CapacityState:
        return self._state

    @property
    def last_reason(self) -> str:
        return self._last_reason

    @property
    def sampling_allowed(self) -> bool:
        return self._state is not CapacityState.CAPACITY_EXHAUSTED

    def observe(
        self, snapshot: CapacitySnapshot, *, operator_resume: bool = False
    ) -> CapacityDecision:
        """Apply one observation and return the explicit transition.

        Once RAM is exhausted, sampling remains paused until durable capacity is
        reclaimed (or an operator explicitly requests a resume).  The caller
        must reclaim space through a safe higher-level lifecycle; this method
        intentionally has no deletion side effects.
        """

        previous = self._state
        persistence_healthy = (
            snapshot.persistence_available
            and snapshot.free_bytes >= self._budget.required_free_bytes
            and snapshot.outbox_bytes < self._budget.outbox_limit_bytes
        )
        outbox_exhausted = snapshot.outbox_bytes >= self._budget.outbox_limit_bytes
        disk_exhausted = snapshot.free_bytes < self._budget.protected_root_reserve_bytes
        ram_exhausted = snapshot.ram_bytes >= self._budget.ram_hard_watermark_bytes
        ram_soft = snapshot.ram_bytes >= self._budget.ram_soft_watermark_bytes

        if ram_exhausted:
            current = CapacityState.CAPACITY_EXHAUSTED
            reason = "RAM hard watermark reached; new sampling is paused"
        elif outbox_exhausted:
            current = CapacityState.CAPACITY_EXHAUSTED
            reason = "Outbox byte ceiling reached; new sampling is paused"
        elif disk_exhausted:
            current = CapacityState.CAPACITY_EXHAUSTED
            reason = "node-local protected free-space reserve is exhausted"
        elif previous is CapacityState.CAPACITY_EXHAUSTED and not (
            persistence_healthy or operator_resume
        ):
            current = CapacityState.CAPACITY_EXHAUSTED
            reason = "awaiting reclaimed durable capacity or operator resume"
        elif ram_soft:
            current = CapacityState.UNPROTECTED_RAM_ONLY
            reason = "RAM soft watermark reached; sampling is approaching its hard limit"
        elif persistence_healthy:
            current = CapacityState.PROTECTED
            reason = "required node-local capacity is available"
        else:
            current = CapacityState.UNPROTECTED_RAM_ONLY
            if snapshot.outbox_bytes >= self._budget.outbox_limit_bytes:
                reason = "Outbox byte limit reached; retaining undurable live tail only"
            elif not snapshot.persistence_available:
                reason = "node-local persistence unavailable; retaining live tail only"
            else:
                reason = "free capacity below protected launch requirement"

        self._state = current
        self._last_reason = reason
        return CapacityDecision(previous=previous, current=current, reason=reason)
