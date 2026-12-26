from __future__ import annotations

from slurm_dashboard.cluster_agent.capacity import (
    CapacityBudget,
    CapacityManager,
    CapacitySnapshot,
    CapacityState,
)


def test_capacity_transitions_preserve_outbox_and_pause_at_ram_watermark() -> None:
    budget = CapacityBudget(
        protected_root_reserve_bytes=1,
        outbox_limit_bytes=10,
        checkpoint_limit_bytes=1,
        release_limit_bytes=1,
        raw_log_limit_bytes=1,
        staging_margin_bytes=1,
        ram_hard_watermark_bytes=100,
    )
    manager = CapacityManager(budget)

    protected = manager.observe(CapacitySnapshot(budget.required_free_bytes, 0, 0))
    unprotected = manager.observe(CapacitySnapshot(budget.required_free_bytes, 10, 20))
    exhausted = manager.observe(CapacitySnapshot(budget.required_free_bytes, 10, 100))
    recovered = manager.observe(CapacitySnapshot(budget.required_free_bytes, 0, 1))

    assert protected.current is CapacityState.PROTECTED
    assert unprotected.current is CapacityState.CAPACITY_EXHAUSTED
    assert "Outbox" in unprotected.reason
    assert exhausted.current is CapacityState.CAPACITY_EXHAUSTED
    assert not exhausted.sampling_allowed
    assert recovered.current is CapacityState.PROTECTED


def test_default_agent_ram_budget_uses_64_gib_hard_and_48_gib_soft_watermarks() -> None:
    budget = CapacityBudget()

    assert budget.ram_hard_watermark_bytes == 64 * 1024**3
    assert budget.ram_soft_watermark_bytes == 48 * 1024**3


def test_ram_soft_watermark_warns_and_hard_watermark_pauses_even_with_disk_space() -> None:
    budget = CapacityBudget(
        protected_root_reserve_bytes=1,
        outbox_limit_bytes=100,
        checkpoint_limit_bytes=1,
        release_limit_bytes=1,
        raw_log_limit_bytes=1,
        staging_margin_bytes=1,
        ram_soft_watermark_bytes=60,
        ram_hard_watermark_bytes=100,
    )
    manager = CapacityManager(budget)

    soft = manager.observe(CapacitySnapshot(budget.required_free_bytes, 0, 60))
    hard = manager.observe(CapacitySnapshot(budget.required_free_bytes, 0, 100))

    assert soft.current is CapacityState.UNPROTECTED_RAM_ONLY
    assert soft.sampling_allowed
    assert "soft watermark" in soft.reason
    assert hard.current is CapacityState.CAPACITY_EXHAUSTED
    assert not hard.sampling_allowed
    assert "hard watermark" in hard.reason


def test_capacity_exhaustion_does_not_resume_on_unprotected_space_without_operator_action() -> None:
    budget = CapacityBudget(
        protected_root_reserve_bytes=1,
        outbox_limit_bytes=10,
        checkpoint_limit_bytes=1,
        release_limit_bytes=1,
        raw_log_limit_bytes=1,
        staging_margin_bytes=1,
        ram_hard_watermark_bytes=100,
    )
    manager = CapacityManager(budget)
    manager.observe(CapacitySnapshot(0, 10, 100, persistence_available=False))

    held = manager.observe(CapacitySnapshot(1, 1, 1, persistence_available=False))
    resumed = manager.observe(
        CapacitySnapshot(1, 1, 1, persistence_available=False), operator_resume=True
    )

    assert held.current is CapacityState.CAPACITY_EXHAUSTED
    assert resumed.current is CapacityState.UNPROTECTED_RAM_ONLY
