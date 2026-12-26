"""Node-local, private data-plane agent for the SLURM dashboard.

This package deliberately performs no I/O at import time.  Construct an
``AgentRuntime`` and call ``start()`` from an explicit process entrypoint.
"""

from .capacity import CapacityBudget, CapacityManager, CapacityState
from .config import AgentConfig
from .paths import RuntimePaths
from .runtime import AgentRuntime

__all__ = [
    "AgentConfig",
    "AgentRuntime",
    "CapacityBudget",
    "CapacityManager",
    "CapacityState",
    "RuntimePaths",
]
