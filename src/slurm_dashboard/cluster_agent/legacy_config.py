"""Node-local constants for the minimally migrated v3 data collector."""

from __future__ import annotations

from pathlib import Path

from slurm_dashboard.shared.settings import DEFAULT_SETTINGS

SSH_TIMEOUT = 8
SSH_OPTIONS = (
    "-o",
    "ConnectTimeout=5",
    "-o",
    "StrictHostKeyChecking=no",
    "-o",
    "BatchMode=yes",
)
PROBE_DIR = Path(__file__).with_name("probes")

DEFAULT_MEMORY_BUFFER_TIMEOUT_SEC = 300
MIN_MEMORY_BUFFER_TIMEOUT_SEC = 10
MAX_MEMORY_BUFFER_TIMEOUT_SEC = 86_400
DEFAULT_NODE_PROCESS_LIMIT = 100
MIN_NODE_PROCESS_LIMIT = 10
MAX_NODE_PROCESS_LIMIT = 500

# The migrated collector only reads this mapping from memory. Windows sends
# validated updates; no Agent settings file is read or written.
DEFAULT_USER_SETTINGS = DEFAULT_SETTINGS
