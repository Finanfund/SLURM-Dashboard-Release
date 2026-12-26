"""Locate immutable resources inside the PyInstaller onedir bundle."""

from __future__ import annotations

import os
import sys
from pathlib import Path

bundle_root = Path(getattr(sys, "_MEIPASS", Path(__file__).resolve().parent))
browser_root = bundle_root / "runtime" / "playwright-browsers"
os.environ.setdefault("PLAYWRIGHT_BROWSERS_PATH", str(browser_root))
os.environ.setdefault("DASHBOARD_FROZEN_RESOURCE_ROOT", str(bundle_root))
