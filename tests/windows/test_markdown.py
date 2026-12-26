from __future__ import annotations

from pathlib import Path

from slurm_dashboard.windows_host.markdown import (
    _discover_playwright_browser_path,
    _render_failure_message,
)


def test_browser_path_prefers_explicit_project_runtime(
    tmp_path: Path,
    monkeypatch,
) -> None:
    configured = tmp_path / "configured-browsers"
    monkeypatch.setenv("PLAYWRIGHT_BROWSERS_PATH", str(configured))
    assert _discover_playwright_browser_path() == configured.resolve()


def test_browser_path_discovers_repository_or_frozen_bundle(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.delenv("PLAYWRIGHT_BROWSERS_PATH", raising=False)
    monkeypatch.delenv("DASHBOARD_FROZEN_RESOURCE_ROOT", raising=False)
    module_file = tmp_path / "src" / "slurm_dashboard" / "windows_host" / "markdown.py"
    browser_root = tmp_path / "runtime" / "playwright-browsers"
    browser_root.mkdir(parents=True)
    assert _discover_playwright_browser_path(module_file) == browser_root


def test_render_failure_keeps_the_actionable_first_line() -> None:
    error = RuntimeError("BrowserType.launch: Executable does not exist\ninstaller advice")
    assert _render_failure_message(error) == (
        "Markdown PDF rendering failed: BrowserType.launch: Executable does not exist"
    )
