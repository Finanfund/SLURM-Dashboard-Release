"""Windows-local Markdown print tokens and Playwright PDF rendering."""

from __future__ import annotations

import asyncio
import hashlib
import os
import secrets
import tempfile
import threading
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import TypeAlias


class MarkdownExportError(RuntimeError):
    pass


class MarkdownExportUnavailable(MarkdownExportError):
    pass


class MarkdownExportTimeout(MarkdownExportError):
    pass


@dataclass(frozen=True, slots=True)
class PrintDocument:
    path: str
    target: str
    content: str
    expires_at: float


class PrintDocumentStore:
    """Bounded, short-lived memory tokens for the loopback print page."""

    def __init__(self, *, ttl_seconds: float = 180.0, max_entries: int = 8) -> None:
        self._ttl_seconds = max(10.0, ttl_seconds)
        self._max_entries = max(1, max_entries)
        self._documents: dict[str, PrintDocument] = {}

    def create(self, *, path: str, target: str, content: str) -> str:
        self._prune()
        while len(self._documents) >= self._max_entries:
            oldest = min(self._documents, key=lambda item: self._documents[item].expires_at)
            self._documents.pop(oldest)
        token = secrets.token_urlsafe(32)
        self._documents[token] = PrintDocument(
            path=path,
            target=target,
            content=content,
            expires_at=time.monotonic() + self._ttl_seconds,
        )
        return token

    def get(self, token: str) -> PrintDocument | None:
        self._prune()
        return self._documents.get(token)

    def discard(self, token: str) -> None:
        self._documents.pop(token, None)

    def _prune(self) -> None:
        now = time.monotonic()
        for token, document in tuple(self._documents.items()):
            if document.expires_at <= now:
                self._documents.pop(token, None)


PdfRenderer: TypeAlias = Callable[[str], Awaitable[bytes]]


def _discover_playwright_browser_path(module_file: Path | None = None) -> Path | None:
    """Resolve the repository/frozen browser bundle without a global install."""
    configured = os.environ.get("PLAYWRIGHT_BROWSERS_PATH")
    if configured:
        return Path(configured).expanduser().resolve()

    candidates: list[Path] = []
    frozen_root = os.environ.get("DASHBOARD_FROZEN_RESOURCE_ROOT")
    if frozen_root:
        candidates.append(Path(frozen_root) / "runtime" / "playwright-browsers")
    source = (module_file or Path(__file__)).resolve()
    candidates.extend(parent / "runtime" / "playwright-browsers" for parent in source.parents)
    return next((candidate for candidate in candidates if candidate.is_dir()), None)


def _render_failure_message(exc: Exception) -> str:
    detail = next((line.strip() for line in str(exc).splitlines() if line.strip()), "")
    if not detail:
        return "Markdown PDF rendering failed"
    return f"Markdown PDF rendering failed: {detail}"


class PlaywrightPdfRenderer:
    def __init__(self, *, timeout_seconds: float = 90.0, browser_path: Path | None = None) -> None:
        self._timeout_ms = max(10_000, int(timeout_seconds * 1000))
        self._browser_path = browser_path or _discover_playwright_browser_path()
        self._lock: asyncio.Lock | None = None

    async def render(self, url: str) -> bytes:
        if self._lock is None:
            self._lock = asyncio.Lock()
        if self._lock.locked():
            raise MarkdownExportError("Another Markdown PDF export is already running")
        if self._browser_path is not None:
            os.environ.setdefault("PLAYWRIGHT_BROWSERS_PATH", str(self._browser_path))
        try:
            from playwright.async_api import TimeoutError as PlaywrightTimeoutError
            from playwright.async_api import async_playwright
        except ImportError as exc:
            raise MarkdownExportUnavailable("Playwright Chromium runtime is not installed") from exc
        async with self._lock:
            try:
                async with async_playwright() as playwright:
                    browser = await playwright.chromium.launch(headless=True)
                    try:
                        page = await browser.new_page(viewport={"width": 1200, "height": 900})
                        response = await page.goto(url, wait_until="load", timeout=self._timeout_ms)
                        if response is None or response.status >= 400:
                            raise MarkdownExportError("internal print view could not be loaded")
                        await page.wait_for_function(
                            "() => window.__dashboardPrintState "
                            "&& window.__dashboardPrintState.done === true",
                            timeout=self._timeout_ms,
                        )
                        state = await page.evaluate("() => window.__dashboardPrintState")
                        if state.get("error"):
                            raise MarkdownExportError(str(state["error"]))
                        await page.emulate_media(media="print")
                        return await page.pdf(format="A4", print_background=True)
                    finally:
                        await browser.close()
            except PlaywrightTimeoutError as exc:
                raise MarkdownExportTimeout("Markdown print view timed out") from exc
            except MarkdownExportError:
                raise
            except Exception as exc:
                raise MarkdownExportError(_render_failure_message(exc)) from exc


class LocalPdfRepository:
    """Bounded local artifacts; logical response paths keep the v3 API shape."""

    def __init__(
        self,
        root: Path,
        *,
        max_bytes: int = 100 * 1024 * 1024,
        max_entries: int = 128,
    ) -> None:
        if max_bytes <= 0 or max_entries <= 0:
            raise ValueError("PDF repository quotas must be positive")
        self._root = root
        self._max_bytes = max_bytes
        self._max_entries = max_entries
        self._lock = threading.Lock()

    def save(
        self,
        source_path: str,
        pdf: bytes,
        *,
        overwrite: bool,
        target: str = "backend",
    ) -> tuple[str, int, bool]:
        artifact = self.save_artifact(
            source_path,
            pdf,
            overwrite=overwrite,
            target=target,
        )
        return artifact.logical_path, artifact.size, artifact.overwritten

    def save_artifact(
        self,
        source_path: str,
        pdf: bytes,
        *,
        overwrite: bool,
        target: str,
    ) -> PdfArtifact:
        if len(pdf) > self._max_bytes:
            raise ValueError("Generated PDF exceeds configured size limit")
        logical_path = f"{source_path.rsplit('.', 1)[0]}.pdf"
        artifact_id = hashlib.sha256(f"{target}\0{logical_path}".encode()).hexdigest()
        destination = self._root / f"{artifact_id}.pdf"
        with self._lock:
            existed = destination.exists()
            if existed and not overwrite:
                raise FileExistsError(logical_path)
            self._atomic_write(destination, pdf)
            self._enforce_quota(exclude=destination)
        return PdfArtifact(
            logical_path=logical_path,
            artifact_id=artifact_id,
            local_path=destination,
            size=len(pdf),
            overwritten=existed,
        )

    def resolve(self, artifact_id: str) -> Path | None:
        if len(artifact_id) != 64 or any(
            character not in "0123456789abcdef" for character in artifact_id
        ):
            return None
        path = self._root / f"{artifact_id}.pdf"
        return path if path.is_file() else None

    def _atomic_write(self, destination: Path, pdf: bytes) -> None:
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{destination.name}.",
            suffix=".tmp",
            dir=self._root,
        )
        try:
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(pdf)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_name, destination)
        except BaseException:
            with suppress(FileNotFoundError):
                os.unlink(temporary_name)
            raise

    def _enforce_quota(self, *, exclude: Path) -> None:
        artifacts = sorted(
            self._root.glob("*.pdf"),
            key=lambda path: (path.stat().st_mtime_ns, path.name),
        )
        total = sum(path.stat().st_size for path in artifacts)
        while (len(artifacts) > self._max_entries or total > self._max_bytes) and artifacts:
            candidate = artifacts.pop(0)
            if candidate == exclude:
                artifacts.append(candidate)
                if all(path == exclude for path in artifacts):
                    break
                continue
            size = candidate.stat().st_size
            with suppress(FileNotFoundError):
                candidate.unlink()
            total -= size


@dataclass(frozen=True, slots=True)
class PdfArtifact:
    logical_path: str
    artifact_id: str
    local_path: Path
    size: int
    overwritten: bool

    @property
    def browser_path(self) -> str:
        return f"/_internal/markdown-artifact/{self.artifact_id}"
