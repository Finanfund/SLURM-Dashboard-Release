"""Frozen v3 browser route inventory and ownership classification."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class RouteOwner(StrEnum):
    LOCAL = "local"
    FILE = "target_file_router"
    PROXY = "cluster_proxy"
    WEBSOCKET = "websocket"


@dataclass(frozen=True, slots=True)
class LegacyRoute:
    method: str
    path: str
    owner: RouteOwner


_LOCAL: set[tuple[str, str]] = {
    ("GET", "/"),
    ("GET", "/login"),
    ("POST", "/login"),
    ("POST", "/logout"),
    ("GET", "/api/bookmarks"),
    ("POST", "/api/bookmarks"),
    ("POST", "/api/cache/clear"),
    ("GET", "/api/cache/stats"),
    ("GET", "/api/file-targets"),
    ("GET", "/api/history-jobs"),
    ("POST", "/api/history/batch"),
    ("GET", "/api/history/job/{job_id}"),
    ("GET", "/api/history/node/{node_name}"),
    ("GET", "/api/log/{job_id}"),
    ("POST", "/api/server/pause"),
    ("POST", "/api/server/resume"),
    ("GET", "/api/server/status"),
    ("POST", "/api/server/stop"),
    ("GET", "/api/settings"),
    ("POST", "/api/settings"),
    ("GET", "/api/snapshot"),
    # Rendering is Windows-owned. The implementation arrives with the
    # Playwright/PDF slice; routes are retained now as local compatibility stubs.
    ("GET", "/_internal/markdown-print/{token}"),
    ("GET", "/_internal/markdown-print/{token}/asset"),
    ("POST", "/api/markdown-export"),
}


_WEBSOCKET = {("WS", "/ws")}

_FILE: set[tuple[str, str]] = {
    ("GET", "/api/directory-sizes"),
    ("GET", "/api/disk-info"),
    ("GET", "/api/file-content"),
    ("POST", "/api/file-delete"),
    ("GET", "/api/file-download"),
    ("GET", "/api/file-info"),
    ("POST", "/api/file-mkdir"),
    ("GET", "/api/file-preview"),
    ("POST", "/api/file-rename"),
    ("POST", "/api/file-save"),
    ("POST", "/api/file-transfer"),
    ("GET", "/api/file-tree"),
    ("POST", "/api/file-upload"),
    ("GET", "/api/files"),
    ("GET", "/api/folder-download"),
}


_ROUTES: tuple[tuple[str, str], ...] = (
    ("GET", "/"),
    ("GET", "/_internal/markdown-print/{token}"),
    ("GET", "/_internal/markdown-print/{token}/asset"),
    ("POST", "/api/bash"),
    ("GET", "/api/bookmarks"),
    ("POST", "/api/bookmarks"),
    ("POST", "/api/cache/clear"),
    ("GET", "/api/cache/stats"),
    ("GET", "/api/directory-sizes"),
    ("GET", "/api/disk-info"),
    ("GET", "/api/file-content"),
    ("POST", "/api/file-delete"),
    ("GET", "/api/file-download"),
    ("GET", "/api/file-info"),
    ("POST", "/api/file-mkdir"),
    ("GET", "/api/file-preview"),
    ("POST", "/api/file-rename"),
    ("POST", "/api/file-save"),
    ("GET", "/api/file-targets"),
    ("POST", "/api/file-transfer"),
    ("GET", "/api/file-tree"),
    ("POST", "/api/file-upload"),
    ("GET", "/api/files"),
    ("GET", "/api/folder-download"),
    ("GET", "/api/history-jobs"),
    ("POST", "/api/history/batch"),
    ("GET", "/api/history/job/{job_id}"),
    ("GET", "/api/history/node/{node_name}"),
    ("GET", "/api/job/{job_id}"),
    ("POST", "/api/job/{job_id}/cancel"),
    ("POST", "/api/job/{job_id}/force-cancel"),
    ("GET", "/api/job/{job_id}/numa"),
    ("GET", "/api/log/{job_id}"),
    ("GET", "/api/login-node/info"),
    ("POST", "/api/login-node/kill"),
    ("POST", "/api/login-node/force-kill"),
    ("GET", "/api/login-node/progress/{request_id}"),
    ("GET", "/api/login-node/targets"),
    ("POST", "/api/markdown-export"),
    ("POST", "/api/sbatch"),
    ("POST", "/api/server/pause"),
    ("POST", "/api/server/resume"),
    ("GET", "/api/server/status"),
    ("POST", "/api/server/stop"),
    ("GET", "/api/settings"),
    ("POST", "/api/settings"),
    ("GET", "/api/snapshot"),
    ("GET", "/login"),
    ("POST", "/login"),
    ("POST", "/logout"),
    ("WS", "/ws"),
)


LEGACY_ROUTES: tuple[LegacyRoute, ...] = tuple(
    LegacyRoute(
        method=method,
        path=path,
        owner=(
            RouteOwner.LOCAL
            if (method, path) in _LOCAL
            else RouteOwner.FILE
            if (method, path) in _FILE
            else RouteOwner.WEBSOCKET
            if (method, path) in _WEBSOCKET
            else RouteOwner.PROXY
        ),
    )
    for method, path in _ROUTES
)


def dynamic_routes() -> tuple[LegacyRoute, ...]:
    return tuple(
        route
        for route in LEGACY_ROUTES
        if route.owner in {RouteOwner.FILE, RouteOwner.PROXY}
    )
