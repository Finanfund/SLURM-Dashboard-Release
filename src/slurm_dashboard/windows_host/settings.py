"""Small local repository for browser settings and remote-path bookmarks."""

from __future__ import annotations

import json
import os
import tempfile
from contextlib import suppress
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, StrictStr

from slurm_dashboard.shared.settings import DEFAULT_SETTINGS

HOST_ONLY_DEFAULT_SETTINGS: dict[str, Any] = {
    "loginNodeProcessSort": "cpu_pct",
    "loginNodeProcessLimit": 50,
    "jobAutoCollapseThreshold": 5,
    "jobAutoCollapseExemptUsers": [],
}
HOST_ONLY_SETTING_KEYS = frozenset(HOST_ONLY_DEFAULT_SETTINGS)


class Bookmark(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target: StrictStr = Field(min_length=1, max_length=128)
    path: StrictStr = Field(min_length=1, max_length=4096)
    type: StrictStr | None = None


class SettingsPatch(BaseModel):
    """The stable subset of the v3 settings DTO, with v3 JSON field names."""

    model_config = ConfigDict(extra="forbid")

    historyDurationMin: StrictInt | None = Field(default=None, ge=1, le=1440)
    refreshIntervalSec: StrictInt | None = Field(default=None, ge=2, le=300)
    memoryBufferTimeoutSec: StrictInt | None = Field(default=None, ge=10, le=86400)
    backendRunLocation: StrictStr | None = None
    showJobCurves: StrictBool | None = None
    showFolderSizes: StrictBool | None = None
    directorySizeTimeoutSec: StrictInt | None = Field(default=None, ge=1, le=600)
    maxCacheMB: StrictInt | None = Field(default=None, ge=0, le=10000)
    cacheRetainDate: StrictStr | None = None
    bookmarks: list[StrictStr | Bookmark] | None = Field(default=None, max_length=500)
    historyTrackUsers: StrictStr | None = Field(default=None, max_length=1024)
    clusterUsername: StrictStr | None = Field(default=None, max_length=128)
    jobMemoryShowCache: StrictBool | None = None
    jobAutoCollapseThreshold: StrictInt | None = Field(default=None, ge=1, le=10000)
    jobAutoCollapseExemptUsers: list[StrictStr] | None = Field(default=None, max_length=200)
    gpuMonitorEnabled: StrictBool | None = None
    nodeProcessMonitorEnabled: StrictBool | None = None
    nodeProcessLimit: StrictInt | None = Field(default=None, ge=10, le=500)
    historyJobDisplayLimit: StrictInt | StrictStr | None = None
    loginNodeMonitorTarget: StrictStr | None = None
    loginNodeAutoMonitorEnabled: StrictBool | None = None
    loginNodeAutoMonitorIntervalSec: StrictInt | None = Field(default=None, ge=5, le=3600)
    loginNodeDetailedCommands: StrictBool | None = None
    loginNodeExcludeRoot: StrictBool | None = None
    loginNodeProcessSort: StrictStr | None = Field(default=None, max_length=32)
    loginNodeProcessLimit: StrictInt | None = Field(default=None, ge=0, le=500)
    filePreviewZoomStep: StrictInt | None = Field(default=None, ge=1, le=50)
    fileBrowserDoubleClickOpen: StrictBool | None = None
    fileBrowserShowCheckboxes: StrictBool | None = None
    fileBrowserVisibleActions: list[StrictStr] | None = Field(default=None, max_length=6)
    fileBrowserVisibleToolbarItems: list[StrictStr] | None = Field(default=None, max_length=18)
    nodeVisibility: dict[StrictStr, dict[str, StrictBool]] | None = Field(
        default=None,
        max_length=1000,
    )
    theme: StrictStr | None = None


class LocalSettingsRepository:
    """Atomic JSON settings storage, intentionally unrelated to cluster files."""

    def __init__(self, path: Path, defaults: dict[str, Any] | None = None) -> None:
        self._path = path
        if defaults is None:
            self._defaults = {**DEFAULT_SETTINGS, **HOST_ONLY_DEFAULT_SETTINGS}
        else:
            self._defaults = dict(defaults)

    def load(self) -> dict[str, Any]:
        result = dict(self._defaults)
        try:
            raw = json.loads(self._path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return result
        except (OSError, json.JSONDecodeError):
            return result
        if not isinstance(raw, dict):
            return result
        for key, value in raw.items():
            if key not in SettingsPatch.model_fields:
                continue
            try:
                patch = SettingsPatch.model_validate({key: value})
            except ValueError:
                continue
            result.update(patch.model_dump(exclude_unset=True))
        return result

    def migrate_once(self, source: Path | None) -> bool:
        """Import a validated v3 ``user_settings.json`` only on first startup."""
        if source is None or self._path.exists():
            return False
        try:
            if source.resolve() == self._path.resolve():
                return False
            raw = json.loads(source.read_text(encoding="utf-8"))
        except (FileNotFoundError, OSError, json.JSONDecodeError):
            return False
        if not isinstance(raw, dict):
            return False
        self._atomic_write(self._validated_settings(raw))
        return True

    def save(self, settings: dict[str, Any]) -> dict[str, Any]:
        validated = self._validated_settings(settings)
        self._atomic_write(validated)
        return validated

    def update(self, patch: SettingsPatch) -> dict[str, Any]:
        current = self.load()
        current.update(patch.model_dump(exclude_unset=True))
        return self.save(current)

    def replace_bookmarks(self, bookmarks: list[StrictStr | Bookmark]) -> list[Any]:
        patch = SettingsPatch.model_validate({"bookmarks": bookmarks})
        saved = self.update(patch)
        result = saved["bookmarks"]
        return list(result) if isinstance(result, list) else []

    def _validated_settings(self, settings: dict[str, Any]) -> dict[str, Any]:
        result = dict(self._defaults)
        for key, value in settings.items():
            if key not in SettingsPatch.model_fields:
                continue
            try:
                patch = SettingsPatch.model_validate({key: value})
            except ValueError:
                continue
            result.update(patch.model_dump(exclude_unset=True))
        return result

    def _atomic_write(self, document: dict[str, Any]) -> None:
        # The app lifespan creates this directory.  Repositories are deliberately
        # not allowed to turn a pre-startup import or unit of configuration into
        # an implicit runtime initialization.
        fd, temporary_name = tempfile.mkstemp(
            prefix=f".{self._path.name}.",
            suffix=".tmp",
            dir=self._path.parent,
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(document, handle, ensure_ascii=False, indent=2, sort_keys=True)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_name, self._path)
        except BaseException:
            with suppress(FileNotFoundError):
                os.unlink(temporary_name)
            raise
