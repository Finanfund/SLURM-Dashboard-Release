"""Structured, rotating application and audit logging."""

from __future__ import annotations

import json
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        document: dict[str, Any] = {
            "timestamp": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        event = getattr(record, "event", None)
        if event is not None:
            document["event"] = event
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict):
            document["fields"] = fields
        return json.dumps(document, ensure_ascii=False, separators=(",", ":"))


class AuditSink:
    def __init__(
        self,
        logger: logging.Logger,
        owned_handlers: tuple[tuple[logging.Logger, logging.Handler], ...],
    ) -> None:
        self._logger = logger
        self._owned_handlers = owned_handlers

    def write(self, event: str, **fields: Any) -> None:
        self._logger.info(event, extra={"event": event, "fields": fields})

    def close(self) -> None:
        for logger, handler in self._owned_handlers:
            logger.removeHandler(handler)
            handler.close()
        self._owned_handlers = ()


def configure_logging(application_log: Path, audit_log: Path) -> AuditSink:
    """Configure file handlers only after the lifespan created their parent."""
    formatter = JsonFormatter()
    application = logging.getLogger("slurm_dashboard.windows_host")
    audit = logging.getLogger("slurm_dashboard.windows_host.audit")
    owned_handlers: list[tuple[logging.Logger, logging.Handler]] = []
    for logger, file_path in ((application, application_log), (audit, audit_log)):
        logger.setLevel(logging.INFO)
        logger.propagate = False
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()
        handler = RotatingFileHandler(
            file_path,
            maxBytes=2 * 1024 * 1024,
            backupCount=5,
            encoding="utf-8",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        owned_handlers.append((logger, handler))
    return AuditSink(audit, tuple(owned_handlers))
