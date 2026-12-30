"""Structured logging with a request-scoped correlation id.

One root logger for the project; every module uses `logging.getLogger(__name__)`.
The correlation id lives in a contextvar, is filled by `CorrelationIdMiddleware`
from the `X-Correlation-ID` request header (or generated) and is attached to
every log record and echoed back in the response header.
"""

import json
import logging
import uuid
from contextvars import ContextVar
from typing import Any

CORRELATION_ID_HEADER = "X-Correlation-ID"

_correlation_id: ContextVar[str] = ContextVar("correlation_id", default="")


def get_correlation_id() -> str:
    """Correlation id of the current request, empty outside a request scope."""
    return _correlation_id.get()


class _ContextFilter(logging.Filter):
    """Inject `correlation_id` into every log record."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.correlation_id = get_correlation_id()
        return True


class JsonFormatter(logging.Formatter):
    """Minimal JSON log formatter: one event per line, greppable and parseable."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": self.formatTime(record, self.datefmt),
            "level": record.levelname,
            "logger": record.name,
            "funcName": record.funcName,
            "correlation_id": getattr(record, "correlation_id", ""),
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


PROJECT_LOGGER_NAME = "src"


def setup_logging(level: str = "INFO") -> None:
    """Configure the project logger hierarchy with JSON structured output."""
    project_root = logging.getLogger(PROJECT_LOGGER_NAME)
    if project_root.handlers:  # idempotent for tests and reload
        project_root.setLevel(level)
        return
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    handler.addFilter(_ContextFilter())
    project_root.addHandler(handler)
    project_root.setLevel(level)
    project_root.propagate = False


def bind_correlation_id(correlation_id: str | None = None) -> str:
    """Set the correlation id for the current context; generates one if absent."""
    value = correlation_id or uuid.uuid4().hex
    _correlation_id.set(value)
    return value
