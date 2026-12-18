"""Structured logging configuration, correlation context, and secret redaction."""

from __future__ import annotations

import json
import logging
import re
import sys
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar, Token
from datetime import UTC, datetime
from typing import Any, TextIO

from workloadpilot.config import LogFormat, LogLevel

REDACTED_VALUE = "[REDACTED]"

_SENSITIVE_KEY_TOKENS: tuple[str, ...] = (
    "token",
    "secret",
    "password",
    "passwd",
    "authorization",
    "api_key",
    "apikey",
    "kubeconfig",
    "private_key",
    "credential",
)

_BEARER_PATTERN = re.compile(r"(Bearer\s+)[A-Za-z0-9._\-+/=]+", re.IGNORECASE)
_BASIC_AUTH_PATTERN = re.compile(r"(Basic\s+)[A-Za-z0-9+/=]{6,}", re.IGNORECASE)
_INLINE_SECRET_KV_PATTERN = re.compile(
    r"((?:password|passwd|secret|token|api[_-]?key|access[_-]?token|client[_-]?secret)"
    r"\s*[=:]\s*)([\"']?)([^\"'\s&,;]+)\2",
    re.IGNORECASE,
)
_URL_USERINFO_PATTERN = re.compile(r"([a-zA-Z][a-zA-Z0-9+.\-]*://[^:/\s]+:)([^@\s]+)(@)")
_AWS_ACCESS_KEY_PATTERN = re.compile(r"\bAKIA[0-9A-Z]{16}\b")
_PEM_PRIVATE_KEY_PATTERN = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
    re.DOTALL,
)

_LOG_CONTEXT_VAR: ContextVar[dict[str, Any] | None] = ContextVar(
    "workloadpilot_log_context",
    default=None,
)

_RESERVED_RECORD_ATTRS: frozenset[str] = frozenset(
    {
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "module",
        "msecs",
        "message",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "thread",
        "threadName",
        "taskName",
    }
)


def is_sensitive_key(key: str) -> bool:
    """Return True if a field key indicates potentially sensitive material."""
    normalized = key.strip().lower()
    return any(token in normalized for token in _SENSITIVE_KEY_TOKENS)


def redact_value(value: Any) -> Any:
    """Recursively redact sensitive fields in mappings and sequences."""
    if isinstance(value, Mapping):
        sanitized: dict[str, Any] = {}
        for k, v in value.items():
            key_str = str(k)
            sanitized[key_str] = REDACTED_VALUE if is_sensitive_key(key_str) else redact_value(v)
        return sanitized
    if isinstance(value, list):
        return [redact_value(item) for item in value]
    if isinstance(value, tuple):
        return [redact_value(item) for item in value]
    if isinstance(value, str):
        return sanitize_message(value)
    return value


def sanitize_message(message: str) -> str:
    """Redact inline credentials, auth headers, private keys, and tokens from messages."""
    redacted = _PEM_PRIVATE_KEY_PATTERN.sub(REDACTED_VALUE, message)
    redacted = _BEARER_PATTERN.sub(rf"\1{REDACTED_VALUE}", redacted)
    redacted = _BASIC_AUTH_PATTERN.sub(rf"\1{REDACTED_VALUE}", redacted)
    redacted = _URL_USERINFO_PATTERN.sub(rf"\1{REDACTED_VALUE}\3", redacted)
    redacted = _INLINE_SECRET_KV_PATTERN.sub(rf"\1\2{REDACTED_VALUE}\2", redacted)
    redacted = _AWS_ACCESS_KEY_PATTERN.sub(REDACTED_VALUE, redacted)
    return redacted


def get_log_context() -> dict[str, Any]:
    """Return a copy of the active correlation context fields."""
    current = _LOG_CONTEXT_VAR.get()
    return dict(current) if current else {}


@contextmanager
def log_context(**fields: Any) -> Iterator[None]:
    """Temporarily bind structured correlation fields to the current async/thread context."""
    current = get_log_context()
    for key, value in fields.items():
        if value is not None:
            current[key] = REDACTED_VALUE if is_sensitive_key(key) else redact_value(value)
    token: Token[dict[str, Any] | None] = _LOG_CONTEXT_VAR.set(current)
    try:
        yield
    finally:
        _LOG_CONTEXT_VAR.reset(token)


def _extract_fields(record: logging.LogRecord) -> dict[str, Any]:
    """Merge correlation context and record extra fields with redaction applied."""
    merged: dict[str, Any] = get_log_context()
    for key, value in record.__dict__.items():
        if key in _RESERVED_RECORD_ATTRS or key.startswith("_"):
            continue
        merged[key] = REDACTED_VALUE if is_sensitive_key(key) else redact_value(value)
    return merged


def _json_default(obj: Any) -> str:
    """Fallback JSON serializer for non-primitive field values."""
    return str(obj)


class JsonLogFormatter(logging.Formatter):
    """Single-line JSON formatter with correlation context and secret redaction."""

    def format(self, record: logging.LogRecord) -> str:
        timestamp = datetime.fromtimestamp(record.created, tz=UTC).isoformat()
        payload: dict[str, Any] = {
            "timestamp": timestamp,
            "level": record.levelname,
            "logger": record.name,
            "message": sanitize_message(record.getMessage()),
        }
        fields = _extract_fields(record)
        if fields:
            payload["fields"] = fields
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=_json_default, separators=(",", ":"))


class ConsoleLogFormatter(logging.Formatter):
    """Human-readable console formatter with correlation context and secret redaction."""

    def format(self, record: logging.LogRecord) -> str:
        timestamp = datetime.fromtimestamp(record.created, tz=UTC).strftime("%Y-%m-%d %H:%M:%S")
        message = sanitize_message(record.getMessage())
        fields = _extract_fields(record)
        base = f"[{timestamp}] {record.levelname:<8} {record.name} - {message}"
        if fields:
            rendered = " ".join(f"{k}={v!r}" for k, v in sorted(fields.items()))
            base = f"{base} ({rendered})"
        if record.exc_info:
            base = f"{base}\n{self.formatException(record.exc_info)}"
        return base


def _coerce_level(level: LogLevel | str) -> int:
    normalized = level.value if isinstance(level, LogLevel) else str(level).strip().upper()
    resolved = logging.getLevelName(normalized)
    if not isinstance(resolved, int):
        raise ValueError(f"Unsupported log level: {level!r}")
    return resolved


def _coerce_format(log_format: LogFormat | str) -> LogFormat:
    if isinstance(log_format, LogFormat):
        return log_format
    return LogFormat(str(log_format).strip().lower())


def configure_logging(
    level: LogLevel | str = LogLevel.INFO,
    log_format: LogFormat | str = LogFormat.JSON,
    stream: TextIO | None = None,
) -> logging.Logger:
    """Configure the root `workloadpilot` logger with JSON or console formatting."""
    numeric_level = _coerce_level(level)
    resolved_format = _coerce_format(log_format)

    logger = logging.getLogger("workloadpilot")
    logger.setLevel(numeric_level)
    logger.propagate = False

    for existing in list(logger.handlers):
        logger.removeHandler(existing)

    handler = logging.StreamHandler(stream if stream is not None else sys.stdout)
    handler.setLevel(numeric_level)
    formatter: logging.Formatter = (
        JsonLogFormatter() if resolved_format == LogFormat.JSON else ConsoleLogFormatter()
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    return logger


def get_logger(name: str) -> logging.Logger:
    """Return a namespaced logger under `workloadpilot`."""
    if name == "workloadpilot" or name.startswith("workloadpilot."):
        return logging.getLogger(name)
    return logging.getLogger(f"workloadpilot.{name}")


__all__ = [
    "REDACTED_VALUE",
    "ConsoleLogFormatter",
    "JsonLogFormatter",
    "configure_logging",
    "get_log_context",
    "get_logger",
    "is_sensitive_key",
    "log_context",
    "redact_value",
    "sanitize_message",
]
