from __future__ import annotations

import logging
import re
from collections.abc import Iterable
from urllib.parse import parse_qsl, urlsplit

_SECRET_PATTERNS = (
    (re.compile(r"(?i)(/bot\d+:)[A-Za-z0-9_-]+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)(https?://[^:/@\s]+:)[^@/\s]+@"), r"\1[REDACTED]@"),
    (
        re.compile(
            r"(?i)([?&](?:api[_-]?key|access[_-]?token|token|secret|password|authorization|key)=)"
            r"[^&\s#]+"
        ),
        r"\1[REDACTED]",
    ),
    (re.compile(r"(?i)(/solana/)[A-Za-z0-9_-]{32,}"), r"\1[REDACTED]"),
    (re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+"), r"\1[REDACTED]"),
    (
        re.compile(
            r"(?i)([\"']?(?:api[_-]?key|bot[_-]?token|api[_-]?control[_-]?token|"
            r"access[_-]?token|secret|password|authorization)[\"']?\s*[:=]\s*[\"']?)"
            r"[^\"'\s,&}]+"
        ),
        r"\1[REDACTED]",
    ),
)


def _sensitive_value(value: object) -> str | None:
    getter = getattr(value, "get_secret_value", None)
    if callable(getter):
        try:
            value = getter()
        except Exception:
            return None
    if isinstance(value, str) and len(value) >= 8:
        return value
    return None


class SecretRedactionFilter(logging.Filter):
    """Redact credential patterns and configured secret values before log formatting."""

    def __init__(self, sensitive_values: Iterable[object] = ()) -> None:
        super().__init__()
        self._sensitive_values: set[str] = set()
        self.register(sensitive_values)

    def register(self, values: Iterable[object]) -> None:
        for raw_value in values:
            value = _sensitive_value(raw_value)
            if value is None:
                continue
            self._sensitive_values.add(value)
            # Provider URLs commonly place the API key in a query parameter. Register
            # that component separately so logging a parsed URL cannot leak it.
            if "://" in value:
                try:
                    for key, item in parse_qsl(urlsplit(value).query, keep_blank_values=False):
                        if item and any(
                            marker in key.lower()
                            for marker in ("key", "token", "secret", "password", "auth")
                        ):
                            if len(item) >= 8:
                                self._sensitive_values.add(item)
                except ValueError:
                    continue
            # Fallback URL settings can contain more than one comma-separated value.
            for item in value.split(","):
                item = item.strip()
                if len(item) >= 8:
                    self._sensitive_values.add(item)

    def redact(self, message: str) -> str:
        for pattern, replacement in _SECRET_PATTERNS:
            message = pattern.sub(replacement, message)
        for secret in sorted(self._sensitive_values, key=len, reverse=True):
            message = message.replace(secret, "[REDACTED]")
        return message

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            if record.name == "uvicorn.access" and isinstance(record.args, tuple):
                # Uvicorn's AccessFormatter reads the original positional fields
                # after LogRecord construction. Sanitize each string in place but
                # keep the tuple shape expected by that formatter.
                record.msg = self.redact(str(record.msg))
                record.args = tuple(
                    self.redact(value) if isinstance(value, str) else value for value in record.args
                )
            else:
                record.msg = self.redact(record.getMessage())
                record.args = ()
            if record.exc_info:
                # Exception text is otherwise formatted after filters have run.
                record.exc_text = self.redact(logging.Formatter().formatException(record.exc_info))
                record.exc_info = None
            if record.exc_text:
                record.exc_text = self.redact(record.exc_text)
            if record.stack_info:
                record.stack_info = self.redact(record.stack_info)
        except Exception:
            # A logging safety filter must never prevent the application from logging.
            record.msg = "[log message redacted after sanitization error]"
            record.args = ()
            record.exc_info = None
            record.exc_text = None
            record.stack_info = None
        return True


_redactor = SecretRedactionFilter()
_factory_installed = False


def configure_safe_logging(secret_values: Iterable[object] = ()) -> None:
    """Install early record sanitization plus handler filters as defense in depth."""
    global _factory_installed
    _redactor.register(secret_values)

    if not _factory_installed:
        original_factory = logging.getLogRecordFactory()

        def sanitized_record_factory(*args: object, **kwargs: object) -> logging.LogRecord:
            record = original_factory(*args, **kwargs)
            _redactor.filter(record)
            return record

        logging.setLogRecordFactory(sanitized_record_factory)
        _factory_installed = True

    loggers: list[logging.Logger] = [logging.getLogger()]
    loggers.extend(
        logger
        for logger in logging.Logger.manager.loggerDict.values()
        if isinstance(logger, logging.Logger)
    )
    for logger in loggers:
        for handler in logger.handlers:
            if not any(isinstance(item, SecretRedactionFilter) for item in handler.filters):
                handler.addFilter(_redactor)

    # httpx/httpcore request logs can contain full credential-bearing URLs.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
