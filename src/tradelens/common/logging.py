"""Structured logging configuration with secret redaction."""

import logging
import re
from collections.abc import Iterable
from pathlib import Path

_KEY_VALUE_PATTERN = re.compile(
    r"(Ocp-Apim-Subscription-Key|subscription-key|COMTRADE_API_KEY|DATABASE_URL)"
    r"(\s*[:=]\s*)([^\s,;'\"]+)",
    re.IGNORECASE,
)


class SecretRedactingFilter(logging.Filter):
    """Mask known secrets and credential header patterns in log records."""

    def __init__(self, secrets: Iterable[str] = ()) -> None:
        super().__init__()
        self._secrets = [s for s in secrets if s]

    def _redact(self, text: str) -> str:
        masked = _KEY_VALUE_PATTERN.sub(r"\1\2***REDACTED***", text)
        for secret in self._secrets:
            if secret in masked:
                masked = masked.replace(secret, "***REDACTED***")
        return masked

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = self._redact(record.msg)
        if record.args:
            if isinstance(record.args, dict):
                record.args = {
                    k: self._redact(v) if isinstance(v, str) else v for k, v in record.args.items()
                }
            elif isinstance(record.args, tuple):
                record.args = tuple(
                    self._redact(a) if isinstance(a, str) else a for a in record.args
                )
        return True


def configure_logging(
    log_dir: Path | None = None,
    level: int = logging.INFO,
    secrets: Iterable[str] = (),
) -> logging.Logger:
    """Configure and return the tradelens package logger."""
    logger = logging.getLogger("tradelens")
    logger.setLevel(level)
    logger.propagate = False

    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    redactor = SecretRedactingFilter(secrets)

    stream_handler = logging.StreamHandler()
    stream_handler.setLevel(level)
    stream_handler.setFormatter(formatter)
    stream_handler.addFilter(redactor)
    logger.addHandler(stream_handler)

    if log_dir is not None:
        log_dir.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_dir / "tradelens.log", encoding="utf-8")
        file_handler.setLevel(level)
        file_handler.setFormatter(formatter)
        file_handler.addFilter(redactor)
        logger.addHandler(file_handler)

    return logger
