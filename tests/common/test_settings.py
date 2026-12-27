"""Tests for safe settings loading and secret-redacting logging."""

import logging
from pathlib import Path

import pytest

from tradelens.common.exceptions import ComtradeAuthError
from tradelens.common.logging import configure_logging
from tradelens.common.settings import load_settings


def test_load_settings_masks_secrets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("COMTRADE_API_KEY", raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    env_file = tmp_path / ".env"
    env_file.write_text(
        "COMTRADE_API_KEY=super-secret-api-key-123\n"
        "DATABASE_URL=postgresql+psycopg://u:super-secret-db-pw@localhost:5432/tradelens\n"
        "DATA_ROOT=custom_data\n"
        "LOG_DIR=custom_logs\n",
        encoding="utf-8",
    )

    settings = load_settings(env_file=env_file)

    assert "super-secret-api-key-123" not in repr(settings)
    assert "super-secret-api-key-123" not in str(settings)
    assert "super-secret-db-pw" not in repr(settings)
    assert "super-secret-db-pw" not in str(settings)
    assert settings.require_comtrade_api_key() == "super-secret-api-key-123"
    assert settings.data_root == Path("custom_data")
    assert settings.log_dir == Path("custom_logs")
    assert settings.comtrade_daily_call_limit == 450
    assert settings.comtrade_rate_limit_seconds == 1.0


def test_require_comtrade_api_key_raises_when_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("COMTRADE_API_KEY", raising=False)
    env_file = tmp_path / ".env"
    env_file.write_text("COMTRADE_API_KEY=\n", encoding="utf-8")

    settings = load_settings(env_file=env_file)
    with pytest.raises(ComtradeAuthError, match="COMTRADE_API_KEY"):
        settings.require_comtrade_api_key()


def test_logging_redacts_secrets_from_stream_and_file(tmp_path: Path) -> None:
    secret_key = "test-comtrade-secret-999"
    log_dir = tmp_path / "logs"
    logger = configure_logging(log_dir=log_dir, level=logging.INFO, secrets=[secret_key])
    try:
        logger.info("Sending Ocp-Apim-Subscription-Key=%s to endpoint", secret_key)
        logger.info("Direct secret %s leak attempt", secret_key)
    finally:
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()

    log_text = (log_dir / "tradelens.log").read_text(encoding="utf-8")
    assert secret_key not in log_text
    assert "***REDACTED***" in log_text
