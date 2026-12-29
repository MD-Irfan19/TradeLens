"""Application settings loaded safely from environment variables and .env."""

from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

from tradelens.common.exceptions import ComtradeAuthError


class Settings(BaseSettings):
    """Runtime settings with secret masking for credentials."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    comtrade_api_key: SecretStr = Field(default=SecretStr(""))
    database_url: SecretStr = Field(default=SecretStr(""))

    data_root: Path = Path("data")
    log_dir: Path = Path("logs")

    app_env: str = "development"
    api_host: str = "127.0.0.1"
    api_port: int = 8000
    cors_origins: str = "http://127.0.0.1:5500,http://localhost:5500"

    comtrade_base_url: str = "https://comtradeapi.un.org/data/v1/get/C/A/HS"
    comtrade_rate_limit_seconds: float = 1.0
    comtrade_daily_call_limit: int = 450
    comtrade_timeout_seconds: float = 30.0

    world_bank_base_url: str = "https://api.worldbank.org/v2"
    world_bank_rate_limit_seconds: float = 0.5
    world_bank_timeout_seconds: float = 30.0
    world_bank_max_retries: int = 3

    def require_comtrade_api_key(self) -> str:
        """Return the Comtrade API key or raise if empty."""
        value = self.comtrade_api_key.get_secret_value().strip()
        if not value:
            raise ComtradeAuthError("COMTRADE_API_KEY is missing or empty.")
        return value


def load_settings(env_file: str | Path | None = ".env") -> Settings:
    """Load settings from the specified env file (or environment only if None)."""
    if env_file is None:
        return Settings(_env_file=None)  # type: ignore[call-arg]
    return Settings(_env_file=env_file)  # type: ignore[call-arg]
