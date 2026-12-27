"""Typed exceptions for TradeLens."""


class TradeLensError(Exception):
    """Base exception for TradeLens errors."""


class ComtradeError(TradeLensError):
    """Base exception for UN Comtrade API client failures."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class ComtradeAuthError(ComtradeError):
    """Authentication or authorization error (HTTP 401/403 or missing key)."""


class ComtradeClientError(ComtradeError):
    """Non-retryable client or payload error (4xx other than 429, invalid JSON)."""


class ComtradeRateLimitError(ComtradeError):
    """Retryable rate-limit error (HTTP 429)."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = 429,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message, status_code=status_code)
        self.retry_after = retry_after


class ComtradeTransientError(ComtradeError):
    """Retryable network, timeout, or server (5xx) error."""


class DailyCallLimitError(ComtradeError):
    """Raised when the configured daily Comtrade API call ceiling is reached."""
