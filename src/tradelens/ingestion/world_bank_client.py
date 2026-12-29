"""World Bank API v2 client for supplementary macroeconomic indicators."""

import logging
import re
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from tradelens.common.exceptions import (
    WorldBankClientError,
    WorldBankError,
    WorldBankRateLimitError,
    WorldBankTransientError,
)
from tradelens.ingestion.archive import (
    ArchivedResponse,
    archive_response,
    compute_request_hash,
    sanitize_params,
)

logger = logging.getLogger("tradelens.ingestion.world_bank")

_INDICATOR_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
_ISO3_RE = re.compile(r"^[A-Za-z]{3}$")
_DATE_RANGE_RE = re.compile(r"^(\d{4}):(\d{4})$")


def build_world_bank_endpoint(base_url: str, countries: Sequence[str], indicator: str) -> str:
    """Validate countries/indicator and construct the World Bank v2 endpoint URL."""
    ind = indicator.strip()
    if not ind or not _INDICATOR_RE.fullmatch(ind):
        raise ValueError(f"Invalid World Bank indicator code: {indicator!r}")

    if not countries:
        raise ValueError("countries must contain at least one ISO3 code")

    cleaned_countries: list[str] = []
    for raw in countries:
        iso3 = raw.strip().upper()
        if not _ISO3_RE.fullmatch(iso3):
            raise ValueError(
                f"Invalid World Bank ISO3 country code {raw!r}; statistical territories or "
                "arbitrary strings are excluded."
            )
        if iso3 not in cleaned_countries:
            cleaned_countries.append(iso3)

    clean_base = base_url.rstrip("/")
    joined = ";".join(cleaned_countries)
    return f"{clean_base}/country/{joined}/indicator/{ind}"


def build_world_bank_query_params(
    *,
    date_range: str = "2015:2023",
    per_page: int = 1000,
    page: int = 1,
) -> dict[str, str]:
    """Validate and canonicalize World Bank v2 query parameters."""
    match = _DATE_RANGE_RE.fullmatch(date_range.strip())
    if not match:
        raise ValueError(f"date_range must be YYYY:YYYY, got {date_range!r}")
    start_year, end_year = int(match.group(1)), int(match.group(2))
    if start_year > end_year:
        raise ValueError(f"Invalid date_range {date_range!r}: start year exceeds end year")
    if per_page <= 0:
        raise ValueError("per_page must be positive")
    if page <= 0:
        raise ValueError("page must be positive")

    return sanitize_params(
        {
            "date": f"{start_year}:{end_year}",
            "format": "json",
            "page": page,
            "per_page": per_page,
        }
    )


@dataclass(frozen=True, slots=True)
class WorldBankCallRecord:
    """Telemetry for a single World Bank API request page."""

    timestamp_utc: str
    request_hash: str
    page_index: int
    status_code: int | None
    record_count: int
    retry_count: int
    elapsed_ms: float
    endpoint_url: str
    params: dict[str, str]
    outcome: str = "success"
    error: str | None = None


@dataclass(slots=True)
class WorldBankFetchResult:
    """Combined result from fetching a World Bank indicator query."""

    records: list[dict[str, Any]]
    call_records: list[WorldBankCallRecord] = field(default_factory=list)
    archived_files: list[ArchivedResponse] = field(default_factory=list)
    pages_fetched: int = 0
    total_http_calls: int = 0
    truncated: bool = False
    api_total_count: int | None = None


def _retry_wait(retry_state: RetryCallState) -> float:
    exp_wait = wait_exponential(multiplier=1, min=1, max=16)(retry_state)
    exc = retry_state.outcome.exception() if retry_state.outcome else None
    if isinstance(exc, WorldBankRateLimitError) and exc.retry_after is not None:
        return max(float(exc.retry_after), float(exp_wait))
    return float(exp_wait)


def _parse_retry_after(header_value: str | None) -> float | None:
    if not header_value:
        return None
    try:
        parsed = float(header_value.strip())
    except ValueError:
        return None
    return parsed if parsed >= 0 else None


class WorldBankClient:
    """Authenticated-free World Bank API v2 client with retries, rate limiting, and archival."""

    def __init__(
        self,
        *,
        base_url: str = "https://api.worldbank.org/v2",
        rate_limit_seconds: float = 0.5,
        timeout_seconds: float = 30.0,
        max_retries: int = 3,
        bronze_root: Path | None = Path("data/bronze/world_bank"),
        http_client: httpx.Client | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if rate_limit_seconds < 0:
            raise ValueError("rate_limit_seconds must be non-negative")
        if max_retries < 0:
            raise ValueError("max_retries must be non-negative")

        self.base_url = base_url.rstrip("/")
        self.rate_limit_seconds = rate_limit_seconds
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.bronze_root = bronze_root
        self._clock = clock
        self._sleep = sleep_fn
        self._last_request_at: float | None = None
        self._owns_client = http_client is None
        self._client = http_client or httpx.Client(timeout=timeout_seconds)
        self.session_http_calls = 0
        self.call_records: list[WorldBankCallRecord] = []

    def __enter__(self) -> "WorldBankClient":
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying HTTPX client if owned by this instance."""
        if self._owns_client:
            self._client.close()

    def _wait_for_rate_limit(self) -> None:
        if self._last_request_at is not None and self.rate_limit_seconds > 0:
            elapsed = self._clock() - self._last_request_at
            remaining = self.rate_limit_seconds - elapsed
            if remaining > 0:
                self._sleep(remaining)
        self._last_request_at = self._clock()

    def _send_attempt(
        self,
        endpoint_url: str,
        clean_params: dict[str, str],
    ) -> tuple[httpx.Response, dict[str, Any], list[dict[str, Any]]]:
        self.session_http_calls += 1
        self._wait_for_rate_limit()

        try:
            response = self._client.get(
                endpoint_url,
                params=clean_params,
                headers={"Accept": "application/json"},
                timeout=self.timeout_seconds,
            )
        except httpx.TimeoutException as exc:
            raise WorldBankTransientError("World Bank request timed out.") from exc
        except httpx.TransportError as exc:
            raise WorldBankTransientError("World Bank transport error.") from exc

        status = response.status_code
        if status == 429:
            raise WorldBankRateLimitError(
                "World Bank rate limit exceeded (HTTP 429).",
                status_code=429,
                retry_after=_parse_retry_after(response.headers.get("Retry-After")),
            )
        if 400 <= status < 500:
            raise WorldBankClientError(
                f"World Bank rejected request (HTTP {status}).",
                status_code=status,
            )
        if status >= 500:
            raise WorldBankTransientError(
                f"World Bank server error (HTTP {status}).",
                status_code=status,
            )

        try:
            payload = response.json()
        except ValueError as exc:
            raise WorldBankClientError(
                "World Bank returned invalid JSON.",
                status_code=status,
            ) from exc

        # World Bank error envelope format: [{"message": [{"id": ..., "value": ...}]}]
        if (
            isinstance(payload, list)
            and len(payload) == 1
            and isinstance(payload[0], dict)
            and "message" in payload[0]
        ):
            raise WorldBankClientError(
                f"World Bank API error payload: {payload[0]['message']}.",
                status_code=status,
            )

        if not isinstance(payload, list) or len(payload) != 2 or not isinstance(payload[0], dict):
            raise WorldBankClientError(
                "World Bank response must be a 2-element [metadata, records] JSON array.",
                status_code=status,
            )

        meta, raw_records = payload[0], payload[1]
        if raw_records is None:
            records: list[dict[str, Any]] = []
        elif isinstance(raw_records, list):
            records = raw_records
        else:
            raise WorldBankClientError(
                "World Bank records element must be a list or null.",
                status_code=status,
            )

        return response, meta, records

    def _fetch_page(
        self,
        endpoint_url: str,
        clean_params: dict[str, str],
        attempt_tracker: dict[str, int] | None = None,
    ) -> tuple[httpx.Response, dict[str, Any], list[dict[str, Any]], int, float]:
        start = self._clock()
        retrying = Retrying(
            retry=retry_if_exception_type((WorldBankRateLimitError, WorldBankTransientError)),
            stop=stop_after_attempt(self.max_retries + 1),
            wait=_retry_wait,
            sleep=self._sleep,
            reraise=True,
        )
        for attempt in retrying:
            with attempt:
                attempt_count = attempt.retry_state.attempt_number
                if attempt_tracker is not None:
                    attempt_tracker["attempts"] = attempt_count
                response, meta, records = self._send_attempt(endpoint_url, clean_params)
                elapsed_ms = (self._clock() - start) * 1000.0
                return response, meta, records, max(0, attempt_count - 1), elapsed_ms

        raise WorldBankTransientError("Unreachable retry termination.")  # pragma: no cover

    def fetch_indicator(
        self,
        *,
        countries: Sequence[str],
        indicator: str,
        date_range: str = "2015:2023",
        per_page: int = 1000,
        max_pages: int = 10,
        archive: bool = True,
        ingestion_run_id: str | None = None,
    ) -> WorldBankFetchResult:
        """Fetch and archive a World Bank v2 indicator query with explicit page validation."""
        if max_pages <= 0:
            raise ValueError("max_pages must be positive")
        endpoint_url = build_world_bank_endpoint(self.base_url, countries, indicator)
        build_world_bank_query_params(date_range=date_range, per_page=per_page, page=1)

        all_records: list[dict[str, Any]] = []
        call_records: list[WorldBankCallRecord] = []
        archived_files: list[ArchivedResponse] = []
        page = 1
        truncated = False
        api_total_count: int | None = None
        calls_before = self.session_http_calls

        while True:
            page_params = build_world_bank_query_params(
                date_range=date_range,
                per_page=per_page,
                page=page,
            )
            request_hash = compute_request_hash(endpoint_url, page_params)
            attempt_tracker = {"attempts": 0}
            page_start = self._clock()

            try:
                response, meta, records, retry_count, elapsed_ms = self._fetch_page(
                    endpoint_url,
                    page_params,
                    attempt_tracker=attempt_tracker,
                )
                returned_page = meta.get("page")
                total_pages = meta.get("pages")
                total_records = meta.get("total")
                if not isinstance(returned_page, int) or isinstance(returned_page, bool):
                    raise WorldBankClientError(
                        f"Invalid World Bank response page metadata: {returned_page!r}.",
                        status_code=response.status_code,
                    )
                if returned_page != page:
                    raise WorldBankClientError(
                        f"World Bank pagination mismatch: expected page {page}, "
                        f"got {returned_page}.",
                        status_code=response.status_code,
                    )
                if (
                    not isinstance(total_pages, int)
                    or isinstance(total_pages, bool)
                    or total_pages < 0
                ):
                    raise WorldBankClientError(
                        f"Invalid World Bank total pages metadata: {total_pages!r}.",
                        status_code=response.status_code,
                    )
                if isinstance(total_records, int) and not isinstance(total_records, bool):
                    api_total_count = total_records
            except WorldBankError as exc:
                failed_elapsed = (self._clock() - page_start) * 1000.0
                self.call_records.append(
                    WorldBankCallRecord(
                        timestamp_utc=datetime.now(UTC).isoformat(),
                        request_hash=request_hash,
                        page_index=page - 1,
                        status_code=exc.status_code,
                        record_count=0,
                        retry_count=max(0, attempt_tracker["attempts"] - 1),
                        elapsed_ms=round(failed_elapsed, 2),
                        endpoint_url=endpoint_url,
                        params=page_params,
                        outcome="failed",
                        error=type(exc).__name__,
                    )
                )
                raise

            is_complete = (total_pages == 0) or (page >= total_pages)
            will_truncate = (not is_complete) and (page >= max_pages)

            rec = WorldBankCallRecord(
                timestamp_utc=datetime.now(UTC).isoformat(),
                request_hash=request_hash,
                page_index=page - 1,
                status_code=response.status_code,
                record_count=len(records),
                retry_count=retry_count,
                elapsed_ms=round(elapsed_ms, 2),
                endpoint_url=endpoint_url,
                params=page_params,
                outcome="success",
            )
            call_records.append(rec)
            self.call_records.append(rec)

            if archive and self.bronze_root is not None:
                archived = archive_response(
                    bronze_root=self.bronze_root,
                    endpoint_url=endpoint_url,
                    params=page_params,
                    raw_bytes=response.content,
                    http_status=response.status_code,
                    record_count=len(records),
                    retry_count=retry_count,
                    elapsed_ms=elapsed_ms,
                    page_index=page - 1,
                    truncated=will_truncate,
                    provider="world_bank",
                    ingestion_run_id=ingestion_run_id,
                    response_timestamp=response.headers.get("Date"),
                    api_total_count=api_total_count,
                    pagination={
                        "page": returned_page,
                        "total_pages": total_pages,
                        "per_page": per_page,
                        "complete": is_complete,
                    },
                    period_label=page_params["date"].replace(":", "-"),
                )
                archived_files.append(archived)

            all_records.extend(records)

            if is_complete:
                break
            if will_truncate:
                truncated = True
                logger.warning(
                    "World Bank pagination stopped at max_pages=%d (total_pages=%d).",
                    max_pages,
                    total_pages,
                )
                break
            page += 1

        return WorldBankFetchResult(
            records=all_records,
            call_records=call_records,
            archived_files=archived_files,
            pages_fetched=len(call_records),
            total_http_calls=self.session_http_calls - calls_before,
            truncated=truncated,
            api_total_count=api_total_count,
        )
