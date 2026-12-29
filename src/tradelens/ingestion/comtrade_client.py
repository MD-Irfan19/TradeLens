"""UN Comtrade API v1 client with rate limiting, retries, call tracking, and Bronze archival."""

import json
import logging
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
from pydantic import SecretStr
from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from tradelens.common.exceptions import (
    ComtradeAuthError,
    ComtradeClientError,
    ComtradeError,
    ComtradeRateLimitError,
    ComtradeTransientError,
    DailyCallLimitError,
)
from tradelens.ingestion.archive import (
    ArchivedResponse,
    archive_response,
    atomic_write_json,
    compute_request_hash,
    sanitize_params,
    summarize_comtrade_records,
)

logger = logging.getLogger("tradelens.ingestion.comtrade")
_SINGLE_YEAR_PATTERN = re.compile(r"^\d{4}$")
_VALID_FLOW_CODES = frozenset({"M", "X", "RM", "RX"})
_UNADVERTISED_PAGE_CAP_PROBE = 500


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def build_comtrade_query_params(
    *,
    cmd_code: str,
    period: int | str,
    flow_code: str = "M",
    reporter_code: int | str | None = None,
    partner_code: int | str | None = 0,
    partner2_code: int | str | None = 0,
    customs_code: str | None = "C00",
    mot_code: int | str | None = 0,
    max_records: int = 500,
    include_desc: bool = True,
    offset: int = 0,
) -> dict[str, str]:
    """Validate and canonicalize UN Comtrade /C/A/HS query parameters."""
    period_str = str(period).strip()
    if not _SINGLE_YEAR_PATTERN.fullmatch(period_str):
        raise ValueError("period must be a single 4-digit year (e.g. 2023)")

    cmd_clean = str(cmd_code).strip()
    if not cmd_clean:
        raise ValueError("cmd_code must not be empty")

    flow_clean = str(flow_code).strip().upper()
    if flow_clean not in _VALID_FLOW_CODES:
        raise ValueError(f"flow_code must be one of {sorted(_VALID_FLOW_CODES)}, got {flow_code!r}")

    if reporter_code is not None and str(reporter_code).strip().lower() == "all":
        raise ValueError("reporterCode='all' is unsupported by UN Comtrade API; omit instead.")
    if partner_code is not None and str(partner_code).strip().lower() == "all":
        raise ValueError("partnerCode='all' is unsupported by UN Comtrade API; omit instead.")

    if max_records <= 0:
        raise ValueError("max_records must be positive")
    if offset < 0:
        raise ValueError("offset must be non-negative")

    return sanitize_params(
        {
            "reporterCode": reporter_code,
            "partnerCode": partner_code,
            "partner2Code": partner2_code,
            "period": period_str,
            "cmdCode": cmd_clean,
            "flowCode": flow_clean,
            "customsCode": customs_code,
            "motCode": mot_code,
            "maxRecords": max_records,
            "includeDesc": include_desc,
            "offset": offset,
        }
    )


@dataclass(frozen=True, slots=True)
class CallRecord:
    """Secret-free telemetry for a single paginated API page attempt."""

    timestamp_utc: str
    request_hash: str
    page_index: int
    offset: int
    status_code: int | None
    record_count: int
    retry_count: int
    elapsed_ms: float
    params: dict[str, str]
    outcome: str = "success"
    error: str | None = None


@dataclass(slots=True)
class ComtradeFetchResult:
    """Combined output of a paginated Comtrade fetch."""

    records: list[dict[str, Any]]
    call_records: list[CallRecord] = field(default_factory=list)
    archived_files: list[ArchivedResponse] = field(default_factory=list)
    pages_fetched: int = 0
    total_http_calls: int = 0
    daily_calls_used: int = 0
    daily_call_limit: int = 450
    truncated: bool = False
    api_total_count: int | None = None


class DailyCallTracker:
    """Tracks daily HTTP API attempts and enforces a hard daily ceiling."""

    def __init__(
        self,
        daily_limit: int = 450,
        state_path: Path | None = Path("data/cache/comtrade_daily_calls.json"),
        date_provider: Callable[[], str] | None = None,
    ) -> None:
        if daily_limit <= 0:
            raise ValueError("daily_limit must be positive")
        self.daily_limit = daily_limit
        self.state_path = state_path
        self._date_provider = date_provider or (lambda: datetime.now(UTC).strftime("%Y-%m-%d"))
        self._date: str = self._date_provider()
        self._count: int = 0
        self._load()

    def _load(self) -> None:
        if self.state_path is None or not self.state_path.exists():
            return
        try:
            payload = json.loads(self.state_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning(
                "Corrupted or unreadable daily call tracker at %s (%s); starting count at 0.",
                self.state_path,
                type(exc).__name__,
            )
            return

        if not isinstance(payload, dict):
            logger.warning(
                "Invalid daily call tracker payload type in %s; starting count at 0.",
                self.state_path,
            )
            return

        today = self._date_provider()
        if payload.get("date") == today:
            count = payload.get("count")
            if _is_strict_int(count) and count >= 0:
                self._date = today
                self._count = count
            else:
                logger.warning(
                    "Invalid daily call count in %s; starting count at 0.",
                    self.state_path,
                )

    def _roll_if_new_day(self) -> None:
        today = self._date_provider()
        if today != self._date:
            self._date = today
            self._count = 0

    @property
    def count(self) -> int:
        """Return HTTP calls recorded for the current UTC date."""
        self._roll_if_new_day()
        return self._count

    @property
    def remaining(self) -> int:
        """Return remaining HTTP calls allowed today."""
        return max(0, self.daily_limit - self.count)

    def _persist(self) -> None:
        if self.state_path is not None:
            atomic_write_json(
                self.state_path,
                {"date": self._date, "count": self._count, "daily_limit": self.daily_limit},
            )

    def reserve_call(self) -> int:
        """Verify daily quota is available and increment the counter before sending."""
        self._roll_if_new_day()
        if self._count >= self.daily_limit:
            raise DailyCallLimitError(
                f"Daily UN Comtrade API call limit ({self.daily_limit}) reached for {self._date}."
            )
        self._count += 1
        self._persist()
        return self._count

    def release_call(self) -> int:
        """Release one reserved call when a request fails locally before connecting."""
        self._roll_if_new_day()
        if self._count > 0:
            self._count -= 1
            self._persist()
        return self._count


def _retry_wait(retry_state: RetryCallState) -> float:
    """Honor Retry-After on HTTP 429 when present, else use exponential backoff."""
    exp_wait = wait_exponential(multiplier=1, min=1, max=16)(retry_state)
    exc = retry_state.outcome.exception() if retry_state.outcome else None
    if isinstance(exc, ComtradeRateLimitError) and exc.retry_after is not None:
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


class ComtradeClient:
    """Authenticated client for UN Comtrade API v1 with rate limiting, retries, and archival."""

    def __init__(
        self,
        api_key: SecretStr | str,
        *,
        base_url: str = "https://comtradeapi.un.org/data/v1/get/C/A/HS",
        rate_limit_seconds: float = 1.0,
        daily_call_limit: int = 450,
        timeout_seconds: float = 30.0,
        max_retries: int = 3,
        bronze_root: Path | None = Path("data/bronze/comtrade"),
        call_state_path: Path | None = Path("data/cache/comtrade_daily_calls.json"),
        http_client: httpx.Client | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
        date_provider: Callable[[], str] | None = None,
    ) -> None:
        secret = api_key if isinstance(api_key, SecretStr) else SecretStr(api_key)
        if not secret.get_secret_value().strip():
            raise ComtradeAuthError("UN Comtrade API key must not be empty.")
        if rate_limit_seconds < 0:
            raise ValueError("rate_limit_seconds must be non-negative")
        if max_retries < 0:
            raise ValueError("max_retries must be non-negative")

        self._api_key = secret
        self.base_url = base_url
        self.rate_limit_seconds = rate_limit_seconds
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.bronze_root = bronze_root
        self._clock = clock
        self._sleep = sleep_fn
        self._last_request_at: float | None = None
        self._owns_client = http_client is None
        self._client = http_client or httpx.Client(timeout=timeout_seconds)
        self.call_tracker = DailyCallTracker(
            daily_limit=daily_call_limit,
            state_path=call_state_path,
            date_provider=date_provider,
        )
        self.session_http_calls = 0
        self.call_records: list[CallRecord] = []

    def __repr__(self) -> str:
        return (
            f"ComtradeClient(base_url={self.base_url!r}, "
            f"rate_limit_seconds={self.rate_limit_seconds}, "
            f"daily_limit={self.call_tracker.daily_limit})"
        )

    def __enter__(self) -> "ComtradeClient":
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

    def _send_attempt(self, clean_params: dict[str, str]) -> tuple[httpx.Response, dict[str, Any]]:
        self.call_tracker.reserve_call()
        self.session_http_calls += 1
        self._wait_for_rate_limit()

        headers = {
            "Ocp-Apim-Subscription-Key": self._api_key.get_secret_value(),
            "Accept": "application/json",
        }
        try:
            response = self._client.get(
                self.base_url,
                params=clean_params,
                headers=headers,
                timeout=self.timeout_seconds,
            )
        except httpx.ConnectError as exc:
            self.call_tracker.release_call()
            self.session_http_calls = max(0, self.session_http_calls - 1)
            raise ComtradeTransientError("UN Comtrade connection failed before dispatch.") from exc
        except httpx.TimeoutException as exc:
            raise ComtradeTransientError("UN Comtrade request timed out.") from exc
        except httpx.TransportError as exc:
            raise ComtradeTransientError("UN Comtrade transport error.") from exc

        status = response.status_code
        if status in (401, 403):
            raise ComtradeAuthError(
                f"UN Comtrade authentication failed (HTTP {status}).",
                status_code=status,
            )
        if status == 429:
            retry_after = _parse_retry_after(response.headers.get("Retry-After"))
            raise ComtradeRateLimitError(
                "UN Comtrade rate limit exceeded (HTTP 429).",
                status_code=429,
                retry_after=retry_after,
            )
        if 400 <= status < 500:
            raise ComtradeClientError(
                f"UN Comtrade rejected request (HTTP {status}).",
                status_code=status,
            )
        if status >= 500:
            raise ComtradeTransientError(
                f"UN Comtrade server error (HTTP {status}).",
                status_code=status,
            )

        try:
            payload = response.json()
        except ValueError as exc:
            raise ComtradeClientError(
                "UN Comtrade returned invalid JSON.",
                status_code=status,
            ) from exc

        if not isinstance(payload, dict):
            raise ComtradeClientError(
                "UN Comtrade response must be a JSON object.",
                status_code=status,
            )

        error_msg = payload.get("error")
        if isinstance(error_msg, str):
            if error_msg.strip():
                raise ComtradeClientError(
                    f"UN Comtrade API error: {error_msg.strip()}.",
                    status_code=status,
                )
        elif error_msg:
            raise ComtradeClientError(
                f"UN Comtrade API error: {error_msg}.",
                status_code=status,
            )

        if not isinstance(payload.get("data"), list):
            raise ComtradeClientError(
                "UN Comtrade response missing 'data' list.",
                status_code=status,
            )

        return response, payload

    def _fetch_page(
        self,
        clean_params: dict[str, str],
        attempt_tracker: dict[str, int] | None = None,
    ) -> tuple[httpx.Response, dict[str, Any], int, float]:
        attempt_count = 0
        start = self._clock()

        retrying = Retrying(
            retry=retry_if_exception_type((ComtradeRateLimitError, ComtradeTransientError)),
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
                response, payload = self._send_attempt(clean_params)
                elapsed_ms = (self._clock() - start) * 1000.0
                return response, payload, max(0, attempt_count - 1), elapsed_ms

        raise ComtradeTransientError("Unreachable retry termination.")  # pragma: no cover

    def fetch(
        self,
        *,
        cmd_code: str,
        period: int | str,
        flow_code: str = "M",
        reporter_code: int | str | None = None,
        partner_code: int | str | None = 0,
        partner2_code: int | str | None = 0,
        customs_code: str | None = "C00",
        mot_code: int | str | None = 0,
        max_records: int = 500,
        include_desc: bool = True,
        max_pages: int = 20,
        archive: bool = True,
        ingestion_run_id: str | None = None,
    ) -> ComtradeFetchResult:
        """Fetch and paginate a single-year UN Comtrade query, archiving raw pages."""
        if max_pages <= 0:
            raise ValueError("max_pages must be positive")
        # Validate base params upfront before entering the pagination loop.
        build_comtrade_query_params(
            cmd_code=cmd_code,
            period=period,
            flow_code=flow_code,
            reporter_code=reporter_code,
            partner_code=partner_code,
            partner2_code=partner2_code,
            customs_code=customs_code,
            mot_code=mot_code,
            max_records=max_records,
            include_desc=include_desc,
            offset=0,
        )

        all_records: list[dict[str, Any]] = []
        page_calls: list[CallRecord] = []
        archived_files: list[ArchivedResponse] = []
        seen_offsets: set[int] = set()
        offset = 0
        page_index = 0
        truncated = False
        last_total_records: int | None = None
        calls_before = self.session_http_calls

        while True:
            page_params = build_comtrade_query_params(
                cmd_code=cmd_code,
                period=period,
                flow_code=flow_code,
                reporter_code=reporter_code,
                partner_code=partner_code,
                partner2_code=partner2_code,
                customs_code=customs_code,
                mot_code=mot_code,
                max_records=max_records,
                include_desc=include_desc,
                offset=offset,
            )
            request_hash = compute_request_hash(self.base_url, page_params)
            attempt_tracker = {"attempts": 0}
            page_start = self._clock()

            try:
                response, payload, retry_count, elapsed_ms = self._fetch_page(
                    page_params,
                    attempt_tracker=attempt_tracker,
                )
                records = payload["data"]
                returned_count = len(records)

                raw_count = payload.get("count")
                if raw_count is not None:
                    if not _is_strict_int(raw_count) or raw_count < 0:
                        raise ComtradeClientError(
                            f"UN Comtrade response returned invalid count: {raw_count!r}.",
                            status_code=response.status_code,
                        )
                    if raw_count != returned_count:
                        raise ComtradeClientError(
                            f"UN Comtrade count mismatch: count={raw_count}, "
                            f"len(data)={returned_count}.",
                            status_code=response.status_code,
                        )

                raw_offset = payload.get("offset")
                if raw_offset is not None:
                    if not _is_strict_int(raw_offset) or raw_offset < 0:
                        raise ComtradeClientError(
                            f"UN Comtrade response returned invalid offset: {raw_offset!r}.",
                            status_code=response.status_code,
                        )
                    if raw_offset != offset:
                        raise ComtradeClientError(
                            f"UN Comtrade pagination offset mismatch: expected {offset}, "
                            f"got {raw_offset}.",
                            status_code=response.status_code,
                        )
                    effective_offset = raw_offset
                else:
                    effective_offset = offset

                if effective_offset in seen_offsets:
                    raise ComtradeClientError(
                        f"Duplicate pagination offset encountered: {effective_offset}.",
                        status_code=response.status_code,
                    )
                seen_offsets.add(effective_offset)

                raw_max_records = payload.get("maxRecords")
                has_max_records_meta = raw_max_records is not None
                if has_max_records_meta:
                    if not _is_strict_int(raw_max_records) or raw_max_records <= 0:
                        raise ComtradeClientError(
                            f"UN Comtrade response returned invalid maxRecords: "
                            f"{raw_max_records!r}.",
                            status_code=response.status_code,
                        )
                    effective_limit = raw_max_records
                else:
                    effective_limit = max_records

                if returned_count > effective_limit:
                    raise ComtradeClientError(
                        f"UN Comtrade returned {returned_count} records exceeding limit "
                        f"{effective_limit}.",
                        status_code=response.status_code,
                    )

                validation = payload.get("validation")
                total_records: int | None = None
                if isinstance(validation, dict) and validation.get("totalRecords") is not None:
                    raw_total = validation["totalRecords"]
                    if not _is_strict_int(raw_total) or raw_total < 0:
                        raise ComtradeClientError(
                            f"UN Comtrade response returned invalid totalRecords: {raw_total!r}.",
                            status_code=response.status_code,
                        )
                    total_records = raw_total
                    if returned_count == 0 and effective_offset < total_records:
                        raise ComtradeClientError(
                            f"UN Comtrade returned empty page at offset={effective_offset} "
                            f"before totalRecords={total_records}.",
                            status_code=response.status_code,
                        )
                last_total_records = total_records if total_records is not None else raw_count
            except ComtradeError as exc:
                failed_elapsed = (self._clock() - page_start) * 1000.0
                failed_record = CallRecord(
                    timestamp_utc=datetime.now(UTC).isoformat(),
                    request_hash=request_hash,
                    page_index=page_index,
                    offset=offset,
                    status_code=exc.status_code,
                    record_count=0,
                    retry_count=max(0, attempt_tracker["attempts"] - 1),
                    elapsed_ms=round(failed_elapsed, 2),
                    params=page_params,
                    outcome="failed",
                    error=type(exc).__name__,
                )
                self.call_records.append(failed_record)
                raise

            unadvertised_cap_hit = (
                not has_max_records_meta
                and total_records is None
                and returned_count == _UNADVERTISED_PAGE_CAP_PROBE < max_records
            )
            if unadvertised_cap_hit:
                logger.warning(
                    "Response returned %d records without maxRecords metadata (requested %d); "
                    "continuing pagination to verify completeness.",
                    returned_count,
                    max_records,
                )

            is_complete = (
                returned_count == 0
                or (
                    total_records is not None
                    and (effective_offset + returned_count) >= total_records
                )
                or (not unadvertised_cap_hit and returned_count < effective_limit)
            )

            will_truncate = (not is_complete) and ((page_index + 1) >= max_pages)

            call_record = CallRecord(
                timestamp_utc=datetime.now(UTC).isoformat(),
                request_hash=request_hash,
                page_index=page_index,
                offset=effective_offset,
                status_code=response.status_code,
                record_count=returned_count,
                retry_count=retry_count,
                elapsed_ms=round(elapsed_ms, 2),
                params=page_params,
                outcome="success",
            )
            page_calls.append(call_record)
            self.call_records.append(call_record)

            logger.info(
                "Comtrade page fetched | hash=%s page=%d offset=%d records=%d retries=%d",
                request_hash[:12],
                page_index,
                effective_offset,
                returned_count,
                retry_count,
            )

            if archive and self.bronze_root is not None:
                archived = archive_response(
                    bronze_root=self.bronze_root,
                    endpoint_url=self.base_url,
                    params=page_params,
                    raw_bytes=response.content,
                    http_status=response.status_code,
                    record_count=returned_count,
                    retry_count=retry_count,
                    elapsed_ms=elapsed_ms,
                    page_index=page_index,
                    truncated=will_truncate,
                    provider="comtrade",
                    ingestion_run_id=ingestion_run_id,
                    response_timestamp=response.headers.get("Date"),
                    api_total_count=total_records if total_records is not None else raw_count,
                    pagination={
                        "offset": effective_offset,
                        "max_records_requested": max_records,
                        "max_pages": max_pages,
                        "complete": is_complete,
                    },
                    classification_summary=summarize_comtrade_records(records),
                )
                archived_files.append(archived)

            all_records.extend(records)

            if is_complete:
                break

            page_index += 1
            if will_truncate:
                truncated = True
                logger.warning(
                    "Stopped pagination at max_pages=%d | hash=%s records_so_far=%d",
                    max_pages,
                    request_hash[:12],
                    len(all_records),
                )
                break

            offset = effective_offset + returned_count

        return ComtradeFetchResult(
            records=all_records,
            call_records=page_calls,
            archived_files=archived_files,
            pages_fetched=len(page_calls),
            total_http_calls=self.session_http_calls - calls_before,
            daily_calls_used=self.call_tracker.count,
            daily_call_limit=self.call_tracker.daily_limit,
            truncated=truncated,
            api_total_count=last_total_records,
        )
