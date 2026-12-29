"""Mocked unit tests for the Phase 1 UN Comtrade API client and archival."""

import hashlib
import json
import logging
from pathlib import Path

import httpx
import pytest
import respx

from tradelens.common.exceptions import (
    ComtradeAuthError,
    ComtradeClientError,
    ComtradeTransientError,
    DailyCallLimitError,
)
from tradelens.ingestion.archive import compute_request_hash
from tradelens.ingestion.comtrade_client import ComtradeClient, DailyCallTracker

BASE_URL = "https://comtradeapi.un.org/data/v1/get/C/A/HS"
TEST_API_KEY = "unit-test-secret-key-xyz"


def _make_client(
    tmp_path: Path,
    *,
    daily_limit: int = 450,
    rate_limit_seconds: float = 0.0,
    max_retries: int = 2,
    clock=None,
    sleep_fn=None,
    date_provider=None,
) -> ComtradeClient:
    return ComtradeClient(
        TEST_API_KEY,
        base_url=BASE_URL,
        rate_limit_seconds=rate_limit_seconds,
        daily_call_limit=daily_limit,
        max_retries=max_retries,
        bronze_root=tmp_path / "bronze",
        call_state_path=tmp_path / "cache" / "daily_calls.json",
        clock=clock or (lambda: 0.0),
        sleep_fn=sleep_fn or (lambda _s: None),
        date_provider=date_provider,
    )


def test_empty_api_key_rejected(tmp_path: Path) -> None:
    with pytest.raises(ComtradeAuthError):
        ComtradeClient("   ", bronze_root=tmp_path / "bronze", call_state_path=None)


@respx.mock
def test_authentication_header_and_secret_non_exposure(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    payload = {
        "count": 1,
        "maxRecords": 500,
        "offset": 0,
        "data": [{"period": 2023, "reporterCode": 699, "cmdCode": "151211", "primaryValue": 100.0}],
    }
    route = respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=payload))

    with caplog.at_level(logging.INFO, logger="tradelens"), _make_client(tmp_path) as client:
        assert TEST_API_KEY not in repr(client)
        result = client.fetch(cmd_code="151211", period=2023, reporter_code=699)

    assert route.called
    sent_request = route.calls[0].request
    assert sent_request.headers["Ocp-Apim-Subscription-Key"] == TEST_API_KEY
    assert "subscription-key" not in str(sent_request.url).lower()

    assert len(result.records) == 1
    assert result.pages_fetched == 1
    assert result.total_http_calls == 1
    assert result.daily_calls_used == 1
    assert result.daily_call_limit == 450

    archived = result.archived_files[0]
    raw_text = archived.raw_path.read_text(encoding="utf-8")
    meta_text = archived.meta_path.read_text(encoding="utf-8")
    assert TEST_API_KEY not in raw_text
    assert TEST_API_KEY not in meta_text
    assert TEST_API_KEY not in caplog.text

    meta = json.loads(meta_text)
    assert meta["status"] == "complete"
    assert meta["record_count"] == 1
    assert meta["http_status"] == 200
    assert meta["response_checksum"] == hashlib.sha256(archived.raw_path.read_bytes()).hexdigest()
    assert not list(archived.raw_path.parent.glob("*.tmp"))


@respx.mock
def test_auth_failure_does_not_retry(tmp_path: Path) -> None:
    route = respx.get(BASE_URL).mock(return_value=httpx.Response(401, json={"message": "denied"}))

    with _make_client(tmp_path, max_retries=3) as client, pytest.raises(ComtradeAuthError):
        client.fetch(cmd_code="151211", period=2023, reporter_code=699)

    assert route.call_count == 1


@respx.mock
def test_client_error_400_does_not_retry(tmp_path: Path) -> None:
    route = respx.get(BASE_URL).mock(return_value=httpx.Response(400, json={"error": "bad param"}))

    with _make_client(tmp_path, max_retries=3) as client, pytest.raises(ComtradeClientError):
        client.fetch(cmd_code="151211", period=2023, reporter_code=699)

    assert route.call_count == 1


@respx.mock
def test_retries_on_429_and_503_then_succeeds(tmp_path: Path) -> None:
    sleeps: list[float] = []
    success_payload = {
        "count": 1,
        "maxRecords": 500,
        "offset": 0,
        "data": [{"period": 2023, "primaryValue": 42.0}],
    }
    route = respx.get(BASE_URL).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "2"}),
            httpx.Response(503, text="Service Unavailable"),
            httpx.Response(200, json=success_payload),
        ]
    )

    with _make_client(tmp_path, max_retries=3, sleep_fn=sleeps.append) as client:
        result = client.fetch(cmd_code="151211", period=2023, reporter_code=699)

    assert route.call_count == 3
    assert result.total_http_calls == 3
    assert result.call_records[0].retry_count == 2
    assert result.daily_calls_used == 3
    assert sleeps[0] >= 2.0


@respx.mock
def test_retries_exhausted_raises_transient_error(tmp_path: Path) -> None:
    route = respx.get(BASE_URL).mock(return_value=httpx.Response(502, text="Bad Gateway"))

    with (
        _make_client(tmp_path, max_retries=2) as client,
        pytest.raises(ComtradeTransientError),
    ):
        client.fetch(cmd_code="151211", period=2023, reporter_code=699)

    assert route.call_count == 3


@respx.mock
def test_pagination_using_response_metadata_and_counts(tmp_path: Path) -> None:
    page_1 = {
        "validation": {"totalRecords": 5},
        "count": 2,
        "maxRecords": 2,
        "offset": 0,
        "data": [{"id": 1}, {"id": 2}],
    }
    page_2 = {
        "validation": {"totalRecords": 5},
        "count": 2,
        "maxRecords": 2,
        "offset": 2,
        "data": [{"id": 3}, {"id": 4}],
    }
    page_3 = {
        "validation": {"totalRecords": 5},
        "count": 1,
        "maxRecords": 2,
        "offset": 4,
        "data": [{"id": 5}],
    }
    route = respx.get(BASE_URL).mock(
        side_effect=[
            httpx.Response(200, json=page_1),
            httpx.Response(200, json=page_2),
            httpx.Response(200, json=page_3),
        ]
    )

    with _make_client(tmp_path) as client:
        result = client.fetch(cmd_code="151211", period=2023, reporter_code=699, max_records=2)

    assert route.call_count == 3
    offsets = [call.request.url.params["offset"] for call in route.calls]
    assert offsets == ["0", "2", "4"]
    assert [r["id"] for r in result.records] == [1, 2, 3, 4, 5]
    assert result.pages_fetched == 3
    assert len(result.archived_files) == 3
    assert result.truncated is False


@respx.mock
def test_pagination_respects_max_pages_bound(tmp_path: Path) -> None:
    page_1 = {
        "count": 2,
        "maxRecords": 2,
        "offset": 0,
        "data": [{"id": 1}, {"id": 2}],
    }
    page_2 = {
        "count": 2,
        "maxRecords": 2,
        "offset": 2,
        "data": [{"id": 3}, {"id": 4}],
    }
    route = respx.get(BASE_URL).mock(
        side_effect=[
            httpx.Response(200, json=page_1),
            httpx.Response(200, json=page_2),
        ]
    )

    with _make_client(tmp_path) as client:
        result = client.fetch(
            cmd_code="151211",
            period=2023,
            reporter_code=699,
            max_records=2,
            max_pages=2,
        )

    assert route.call_count == 2
    assert result.pages_fetched == 2
    assert result.truncated is True
    assert result.archived_files[0].status == "complete"
    assert result.archived_files[0].truncated is False
    assert result.archived_files[1].status == "partial"
    assert result.archived_files[1].truncated is True

    last_meta = json.loads(result.archived_files[1].meta_path.read_text(encoding="utf-8"))
    assert last_meta["status"] == "partial"
    assert last_meta["truncated"] is True


@respx.mock
def test_rate_limiter_enforces_one_second_interval(tmp_path: Path) -> None:
    now = 100.0
    sleeps: list[float] = []

    def fake_clock() -> float:
        return now

    def fake_sleep(seconds: float) -> None:
        nonlocal now
        sleeps.append(seconds)
        now += seconds

    page_1 = {"count": 1, "maxRecords": 1, "offset": 0, "data": [{"id": 1}]}
    page_2 = {"count": 0, "maxRecords": 1, "offset": 1, "data": []}
    respx.get(BASE_URL).mock(
        side_effect=[
            httpx.Response(200, json=page_1),
            httpx.Response(200, json=page_2),
        ]
    )

    with _make_client(
        tmp_path,
        rate_limit_seconds=1.0,
        clock=fake_clock,
        sleep_fn=fake_sleep,
    ) as client:
        result = client.fetch(cmd_code="151211", period=2023, reporter_code=699, max_records=1)

    assert sleeps == [1.0]
    assert result.archived_files[1].status == "empty"


@respx.mock
def test_daily_call_ceiling_enforced_across_instances(tmp_path: Path) -> None:
    payload = {"count": 1, "maxRecords": 500, "offset": 0, "data": [{"id": 1}]}
    respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=payload))

    with _make_client(tmp_path, daily_limit=2) as client_one:
        client_one.fetch(cmd_code="151211", period=2023, reporter_code=699)
        client_one.fetch(cmd_code="151219", period=2023, reporter_code=699)

    with (
        _make_client(tmp_path, daily_limit=2) as client_two,
        pytest.raises(DailyCallLimitError, match="2"),
    ):
        client_two.fetch(cmd_code="3102", period=2023, reporter_code=699)


def test_daily_tracker_resets_on_new_utc_day(tmp_path: Path) -> None:
    current_day = "2026-12-25"
    tracker = DailyCallTracker(
        daily_limit=450,
        state_path=tmp_path / "calls.json",
        date_provider=lambda: current_day,
    )
    assert tracker.reserve_call() == 1
    assert tracker.remaining == 449

    current_day = "2026-12-26"
    assert tracker.count == 0
    assert tracker.reserve_call() == 1


def test_request_hash_is_deterministic_and_secret_free() -> None:
    hash_a = compute_request_hash(
        BASE_URL,
        {"period": 2023, "cmdCode": "151211", "subscription-key": "secret-a"},
    )
    hash_b = compute_request_hash(
        f"{BASE_URL}?subscription-key=secret-b",
        {"cmdCode": "151211", "period": 2023},
    )
    assert hash_a == hash_b


@respx.mock
def test_http_200_with_nonempty_error_rejected(tmp_path: Path) -> None:
    payload = {"elapsedTime": "0.1 secs", "count": 0, "data": [], "error": "Invalid cmdCode"}
    respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=payload))

    with (
        _make_client(tmp_path) as client,
        pytest.raises(ComtradeClientError, match="Invalid cmdCode"),
    ):
        client.fetch(cmd_code="151211", period=2023, reporter_code=699)

    assert not list((tmp_path / "bronze").rglob("*.json"))


@respx.mock
def test_http_200_with_empty_error_string_succeeds(tmp_path: Path) -> None:
    payload = {"elapsedTime": "0.2 secs", "count": 1, "data": [{"id": 1}], "error": ""}
    respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=payload))

    with _make_client(tmp_path) as client:
        result = client.fetch(cmd_code="151211", period=2023, reporter_code=699)

    assert len(result.records) == 1


@respx.mock
def test_connect_error_does_not_consume_daily_quota_or_session_calls(tmp_path: Path) -> None:
    respx.get(BASE_URL).mock(side_effect=httpx.ConnectError("DNS failed"))

    with (
        _make_client(tmp_path, max_retries=2) as client,
        pytest.raises(ComtradeTransientError),
    ):
        client.fetch(cmd_code="151211", period=2023, reporter_code=699)

    assert client.call_tracker.count == 0
    assert client.session_http_calls == 0
    assert len(client.call_records) == 1
    assert client.call_records[0].outcome == "failed"
    assert client.call_records[0].error == "ComtradeTransientError"
    assert client.call_records[0].retry_count == 2


@respx.mock
def test_dispatched_timeout_and_http_errors_consume_quota_and_record_failure(
    tmp_path: Path,
) -> None:
    respx.get(BASE_URL).mock(
        side_effect=[
            httpx.ReadTimeout("timed out"),
            httpx.Response(400, json={"error": "bad query"}),
        ]
    )

    with _make_client(tmp_path, max_retries=2) as client, pytest.raises(ComtradeClientError):
        client.fetch(cmd_code="151211", period=2023, reporter_code=699)

    assert client.call_tracker.count == 2
    assert client.session_http_calls == 2
    assert len(client.call_records) == 1
    assert client.call_records[0].outcome == "failed"
    assert client.call_records[0].status_code == 400
    assert client.call_records[0].retry_count == 1
    assert client.call_records[0].error == "ComtradeClientError"


def test_corrupted_daily_tracker_warns_and_resets(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    state_path = tmp_path / "daily_calls.json"
    state_path.write_text("{corrupt json", encoding="utf-8")

    with caplog.at_level(logging.WARNING, logger="tradelens"):
        tracker = DailyCallTracker(
            daily_limit=450,
            state_path=state_path,
            date_provider=lambda: "2026-12-27",
        )

    assert tracker.count == 0
    assert "Corrupted or unreadable daily call tracker" in caplog.text


def test_boolean_daily_tracker_count_rejected_with_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    state_path = tmp_path / "daily_calls.json"
    state_path.write_text('{"date": "2026-12-27", "count": true}', encoding="utf-8")

    with caplog.at_level(logging.WARNING, logger="tradelens"):
        tracker = DailyCallTracker(
            daily_limit=450,
            state_path=state_path,
            date_provider=lambda: "2026-12-27",
        )

    assert tracker.count == 0
    assert "Invalid daily call count" in caplog.text


@respx.mock
def test_pagination_rejects_mismatched_offset(tmp_path: Path) -> None:
    page_1 = {"count": 2, "maxRecords": 2, "offset": 0, "data": [{"id": 1}, {"id": 2}]}
    stale_page_2 = {"count": 2, "maxRecords": 2, "offset": 0, "data": [{"id": 1}, {"id": 2}]}
    respx.get(BASE_URL).mock(
        side_effect=[
            httpx.Response(200, json=page_1),
            httpx.Response(200, json=stale_page_2),
        ]
    )

    with (
        _make_client(tmp_path) as client,
        pytest.raises(ComtradeClientError, match="offset mismatch"),
    ):
        client.fetch(cmd_code="151211", period=2023, reporter_code=699, max_records=2)

    assert len(client.call_records) == 2
    assert client.call_records[0].outcome == "success"
    assert client.call_records[1].outcome == "failed"
    assert client.call_records[1].error == "ComtradeClientError"


@respx.mock
def test_pagination_rejects_count_mismatch(tmp_path: Path) -> None:
    payload = {"count": 5, "maxRecords": 10, "offset": 0, "data": [{"id": 1}]}
    respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=payload))

    with (
        _make_client(tmp_path) as client,
        pytest.raises(ComtradeClientError, match="count mismatch"),
    ):
        client.fetch(cmd_code="151211", period=2023, reporter_code=699, max_records=10)


@respx.mock
def test_pagination_rejects_premature_empty_page_before_total_records(tmp_path: Path) -> None:
    payload = {"validation": {"totalRecords": 10}, "count": 0, "offset": 0, "data": []}
    respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=payload))

    with (
        _make_client(tmp_path) as client,
        pytest.raises(ComtradeClientError, match="before totalRecords"),
    ):
        client.fetch(cmd_code="151211", period=2023, reporter_code=699)


@respx.mock
def test_pagination_probes_past_unadvertised_500_cap(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    page_1 = {"count": 500, "data": [{"id": i} for i in range(500)]}
    page_2 = {"count": 1, "data": [{"id": 500}]}
    route = respx.get(BASE_URL).mock(
        side_effect=[
            httpx.Response(200, json=page_1),
            httpx.Response(200, json=page_2),
        ]
    )

    with caplog.at_level(logging.WARNING, logger="tradelens"), _make_client(tmp_path) as client:
        result = client.fetch(cmd_code="151211", period=2023, reporter_code=699, max_records=1000)

    assert route.call_count == 2
    assert [call.request.url.params["offset"] for call in route.calls] == ["0", "500"]
    assert len(result.records) == 501
    assert "without maxRecords metadata" in caplog.text


def test_single_year_period_enforced(tmp_path: Path) -> None:
    with _make_client(tmp_path) as client, pytest.raises(ValueError, match="single 4-digit year"):
        client.fetch(cmd_code="151211", period="2015,2016", reporter_code=699)


def test_rejects_all_reporter_or_partner_and_invalid_flow(tmp_path: Path) -> None:
    with _make_client(tmp_path) as client:
        with pytest.raises(ValueError, match="reporterCode='all'"):
            client.fetch(cmd_code="151211", period=2023, reporter_code="all")
        with pytest.raises(ValueError, match="partnerCode='all'"):
            client.fetch(cmd_code="151211", period=2023, partner_code="ALL")
        with pytest.raises(ValueError, match="flow_code"):
            client.fetch(cmd_code="151211", period=2023, flow_code="INVALID")


@respx.mock
def test_exponential_backoff_and_enriched_sidecar_metadata(tmp_path: Path) -> None:
    sleeps: list[float] = []
    payload = {
        "validation": {"totalRecords": 1},
        "count": 1,
        "maxRecords": 500,
        "offset": 0,
        "data": [
            {
                "period": 2023,
                "reporterCode": 699,
                "classificationCode": "H6",
                "isReported": False,
                "isAggregate": True,
                "legacyEstimationFlag": 0,
                "primaryValue": 123.45,
            }
        ],
    }
    respx.get(BASE_URL).mock(
        side_effect=[
            httpx.Response(500, text="err1"),
            httpx.Response(503, text="err2"),
            httpx.Response(200, json=payload),
        ]
    )

    with _make_client(tmp_path, max_retries=3, sleep_fn=sleeps.append) as client:
        result = client.fetch(
            cmd_code="151211",
            period=2023,
            reporter_code=699,
            ingestion_run_id="run-xyz-001",
        )

    assert len(sleeps) == 2
    assert sleeps[1] >= sleeps[0] >= 1.0
    assert result.api_total_count == 1
    meta = json.loads(result.archived_files[0].meta_path.read_text(encoding="utf-8"))
    assert meta["provider"] == "comtrade"
    assert meta["ingestion_run_id"] == "run-xyz-001"
    assert meta["api_total_count"] == 1
    assert meta["classification_summary"]["classification_codes"] == {"H6": 1}
    assert meta["pagination"]["complete"] is True
