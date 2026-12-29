"""Mocked unit tests for WorldBankClient, retries, pagination, and archival."""

import hashlib
import json
from pathlib import Path

import httpx
import pytest
import respx

from tradelens.common.exceptions import WorldBankClientError, WorldBankTransientError
from tradelens.ingestion.world_bank_client import (
    WorldBankClient,
    build_world_bank_endpoint,
    build_world_bank_query_params,
)

BASE_URL = "https://api.worldbank.org/v2"


def _make_wb_client(
    tmp_path: Path,
    *,
    rate_limit_seconds: float = 0.0,
    max_retries: int = 2,
    clock=None,
    sleep_fn=None,
) -> WorldBankClient:
    return WorldBankClient(
        base_url=BASE_URL,
        rate_limit_seconds=rate_limit_seconds,
        max_retries=max_retries,
        bronze_root=tmp_path / "bronze" / "world_bank",
        clock=clock or (lambda: 0.0),
        sleep_fn=sleep_fn or (lambda _s: None),
    )


def test_world_bank_parameter_and_endpoint_validation() -> None:
    url = build_world_bank_endpoint(BASE_URL, ["ind", "chn", "IND"], "NY.GDP.MKTP.CD")
    assert url == f"{BASE_URL}/country/IND;CHN/indicator/NY.GDP.MKTP.CD"

    params = build_world_bank_query_params(date_range="2015:2023", per_page=1000, page=1)
    assert params == {"date": "2015:2023", "format": "json", "page": "1", "per_page": "1000"}

    with pytest.raises(ValueError, match="Invalid World Bank ISO3"):
        build_world_bank_endpoint(BASE_URL, ["S19"], "NY.GDP.MKTP.CD")
    with pytest.raises(ValueError, match="Invalid World Bank indicator"):
        build_world_bank_endpoint(BASE_URL, ["IND"], "bad indicator!")
    with pytest.raises(ValueError, match="start year exceeds end year"):
        build_world_bank_query_params(date_range="2023:2015")


@respx.mock
def test_world_bank_pagination_and_archive(tmp_path: Path) -> None:
    endpoint = f"{BASE_URL}/country/IND;CHN/indicator/NY.GDP.MKTP.CD"
    p1 = [{"page": 1, "pages": 2, "per_page": 1, "total": 2}, [{"countryiso3code": "IND"}]]
    p2 = [{"page": 2, "pages": 2, "per_page": 1, "total": 2}, [{"countryiso3code": "CHN"}]]
    route = respx.get(endpoint).mock(
        side_effect=[httpx.Response(200, json=p1), httpx.Response(200, json=p2)]
    )

    with _make_wb_client(tmp_path) as client:
        result = client.fetch_indicator(
            countries=["IND", "CHN"],
            indicator="NY.GDP.MKTP.CD",
            date_range="2015:2023",
            per_page=1,
            ingestion_run_id="wb-run-1",
        )

    assert route.call_count == 2
    assert result.pages_fetched == 2
    assert result.truncated is False
    assert result.api_total_count == 2
    assert [r["countryiso3code"] for r in result.records] == ["IND", "CHN"]

    meta = json.loads(result.archived_files[0].meta_path.read_text(encoding="utf-8"))
    assert meta["provider"] == "world_bank"
    assert meta["status"] == "complete"
    assert meta["ingestion_run_id"] == "wb-run-1"
    assert (
        meta["response_checksum"]
        == hashlib.sha256(result.archived_files[0].raw_path.read_bytes()).hexdigest()
    )


@respx.mock
def test_world_bank_empty_response_distinct_from_error(tmp_path: Path) -> None:
    endpoint = f"{BASE_URL}/country/IND/indicator/SP.POP.TOTL"
    empty_payload = [{"page": 1, "pages": 0, "per_page": 1000, "total": 0}, None]
    respx.get(endpoint).mock(return_value=httpx.Response(200, json=empty_payload))

    with _make_wb_client(tmp_path) as client:
        result = client.fetch_indicator(countries=["IND"], indicator="SP.POP.TOTL")

    assert result.records == []
    assert result.archived_files[0].status == "empty"


@respx.mock
def test_world_bank_retries_rate_limit_and_5xx_then_succeeds(tmp_path: Path) -> None:
    sleeps: list[float] = []
    now = 10.0

    def clock() -> float:
        return now

    def sleep_fn(secs: float) -> None:
        nonlocal now
        sleeps.append(secs)
        now += secs

    endpoint = f"{BASE_URL}/country/IND/indicator/SP.POP.TOTL"
    ok_payload = [{"page": 1, "pages": 1, "per_page": 1000, "total": 1}, [{"value": 10}]]
    route = respx.get(endpoint).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "2"}),
            httpx.ReadTimeout("timeout"),
            httpx.Response(503, text="busy"),
            httpx.Response(200, json=ok_payload),
        ]
    )

    with _make_wb_client(
        tmp_path, rate_limit_seconds=0.5, max_retries=3, clock=clock, sleep_fn=sleep_fn
    ) as client:
        result = client.fetch_indicator(countries=["IND"], indicator="SP.POP.TOTL")

    assert route.call_count == 4
    assert result.call_records[0].retry_count == 3
    assert sleeps[0] >= 2.0


@respx.mock
def test_world_bank_rejects_client_errors_and_api_error_envelope(tmp_path: Path) -> None:
    endpoint = f"{BASE_URL}/country/IND/indicator/BAD.IND"
    err_payload = [{"message": [{"id": "120", "value": "Invalid indicator"}]}]
    route = respx.get(endpoint).mock(
        side_effect=[
            httpx.Response(200, json=err_payload),
            httpx.Response(404, text="not found"),
        ]
    )

    with (
        _make_wb_client(tmp_path, max_retries=3) as client,
        pytest.raises(WorldBankClientError, match="API error payload"),
    ):
        client.fetch_indicator(countries=["IND"], indicator="BAD.IND")
    assert route.call_count == 1

    with _make_wb_client(tmp_path, max_retries=3) as client, pytest.raises(WorldBankClientError):
        client.fetch_indicator(countries=["IND"], indicator="BAD.IND")
    assert route.call_count == 2


@respx.mock
def test_world_bank_retry_exhaustion_and_pagination_mismatch(tmp_path: Path) -> None:
    endpoint = f"{BASE_URL}/country/IND/indicator/SP.POP.TOTL"
    respx.get(endpoint).mock(return_value=httpx.Response(502, text="bad gw"))

    with (
        _make_wb_client(tmp_path, max_retries=1) as client,
        pytest.raises(WorldBankTransientError),
    ):
        client.fetch_indicator(countries=["IND"], indicator="SP.POP.TOTL")

    bad_page = [{"page": 9, "pages": 2, "per_page": 1, "total": 2}, [{"x": 1}]]
    respx.get(endpoint).mock(return_value=httpx.Response(200, json=bad_page))
    with (
        _make_wb_client(tmp_path) as client,
        pytest.raises(WorldBankClientError, match="pagination mismatch"),
    ):
        client.fetch_indicator(countries=["IND"], indicator="SP.POP.TOTL")


@respx.mock
def test_world_bank_preserves_null_observation_values(tmp_path: Path) -> None:
    endpoint = f"{BASE_URL}/country/IND/indicator/NY.GDP.MKTP.CD"
    payload = [
        {"page": 1, "pages": 1, "per_page": 1000, "total": 2},
        [
            {"countryiso3code": "IND", "date": "2023", "value": None},
            {"countryiso3code": "IND", "date": "2022", "value": 3257326738089.27},
        ],
    ]
    respx.get(endpoint).mock(return_value=httpx.Response(200, json=payload))

    with _make_wb_client(tmp_path) as client:
        result = client.fetch_indicator(
            countries=["IND"],
            indicator="NY.GDP.MKTP.CD",
            date_range="2022:2023",
        )

    assert len(result.records) == 2
    assert result.records[0]["value"] is None
    archived_payload = json.loads(result.archived_files[0].raw_path.read_text(encoding="utf-8"))
    assert archived_payload[1][0]["value"] is None
