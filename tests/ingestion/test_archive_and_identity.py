"""Tests for canonical request hashing, atomic archival, and cache validation."""

import json
from pathlib import Path

import pytest

from tradelens.ingestion.archive import (
    archive_response,
    atomic_write_bytes,
    compute_request_hash,
    validate_archived_response,
)

COMTRADE_URL = "https://comtradeapi.un.org/data/v1/get/C/A/HS"


def test_request_hash_parameter_order_and_secret_exclusion() -> None:
    h1 = compute_request_hash(
        COMTRADE_URL,
        {
            "period": 2023,
            "cmdCode": "151211",
            "flowCode": "X",
            "includeDesc": True,
            "api_key": "secret-1",
            "token": "tok-1",
        },
    )
    h2 = compute_request_hash(
        f"{COMTRADE_URL}?subscription-key=abc123",
        {
            "includeDesc": "true",
            "flowCode": "X",
            "cmdCode": "151211",
            "period": "2023",
            "reporterCode": None,
        },
    )
    h3 = compute_request_hash(
        COMTRADE_URL,
        {"period": "2022", "cmdCode": "151211", "flowCode": "X", "includeDesc": True},
    )

    assert h1 == h2
    assert h1 != h3


def test_validate_archived_response_handles_complete_empty_partial_and_corrupt(
    tmp_path: Path,
) -> None:
    bronze_root = tmp_path / "bronze" / "comtrade"
    params_ok = {"cmdCode": "151211", "flowCode": "X", "period": "2023"}
    arch = archive_response(
        bronze_root=bronze_root,
        endpoint_url=COMTRADE_URL,
        params=params_ok,
        raw_bytes=b'{"data": [{"id": 1}]}',
        http_status=200,
        record_count=1,
        retry_count=0,
        elapsed_ms=10.0,
        page_index=0,
        truncated=False,
    )
    assert (
        validate_archived_response(
            bronze_root=bronze_root, endpoint_url=COMTRADE_URL, params=params_ok
        )
        == arch
    )

    # Empty response is also a valid skipped cache hit
    params_empty = {"cmdCode": "151219", "flowCode": "X", "period": "2023"}
    empty_arch = archive_response(
        bronze_root=bronze_root,
        endpoint_url=COMTRADE_URL,
        params=params_empty,
        raw_bytes=b'{"data": []}',
        http_status=200,
        record_count=0,
        retry_count=0,
        elapsed_ms=5.0,
        page_index=0,
        truncated=False,
    )
    hit_empty = validate_archived_response(
        bronze_root=bronze_root, endpoint_url=COMTRADE_URL, params=params_empty
    )
    assert hit_empty is not None and hit_empty.status == "empty"
    assert hit_empty.response_checksum == empty_arch.response_checksum

    # Partial response must never be considered complete
    params_partial = {"cmdCode": "2709", "flowCode": "X", "period": "2023"}
    archive_response(
        bronze_root=bronze_root,
        endpoint_url=COMTRADE_URL,
        params=params_partial,
        raw_bytes=b'{"data": [{"id": 1}]}',
        http_status=200,
        record_count=1,
        retry_count=0,
        elapsed_ms=5.0,
        page_index=0,
        truncated=True,
    )
    assert (
        validate_archived_response(
            bronze_root=bronze_root, endpoint_url=COMTRADE_URL, params=params_partial
        )
        is None
    )

    # Checksum mismatch invalidates cache hit
    arch.raw_path.write_bytes(b'{"data": [{"id": 999}]}')
    assert (
        validate_archived_response(
            bronze_root=bronze_root, endpoint_url=COMTRADE_URL, params=params_ok
        )
        is None
    )

    # Corrupt metadata returns None safely
    arch.meta_path.write_text("{corrupt", encoding="utf-8")
    assert (
        validate_archived_response(
            bronze_root=bronze_root, endpoint_url=COMTRADE_URL, params=params_ok
        )
        is None
    )

    # Phase 1 minimal 13-key sidecar remains valid
    legacy_params = {"cmdCode": "3102", "flowCode": "M", "period": "2021"}
    legacy_hash = compute_request_hash(COMTRADE_URL, legacy_params)
    legacy_dir = bronze_root / "imports" / "year=2021"
    legacy_dir.mkdir(parents=True, exist_ok=True)
    raw = b'{"data": [{"id": 2}]}'
    import hashlib

    (legacy_dir / f"{legacy_hash}.json").write_bytes(raw)
    (legacy_dir / f"{legacy_hash}.meta.json").write_text(
        json.dumps(
            {
                "client_version": "0.1.0",
                "http_status": 200,
                "record_count": 1,
                "request_hash": legacy_hash,
                "request_params": legacy_params,
                "request_url": COMTRADE_URL,
                "response_checksum": hashlib.sha256(raw).hexdigest(),
                "status": "complete",
                "truncated": False,
            }
        ),
        encoding="utf-8",
    )
    assert (
        validate_archived_response(
            bronze_root=bronze_root, endpoint_url=COMTRADE_URL, params=legacy_params
        )
        is not None
    )


def test_atomic_write_cleans_up_temp_files_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "bronze" / "data.json"

    def fail_replace(_src: Path, _dst: Path) -> None:
        raise OSError("disk full")

    monkeypatch.setattr("os.replace", fail_replace)
    with pytest.raises(OSError, match="disk full"):
        atomic_write_bytes(target, b"hello")

    assert not target.exists()
    assert not list((tmp_path / "bronze").glob("*.tmp"))
