"""Secret-free request hashing, cache validation, and atomic raw JSON archival."""

import hashlib
import json
import logging
import os
import tempfile
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tradelens import __version__

logger = logging.getLogger("tradelens.ingestion.archive")

SENSITIVE_PARAM_KEYS = frozenset(
    {
        "subscription-key",
        "ocp-apim-subscription-key",
        "api_key",
        "apikey",
        "comtrade_api_key",
        "password",
        "secret",
        "token",
    }
)

_FLOW_DIR_MAP = {
    "m": "imports",
    "x": "exports",
}


@dataclass(frozen=True, slots=True)
class ArchivedResponse:
    """Paths and metadata recorded for an archived raw API response."""

    request_hash: str
    raw_path: Path
    meta_path: Path
    response_checksum: str
    status: str
    record_count: int
    truncated: bool = False
    api_total_count: int | None = None
    http_status: int | None = None


def sanitize_params(params: Mapping[str, Any]) -> dict[str, str]:
    """Normalize query parameters into a sorted dict with sensitive keys removed."""
    cleaned: dict[str, str] = {}
    for key in sorted(params):
        if key.lower() in SENSITIVE_PARAM_KEYS:
            continue
        val = params[key]
        if val is None:
            continue
        if isinstance(val, bool):
            cleaned[key] = "true" if val else "false"
        else:
            cleaned[key] = str(val).strip() if isinstance(val, str) else str(val)
    return cleaned


def strip_url_query(url: str) -> str:
    """Return the URL without query parameters so no secrets can leak."""
    return url.split("?", 1)[0]


def compute_request_hash(endpoint_url: str, params: Mapping[str, Any]) -> str:
    """Compute a deterministic SHA-256 hash of the canonical endpoint and parameters."""
    canonical = {
        "url": strip_url_query(endpoint_url),
        "params": sanitize_params(params),
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def compute_config_hash(config_data: Any) -> str:
    """Compute a deterministic SHA-256 hash for serialized configuration objects."""
    encoded = json.dumps(config_data, sort_keys=True, separators=(",", ":"), default=str).encode(
        "utf-8"
    )
    return hashlib.sha256(encoded).hexdigest()


def summarize_comtrade_records(records: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Extract classification and reporting-flag counts without altering raw records."""
    cls_counts = Counter(str(r.get("classificationCode") or "UNKNOWN") for r in records)
    reported_counts = Counter(str(r.get("isReported")) for r in records)
    aggregate_counts = Counter(str(r.get("isAggregate")) for r in records)
    legacy_est_counts = Counter(str(r.get("legacyEstimationFlag")) for r in records)
    return {
        "classification_codes": dict(sorted(cls_counts.items())),
        "is_reported_counts": dict(sorted(reported_counts.items())),
        "is_aggregate_counts": dict(sorted(aggregate_counts.items())),
        "legacy_estimation_flag_counts": dict(sorted(legacy_est_counts.items())),
    }


def resolve_archive_paths(
    *,
    bronze_root: Path,
    endpoint_url: str,
    params: Mapping[str, Any],
    provider: str = "comtrade",
    period_label: str | None = None,
) -> tuple[str, Path, Path]:
    """Resolve canonical request hash and (raw_path, meta_path) inside Bronze."""
    clean_params = sanitize_params(params)
    clean_url = strip_url_query(endpoint_url)
    request_hash = compute_request_hash(clean_url, clean_params)

    if provider == "world_bank":
        period_dir = period_label or clean_params.get("date", "all") or "all"
        target_dir = bronze_root / "indicators" / f"date={period_dir}"
    else:
        flow_raw = clean_params.get("flowCode", "all").lower()
        flow_dir = _FLOW_DIR_MAP.get(flow_raw, flow_raw or "all")
        year_val = period_label or clean_params.get("period", "unknown") or "unknown"
        target_dir = bronze_root / flow_dir / f"year={year_val}"

    return (
        request_hash,
        target_dir / f"{request_hash}.json",
        target_dir / f"{request_hash}.meta.json",
    )


def atomic_write_bytes(target: Path, data: bytes) -> None:
    """Atomically write bytes to target using a temp file in the same directory."""
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=target.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def atomic_write_json(target: Path, payload: Any) -> None:
    """Atomically write formatted JSON to target."""
    encoded = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
    atomic_write_bytes(target, encoded)


def archive_response(
    *,
    bronze_root: Path,
    endpoint_url: str,
    params: Mapping[str, Any],
    raw_bytes: bytes,
    http_status: int,
    record_count: int,
    retry_count: int,
    elapsed_ms: float,
    page_index: int,
    truncated: bool = False,
    timestamp_utc: datetime | None = None,
    provider: str = "comtrade",
    ingestion_run_id: str | None = None,
    response_timestamp: str | None = None,
    api_total_count: int | None = None,
    pagination: Mapping[str, Any] | None = None,
    classification_summary: Mapping[str, Any] | None = None,
    period_label: str | None = None,
) -> ArchivedResponse:
    """Persist verbatim raw JSON bytes and a secret-free .meta.json sidecar atomically."""
    clean_params = sanitize_params(params)
    clean_url = strip_url_query(endpoint_url)
    request_hash, raw_path, meta_path = resolve_archive_paths(
        bronze_root=bronze_root,
        endpoint_url=clean_url,
        params=clean_params,
        provider=provider,
        period_label=period_label,
    )

    checksum = hashlib.sha256(raw_bytes).hexdigest()
    if truncated:
        status = "partial"
    elif record_count > 0:
        status = "complete"
    else:
        status = "empty"
    ts = (timestamp_utc or datetime.now(UTC)).isoformat()

    metadata: dict[str, Any] = {
        "api_total_count": api_total_count,
        "client_version": __version__,
        "elapsed_ms": round(elapsed_ms, 2),
        "endpoint": clean_url,
        "http_status": http_status,
        "ingestion_run_id": ingestion_run_id,
        "ingestion_timestamp": ts,
        "page_index": page_index,
        "provider": provider,
        "record_count": record_count,
        "request_hash": request_hash,
        "request_params": clean_params,
        "request_url": clean_url,
        "response_checksum": checksum,
        "response_timestamp": response_timestamp,
        "retry_count": retry_count,
        "status": status,
        "truncated": truncated,
    }
    if pagination is not None:
        metadata["pagination"] = dict(pagination)
    if classification_summary is not None:
        metadata["classification_summary"] = dict(classification_summary)

    # Write payload first, then sidecar metadata so a crash before metadata write
    # is never treated as a completed archive.
    atomic_write_bytes(raw_path, raw_bytes)
    atomic_write_json(meta_path, metadata)

    return ArchivedResponse(
        request_hash=request_hash,
        raw_path=raw_path,
        meta_path=meta_path,
        response_checksum=checksum,
        status=status,
        record_count=record_count,
        truncated=truncated,
        api_total_count=api_total_count,
        http_status=http_status,
    )


def validate_archived_response(
    *,
    bronze_root: Path,
    endpoint_url: str,
    params: Mapping[str, Any],
    provider: str = "comtrade",
    period_label: str | None = None,
) -> ArchivedResponse | None:
    """Validate an existing archive's status, params, and SHA-256 checksum.

    Returns ArchivedResponse only when status is 'complete' or 'empty',
    truncated is False, canonical endpoint/params match, and raw bytes match
    the recorded checksum. Returns None for missing, partial, or corrupt archives.
    """
    clean_params = sanitize_params(params)
    clean_url = strip_url_query(endpoint_url)
    request_hash, raw_path, meta_path = resolve_archive_paths(
        bronze_root=bronze_root,
        endpoint_url=clean_url,
        params=clean_params,
        provider=provider,
        period_label=period_label,
    )

    if not raw_path.is_file() or not meta_path.is_file():
        return None

    try:
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Corrupt or unreadable metadata sidecar %s (%s).", meta_path, exc)
        return None

    if not isinstance(meta, dict):
        return None
    if meta.get("status") not in ("complete", "empty"):
        return None
    if meta.get("truncated") is not False:
        return None
    if meta.get("request_url") != clean_url or meta.get("request_params") != clean_params:
        return None

    expected_checksum = meta.get("response_checksum")
    if not isinstance(expected_checksum, str) or not expected_checksum:
        return None

    try:
        raw_bytes = raw_path.read_bytes()
    except OSError:
        return None

    actual_checksum = hashlib.sha256(raw_bytes).hexdigest()
    if actual_checksum != expected_checksum:
        logger.warning(
            "Checksum mismatch for archive %s (expected=%s, actual=%s).",
            raw_path,
            expected_checksum[:12],
            actual_checksum[:12],
        )
        return None

    record_count = meta.get("record_count")
    if not isinstance(record_count, int) or isinstance(record_count, bool) or record_count < 0:
        return None

    return ArchivedResponse(
        request_hash=request_hash,
        raw_path=raw_path,
        meta_path=meta_path,
        response_checksum=actual_checksum,
        status=str(meta["status"]),
        record_count=record_count,
        truncated=False,
        api_total_count=meta.get("api_total_count"),
        http_status=meta.get("http_status"),
    )
