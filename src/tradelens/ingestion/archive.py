"""Secret-free request hashing and atomic raw JSON archival for Phase 1 feasibility."""

import hashlib
import json
import os
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tradelens import __version__

SENSITIVE_PARAM_KEYS = frozenset(
    {
        "subscription-key",
        "ocp-apim-subscription-key",
        "api_key",
        "apikey",
        "comtrade_api_key",
    }
)

_FLOW_DIR_MAP = {
    "m": "imports",
    "x": "exports",
}


@dataclass(frozen=True, slots=True)
class ArchivedResponse:
    """Paths and metadata recorded for an archived raw Comtrade response."""

    request_hash: str
    raw_path: Path
    meta_path: Path
    response_checksum: str
    status: str
    record_count: int
    truncated: bool = False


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
            cleaned[key] = str(val)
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
) -> ArchivedResponse:
    """Persist verbatim raw JSON bytes and a secret-free .meta.json sidecar atomically."""
    clean_params = sanitize_params(params)
    clean_url = strip_url_query(endpoint_url)
    request_hash = compute_request_hash(clean_url, clean_params)

    flow_raw = clean_params.get("flowCode", "all").lower()
    flow_dir = _FLOW_DIR_MAP.get(flow_raw, flow_raw or "all")
    year_val = clean_params.get("period", "unknown") or "unknown"

    target_dir = bronze_root / flow_dir / f"year={year_val}"
    raw_path = target_dir / f"{request_hash}.json"
    meta_path = target_dir / f"{request_hash}.meta.json"

    checksum = hashlib.sha256(raw_bytes).hexdigest()
    if truncated:
        status = "partial"
    elif record_count > 0:
        status = "complete"
    else:
        status = "empty"
    ts = (timestamp_utc or datetime.now(UTC)).isoformat()

    metadata = {
        "client_version": __version__,
        "elapsed_ms": round(elapsed_ms, 2),
        "http_status": http_status,
        "ingestion_timestamp": ts,
        "page_index": page_index,
        "record_count": record_count,
        "request_hash": request_hash,
        "request_params": clean_params,
        "request_url": clean_url,
        "response_checksum": checksum,
        "retry_count": retry_count,
        "status": status,
        "truncated": truncated,
    }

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
    )
