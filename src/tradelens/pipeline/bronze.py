"""Stage 3.1 Bronze archive validation and structured Parquet extraction."""

import hashlib
import json
import logging
import os
import shutil
import tempfile
from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pandera.errors import SchemaError

from tradelens.common.exceptions import BronzeProcessingError
from tradelens.common.settings import Settings
from tradelens.ingestion.archive import atomic_write_json, compute_config_hash
from tradelens.ingestion.config import LoadedIngestionContext, load_ingestion_context
from tradelens.ingestion.runner import PlannedRequest, plan_ingestion
from tradelens.pipeline.schemas import BRONZE_COMTRADE_SCHEMA, BRONZE_WORLD_BANK_SCHEMA

logger = logging.getLogger("tradelens.pipeline.bronze")

BRONZE_PROCESSING_VERSION = "0.3.0"

_COMTRADE_FLOW_LABEL = {
    "M": "imports",
    "X": "exports",
    "RM": "reimports",
    "RX": "reexports",
}

_COMTRADE_COLUMNS = [
    "reporterCode",
    "reporterISO",
    "reporterDesc",
    "partnerCode",
    "partnerISO",
    "partnerDesc",
    "partner2Code",
    "partner2ISO",
    "partner2Desc",
    "customsCode",
    "customsDesc",
    "motCode",
    "motDesc",
    "typeCode",
    "freqCode",
    "flowCode",
    "flowDesc",
    "flow",
    "period",
    "year",
    "refPeriodId",
    "refYear",
    "refMonth",
    "classificationCode",
    "classificationSearchCode",
    "isOriginalClassification",
    "cmdCode",
    "cmdDesc",
    "aggrLevel",
    "isLeaf",
    "primaryValue",
    "cifvalue",
    "fobvalue",
    "netWgt",
    "grossWgt",
    "qty",
    "altQty",
    "qtyUnitCode",
    "qtyUnitAbbr",
    "altQtyUnitCode",
    "altQtyUnitAbbr",
    "mosCode",
    "isReported",
    "isAggregate",
    "legacyEstimationFlag",
    "isQtyEstimated",
    "isNetWgtEstimated",
    "isGrossWgtEstimated",
    "isAltQtyEstimated",
    "source_request_hash",
    "source_request_type",
    "source_run_id",
    "source_ingestion_timestamp",
    "source_checksum",
    "source_raw_path",
]

_COMTRADE_ARROW_SCHEMA = pa.schema(
    [
        pa.field("reporterCode", pa.int64(), nullable=False),
        pa.field("reporterISO", pa.string(), nullable=False),
        pa.field("reporterDesc", pa.string(), nullable=False),
        pa.field("partnerCode", pa.int64(), nullable=False),
        pa.field("partnerISO", pa.string(), nullable=False),
        pa.field("partnerDesc", pa.string(), nullable=False),
        pa.field("partner2Code", pa.int64(), nullable=False),
        pa.field("partner2ISO", pa.string(), nullable=True),
        pa.field("partner2Desc", pa.string(), nullable=True),
        pa.field("customsCode", pa.string(), nullable=False),
        pa.field("customsDesc", pa.string(), nullable=True),
        pa.field("motCode", pa.int64(), nullable=False),
        pa.field("motDesc", pa.string(), nullable=True),
        pa.field("typeCode", pa.string(), nullable=True),
        pa.field("freqCode", pa.string(), nullable=True),
        pa.field("flowCode", pa.string(), nullable=False),
        pa.field("flowDesc", pa.string(), nullable=True),
        pa.field("flow", pa.string(), nullable=False),
        pa.field("period", pa.string(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("refPeriodId", pa.int64(), nullable=True),
        pa.field("refYear", pa.int32(), nullable=False),
        pa.field("refMonth", pa.int32(), nullable=True),
        pa.field("classificationCode", pa.string(), nullable=False),
        pa.field("classificationSearchCode", pa.string(), nullable=True),
        pa.field("isOriginalClassification", pa.bool_(), nullable=True),
        pa.field("cmdCode", pa.string(), nullable=False),
        pa.field("cmdDesc", pa.string(), nullable=False),
        pa.field("aggrLevel", pa.int32(), nullable=False),
        pa.field("isLeaf", pa.bool_(), nullable=True),
        pa.field("primaryValue", pa.float64(), nullable=True),
        pa.field("cifvalue", pa.float64(), nullable=True),
        pa.field("fobvalue", pa.float64(), nullable=True),
        pa.field("netWgt", pa.float64(), nullable=True),
        pa.field("grossWgt", pa.float64(), nullable=True),
        pa.field("qty", pa.float64(), nullable=True),
        pa.field("altQty", pa.float64(), nullable=True),
        pa.field("qtyUnitCode", pa.int32(), nullable=False),
        pa.field("qtyUnitAbbr", pa.string(), nullable=False),
        pa.field("altQtyUnitCode", pa.int32(), nullable=True),
        pa.field("altQtyUnitAbbr", pa.string(), nullable=True),
        pa.field("mosCode", pa.string(), nullable=True),
        pa.field("isReported", pa.bool_(), nullable=False),
        pa.field("isAggregate", pa.bool_(), nullable=False),
        pa.field("legacyEstimationFlag", pa.int32(), nullable=False),
        pa.field("isQtyEstimated", pa.bool_(), nullable=False),
        pa.field("isNetWgtEstimated", pa.bool_(), nullable=False),
        pa.field("isGrossWgtEstimated", pa.bool_(), nullable=True),
        pa.field("isAltQtyEstimated", pa.bool_(), nullable=True),
        pa.field("source_request_hash", pa.string(), nullable=False),
        pa.field("source_request_type", pa.string(), nullable=False),
        pa.field("source_run_id", pa.string(), nullable=False),
        pa.field("source_ingestion_timestamp", pa.string(), nullable=False),
        pa.field("source_checksum", pa.string(), nullable=False),
        pa.field("source_raw_path", pa.string(), nullable=False),
    ]
)

_WORLD_BANK_ARROW_SCHEMA = pa.schema(
    [
        pa.field("country_iso3", pa.string(), nullable=False),
        pa.field("country_id", pa.string(), nullable=False),
        pa.field("country_name", pa.string(), nullable=False),
        pa.field("indicator_id", pa.string(), nullable=False),
        pa.field("indicator_name", pa.string(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("value", pa.float64(), nullable=True),
        pa.field("unit", pa.string(), nullable=False),
        pa.field("obs_status", pa.string(), nullable=False),
        pa.field("decimal", pa.int32(), nullable=True),
        pa.field("source_request_hash", pa.string(), nullable=False),
        pa.field("source_run_id", pa.string(), nullable=False),
        pa.field("source_ingestion_timestamp", pa.string(), nullable=False),
        pa.field("source_checksum", pa.string(), nullable=False),
        pa.field("source_raw_path", pa.string(), nullable=False),
    ]
)


@dataclass(slots=True)
class BronzeManifest:
    """Machine-readable audit manifest for Bronze archive inspection and Parquet extraction."""

    processing_version: str
    generated_utc: str
    config_hash: str
    configured_archive_count: int
    configured_valid_count: int
    configured_comtrade_archives: int
    configured_world_bank_archives: int
    total_bronze_meta_files: int
    out_of_scope_archives: list[dict[str, Any]] = field(default_factory=list)
    archive_errors: list[dict[str, str]] = field(default_factory=list)
    comtrade_record_count: int = 0
    world_bank_record_count: int = 0
    comtrade_partitions_written: int = 0
    comtrade_parquet_dir: str = ""
    world_bank_parquet_path: str = ""
    manifest_path: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _replace_directory_atomically(staging_dir: Path, target_dir: Path) -> None:
    """Replace target_dir with staging_dir without leaving mixed old/new partitions."""
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    backup_dir: Path | None = None
    if target_dir.exists():
        backup_dir = target_dir.parent / f".{target_dir.name}.bak.{os.getpid()}"
        if backup_dir.exists():
            shutil.rmtree(backup_dir)
        os.replace(target_dir, backup_dir)
    try:
        os.replace(staging_dir, target_dir)
    except Exception:
        if backup_dir is not None and backup_dir.exists() and not target_dir.exists():
            os.replace(backup_dir, target_dir)
        raise
    else:
        if backup_dir is not None and backup_dir.exists():
            shutil.rmtree(backup_dir, ignore_errors=True)


def _audit_extra_bronze_files(
    bronze_root: Path,
    planned_meta_paths: set[Path],
) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    """Inventory non-configured Bronze files and catch orphan JSON or corrupt sidecars."""
    out_of_scope: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []
    if not bronze_root.exists():
        return out_of_scope, errors

    all_meta = sorted(bronze_root.rglob("*.meta.json"))
    all_raw = {
        p.resolve()
        for p in bronze_root.rglob("*.json")
        if not p.name.endswith(".meta.json") and "parquet" not in p.parts
    }
    paired_raw: set[Path] = set()

    for meta_path in all_meta:
        if "parquet" in meta_path.parts:
            continue
        raw_path = meta_path.with_name(meta_path.name.removesuffix(".meta.json") + ".json")
        if raw_path.exists():
            paired_raw.add(raw_path.resolve())
        resolved_meta = meta_path.resolve()
        if resolved_meta in planned_meta_paths:
            continue
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            errors.append({"path": str(meta_path), "error": f"unreadable_meta_json: {exc}"})
            continue
        out_of_scope.append(
            {
                "meta_path": str(meta_path),
                "provider": meta.get("provider") or "comtrade",
                "status": meta.get("status"),
                "record_count": meta.get("record_count"),
                "request_hash": meta.get("request_hash"),
            }
        )

    for orphan_raw in sorted(all_raw - paired_raw):
        errors.append({"path": str(orphan_raw), "error": "missing_meta_sidecar"})

    return out_of_scope, errors


def _validate_and_load_archive(
    req: PlannedRequest,
    *,
    errors: list[dict[str, str]],
) -> tuple[dict[str, Any], Any] | None:
    """Validate checksum, status, and parse raw JSON without modifying Bronze files."""
    if req.existing_archive is None:
        errors.append(
            {
                "request_hash": req.request_hash,
                "request_key": req.request_key,
                "error": f"missing_or_invalid_archive (initial_status={req.initial_status})",
            }
        )
        return None

    raw_path = req.existing_archive.raw_path
    meta_path = req.existing_archive.meta_path
    try:
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        raw_bytes = raw_path.read_bytes()
    except OSError as exc:
        errors.append({"request_hash": req.request_hash, "error": f"io_error: {exc}"})
        return None
    except json.JSONDecodeError as exc:
        errors.append({"request_hash": req.request_hash, "error": f"corrupt_meta_json: {exc}"})
        return None

    actual_checksum = hashlib.sha256(raw_bytes).hexdigest()
    if actual_checksum != meta.get("response_checksum"):
        errors.append(
            {
                "request_hash": req.request_hash,
                "error": "checksum_mismatch",
            }
        )
        return None

    try:
        payload = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        errors.append({"request_hash": req.request_hash, "error": f"corrupt_raw_json: {exc}"})
        return None

    return meta, payload


def _extract_comtrade_rows(
    req: PlannedRequest,
    meta: dict[str, Any],
    payload: Any,
    *,
    errors: list[dict[str, str]],
) -> list[dict[str, Any]]:
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        errors.append(
            {
                "request_hash": req.request_hash,
                "error": "invalid_comtrade_payload_structure",
            }
        )
        return []

    rows = payload["data"]
    expected_count = meta.get("record_count")
    if isinstance(expected_count, int) and expected_count != len(rows):
        errors.append(
            {
                "request_hash": req.request_hash,
                "error": f"record_count_mismatch (meta={expected_count}, actual={len(rows)})",
            }
        )
        return []

    run_id = str(meta.get("ingestion_run_id") or "phase1-legacy")
    ing_ts = str(meta.get("ingestion_timestamp") or "")
    checksum = str(meta["response_checksum"])
    raw_path_str = str(req.existing_archive.raw_path if req.existing_archive else "")

    extracted: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            errors.append({"request_hash": req.request_hash, "error": "non_dict_comtrade_row"})
            continue
        flow_code = str(row.get("flowCode", "")).strip()
        period_str = str(row.get("period", "")).strip()
        try:
            year_val = int(period_str[:4]) if period_str else int(row["refYear"])
        except (KeyError, ValueError, TypeError):
            errors.append({"request_hash": req.request_hash, "error": f"bad_period:{period_str!r}"})
            continue

        item = {col: row.get(col) for col in _COMTRADE_COLUMNS if not col.startswith("source_")}
        item["flowCode"] = flow_code
        item["flow"] = _COMTRADE_FLOW_LABEL.get(flow_code, flow_code.lower())
        item["period"] = period_str
        item["year"] = year_val
        item["reporterISO"] = str(row.get("reporterISO") or "").strip()
        item["reporterDesc"] = str(row.get("reporterDesc") or "").strip()
        item["partnerISO"] = str(row.get("partnerISO") or "").strip()
        item["partnerDesc"] = str(row.get("partnerDesc") or "").strip()
        item["customsCode"] = str(row.get("customsCode") or "").strip()
        item["classificationCode"] = str(row.get("classificationCode") or "").strip()
        item["cmdCode"] = str(row.get("cmdCode") or "").strip()
        item["cmdDesc"] = str(row.get("cmdDesc") or "").strip()
        item["qtyUnitAbbr"] = str(row.get("qtyUnitAbbr") or "").strip()
        item["source_request_hash"] = req.request_hash
        item["source_request_type"] = req.request_type
        item["source_run_id"] = run_id
        item["source_ingestion_timestamp"] = ing_ts
        item["source_checksum"] = checksum
        item["source_raw_path"] = raw_path_str
        extracted.append(item)
    return extracted


def _extract_world_bank_rows(
    req: PlannedRequest,
    meta: dict[str, Any],
    payload: Any,
    *,
    errors: list[dict[str, str]],
) -> list[dict[str, Any]]:
    if not isinstance(payload, list) or len(payload) < 2 or not isinstance(payload[1], list):
        errors.append(
            {
                "request_hash": req.request_hash,
                "error": "invalid_world_bank_payload_structure",
            }
        )
        return []

    rows = payload[1]
    run_id = str(meta.get("ingestion_run_id") or "phase2-worldbank")
    ing_ts = str(meta.get("ingestion_timestamp") or "")
    checksum = str(meta["response_checksum"])
    raw_path_str = str(req.existing_archive.raw_path if req.existing_archive else "")

    extracted: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            errors.append({"request_hash": req.request_hash, "error": "non_dict_wb_row"})
            continue
        country = row.get("country") if isinstance(row.get("country"), dict) else {}
        indicator = row.get("indicator") if isinstance(row.get("indicator"), dict) else {}
        try:
            year_val = int(str(row.get("date", "")).strip())
        except ValueError:
            errors.append(
                {"request_hash": req.request_hash, "error": f"bad_wb_date:{row.get('date')!r}"}
            )
            continue
        raw_val = row.get("value")
        val_float = None if raw_val is None else float(raw_val)
        raw_dec = row.get("decimal")
        dec_int = None if raw_dec is None else int(raw_dec)

        extracted.append(
            {
                "country_iso3": str(row.get("countryiso3code") or "").strip().upper(),
                "country_id": str(country.get("id") or "").strip(),
                "country_name": str(country.get("value") or "").strip(),
                "indicator_id": str(indicator.get("id") or "").strip(),
                "indicator_name": str(indicator.get("value") or "").strip(),
                "year": year_val,
                "value": val_float,
                "unit": str(row.get("unit") or ""),
                "obs_status": str(row.get("obs_status") or ""),
                "decimal": dec_int,
                "source_request_hash": req.request_hash,
                "source_run_id": run_id,
                "source_ingestion_timestamp": ing_ts,
                "source_checksum": checksum,
                "source_raw_path": raw_path_str,
            }
        )
    return extracted


_COMTRADE_PARTITION_COLS = frozenset({"flow", "year"})
_COMTRADE_LEAF_ARROW_SCHEMA = pa.schema(
    [f for f in _COMTRADE_ARROW_SCHEMA if f.name not in _COMTRADE_PARTITION_COLS]
)


def _write_partitioned_comtrade_parquet(df: pd.DataFrame, target_dir: Path) -> int:
    """Atomically write Comtrade Bronze records Hive-partitioned by (flow, year)."""
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    staging_dir = Path(tempfile.mkdtemp(prefix=".bronze_ct_", dir=target_dir.parent))
    partitions_written = 0
    leaf_cols = [f.name for f in _COMTRADE_LEAF_ARROW_SCHEMA]
    try:
        if df.empty:
            empty_tbl = pa.Table.from_pandas(
                pd.DataFrame(columns=leaf_cols),
                schema=_COMTRADE_LEAF_ARROW_SCHEMA,
                preserve_index=False,
            )
            pq.write_table(empty_tbl, staging_dir / "part-00000.parquet", compression="snappy")
        else:
            sorted_df = df.sort_values(
                ["flow", "year", "reporterCode", "partnerCode", "cmdCode", "classificationCode"]
            ).reset_index(drop=True)
            for (flow_val, year_val), part_df in sorted_df.groupby(["flow", "year"], sort=True):
                part_dir = staging_dir / f"flow={flow_val}" / f"year={int(year_val)}"
                part_dir.mkdir(parents=True, exist_ok=True)
                tbl = pa.Table.from_pandas(
                    part_df[leaf_cols],
                    schema=_COMTRADE_LEAF_ARROW_SCHEMA,
                    preserve_index=False,
                )
                pq.write_table(tbl, part_dir / "part-00000.parquet", compression="snappy")
                partitions_written += 1
        _replace_directory_atomically(staging_dir, target_dir)
    except Exception:
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
        raise
    return partitions_written


def _write_world_bank_parquet(df: pd.DataFrame, target_file: Path) -> None:
    """Atomically write World Bank Bronze records into a single Parquet file."""
    target_file.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".bronze_wb_", suffix=".parquet", dir=target_file.parent)
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        ordered_cols = [f.name for f in _WORLD_BANK_ARROW_SCHEMA]
        out_df = (
            df.sort_values(["indicator_id", "country_iso3", "year"]).reset_index(drop=True)
            if not df.empty
            else pd.DataFrame(columns=ordered_cols)
        )
        tbl = pa.Table.from_pandas(
            out_df[ordered_cols], schema=_WORLD_BANK_ARROW_SCHEMA, preserve_index=False
        )
        pq.write_table(tbl, tmp_path, compression="snappy")
        os.replace(tmp_path, target_file)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def run_bronze_processing(
    settings: Settings,
    ctx: LoadedIngestionContext | None = None,
    *,
    repo_root: Path | None = None,
    strict: bool = True,
) -> BronzeManifest:
    """Audit Bronze JSON archives, extract typed DataFrames, validate schemas, write Parquet."""
    resolved_ctx = ctx or load_ingestion_context(repo_root=repo_root)
    plan = plan_ingestion(resolved_ctx, settings)

    data_root = settings.data_root
    bronze_root = data_root / "bronze"
    parquet_root = bronze_root / "parquet"
    ct_parquet_dir = parquet_root / "comtrade"
    wb_parquet_file = parquet_root / "world_bank" / "economic_indicators.parquet"
    manifest_file = parquet_root / "_manifest.json"

    planned_meta_paths = {
        r.existing_archive.meta_path.resolve()
        for r in plan.requests
        if r.existing_archive is not None
    }
    out_of_scope, audit_errors = _audit_extra_bronze_files(bronze_root, planned_meta_paths)
    errors: list[dict[str, str]] = list(audit_errors)

    comtrade_rows: list[dict[str, Any]] = []
    wb_rows: list[dict[str, Any]] = []
    valid_counts: Counter[str] = Counter()

    for req in plan.requests:
        loaded = _validate_and_load_archive(req, errors=errors)
        if loaded is None:
            continue
        meta, payload = loaded
        if req.provider == "comtrade":
            rows = _extract_comtrade_rows(req, meta, payload, errors=errors)
            comtrade_rows.extend(rows)
            valid_counts["comtrade"] += 1
        elif req.provider == "world_bank":
            rows = _extract_world_bank_rows(req, meta, payload, errors=errors)
            wb_rows.extend(rows)
            valid_counts["world_bank"] += 1

    ct_df = (
        pd.DataFrame(comtrade_rows)
        if comtrade_rows
        else pd.DataFrame(columns=[f.name for f in _COMTRADE_ARROW_SCHEMA])
    )
    wb_df = (
        pd.DataFrame(wb_rows)
        if wb_rows
        else pd.DataFrame(columns=[f.name for f in _WORLD_BANK_ARROW_SCHEMA])
    )

    if not ct_df.empty:
        try:
            ct_df = BRONZE_COMTRADE_SCHEMA.validate(ct_df, lazy=True)
        except SchemaError as exc:
            errors.append({"dataset": "bronze_comtrade", "error": f"pandera_schema_error: {exc}"})
    if not wb_df.empty:
        try:
            wb_df = BRONZE_WORLD_BANK_SCHEMA.validate(wb_df, lazy=True)
        except SchemaError as exc:
            errors.append({"dataset": "bronze_world_bank", "error": f"pandera_schema_error: {exc}"})

    if strict and errors:
        raise BronzeProcessingError(
            f"Bronze validation recorded {len(errors)} error(s); first error: {errors[0]}"
        )

    partitions_written = _write_partitioned_comtrade_parquet(ct_df, ct_parquet_dir)
    _write_world_bank_parquet(wb_df, wb_parquet_file)

    all_meta_count = len(list(bronze_root.rglob("*.meta.json"))) if bronze_root.exists() else 0
    manifest = BronzeManifest(
        processing_version=BRONZE_PROCESSING_VERSION,
        generated_utc=datetime.now(UTC).isoformat(),
        config_hash=compute_config_hash(resolved_ctx.config.model_dump(mode="json")),
        configured_archive_count=len(plan.requests),
        configured_valid_count=valid_counts["comtrade"] + valid_counts["world_bank"],
        configured_comtrade_archives=valid_counts["comtrade"],
        configured_world_bank_archives=valid_counts["world_bank"],
        total_bronze_meta_files=all_meta_count,
        out_of_scope_archives=out_of_scope,
        archive_errors=errors,
        comtrade_record_count=len(ct_df),
        world_bank_record_count=len(wb_df),
        comtrade_partitions_written=partitions_written,
        comtrade_parquet_dir=str(ct_parquet_dir),
        world_bank_parquet_path=str(wb_parquet_file),
        manifest_path=str(manifest_file),
    )
    atomic_write_json(manifest_file, manifest.to_dict())
    logger.info(
        "Bronze processing complete: comtrade_rows=%d (%d partitions), wb_rows=%d, errors=%d",
        len(ct_df),
        partitions_written,
        len(wb_df),
        len(errors),
    )
    return manifest
