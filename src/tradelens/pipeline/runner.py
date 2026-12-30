"""Stage 3.7 end-to-end Bronze/Silver/Gold/Quality orchestrator and provenance tracker."""

import hashlib
import json
import logging
import uuid
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd

from tradelens.common.exceptions import PipelineError
from tradelens.common.schemas import (
    GOLD_BACKTESTING_SCHEMA,
    GOLD_CONCENTRATION_SCHEMA,
    GOLD_DEPENDENCY_SCHEMA,
    GOLD_EXPORTERS_SCHEMA,
    GOLD_SIMULATION_INPUTS_SCHEMA,
    GOLD_TRENDS_SCHEMA,
    SILVER_ECONOMIC_SCHEMA,
    SILVER_TRADE_SCHEMA,
)
from tradelens.common.settings import Settings
from tradelens.ingestion.archive import atomic_write_json, compute_config_hash
from tradelens.ingestion.config import LoadedIngestionContext, load_ingestion_context
from tradelens.ingestion.runner import plan_ingestion
from tradelens.pipeline.bronze import run_bronze_processing
from tradelens.pipeline.gold import run_gold_processing
from tradelens.pipeline.silver import run_silver_processing
from tradelens.quality import (
    DEFAULT_MIRROR_DISCREPANCY_THRESHOLD,
    SILVER_PROCESSING_VERSION,
    apply_silver_quality_rules,
)

logger = logging.getLogger("tradelens.pipeline.runner")

VALID_PIPELINE_STAGES = frozenset({"bronze", "silver", "gold", "quality", "full"})


@dataclass(slots=True)
class PipelineRunSummary:
    """Machine-readable pipeline run summary capturing full lineage and determinism hashes."""

    pipeline_run_id: str
    stage: str
    dry_run: bool
    started_utc: str
    finished_utc: str
    processing_version: str
    config_hash: str
    input_manifest_hash: str
    output_hash: str | None
    input_counts: dict[str, int]
    output_counts: dict[str, int]
    rejected_counts: dict[str, int]
    quality_report_location: dict[str, str]
    spark_execution_info: dict[str, Any]
    database_load_status: dict[str, Any]
    summary_path: str | None
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def compute_pipeline_config_hash(
    ctx: LoadedIngestionContext,
    *,
    mirror_discrepancy_threshold: float,
) -> str:
    """Deterministic hash of all pipeline/quality YAML registries and parameters."""
    return compute_config_hash(
        {
            "processing_version": SILVER_PROCESSING_VERSION,
            "mirror_discrepancy_threshold": mirror_discrepancy_threshold,
            "ingestion": ctx.config.model_dump(mode="json"),
            "commodities": ctx.commodities_raw,
            "hs_mappings": ctx.hs_mappings_raw,
            "reporters_summary": ctx.reporters_raw.get("summary", {}),
        }
    )


def compute_input_manifest_hash(ctx: LoadedIngestionContext, settings: Settings) -> tuple[str, int]:
    """Deterministic hash over all configured Bronze archive request hashes and checksums."""
    plan = plan_ingestion(ctx, settings)
    pairs = [
        {
            "request_hash": req.request_hash,
            "checksum": req.existing_archive.response_checksum if req.existing_archive else None,
            "record_count": req.existing_archive.record_count if req.existing_archive else 0,
        }
        for req in sorted(plan.requests, key=lambda r: r.request_hash)
    ]
    encoded = json.dumps(pairs, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest(), len(pairs)


def _compute_deterministic_output_hash(
    *,
    silver_trade_df: pd.DataFrame | None = None,
    gold_datasets: dict[str, pd.DataFrame] | None = None,
) -> str:
    """Hash deterministic data content excluding run_id and timestamps."""
    digest = hashlib.sha256()
    if silver_trade_df is not None and not silver_trade_df.empty:
        sorted_ids = sorted(silver_trade_df["observation_id"].astype(str).tolist())
        digest.update(json.dumps(sorted_ids, separators=(",", ":")).encode("utf-8"))
        vals = (
            silver_trade_df.sort_values("observation_id")[
                ["observation_id", "value_status", "trade_value_usd", "hs_regime"]
            ]
            .to_json(orient="records")
            .encode("utf-8")
        )
        digest.update(vals)
    if gold_datasets:
        for name in sorted(gold_datasets):
            df = gold_datasets[name]
            digest.update(name.encode("utf-8"))
            drop_cols = [c for c in ("pipeline_run_id",) if c in df.columns]
            clean = df.drop(columns=drop_cols)
            digest.update(clean.to_json(orient="records").encode("utf-8"))
    return digest.hexdigest()


def run_pipeline(
    settings: Settings,
    *,
    stage: str = "full",
    dry_run: bool = False,
    use_spark: bool = True,
    spark_master: str = "local[*]",
    mirror_discrepancy_threshold: float = DEFAULT_MIRROR_DISCREPANCY_THRESHOLD,
    load_db: bool = False,
    db_schema: str | None = None,
    repo_root: Path | None = None,
    pipeline_run_id: str | None = None,
) -> PipelineRunSummary:
    """Execute requested pipeline stages safely without external API ingestion."""
    if stage not in VALID_PIPELINE_STAGES:
        raise PipelineError(
            f"Unsupported pipeline stage {stage!r}; expected one of {sorted(VALID_PIPELINE_STAGES)}"
        )

    run_id = pipeline_run_id or (
        datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    )
    started_utc = datetime.now(UTC).isoformat()
    root = repo_root or Path(".")
    ctx = load_ingestion_context(repo_root=root)
    config_hash = compute_pipeline_config_hash(
        ctx, mirror_discrepancy_threshold=mirror_discrepancy_threshold
    )
    input_manifest_hash, planned_archives = compute_input_manifest_hash(ctx, settings)

    data_root = settings.data_root
    errors: list[str] = []
    warnings: list[str] = []
    input_counts: dict[str, int] = {"configured_archives": planned_archives}
    output_counts: dict[str, int] = {}
    rejected_counts: dict[str, int] = {}
    quality_loc: dict[str, str] = {}
    spark_info: dict[str, Any] = {"used_spark": False}
    db_status: dict[str, Any] = {"status": "not_requested"}
    output_hash: str | None = None

    if dry_run:
        plan = plan_ingestion(ctx, settings)
        missing = [r.request_key for r in plan.requests if r.existing_archive is None]
        if missing:
            errors.append(f"{len(missing)} configured Bronze archive(s) missing or invalid.")
        # Validate any existing Parquet artifacts cleanly without altering disk
        for label, path, schema in (
            ("silver_trade", data_root / "silver/trade_records", SILVER_TRADE_SCHEMA),
            (
                "silver_economic",
                data_root / "silver/economic_indicators/economic_indicators.parquet",
                SILVER_ECONOMIC_SCHEMA,
            ),
            ("gold_dependency", data_root / "gold/dependency", GOLD_DEPENDENCY_SCHEMA),
            ("gold_concentration", data_root / "gold/concentration", GOLD_CONCENTRATION_SCHEMA),
            ("gold_trends", data_root / "gold/trends", GOLD_TRENDS_SCHEMA),
            ("gold_exporters", data_root / "gold/exporters", GOLD_EXPORTERS_SCHEMA),
            (
                "gold_simulation_inputs",
                data_root / "gold/simulation_inputs",
                GOLD_SIMULATION_INPUTS_SCHEMA,
            ),
            ("gold_backtesting", data_root / "gold/backtesting", GOLD_BACKTESTING_SCHEMA),
        ):
            p = Path(path)
            if p.exists():
                df = pd.read_parquet(p)
                if label == "silver_trade":
                    if "flow" in df.columns:
                        df["flow"] = df["flow"].astype(str)
                    if "dq_flags" in df.columns:
                        df["dq_flags"] = [list(x) for x in df["dq_flags"]]
                schema.validate(df, lazy=True)
                output_counts[label] = len(df)
        finished_utc = datetime.now(UTC).isoformat()
        return PipelineRunSummary(
            pipeline_run_id=run_id,
            stage=stage,
            dry_run=True,
            started_utc=started_utc,
            finished_utc=finished_utc,
            processing_version=SILVER_PROCESSING_VERSION,
            config_hash=config_hash,
            input_manifest_hash=input_manifest_hash,
            output_hash=None,
            input_counts=input_counts,
            output_counts=output_counts,
            rejected_counts=rejected_counts,
            quality_report_location=quality_loc,
            spark_execution_info=spark_info,
            database_load_status=db_status,
            summary_path=None,
            errors=errors,
            warnings=warnings,
        )

    silver_trade_df: pd.DataFrame | None = None
    gold_datasets: dict[str, pd.DataFrame] | None = None

    if stage in ("bronze", "full"):
        b_manifest = run_bronze_processing(settings, ctx, repo_root=root, strict=True)
        input_counts["bronze_comtrade_rows"] = b_manifest.comtrade_record_count
        input_counts["bronze_world_bank_rows"] = b_manifest.world_bank_record_count
        output_counts["bronze_comtrade_partitions"] = b_manifest.comtrade_partitions_written

    if stage == "quality":
        bronze_ct = pd.read_parquet(data_root / "bronze/parquet/comtrade")
        if "flow" in bronze_ct.columns:
            bronze_ct["flow"] = bronze_ct["flow"].astype(str)
        wb_pq = data_root / "bronze/parquet/world_bank/economic_indicators.parquet"
        bronze_wb = pd.read_parquet(wb_pq) if wb_pq.is_file() else None
        outcome = apply_silver_quality_rules(
            bronze_ct,
            reporters_cfg=ctx.reporters_raw,
            hs_mappings=ctx.hs_mappings_raw,
            run_id=run_id,
            config_hash=config_hash,
            econ_df=bronze_wb,
            quality_dir=data_root / "silver/quality",
            pipeline_run_id=run_id,
            mirror_discrepancy_threshold=mirror_discrepancy_threshold,
        )
        input_counts["bronze_comtrade_rows"] = outcome.report.raw_records
        output_counts["quality_valid_rows"] = outcome.report.valid_records
        rejected_counts["invalid_records"] = outcome.report.invalid_records
        rejected_counts["duplicate_records"] = outcome.report.duplicate_records
        quality_loc = {
            "json": outcome.report.json_path,
            "parquet": outcome.report.parquet_path,
            "markdown": outcome.report.markdown_path,
        }

    if stage in ("silver", "full"):
        silver_trade_df, _econ_df, q_report, s_manifest = run_silver_processing(
            settings,
            ctx,
            repo_root=root,
            pipeline_run_id=run_id,
            use_spark=use_spark,
            spark_master=spark_master,
            mirror_discrepancy_threshold=mirror_discrepancy_threshold,
        )
        input_counts["bronze_comtrade_rows"] = s_manifest.bronze_comtrade_rows
        input_counts["bronze_world_bank_rows"] = s_manifest.bronze_world_bank_rows
        output_counts["silver_trade_rows"] = s_manifest.silver_trade_rows
        output_counts["silver_economic_rows"] = s_manifest.silver_economic_rows
        rejected_counts["invalid_records"] = q_report.invalid_records
        rejected_counts["duplicate_records"] = q_report.duplicate_records
        quality_loc = {
            "json": q_report.json_path,
            "parquet": q_report.parquet_path,
            "markdown": q_report.markdown_path,
        }
        spark_info = s_manifest.spark_info
        warnings.extend(s_manifest.warnings)

    if stage in ("gold", "full"):
        gold_datasets, g_manifest = run_gold_processing(
            settings,
            ctx,
            repo_root=root,
            pipeline_run_id=run_id,
            use_spark=use_spark,
            spark_master=spark_master,
            silver_trade_df=silver_trade_df,
        )
        for name, cnt in g_manifest.row_counts.items():
            output_counts[f"gold_{name}"] = cnt
        if g_manifest.spark_info.get("used_spark"):
            spark_info = g_manifest.spark_info
        warnings.extend(g_manifest.warnings)

    output_hash = _compute_deterministic_output_hash(
        silver_trade_df=silver_trade_df,
        gold_datasets=gold_datasets,
    )

    if load_db and stage in ("gold", "full"):
        from tradelens.database import load_database

        db_res = load_database(settings, repo_root=root, schema=db_schema, upgrade=True)
        db_status = db_res.to_dict()

    runs_dir = data_root / "cache/pipeline_runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    summary_file = runs_dir / f"{run_id}.json"
    finished_utc = datetime.now(UTC).isoformat()

    summary = PipelineRunSummary(
        pipeline_run_id=run_id,
        stage=stage,
        dry_run=False,
        started_utc=started_utc,
        finished_utc=finished_utc,
        processing_version=SILVER_PROCESSING_VERSION,
        config_hash=config_hash,
        input_manifest_hash=input_manifest_hash,
        output_hash=output_hash,
        input_counts=input_counts,
        output_counts=output_counts,
        rejected_counts=rejected_counts,
        quality_report_location=quality_loc,
        spark_execution_info=spark_info,
        database_load_status=db_status,
        summary_path=str(summary_file),
        errors=errors,
        warnings=warnings,
    )
    atomic_write_json(summary_file, summary.to_dict())
    atomic_write_json(runs_dir / "latest.json", summary.to_dict())
    return summary
