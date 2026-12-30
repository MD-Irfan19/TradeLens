"""Stage 3.3 Silver transformation layer using Pandas inspection and local PySpark."""

import logging
import os
import tempfile
import uuid
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from tradelens.common.exceptions import DataQualityError
from tradelens.common.settings import Settings
from tradelens.ingestion.archive import atomic_write_json, compute_config_hash
from tradelens.ingestion.config import LoadedIngestionContext, load_ingestion_context
from tradelens.pipeline.bronze import _replace_directory_atomically
from tradelens.pipeline.schemas import SILVER_ECONOMIC_SCHEMA, SILVER_TRADE_SCHEMA
from tradelens.pipeline.spark import SparkExecutionInfo, local_spark_session
from tradelens.quality import (
    DEFAULT_MIRROR_DISCREPANCY_THRESHOLD,
    SILVER_PROCESSING_VERSION,
    QualityReport,
    ReferenceCatalog,
    apply_silver_quality_rules,
)

logger = logging.getLogger("tradelens.pipeline.silver")

SILVER_TRADE_COLUMNS = [
    "observation_id",
    "reporter_code",
    "reporter_iso3",
    "partner_code",
    "partner_iso3",
    "partner_type",
    "partner2_code",
    "customs_code",
    "mot_code",
    "flow",
    "year",
    "period_basis",
    "classification",
    "commodity_code",
    "commodity_code_harmonized",
    "hs_regime",
    "trade_value_usd",
    "net_weight_kg",
    "quantity",
    "quantity_unit",
    "value_status",
    "is_mirror_fallback",
    "is_reexport_hub",
    "source_is_aggregate",
    "source_is_reported",
    "legacy_estimation_flag",
    "is_qty_estimated",
    "is_net_wgt_estimated",
    "mirror_ratio",
    "mirror_status",
    "dq_flags",
    "source_run_id",
    "source_request_hash",
    "processing_version",
    "pipeline_run_id",
]

SILVER_ECONOMIC_COLUMNS = [
    "country_code",
    "country_iso3",
    "indicator_code",
    "indicator_name",
    "year",
    "value",
    "value_status",
    "source_run_id",
    "source_request_hash",
    "processing_version",
    "pipeline_run_id",
]

_SILVER_SPARK_SCHEMA = StructType(
    [
        StructField("observation_id", StringType(), False),
        StructField("reporter_code", LongType(), False),
        StructField("reporter_iso3", StringType(), False),
        StructField("partner_code", LongType(), False),
        StructField("partner_iso3", StringType(), False),
        StructField("partner_type", StringType(), False),
        StructField("partner2_code", LongType(), False),
        StructField("customs_code", StringType(), False),
        StructField("mot_code", LongType(), False),
        StructField("flow", StringType(), False),
        StructField("year", IntegerType(), False),
        StructField("period_basis", StringType(), False),
        StructField("classification", StringType(), False),
        StructField("commodity_code", StringType(), False),
        StructField("commodity_code_harmonized", StringType(), True),
        StructField("hs_regime", StringType(), False),
        StructField("trade_value_usd", DoubleType(), True),
        StructField("net_weight_kg", DoubleType(), True),
        StructField("quantity", DoubleType(), True),
        StructField("quantity_unit", StringType(), True),
        StructField("value_status", StringType(), False),
        StructField("is_mirror_fallback", BooleanType(), False),
        StructField("is_reexport_hub", BooleanType(), False),
        StructField("source_is_aggregate", BooleanType(), False),
        StructField("source_is_reported", BooleanType(), False),
        StructField("legacy_estimation_flag", IntegerType(), False),
        StructField("is_qty_estimated", BooleanType(), False),
        StructField("is_net_wgt_estimated", BooleanType(), False),
        StructField("mirror_ratio", DoubleType(), True),
        StructField("mirror_status", StringType(), False),
        StructField("dq_flags", ArrayType(StringType(), False), False),
        StructField("source_run_id", StringType(), False),
        StructField("source_request_hash", StringType(), False),
        StructField("processing_version", StringType(), False),
        StructField("pipeline_run_id", StringType(), False),
    ]
)

_SILVER_TRADE_ARROW_SCHEMA = pa.schema(
    [
        pa.field("observation_id", pa.string(), nullable=False),
        pa.field("reporter_code", pa.int64(), nullable=False),
        pa.field("reporter_iso3", pa.string(), nullable=False),
        pa.field("partner_code", pa.int64(), nullable=False),
        pa.field("partner_iso3", pa.string(), nullable=False),
        pa.field("partner_type", pa.string(), nullable=False),
        pa.field("partner2_code", pa.int64(), nullable=False),
        pa.field("customs_code", pa.string(), nullable=False),
        pa.field("mot_code", pa.int64(), nullable=False),
        pa.field("period_basis", pa.string(), nullable=False),
        pa.field("classification", pa.string(), nullable=False),
        pa.field("commodity_code", pa.string(), nullable=False),
        pa.field("commodity_code_harmonized", pa.string(), nullable=True),
        pa.field("hs_regime", pa.string(), nullable=False),
        pa.field("trade_value_usd", pa.float64(), nullable=True),
        pa.field("net_weight_kg", pa.float64(), nullable=True),
        pa.field("quantity", pa.float64(), nullable=True),
        pa.field("quantity_unit", pa.string(), nullable=True),
        pa.field("value_status", pa.string(), nullable=False),
        pa.field("is_mirror_fallback", pa.bool_(), nullable=False),
        pa.field("is_reexport_hub", pa.bool_(), nullable=False),
        pa.field("source_is_aggregate", pa.bool_(), nullable=False),
        pa.field("source_is_reported", pa.bool_(), nullable=False),
        pa.field("legacy_estimation_flag", pa.int32(), nullable=False),
        pa.field("is_qty_estimated", pa.bool_(), nullable=False),
        pa.field("is_net_wgt_estimated", pa.bool_(), nullable=False),
        pa.field("mirror_ratio", pa.float64(), nullable=True),
        pa.field("mirror_status", pa.string(), nullable=False),
        pa.field("dq_flags", pa.list_(pa.string()), nullable=False),
        pa.field("source_run_id", pa.string(), nullable=False),
        pa.field("source_request_hash", pa.string(), nullable=False),
        pa.field("processing_version", pa.string(), nullable=False),
        pa.field("pipeline_run_id", pa.string(), nullable=False),
    ]
)

_SILVER_ECONOMIC_ARROW_SCHEMA = pa.schema(
    [
        pa.field("country_code", pa.int64(), nullable=False),
        pa.field("country_iso3", pa.string(), nullable=False),
        pa.field("indicator_code", pa.string(), nullable=False),
        pa.field("indicator_name", pa.string(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("value", pa.float64(), nullable=True),
        pa.field("value_status", pa.string(), nullable=False),
        pa.field("source_run_id", pa.string(), nullable=False),
        pa.field("source_request_hash", pa.string(), nullable=False),
        pa.field("processing_version", pa.string(), nullable=False),
        pa.field("pipeline_run_id", pa.string(), nullable=False),
    ]
)


@dataclass(slots=True)
class SilverManifest:
    """Audit manifest for Stage 3.3 Silver transformation outputs."""

    pipeline_run_id: str
    generated_utc: str
    processing_version: str
    config_hash: str
    bronze_comtrade_rows: int
    bronze_world_bank_rows: int
    silver_trade_rows: int
    silver_economic_rows: int
    partitions_written: int
    spark_info: dict[str, Any]
    quality_report: dict[str, Any]
    trade_parquet_dir: str
    economic_parquet_path: str
    manifest_path: str
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _normalize_silver_economic_indicators(
    wb_bronze_df: pd.DataFrame,
    catalog: ReferenceCatalog,
    *,
    pipeline_run_id: str,
    processing_version: str = SILVER_PROCESSING_VERSION,
) -> pd.DataFrame:
    """Normalize World Bank Bronze rows to Silver preserving NULLs and M49 FKs."""
    if wb_bronze_df.empty:
        return pd.DataFrame(columns=SILVER_ECONOMIC_COLUMNS)

    iso_to_code = {
        entry.iso3: entry.country_code
        for entry in catalog.entities.values()
        if entry.partner_type == "country"
    }

    records: list[dict[str, Any]] = []
    missing_isos: set[str] = set()
    for row in wb_bronze_df.itertuples(index=False):
        iso3 = str(row.country_iso3).strip().upper()
        code = iso_to_code.get(iso3)
        if code is None:
            missing_isos.add(iso3)
            continue
        raw_val = row.value
        if raw_val is None or pd.isna(raw_val):
            clean_val: float | None = None
            status = "missing"
        else:
            val_f = float(raw_val)
            if pd.isna(val_f):
                clean_val = None
                status = "missing"
            else:
                clean_val = val_f
                status = "reported"
        records.append(
            {
                "country_code": int(code),
                "country_iso3": iso3,
                "indicator_code": str(row.indicator_id).strip(),
                "indicator_name": str(row.indicator_name).strip(),
                "year": int(row.year),
                "value": clean_val,
                "value_status": status,
                "source_run_id": str(row.source_run_id),
                "source_request_hash": str(row.source_request_hash),
                "processing_version": processing_version,
                "pipeline_run_id": pipeline_run_id,
            }
        )

    if missing_isos:
        raise DataQualityError(
            f"World Bank ISO3 codes missing from M49 country catalog: {sorted(missing_isos)}"
        )

    econ_df = (
        pd.DataFrame(records)
        .drop_duplicates(subset=["country_code", "indicator_code", "year"], keep="first")
        .sort_values(["indicator_code", "country_code", "year"])
        .reset_index(drop=True)
    )
    return SILVER_ECONOMIC_SCHEMA.validate(econ_df, lazy=True)


def _format_trade_frame_for_output(df: pd.DataFrame) -> pd.DataFrame:
    """Project exact Silver column contract with explicit native types."""
    if df.empty:
        return pd.DataFrame(columns=SILVER_TRADE_COLUMNS)

    out = df.copy()
    out["partner2_code"] = (
        out["partner2Code"].astype("int64")
        if "partner2Code" in out.columns
        else pd.Series(0, index=out.index, dtype="int64")
    )
    out["customs_code"] = (
        out["customsCode"].astype(str)
        if "customsCode" in out.columns
        else pd.Series("C00", index=out.index)
    )
    out["mot_code"] = (
        out["motCode"].astype("int64")
        if "motCode" in out.columns
        else pd.Series(0, index=out.index, dtype="int64")
    )
    out = out[SILVER_TRADE_COLUMNS].sort_values(["flow", "year", "observation_id"], ascending=True)
    return out.reset_index(drop=True)


def _write_silver_trade_spark(
    silver_df: pd.DataFrame,
    target_dir: Path,
    *,
    spark_master: str = "local[*]",
    shuffle_partitions: int = 8,
) -> tuple[int, int, SparkExecutionInfo]:
    """Use local PySpark to perform multi-reporter window dedup and dynamic overwrite."""
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    with local_spark_session(
        app_name="tradelens-silver",
        master=spark_master,
        shuffle_partitions=shuffle_partitions,
    ) as (spark, java_major):
        records = [
            {
                col: (
                    None
                    if (not isinstance(val, (list, dict)) and val is not None and pd.isna(val))
                    else val
                )
                for col, val in row.items()
            }
            for row in silver_df.to_dict(orient="records")
        ]
        sdf = spark.createDataFrame(records, schema=_SILVER_SPARK_SCHEMA)
        win = Window.partitionBy("observation_id").orderBy(
            F.col("source_request_hash").asc(),
            F.col("source_run_id").asc(),
        )
        dedup_sdf = (
            sdf.withColumn("_rn", F.row_number().over(win))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
            .orderBy("flow", "year", "observation_id")
        )
        row_count = dedup_sdf.count()
        partitions_count = dedup_sdf.select("flow", "year").distinct().count()

        # Write atomically into a fresh directory on first run or replace touched partitions
        # cleanly via staging/swap so stale removed partitions never linger across reruns.
        staging_dir = Path(tempfile.mkdtemp(prefix=".silver_spark_", dir=target_dir.parent))
        try:
            (
                dedup_sdf.coalesce(1)
                .write.mode("overwrite")
                .partitionBy("flow", "year")
                .parquet(staging_dir.as_posix())
            )
            _replace_directory_atomically(staging_dir, target_dir)
        except Exception:
            if staging_dir.exists():
                import shutil

                shutil.rmtree(staging_dir, ignore_errors=True)
            raise

        info = SparkExecutionInfo(
            used_spark=True,
            master=spark_master,
            app_name="tradelens-silver",
            spark_version=spark.version,
            shuffle_partitions=shuffle_partitions,
            java_version_major=java_major,
        )
        return int(row_count), int(partitions_count), info


def _write_silver_trade_pandas(silver_df: pd.DataFrame, target_dir: Path) -> tuple[int, int]:
    """Pure-Pandas partitioned Parquet writer for non-Spark unit fixture tests."""
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    staging_dir = Path(tempfile.mkdtemp(prefix=".silver_pd_", dir=target_dir.parent))
    leaf_cols = [f.name for f in _SILVER_TRADE_ARROW_SCHEMA]
    partitions = 0
    try:
        if silver_df.empty:
            empty_tbl = pa.Table.from_pandas(
                pd.DataFrame(columns=leaf_cols),
                schema=_SILVER_TRADE_ARROW_SCHEMA,
                preserve_index=False,
            )
            pq.write_table(empty_tbl, staging_dir / "part-00000.parquet", compression="snappy")
        else:
            for (flow_val, year_val), part_df in silver_df.groupby(["flow", "year"], sort=True):
                part_dir = staging_dir / f"flow={flow_val}" / f"year={int(year_val)}"
                part_dir.mkdir(parents=True, exist_ok=True)
                tbl = pa.Table.from_pandas(
                    part_df[leaf_cols],
                    schema=_SILVER_TRADE_ARROW_SCHEMA,
                    preserve_index=False,
                )
                pq.write_table(tbl, part_dir / "part-00000.parquet", compression="snappy")
                partitions += 1
        _replace_directory_atomically(staging_dir, target_dir)
    except Exception:
        if staging_dir.exists():
            import shutil

            shutil.rmtree(staging_dir, ignore_errors=True)
        raise
    return len(silver_df), partitions


def _write_silver_economic_parquet(econ_df: pd.DataFrame, target_file: Path) -> None:
    target_file.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".silver_wb_", suffix=".parquet", dir=target_file.parent)
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        cols = [f.name for f in _SILVER_ECONOMIC_ARROW_SCHEMA]
        out = econ_df[cols] if not econ_df.empty else pd.DataFrame(columns=cols)
        tbl = pa.Table.from_pandas(out, schema=_SILVER_ECONOMIC_ARROW_SCHEMA, preserve_index=False)
        pq.write_table(tbl, tmp_path, compression="snappy")
        os.replace(tmp_path, target_file)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def run_silver_processing(
    settings: Settings,
    ctx: LoadedIngestionContext | None = None,
    *,
    repo_root: Path | None = None,
    pipeline_run_id: str | None = None,
    use_spark: bool = True,
    spark_master: str = "local[*]",
    mirror_discrepancy_threshold: float = DEFAULT_MIRROR_DISCREPANCY_THRESHOLD,
    reporters_cfg: Mapping[str, Any] | None = None,
    hs_mappings: Mapping[str, Any] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, QualityReport, SilverManifest]:
    """Execute Bronze -> Silver quality rules 1..9, Pandera checks, and Parquet writes."""
    run_id = pipeline_run_id or (
        datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    )
    resolved_ctx = ctx or load_ingestion_context(repo_root=repo_root)
    config_hash = compute_config_hash(
        {
            "ingestion": resolved_ctx.config.model_dump(mode="json"),
            "mirror_discrepancy_threshold": mirror_discrepancy_threshold,
            "processing_version": SILVER_PROCESSING_VERSION,
        }
    )

    data_root = settings.data_root
    bronze_ct_dir = data_root / "bronze/parquet/comtrade"
    bronze_wb_file = data_root / "bronze/parquet/world_bank/economic_indicators.parquet"
    silver_root = data_root / "silver"
    trade_dir = silver_root / "trade_records"
    econ_file = silver_root / "economic_indicators" / "economic_indicators.parquet"
    quality_dir = silver_root / "quality"
    manifest_file = silver_root / "_manifest.json"

    bronze_ct_df = pd.read_parquet(bronze_ct_dir)
    if "flow" in bronze_ct_df.columns:
        bronze_ct_df["flow"] = bronze_ct_df["flow"].astype(str)
    bronze_wb_df = pd.read_parquet(bronze_wb_file) if bronze_wb_file.is_file() else pd.DataFrame()

    outcome = apply_silver_quality_rules(
        bronze_ct_df,
        reporters_cfg=reporters_cfg or resolved_ctx.reporters_raw,
        hs_mappings=hs_mappings or resolved_ctx.hs_mappings_raw,
        run_id=run_id,
        config_hash=config_hash,
        econ_df=bronze_wb_df,
        quality_dir=quality_dir,
        pipeline_run_id=run_id,
        mirror_discrepancy_threshold=mirror_discrepancy_threshold,
        processing_version=SILVER_PROCESSING_VERSION,
    )

    silver_trade_df = _format_trade_frame_for_output(outcome.silver_df)
    silver_trade_df = SILVER_TRADE_SCHEMA.validate(silver_trade_df, lazy=True)

    econ_df = _normalize_silver_economic_indicators(
        bronze_wb_df,
        outcome.catalog,
        pipeline_run_id=run_id,
        processing_version=SILVER_PROCESSING_VERSION,
    )
    _write_silver_economic_parquet(econ_df, econ_file)

    if use_spark:
        written_rows, partitions_written, spark_info = _write_silver_trade_spark(
            silver_trade_df, trade_dir, spark_master=spark_master
        )
    else:
        written_rows, partitions_written = _write_silver_trade_pandas(silver_trade_df, trade_dir)
        spark_info = SparkExecutionInfo(
            used_spark=False,
            master="none (pandas fixture mode)",
            app_name="tradelens-silver",
            spark_version=None,
            shuffle_partitions=0,
            java_version_major=None,
        )

    warnings: list[str] = []
    if outcome.report.invalid_records > 0:
        warnings.append(f"Isolated {outcome.report.invalid_records} invalid record(s).")

    manifest = SilverManifest(
        pipeline_run_id=run_id,
        generated_utc=datetime.now(UTC).isoformat(),
        processing_version=SILVER_PROCESSING_VERSION,
        config_hash=config_hash,
        bronze_comtrade_rows=len(bronze_ct_df),
        bronze_world_bank_rows=len(bronze_wb_df),
        silver_trade_rows=written_rows,
        silver_economic_rows=len(econ_df),
        partitions_written=partitions_written,
        spark_info=spark_info.to_dict(),
        quality_report=outcome.report.to_dict(),
        trade_parquet_dir=str(trade_dir),
        economic_parquet_path=str(econ_file),
        manifest_path=str(manifest_file),
        warnings=warnings,
    )
    atomic_write_json(manifest_file, manifest.to_dict())
    logger.info(
        "Silver processing complete: trade_rows=%d (%d partitions, spark=%s), econ_rows=%d",
        written_rows,
        partitions_written,
        use_spark,
        len(econ_df),
    )
    return silver_trade_df, econ_df, outcome.report, manifest
