"""Stage 3.4 Gold transformations producing all six Section 7.6 Parquet datasets."""

import json
import logging
import shutil
import tempfile
import uuid
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import Window
from pyspark.sql import functions as F

from tradelens.analytics import (
    compute_concentration_metrics,
    compute_exporter_discovery,
    compute_historical_trends,
    compute_supplier_shares,
    filter_bilateral_imports,
)
from tradelens.common.exceptions import PipelineError
from tradelens.common.schemas import (
    GOLD_BACKTESTING_SCHEMA,
    GOLD_CONCENTRATION_SCHEMA,
    GOLD_DEPENDENCY_SCHEMA,
    GOLD_EXPORTERS_SCHEMA,
    GOLD_SIMULATION_INPUTS_SCHEMA,
    GOLD_TRENDS_SCHEMA,
)
from tradelens.common.settings import Settings
from tradelens.ingestion.archive import atomic_write_json, compute_config_hash
from tradelens.ingestion.config import LoadedIngestionContext, load_ingestion_context
from tradelens.pipeline.bronze import _replace_directory_atomically
from tradelens.pipeline.spark import SparkExecutionInfo, local_spark_session
from tradelens.quality import SILVER_PROCESSING_VERSION

logger = logging.getLogger("tradelens.pipeline.gold")

GOLD_PROCESSING_VERSION = SILVER_PROCESSING_VERSION


@dataclass(slots=True)
class GoldManifest:
    """Audit manifest for Stage 3.4 Gold transformation outputs."""

    pipeline_run_id: str
    generated_utc: str
    processing_version: str
    config_hash: str
    spark_info: dict[str, Any]
    row_counts: dict[str, int]
    dataset_paths: dict[str, str]
    manifest_path: str
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _filter_bilateral_foreign_imports(
    silver_df: pd.DataFrame,
    configured_importer_codes: set[int],
) -> pd.DataFrame:
    """Delegate foreign bilateral import filtering to tradelens.analytics.dependency."""
    return filter_bilateral_imports(
        silver_df,
        configured_importer_codes,
        include_zero_reported=True,
        include_missing=True,
    )


def _compute_dependency_and_concentration_spark(
    bilateral_df: pd.DataFrame,
    *,
    processing_version: str,
    config_hash: str,
    pipeline_run_id: str,
    spark_master: str = "local[*]",
    shuffle_partitions: int = 8,
) -> tuple[pd.DataFrame, pd.DataFrame, SparkExecutionInfo]:
    """Compute Gold dependency and concentration using local PySpark windows."""
    if bilateral_df.empty:
        with local_spark_session(
            app_name="tradelens-gold",
            master=spark_master,
            shuffle_partitions=shuffle_partitions,
        ) as (spark, java_major):
            info = SparkExecutionInfo(
                used_spark=True,
                master=spark_master,
                app_name="tradelens-gold",
                spark_version=spark.version,
                shuffle_partitions=shuffle_partitions,
                java_version_major=java_major,
            )
        return (
            pd.DataFrame(columns=list(GOLD_DEPENDENCY_SCHEMA.columns)),
            pd.DataFrame(columns=list(GOLD_CONCENTRATION_SCHEMA.columns)),
            info,
        )

    with local_spark_session(
        app_name="tradelens-gold",
        master=spark_master,
        shuffle_partitions=shuffle_partitions,
    ) as (spark, java_major):
        subset_cols = [
            "reporter_code",
            "reporter_iso3",
            "commodity_code",
            "hs_regime",
            "partner_code",
            "partner_iso3",
            "partner_type",
            "year",
            "trade_value_usd",
            "net_weight_kg",
            "is_reexport_hub",
        ]
        bilat_active = bilateral_df[
            (bilateral_df["value_status"].astype(str) == "reported")
            & bilateral_df["trade_value_usd"].notna()
            & (bilateral_df["trade_value_usd"].astype(float) > 0.0)
        ]
        dep_pdf = pd.DataFrame(columns=list(GOLD_DEPENDENCY_SCHEMA.columns))
        if not bilat_active.empty:
            sdf = spark.createDataFrame(bilat_active[subset_cols])

            # Aggregate identically across breakdowns if any sub-dimensions remained
            agg_sdf = sdf.groupBy(
                F.col("reporter_code").alias("importer_code"),
                F.col("reporter_iso3").alias("importer_iso3"),
                "commodity_code",
                "hs_regime",
                F.col("partner_code").alias("supplier_code"),
                F.col("partner_iso3").alias("supplier_iso3"),
                F.col("partner_type").alias("supplier_type"),
                "year",
            ).agg(
                F.sum("trade_value_usd").alias("import_value_usd"),
                F.sum("net_weight_kg").alias("net_weight_kg"),
                F.max(F.col("is_reexport_hub").cast("int"))
                .cast("boolean")
                .alias("is_reexport_hub"),
            )

            group_win = Window.partitionBy("importer_code", "commodity_code", "hs_regime", "year")
            rank_win = group_win.orderBy(
                F.col("import_value_usd").desc(), F.col("supplier_code").asc()
            )

            dep_sdf = (
                agg_sdf.withColumn(
                    "total_import_value_usd", F.sum("import_value_usd").over(group_win)
                )
                .withColumn(
                    "share",
                    F.when(
                        F.col("total_import_value_usd") > 0.0,
                        F.col("import_value_usd") / F.col("total_import_value_usd"),
                    ).otherwise(F.lit(None).cast("double")),
                )
                .withColumn("rank", F.row_number().over(rank_win))
                .withColumn("observation_status", F.lit("active"))
                .withColumn("processing_version", F.lit(processing_version))
                .withColumn("config_hash", F.lit(config_hash))
                .withColumn("pipeline_run_id", F.lit(pipeline_run_id))
            )
            dep_pdf = (
                dep_sdf.select(list(GOLD_DEPENDENCY_SCHEMA.columns))
                .orderBy("importer_code", "commodity_code", "hs_regime", "year", "rank")
                .toPandas()
            )

        # Preserve explicit zero_reported and unavailable bilateral rows via compute_supplier_shares
        non_active_df = bilateral_df[
            (bilateral_df["value_status"].astype(str) != "reported")
            | bilateral_df["trade_value_usd"].isna()
            | (bilateral_df["trade_value_usd"].astype(float) == 0.0)
        ]
        if not non_active_df.empty:
            non_active_dep = compute_supplier_shares(
                non_active_df,
                processing_version=processing_version,
                config_hash=config_hash,
                pipeline_run_id=pipeline_run_id,
            )
            if not dep_pdf.empty:
                active_keys = set(
                    zip(
                        dep_pdf["importer_code"],
                        dep_pdf["commodity_code"],
                        dep_pdf["hs_regime"],
                        dep_pdf["supplier_code"],
                        dep_pdf["year"],
                        strict=True,
                    )
                )
                keep_na = [
                    (
                        int(r.importer_code),
                        str(r.commodity_code),
                        str(r.hs_regime),
                        int(r.supplier_code),
                        int(r.year),
                    )
                    not in active_keys
                    for r in non_active_dep.itertuples(index=False)
                ]
                non_active_dep = non_active_dep[keep_na]
            dep_pdf = (
                non_active_dep
                if dep_pdf.empty
                else pd.concat([dep_pdf, non_active_dep], ignore_index=True)
            )
            dep_pdf = dep_pdf.sort_values(
                ["importer_code", "commodity_code", "hs_regime", "year", "rank", "supplier_code"],
                ascending=[True, True, True, True, True, True],
                na_position="last",
            ).reset_index(drop=True)
        dep_pdf["rank"] = pd.Series(dep_pdf["rank"], dtype="Int64")

        conc_pdf = compute_concentration_metrics(
            dep_pdf,
            processing_version=processing_version,
            config_hash=config_hash,
            pipeline_run_id=pipeline_run_id,
        )
        info = SparkExecutionInfo(
            used_spark=True,
            master=spark_master,
            app_name="tradelens-gold",
            spark_version=spark.version,
            shuffle_partitions=shuffle_partitions,
            java_version_major=java_major,
        )
    return dep_pdf, conc_pdf, info


def _compute_dependency_and_concentration_pandas(
    bilateral_df: pd.DataFrame,
    *,
    processing_version: str,
    config_hash: str,
    pipeline_run_id: str,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Compute identical Gold dependency and concentration via tradelens.analytics."""
    dep_df = compute_supplier_shares(
        bilateral_df,
        processing_version=processing_version,
        config_hash=config_hash,
        pipeline_run_id=pipeline_run_id,
    )
    conc_df = compute_concentration_metrics(
        dep_df,
        processing_version=processing_version,
        config_hash=config_hash,
        pipeline_run_id=pipeline_run_id,
    )
    return (
        dep_df[list(GOLD_DEPENDENCY_SCHEMA.columns)],
        conc_df[list(GOLD_CONCENTRATION_SCHEMA.columns)],
    )


def _append_empty_concentration_slices(
    conc_df: pd.DataFrame,
    silver_df: pd.DataFrame,
    configured_importer_codes: set[int],
    *,
    processing_version: str,
    config_hash: str,
    pipeline_run_id: str,
) -> pd.DataFrame:
    """Emit NULL-metric concentration rows when an observed import slice has 0 active suppliers."""
    if silver_df.empty:
        return conc_df

    imp_rows = silver_df[
        (silver_df["flow"].astype(str) == "import")
        & (silver_df["reporter_code"].isin(configured_importer_codes))
        & (silver_df["commodity_code_harmonized"].notna())
    ]
    if imp_rows.empty:
        return conc_df

    existing = (
        set(
            zip(
                conc_df["importer_code"],
                conc_df["commodity_code"],
                conc_df["hs_regime"],
                conc_df["year"],
                strict=True,
            )
        )
        if not conc_df.empty
        else set()
    )
    extra_rows: list[dict[str, Any]] = []
    seen_slices = imp_rows[
        ["reporter_code", "reporter_iso3", "commodity_code", "hs_regime", "year"]
    ].drop_duplicates()
    for r in seen_slices.itertuples(index=False):
        key = (int(r.reporter_code), str(r.commodity_code), str(r.hs_regime), int(r.year))
        if key in existing:
            continue
        extra_rows.append(
            {
                "importer_code": key[0],
                "importer_iso3": str(r.reporter_iso3),
                "commodity_code": key[1],
                "hs_regime": key[2],
                "year": key[3],
                "total_import_value_usd": None,
                "hhi": None,
                "top1_share": None,
                "top3_share": None,
                "supplier_count": 0,
                "missing_supplier_count": 0,
                "reported_zero_count": 0,
                "processing_version": processing_version,
                "config_hash": config_hash,
                "pipeline_run_id": pipeline_run_id,
            }
        )
    if not extra_rows:
        return conc_df
    combined = pd.concat([conc_df, pd.DataFrame(extra_rows)], ignore_index=True)
    return combined.sort_values(
        ["importer_code", "commodity_code", "hs_regime", "year"]
    ).reset_index(drop=True)


def _compute_trends(
    dep_df: pd.DataFrame,
    *,
    conc_df: pd.DataFrame | None = None,
    processing_version: str,
    config_hash: str,
    pipeline_run_id: str,
) -> pd.DataFrame:
    """Delegate YoY growth, share/rank changes, entry/exit, and volatility to analytics."""
    observed_years: dict[tuple[int, str, str], set[int]] = {}
    if conc_df is not None and not conc_df.empty:
        for row in conc_df.itertuples(index=False):
            key = (int(row.importer_code), str(row.commodity_code), str(row.hs_regime))
            observed_years.setdefault(key, set()).add(int(row.year))
    out = compute_historical_trends(
        dep_df,
        observed_years_by_slice=observed_years or None,
        processing_version=processing_version,
        config_hash=config_hash,
        pipeline_run_id=pipeline_run_id,
    )
    return out[list(GOLD_TRENDS_SCHEMA.columns)]


def _compute_exporters(
    silver_df: pd.DataFrame,
    *,
    dep_df: pd.DataFrame,
    ctx: LoadedIngestionContext,
    processing_version: str,
    config_hash: str,
    pipeline_run_id: str,
) -> pd.DataFrame:
    """Delegate exporter discovery, ranking, and Section 9.2 labels to analytics."""
    selected_by_cmd: dict[str, dict[int, tuple[str, bool]]] = {}
    for cmd, cinfo in ctx.reporters_raw.get("commodities", {}).items():
        pool: dict[int, tuple[str, bool]] = {}
        for item in cinfo.get("selected_exporters", []):
            ec = int(item["reporter_code"])
            iso = str(item["reporter_iso3"]).upper()
            hub = bool(item.get("is_reexport_hub", False))
            pool[ec] = (iso, hub)
        selected_by_cmd[str(cmd)] = pool

    hs_cmds = ctx.hs_mappings_raw.get("commodities", {})
    primary_regime_by_cy: dict[tuple[str, int], str] = {}
    for cmd in ctx.commodity_codes:
        crule = hs_cmds.get(cmd, {})
        for yr in ctx.config.scope.years:
            if "yearly_rules" in crule:
                yr_info = crule["yearly_rules"].get(yr) or crule["yearly_rules"].get(str(yr))
                if yr_info and "active_regime" in yr_info:
                    primary_regime_by_cy[(cmd, yr)] = str(yr_info["active_regime"])
                    continue
            primary_regime_by_cy[(cmd, yr)] = str(crule.get("target_regime", "UNKNOWN"))

    importers = [
        (int(imp["reporter_code"]), str(imp["reporter_iso3"]).upper()) for imp in ctx.importers
    ]
    out = compute_exporter_discovery(
        silver_df,
        dep_df,
        importers=importers,
        commodity_codes=list(ctx.commodity_codes),
        years=list(ctx.config.scope.years),
        selected_top90_by_cmd=selected_by_cmd,
        primary_regime_by_cy=primary_regime_by_cy,
        processing_version=processing_version,
        config_hash=config_hash,
        pipeline_run_id=pipeline_run_id,
    )
    return out[list(GOLD_EXPORTERS_SCHEMA.columns)]


def _compute_simulation_inputs(
    dep_df: pd.DataFrame,
    conc_df: pd.DataFrame,
    exporters_df: pd.DataFrame,
    *,
    processing_version: str,
    config_hash: str,
    pipeline_run_id: str,
) -> pd.DataFrame:
    """Package deterministic baseline suppliers and candidate pools per (imp, cmd, regime, yr)."""
    cols = list(GOLD_SIMULATION_INPUTS_SCHEMA.columns)
    if conc_df.empty:
        return pd.DataFrame(columns=cols)

    dep_groups: dict[tuple[int, str, str, int], list[dict[str, Any]]] = {}
    existing_sets: dict[tuple[int, str, str, int], set[int]] = {}
    if not dep_df.empty:
        for row in dep_df.itertuples(index=False):
            if hasattr(row, "observation_status") and row.observation_status != "active":
                continue
            key = (
                int(row.importer_code),
                str(row.commodity_code),
                str(row.hs_regime),
                int(row.year),
            )
            existing_sets.setdefault(key, set()).add(int(row.supplier_code))
            dep_groups.setdefault(key, []).append(
                {
                    "supplier_code": int(row.supplier_code),
                    "supplier_iso3": str(row.supplier_iso3),
                    "supplier_type": str(row.supplier_type),
                    "import_value_usd": float(row.import_value_usd),
                    "net_weight_kg": None
                    if pd.isna(row.net_weight_kg)
                    else float(row.net_weight_kg),
                    "share": None if pd.isna(row.share) else float(row.share),
                    "rank": int(row.rank),
                    "is_reexport_hub": bool(row.is_reexport_hub),
                }
            )

    exp_groups: dict[tuple[int, str, str, int], list[dict[str, Any]]] = {}
    if not exporters_df.empty:
        for row in exporters_df.itertuples(index=False):
            key = (
                int(row.importer_code),
                str(row.commodity_code),
                str(row.hs_regime),
                int(row.year),
            )
            existing = existing_sets.get(key, set())
            ec = int(row.exporter_code)
            exp_groups.setdefault(key, []).append(
                {
                    "exporter_code": ec,
                    "exporter_iso3": str(row.exporter_iso3),
                    "exporter_type": str(row.exporter_type),
                    "world_exports_usd": None
                    if pd.isna(row.world_exports_usd)
                    else float(row.world_exports_usd),
                    "exports_to_importer_usd": None
                    if pd.isna(row.exports_to_importer_usd)
                    else float(row.exports_to_importer_usd),
                    "divertible_base_usd": None
                    if pd.isna(row.divertible_base_usd)
                    else float(row.divertible_base_usd),
                    "exporter_rank": None if pd.isna(row.exporter_rank) else int(row.exporter_rank),
                    "world_export_share": None
                    if pd.isna(row.world_export_share)
                    else float(row.world_export_share),
                    "cumulative_world_share": None
                    if pd.isna(row.cumulative_world_share)
                    else float(row.cumulative_world_share),
                    "availability_status": str(row.availability_status),
                    "is_reexport_hub": bool(row.is_reexport_hub),
                    "in_top90_pool": bool(row.in_top90_pool),
                    "in_dynamic_top90": bool(row.in_dynamic_top90),
                    "is_existing_supplier": ec in existing,
                    "supplier_label": str(row.supplier_label),
                }
            )

    out_rows: list[dict[str, Any]] = []
    for row in conc_df.itertuples(index=False):
        key = (int(row.importer_code), str(row.commodity_code), str(row.hs_regime), int(row.year))
        sups = sorted(dep_groups.get(key, []), key=lambda x: (x["rank"], x["supplier_code"]))
        cands = sorted(exp_groups.get(key, []), key=lambda x: x["exporter_code"])
        out_rows.append(
            {
                "importer_code": key[0],
                "importer_iso3": str(row.importer_iso3),
                "commodity_code": key[1],
                "hs_regime": key[2],
                "year": key[3],
                "baseline_total_import_usd": None
                if pd.isna(row.total_import_value_usd)
                else float(row.total_import_value_usd),
                "active_supplier_count": int(row.supplier_count),
                "candidate_pool_size": len(cands),
                "baseline_suppliers_json": json.dumps(sups, sort_keys=True, separators=(",", ":")),
                "candidate_pool_json": json.dumps(cands, sort_keys=True, separators=(",", ":")),
                "processing_version": processing_version,
                "config_hash": config_hash,
                "pipeline_run_id": pipeline_run_id,
            }
        )

    return pd.DataFrame(out_rows)[cols]


def _compute_backtesting_datasets(
    dep_df: pd.DataFrame,
    *,
    processing_version: str,
    config_hash: str,
    pipeline_run_id: str,
) -> pd.DataFrame:
    """Prepare no-leakage baseline & observation supplier mixes for Ukraine 2022 sunflower oil."""
    cols = list(GOLD_BACKTESTING_SCHEMA.columns)
    if dep_df.empty:
        return pd.DataFrame(columns=cols)

    event_name = "ukraine_sunflower_oil_2022"
    target_cmds = {"151211", "151219"}
    sub = dep_df[
        (dep_df["importer_code"] == 699)
        & (dep_df["commodity_code"].isin(target_cmds))
        & (
            dep_df["observation_status"].eq("active")
            if "observation_status" in dep_df.columns
            else dep_df["share"].notna()
        )
    ].copy()
    if sub.empty:
        return pd.DataFrame(columns=cols)

    baseline_end = 2021
    windows: list[tuple[str, str, list[int], int]] = [
        ("baseline", "2019_2021_avg", [2019, 2020, 2021], 2021),
        ("baseline", "2021_only", [2021], 2021),
        ("observation", "2022", [2022], 2022),
        ("observation", "2023", [2023], 2023),
        ("observation", "2022_2023_avg", [2022, 2023], 2023),
    ]

    out_rows: list[dict[str, Any]] = []
    for w_type, w_name, yrs, anchor_year in windows:
        if w_type == "baseline" and any(y > baseline_end for y in yrs):
            raise PipelineError(f"Look-ahead leakage detected in baseline window {w_name}: {yrs}")
        w_df = sub[sub["year"].isin(yrs)]
        if w_df.empty:
            continue
        for cmd, cmd_grp in w_df.groupby("commodity_code", sort=True):
            # Average value and weight across years present in the window
            n_years = len(yrs)
            regime = str(cmd_grp["hs_regime"].iloc[0])
            sup_agg = cmd_grp.groupby(["supplier_code", "supplier_iso3"], as_index=False).agg(
                val_sum=("import_value_usd", "sum"),
                wgt_sum=("net_weight_kg", lambda s: s.sum(min_count=1)),
                is_hub=("is_reexport_hub", "max"),
            )
            sup_agg["import_value_usd"] = sup_agg["val_sum"] / float(n_years)
            sup_agg["net_weight_kg"] = np.where(
                sup_agg["wgt_sum"].notna(), sup_agg["wgt_sum"] / float(n_years), np.nan
            )
            tot_val = float(sup_agg["import_value_usd"].sum())
            wgt_non_null = sup_agg["net_weight_kg"].dropna()
            tot_wgt = float(wgt_non_null.sum()) if not wgt_non_null.empty else 0.0

            for r in sup_agg.itertuples(index=False):
                val = float(r.import_value_usd)
                wgt = None if pd.isna(r.net_weight_kg) else float(r.net_weight_kg)
                v_share = min(1.0, val / tot_val) if tot_val > 0.0 else None
                w_share = min(1.0, wgt / tot_wgt) if (wgt is not None and tot_wgt > 0.0) else None
                out_rows.append(
                    {
                        "event_name": event_name,
                        "window_type": w_type,
                        "window_name": w_name,
                        "importer_code": 699,
                        "importer_iso3": "IND",
                        "commodity_code": str(cmd),
                        "hs_regime": regime,
                        "supplier_code": int(r.supplier_code),
                        "supplier_iso3": str(r.supplier_iso3),
                        "year": anchor_year,
                        "import_value_usd": val,
                        "share": v_share,
                        "net_weight_kg": wgt,
                        "weight_share": w_share,
                        "is_reexport_hub": bool(r.is_hub),
                        "processing_version": processing_version,
                        "config_hash": config_hash,
                        "pipeline_run_id": pipeline_run_id,
                    }
                )

    if not out_rows:
        return pd.DataFrame(columns=cols)
    return (
        pd.DataFrame(out_rows)[cols]
        .sort_values(
            ["event_name", "window_type", "window_name", "commodity_code", "supplier_code"]
        )
        .reset_index(drop=True)
    )


def _write_gold_dataset(df: pd.DataFrame, target_dir: Path, *, partition_by_year: bool) -> None:
    """Atomically write Gold Parquet dataset replacing any previous files cleanly."""
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    staging_dir = Path(tempfile.mkdtemp(prefix=f".gold_{target_dir.name}_", dir=target_dir.parent))
    try:
        if df.empty or not partition_by_year:
            tbl = pa.Table.from_pandas(df, preserve_index=False)
            pq.write_table(tbl, staging_dir / "part-00000.parquet", compression="snappy")
        else:
            leaf_cols = [c for c in df.columns if c != "year"]
            for yr, part_df in df.groupby("year", sort=True):
                part_dir = staging_dir / f"year={int(yr)}"
                part_dir.mkdir(parents=True, exist_ok=True)
                tbl = pa.Table.from_pandas(part_df[leaf_cols], preserve_index=False)
                pq.write_table(tbl, part_dir / "part-00000.parquet", compression="snappy")
        _replace_directory_atomically(staging_dir, target_dir)
    except Exception:
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
        raise


def run_gold_processing(
    settings: Settings,
    ctx: LoadedIngestionContext | None = None,
    *,
    repo_root: Path | None = None,
    pipeline_run_id: str | None = None,
    use_spark: bool = True,
    spark_master: str = "local[*]",
    silver_trade_df: pd.DataFrame | None = None,
) -> tuple[dict[str, pd.DataFrame], GoldManifest]:
    """Compute, validate, and atomically write all six Gold Parquet datasets."""
    run_id = pipeline_run_id or (
        datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    )
    resolved_ctx = ctx or load_ingestion_context(repo_root=repo_root)
    config_hash = compute_config_hash(
        {
            "ingestion": resolved_ctx.config.model_dump(mode="json"),
            "processing_version": GOLD_PROCESSING_VERSION,
        }
    )

    data_root = settings.data_root
    silver_trade_dir = data_root / "silver/trade_records"
    gold_root = data_root / "gold"
    manifest_file = gold_root / "_manifest.json"

    if silver_trade_df is None:
        silver_df = pd.read_parquet(silver_trade_dir)
    else:
        silver_df = silver_trade_df.copy()
    if "flow" in silver_df.columns:
        silver_df["flow"] = silver_df["flow"].astype(str)

    configured_importers = {int(imp["reporter_code"]) for imp in resolved_ctx.importers}
    bilateral_df = _filter_bilateral_foreign_imports(silver_df, configured_importers)

    if use_spark:
        dep_df, conc_df, spark_info = _compute_dependency_and_concentration_spark(
            bilateral_df,
            processing_version=GOLD_PROCESSING_VERSION,
            config_hash=config_hash,
            pipeline_run_id=run_id,
            spark_master=spark_master,
        )
    else:
        dep_df, conc_df = _compute_dependency_and_concentration_pandas(
            bilateral_df,
            processing_version=GOLD_PROCESSING_VERSION,
            config_hash=config_hash,
            pipeline_run_id=run_id,
        )
        spark_info = SparkExecutionInfo(
            used_spark=False,
            master="none (pandas fixture mode)",
            app_name="tradelens-gold",
            spark_version=None,
            shuffle_partitions=0,
            java_version_major=None,
        )

    conc_df = _append_empty_concentration_slices(
        conc_df,
        silver_df,
        configured_importers,
        processing_version=GOLD_PROCESSING_VERSION,
        config_hash=config_hash,
        pipeline_run_id=run_id,
    )
    trends_df = _compute_trends(
        dep_df,
        conc_df=conc_df,
        processing_version=GOLD_PROCESSING_VERSION,
        config_hash=config_hash,
        pipeline_run_id=run_id,
    )
    exporters_df = _compute_exporters(
        silver_df,
        dep_df=dep_df,
        ctx=resolved_ctx,
        processing_version=GOLD_PROCESSING_VERSION,
        config_hash=config_hash,
        pipeline_run_id=run_id,
    )
    sim_inputs_df = _compute_simulation_inputs(
        dep_df,
        conc_df,
        exporters_df,
        processing_version=GOLD_PROCESSING_VERSION,
        config_hash=config_hash,
        pipeline_run_id=run_id,
    )
    backtesting_df = _compute_backtesting_datasets(
        dep_df,
        processing_version=GOLD_PROCESSING_VERSION,
        config_hash=config_hash,
        pipeline_run_id=run_id,
    )

    datasets: dict[str, tuple[pd.DataFrame, Any, bool]] = {
        "dependency": (dep_df, GOLD_DEPENDENCY_SCHEMA, True),
        "concentration": (conc_df, GOLD_CONCENTRATION_SCHEMA, False),
        "trends": (trends_df, GOLD_TRENDS_SCHEMA, True),
        "exporters": (exporters_df, GOLD_EXPORTERS_SCHEMA, True),
        "simulation_inputs": (sim_inputs_df, GOLD_SIMULATION_INPUTS_SCHEMA, False),
        "backtesting": (backtesting_df, GOLD_BACKTESTING_SCHEMA, False),
    }

    validated: dict[str, pd.DataFrame] = {}
    dataset_paths: dict[str, str] = {}
    row_counts: dict[str, int] = {}

    for name, (frame, schema, by_year) in datasets.items():
        clean = schema.validate(frame, lazy=True) if not frame.empty else frame
        target = gold_root / name
        _write_gold_dataset(clean, target, partition_by_year=by_year)
        validated[name] = clean
        dataset_paths[name] = str(target)
        row_counts[name] = len(clean)

    manifest = GoldManifest(
        pipeline_run_id=run_id,
        generated_utc=datetime.now(UTC).isoformat(),
        processing_version=GOLD_PROCESSING_VERSION,
        config_hash=config_hash,
        spark_info=spark_info.to_dict(),
        row_counts=row_counts,
        dataset_paths=dataset_paths,
        manifest_path=str(manifest_file),
    )
    atomic_write_json(manifest_file, manifest.to_dict())
    logger.info("Gold processing complete: counts=%s", row_counts)
    return validated, manifest
