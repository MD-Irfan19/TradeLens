"""Alembic upgrade runner and idempotent Parquet-to-PostgreSQL loader."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
from alembic import command
from alembic.config import Config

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
from tradelens.database.repositories import (
    DatabaseLoadSummary,
    build_supplier_metrics_frame,
    bulk_upsert_backtest_inputs,
    bulk_upsert_economic_indicators,
    bulk_upsert_global_exporter_metrics,
    bulk_upsert_supplier_metrics,
    bulk_upsert_trade_records,
    upsert_ingestion_runs,
    upsert_pipeline_run_and_quality,
    upsert_reference_tables,
)
from tradelens.database.session import create_db_engine
from tradelens.ingestion.config import load_ingestion_context
from tradelens.quality import SILVER_PROCESSING_VERSION

_DEFAULT_ALEMBIC_INI = Path(__file__).resolve().parents[3] / "alembic.ini"


def run_alembic_upgrade(
    *,
    database_url: str | None = None,
    schema: str | None = None,
    alembic_ini: Path | None = None,
) -> None:
    """Apply Alembic migrations cleanly up to head."""
    ini_path = alembic_ini if (alembic_ini and alembic_ini.is_file()) else _DEFAULT_ALEMBIC_INI
    cfg = Config(str(ini_path))
    if database_url:
        cfg.set_main_option("sqlalchemy.url", database_url)
    if schema:
        cfg.set_main_option("tradelens.schema", schema)
    command.upgrade(cfg, "head")


def load_database(
    settings: Settings,
    *,
    repo_root: Path | None = None,
    schema: str | None = None,
    upgrade: bool = True,
) -> DatabaseLoadSummary:
    """Validate Silver/Gold Parquet schemas and idempotently bulk-load PostgreSQL."""
    started = datetime.now(UTC)
    root = repo_root or Path(".")
    ctx = load_ingestion_context(repo_root=root)
    data_root = settings.data_root

    db_url = settings.database_url.get_secret_value()
    if upgrade:
        candidate_ini = root / "alembic.ini"
        run_alembic_upgrade(
            database_url=db_url,
            schema=schema,
            alembic_ini=candidate_ini if candidate_ini.is_file() else _DEFAULT_ALEMBIC_INI,
        )

    engine = create_db_engine(database_url=db_url, schema=schema)
    try:
        silver_trade_df = pd.read_parquet(data_root / "silver/trade_records")
        if "flow" in silver_trade_df.columns:
            silver_trade_df["flow"] = silver_trade_df["flow"].astype(str)
        if "dq_flags" in silver_trade_df.columns:
            silver_trade_df["dq_flags"] = [list(x) for x in silver_trade_df["dq_flags"]]
        silver_trade_df = SILVER_TRADE_SCHEMA.validate(silver_trade_df, lazy=True)

        silver_econ_path = data_root / "silver/economic_indicators/economic_indicators.parquet"
        silver_econ_df = pd.read_parquet(silver_econ_path)
        silver_econ_df = SILVER_ECONOMIC_SCHEMA.validate(silver_econ_df, lazy=True)

        gold_root = data_root / "gold"
        dep_df = GOLD_DEPENDENCY_SCHEMA.validate(
            pd.read_parquet(gold_root / "dependency"), lazy=True
        )
        conc_df = GOLD_CONCENTRATION_SCHEMA.validate(
            pd.read_parquet(gold_root / "concentration"), lazy=True
        )
        trends_df = GOLD_TRENDS_SCHEMA.validate(pd.read_parquet(gold_root / "trends"), lazy=True)
        exporters_df = GOLD_EXPORTERS_SCHEMA.validate(
            pd.read_parquet(gold_root / "exporters"), lazy=True
        )
        GOLD_SIMULATION_INPUTS_SCHEMA.validate(
            pd.read_parquet(gold_root / "simulation_inputs"), lazy=True
        )
        backtesting_df = GOLD_BACKTESTING_SCHEMA.validate(
            pd.read_parquet(gold_root / "backtesting"), lazy=True
        )
        validated_gold = [
            "dependency",
            "concentration",
            "trends",
            "exporters",
            "simulation_inputs",
            "backtesting",
        ]

        quality_report = json.loads(
            (data_root / "silver/quality/quality_report.json").read_text(encoding="utf-8")
        )
        silver_manifest = json.loads(
            (data_root / "silver/_manifest.json").read_text(encoding="utf-8")
        )
        pipeline_run_id = str(silver_manifest["pipeline_run_id"])
        config_hash = str(silver_manifest["config_hash"])

        all_results = upsert_reference_tables(
            engine,
            reporters_cfg=ctx.reporters_raw,
            commodities_cfg=ctx.commodities_raw,
            hs_mappings_cfg=ctx.hs_mappings_raw,
            silver_trade_df=silver_trade_df,
            silver_econ_df=silver_econ_df,
        )

        run_ids = set(silver_trade_df["source_run_id"].astype(str)) | set(
            silver_econ_df["source_run_id"].astype(str)
        )
        all_results.append(
            upsert_ingestion_runs(
                engine,
                run_ids=sorted(run_ids),
                runs_dir=data_root / ctx.config.storage.summaries_dir,
            )
        )

        all_results.extend(
            upsert_pipeline_run_and_quality(
                engine,
                pipeline_run_id=pipeline_run_id,
                stage="silver_gold_load",
                config_hash=config_hash,
                input_manifest_hash=config_hash,
                output_hash=None,
                status="completed",
                input_rows=int(silver_manifest.get("bronze_comtrade_rows", len(silver_trade_df))),
                output_rows=len(silver_trade_df),
                rejected_rows=int(quality_report.get("invalid_records", 0)),
                processing_version=SILVER_PROCESSING_VERSION,
                quality_report=quality_report,
                spark_info=silver_manifest.get("spark_info", {}),
                started_utc=datetime.fromisoformat(str(silver_manifest["generated_utc"])),
                finished_utc=datetime.now(UTC),
            )
        )

        all_results.append(bulk_upsert_trade_records(engine, silver_trade_df))
        all_results.append(bulk_upsert_economic_indicators(engine, silver_econ_df))

        supplier_metrics_df = build_supplier_metrics_frame(
            dep_df=dep_df,
            conc_df=conc_df,
            trends_df=trends_df,
            pipeline_run_id=pipeline_run_id,
        )
        all_results.append(bulk_upsert_supplier_metrics(engine, supplier_metrics_df))
        all_results.append(
            bulk_upsert_global_exporter_metrics(
                engine, exporters_df, pipeline_run_id=pipeline_run_id
            )
        )
        all_results.append(
            bulk_upsert_backtest_inputs(engine, backtesting_df, pipeline_run_id=pipeline_run_id)
        )
    finally:
        engine.dispose()

    finished = datetime.now(UTC)
    return DatabaseLoadSummary(
        started_utc=started.isoformat(),
        finished_utc=finished.isoformat(),
        schema=schema or "public",
        validated_gold_datasets=validated_gold,
        table_results=all_results,
        total_inserted=sum(r.inserted for r in all_results),
        total_updated=sum(r.updated for r in all_results),
        total_skipped=sum(r.skipped for r in all_results),
        total_rejected=sum(r.rejected for r in all_results),
    )
