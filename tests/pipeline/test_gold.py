"""Tests for Stage 3.4 Gold transformations across all six datasets."""

import json
from pathlib import Path

import pandas as pd
import pytest

from tradelens.common.settings import Settings
from tradelens.ingestion.config import LoadedIngestionContext, load_ingestion_context
from tradelens.pipeline.gold import run_gold_processing


def _make_ctx(tmp_path: Path) -> tuple[Settings, LoadedIngestionContext]:
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    (cfg_dir / "reporters.yaml").write_text(
        """
version: '1.0'
importers:
  primary:
    reporter_code: 699
    reporter_iso3: IND
    reporter_desc: India
    entity_type: country
  additional: []
unique_selected_exporters:
  - reporter_code: 804
    reporter_iso3: UKR
    reporter_desc: Ukraine
    entity_type: country
    is_reexport_hub: false
  - reporter_code: 32
    reporter_iso3: ARG
    reporter_desc: Argentina
    entity_type: country
    is_reexport_hub: false
  - reporter_code: 528
    reporter_iso3: NLD
    reporter_desc: Netherlands
    entity_type: country
    is_reexport_hub: true
commodities:
  '151211':
    selected_exporters:
      - reporter_code: 804
        reporter_iso3: UKR
        is_reexport_hub: false
      - reporter_code: 32
        reporter_iso3: ARG
        is_reexport_hub: false
      - reporter_code: 528
        reporter_iso3: NLD
        is_reexport_hub: true
""",
        encoding="utf-8",
    )
    (cfg_dir / "commodities.yaml").write_text(
        """
version: '1.0'
commodities:
  - code: '151211'
    level: 6
    description: Sunflower oil crude
    role: backtest_primary
    hs_regime: H2_H6_1TO1
""",
        encoding="utf-8",
    )
    (cfg_dir / "hs_mappings.yaml").write_text(
        """
version: '1.0'
commodities:
  '151211':
    target_regime: H2_H6_1TO1
    compatible_editions: [H4, H5, H6]
""",
        encoding="utf-8",
    )
    (cfg_dir / "ingestion.yaml").write_text(
        """
version: '1.0'
phase: Phase 2
references:
  reporters: config/reporters.yaml
  commodities: config/commodities.yaml
  hs_mappings: config/hs_mappings.yaml
scope:
  years: [2021, 2022]
sources:
  comtrade:
    enabled: true
  world_bank:
    enabled: false
    indicators: [NY.GDP.MKTP.CD]
storage:
  comtrade_bronze_subdir: bronze/comtrade
  world_bank_bronze_subdir: bronze/world_bank
  checkpoint_path: cache/ingestion_checkpoints.json
  lock_path: cache/ingestion.lock
  call_state_path: cache/comtrade_daily_calls.json
  summaries_dir: cache/ingestion_runs
""",
        encoding="utf-8",
    )
    settings = Settings(data_root=tmp_path / "data", log_dir=tmp_path / "logs")
    ctx = load_ingestion_context(repo_root=tmp_path)
    return settings, ctx


def _silver_row(
    idx: int,
    *,
    rc: int,
    riso: str,
    pc: int,
    piso: str,
    ptype: str,
    flow: str,
    year: int,
    val: float | None,
    wgt: float | None = 100.0,
    status: str = "reported",
    hub: bool = False,
) -> dict:
    return {
        "observation_id": f"{idx:064x}",
        "reporter_code": rc,
        "reporter_iso3": riso,
        "partner_code": pc,
        "partner_iso3": piso,
        "partner_type": ptype,
        "partner2_code": 0,
        "customs_code": "C00",
        "mot_code": 0,
        "flow": flow,
        "year": year,
        "period_basis": "calendar",
        "classification": "H5" if year == 2021 else "H6",
        "commodity_code": "151211",
        "commodity_code_harmonized": "151211",
        "hs_regime": "H2_H6_1TO1",
        "trade_value_usd": val,
        "net_weight_kg": wgt,
        "quantity": wgt,
        "quantity_unit": "kg",
        "value_status": status,
        "is_mirror_fallback": False,
        "is_reexport_hub": hub,
        "source_is_aggregate": ptype == "world_aggregate",
        "source_is_reported": True,
        "legacy_estimation_flag": 0,
        "is_qty_estimated": False,
        "is_net_wgt_estimated": False,
        "mirror_ratio": None,
        "mirror_status": "matched",
        "dq_flags": [],
        "source_run_id": "run-1",
        "source_request_hash": "a" * 64,
        "processing_version": "0.3.0",
        "pipeline_run_id": "sil-1",
    }


def _fixture_silver_df() -> pd.DataFrame:
    rows = [
        # 2021 IND imports: UKR 600, ARG 300, NLD 100; plus World 1000 (must NOT enter sum!)
        _silver_row(
            1,
            rc=699,
            riso="IND",
            pc=0,
            piso="W00",
            ptype="world_aggregate",
            flow="import",
            year=2021,
            val=1000.0,
        ),
        _silver_row(
            2,
            rc=699,
            riso="IND",
            pc=804,
            piso="UKR",
            ptype="country",
            flow="import",
            year=2021,
            val=600.0,
        ),
        _silver_row(
            3,
            rc=699,
            riso="IND",
            pc=32,
            piso="ARG",
            ptype="country",
            flow="import",
            year=2021,
            val=300.0,
        ),
        _silver_row(
            4,
            rc=699,
            riso="IND",
            pc=528,
            piso="NLD",
            ptype="country",
            flow="import",
            year=2021,
            val=100.0,
            hub=True,
        ),
        # 2022 IND imports: UKR exits (absent!), ARG 400 (continues), RUS? no, NLD absent (exit)
        _silver_row(
            5,
            rc=699,
            riso="IND",
            pc=32,
            piso="ARG",
            ptype="country",
            flow="import",
            year=2022,
            val=400.0,
        ),
        # 2021 Exporter side: ARG world=1000, IND=300 -> W=700; NLD world=50 < 100 -> negative!
        _silver_row(
            6,
            rc=32,
            riso="ARG",
            pc=0,
            piso="W00",
            ptype="world_aggregate",
            flow="export",
            year=2021,
            val=1000.0,
        ),
        _silver_row(
            7,
            rc=32,
            riso="ARG",
            pc=699,
            piso="IND",
            ptype="country",
            flow="export",
            year=2021,
            val=300.0,
        ),
        _silver_row(
            8,
            rc=528,
            riso="NLD",
            pc=0,
            piso="W00",
            ptype="world_aggregate",
            flow="export",
            year=2021,
            val=50.0,
            hub=True,
        ),
        _silver_row(
            9,
            rc=528,
            riso="NLD",
            pc=699,
            piso="IND",
            ptype="country",
            flow="export",
            year=2021,
            val=100.0,
            hub=True,
        ),
        # UKR 2021 world exists, bilateral missing -> missing_bilateral_exports (NOT zero!)
        _silver_row(
            10,
            rc=804,
            riso="UKR",
            pc=0,
            piso="W00",
            ptype="world_aggregate",
            flow="export",
            year=2021,
            val=2000.0,
        ),
    ]
    return pd.DataFrame(rows)


def test_gold_all_six_datasets_and_null_rules(tmp_path: Path) -> None:
    settings, ctx = _make_ctx(tmp_path)
    silver_df = _fixture_silver_df()

    datasets, manifest = run_gold_processing(
        settings, ctx, pipeline_run_id="gold-1", use_spark=False, silver_trade_df=silver_df
    )

    assert set(datasets.keys()) == {
        "dependency",
        "concentration",
        "trends",
        "exporters",
        "simulation_inputs",
        "backtesting",
    }

    # 1. Dependency excludes world aggregate -> 2021 total=1000 (not 2000!)
    dep = datasets["dependency"]
    dep21 = dep[dep["year"] == 2021].sort_values("rank")
    assert len(dep21) == 3
    assert dep21["import_value_usd"].sum() == 1000.0
    assert pytest.approx(dep21["share"].tolist()) == [0.6, 0.3, 0.1]
    assert dep21["rank"].tolist() == [1, 2, 3]

    # 2. Concentration hand-check: 10000 * (0.36 + 0.09 + 0.01) = 4600.0
    conc = datasets["concentration"]
    c21 = conc[conc["year"] == 2021].iloc[0]
    assert pytest.approx(c21["hhi"]) == 4600.0
    assert pytest.approx(c21["top1_share"]) == 0.6
    assert pytest.approx(c21["top3_share"]) == 1.0
    assert c21["supplier_count"] == 3

    # 3. Trends: initial, continuing, and explicit exit rows with NULL value (never 0)
    trends = datasets["trends"]
    arg22 = trends[(trends["supplier_code"] == 32) & (trends["year"] == 2022)].iloc[0]
    assert arg22["entry_exit_flag"] == "continuing"
    assert pytest.approx(arg22["yoy_growth"]) == (400.0 - 300.0) / 300.0
    ukr22 = trends[(trends["supplier_code"] == 804) & (trends["year"] == 2022)].iloc[0]
    assert ukr22["entry_exit_flag"] == "exit"
    assert pd.isna(ukr22["import_value_usd"])

    # 4. Exporters: ARG=700, NLD negative_divertible_base -> NULL, UKR missing_bilateral -> NULL
    exp = datasets["exporters"]
    exp21 = exp[exp["year"] == 2021].set_index("exporter_code")
    assert exp21.loc[32, "availability_status"] == "available"
    assert exp21.loc[32, "divertible_base_usd"] == 700.0
    assert exp21.loc[528, "availability_status"] == "negative_divertible_base"
    assert pd.isna(exp21.loc[528, "divertible_base_usd"])
    assert exp21.loc[804, "availability_status"] == "missing_bilateral_exports"
    assert pd.isna(exp21.loc[804, "divertible_base_usd"])

    # 5. Simulation inputs
    sim = datasets["simulation_inputs"]
    s21 = sim[sim["year"] == 2021].iloc[0]
    assert len(json.loads(s21["baseline_suppliers_json"])) == 3
    assert len(json.loads(s21["candidate_pool_json"])) == 3

    # 6. Backtesting baseline (year <= 2021) vs observation (2022+)
    bt = datasets["backtesting"]
    assert set(bt["window_type"]) == {"baseline", "observation"}
    assert bt[bt["window_type"] == "baseline"]["year"].max() <= 2021

    # Rerun must replace deterministically without duplicate files
    datasets2, _ = run_gold_processing(
        settings, ctx, pipeline_run_id="gold-1", use_spark=False, silver_trade_df=silver_df
    )
    assert len(pd.read_parquet(manifest.dataset_paths["dependency"])) == len(dep)
    pd.testing.assert_frame_equal(datasets["concentration"], datasets2["concentration"])


def test_gold_empty_active_suppliers_produces_null_hhi_never_zero(tmp_path: Path) -> None:
    settings, ctx = _make_ctx(tmp_path)
    # Only a missing trade value row exists for 2021
    silver_df = pd.DataFrame(
        [
            _silver_row(
                1,
                rc=699,
                riso="IND",
                pc=804,
                piso="UKR",
                ptype="country",
                flow="import",
                year=2021,
                val=None,
                status="missing",
            )
        ]
    )
    datasets, _ = run_gold_processing(
        settings, ctx, pipeline_run_id="gold-empty", use_spark=False, silver_trade_df=silver_df
    )
    dep = datasets["dependency"]
    assert len(dep) == 1
    assert dep.iloc[0]["observation_status"] == "unavailable"
    assert pd.isna(dep.iloc[0]["import_value_usd"])
    assert pd.isna(dep.iloc[0]["share"])
    assert pd.isna(dep.iloc[0]["rank"])

    conc = datasets["concentration"]
    assert len(conc) == 1
    row = conc.iloc[0]
    assert row["supplier_count"] == 0
    assert row["missing_supplier_count"] == 1
    assert row["reported_zero_count"] == 0
    assert pd.isna(row["hhi"])
    assert pd.isna(row["top1_share"])
    assert pd.isna(row["top3_share"])


@pytest.mark.spark
def test_gold_spark_matches_pandas_and_is_idempotent(tmp_path: Path) -> None:
    settings, ctx = _make_ctx(tmp_path)
    silver_df = _fixture_silver_df()

    pd_datasets, _ = run_gold_processing(
        settings, ctx, pipeline_run_id="gold-same", use_spark=False, silver_trade_df=silver_df
    )
    sp_datasets, sp_manifest = run_gold_processing(
        settings,
        ctx,
        pipeline_run_id="gold-same",
        use_spark=True,
        spark_master="local[1]",
        silver_trade_df=silver_df,
    )
    assert sp_manifest.spark_info["used_spark"] is True
    pd.testing.assert_frame_equal(
        pd_datasets["dependency"].drop(columns=["net_weight_kg"]),
        sp_datasets["dependency"].drop(columns=["net_weight_kg"]),
    )
    pd.testing.assert_frame_equal(pd_datasets["concentration"], sp_datasets["concentration"])

    # Verify idempotent Spark rerun on disk
    run_gold_processing(
        settings,
        ctx,
        pipeline_run_id="gold-same",
        use_spark=True,
        spark_master="local[1]",
        silver_trade_df=silver_df,
    )
    assert len(pd.read_parquet(sp_manifest.dataset_paths["dependency"])) == len(
        sp_datasets["dependency"]
    )
