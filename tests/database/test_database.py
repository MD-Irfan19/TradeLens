"""Database model unit tests and isolated-schema PostgreSQL integration tests."""

import json
import uuid
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import inspect, text
from sqlalchemy.exc import IntegrityError

from tradelens.common.settings import Settings, load_settings
from tradelens.database import (
    Base,
    TradeRecord,
    build_supplier_metrics_frame,
    bulk_upsert_supplier_metrics,
    create_db_engine,
    get_table_row_counts,
    load_database,
    reconstruct_simulation_inputs_from_db,
    run_alembic_upgrade,
    session_scope,
)
from tradelens.ingestion.archive import archive_response
from tradelens.ingestion.comtrade_client import build_comtrade_query_params
from tradelens.ingestion.config import LoadedIngestionContext, load_ingestion_context
from tradelens.ingestion.world_bank_client import (
    build_world_bank_endpoint,
    build_world_bank_query_params,
)
from tradelens.pipeline.bronze import run_bronze_processing
from tradelens.pipeline.gold import run_gold_processing
from tradelens.pipeline.silver import run_silver_processing

EXPECTED_TABLES = {
    "alembic_version",
    "backtest_inputs",
    "backtest_results",
    "commodities",
    "countries",
    "data_quality_results",
    "disruption_scenarios",
    "economic_indicators",
    "global_exporter_metrics",
    "hs_classifications",
    "hs_correspondence_mappings",
    "ingestion_runs",
    "pipeline_runs",
    "scenario_allocations",
    "scenario_results",
    "supplier_metrics",
    "trade_records",
}


def test_orm_metadata_contains_all_section8_tables() -> None:
    expected_orm = EXPECTED_TABLES - {"alembic_version"}
    assert expected_orm == set(Base.metadata.tables.keys())


def test_build_supplier_metrics_frame_preserves_null_concentration() -> None:
    dep = pd.DataFrame(
        [
            {
                "importer_code": 699,
                "importer_iso3": "IND",
                "commodity_code": "151211",
                "hs_regime": "H2_H6_1TO1",
                "supplier_code": 804,
                "supplier_iso3": "UKR",
                "supplier_type": "country",
                "year": 2021,
                "import_value_usd": 500.0,
                "net_weight_kg": None,
                "share": 1.0,
                "rank": 1,
                "is_reexport_hub": False,
                "processing_version": "0.3.0",
                "config_hash": "c",
                "pipeline_run_id": "p",
            }
        ]
    )
    conc = pd.DataFrame(
        [
            {
                "importer_code": 699,
                "importer_iso3": "IND",
                "commodity_code": "151211",
                "hs_regime": "H2_H6_1TO1",
                "year": 2021,
                "total_import_value_usd": 500.0,
                "hhi": 10000.0,
                "top1_share": 1.0,
                "top3_share": 1.0,
                "supplier_count": 1,
                "processing_version": "0.3.0",
                "config_hash": "c",
                "pipeline_run_id": "p",
            }
        ]
    )
    trends = pd.DataFrame(
        [
            {
                "importer_code": 699,
                "importer_iso3": "IND",
                "commodity_code": "151211",
                "hs_regime": "H2_H6_1TO1",
                "supplier_code": 804,
                "supplier_iso3": "UKR",
                "year": 2021,
                "import_value_usd": 500.0,
                "share": 1.0,
                "yoy_growth": None,
                "share_change": None,
                "entry_exit_flag": "initial",
                "volatility": None,
                "processing_version": "0.3.0",
                "config_hash": "c",
                "pipeline_run_id": "p",
            }
        ]
    )
    merged = build_supplier_metrics_frame(
        dep_df=dep, conc_df=conc, trends_df=trends, pipeline_run_id="p"
    )
    assert len(merged) == 1
    assert pd.isna(merged.iloc[0]["net_weight_kg"])
    assert pd.isna(merged.iloc[0]["yoy_growth"])
    assert merged.iloc[0]["hhi"] == 10000.0


def test_build_supplier_metrics_frame_preserves_empty_supplier_slice() -> None:
    empty_conc = pd.DataFrame(
        [
            {
                "importer_code": 699,
                "importer_iso3": "IND",
                "commodity_code": "151211",
                "hs_regime": "H2_H6_1TO1",
                "year": 2023,
                "total_import_value_usd": None,
                "hhi": None,
                "top1_share": None,
                "top3_share": None,
                "supplier_count": 0,
                "processing_version": "0.3.0",
                "config_hash": "c",
                "pipeline_run_id": "p",
            }
        ]
    )
    merged = build_supplier_metrics_frame(
        dep_df=pd.DataFrame(),
        conc_df=empty_conc,
        trends_df=pd.DataFrame(),
        pipeline_run_id="p",
    )
    assert len(merged) == 1
    assert merged.iloc[0]["entry_exit_flag"] == "empty_slice"
    assert merged.iloc[0]["supplier_code"] is None
    assert merged.iloc[0]["supplier_count"] == 0
    assert pd.isna(merged.iloc[0]["hhi"])


def _seed_db_test_workspace(
    tmp_path: Path, real_settings: Settings
) -> tuple[Settings, LoadedIngestionContext]:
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
commodities:
  '151211':
    selected_exporters:
      - reporter_code: 804
        reporter_iso3: UKR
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
  years: [2023]
sources:
  comtrade:
    enabled: true
    endpoint_url: https://comtradeapi.un.org/data/v1/get/C/A/HS
    request_patterns: [importer_bilateral]
    customs_code: C00
    mot_code: 0
    partner2_code: 0
    include_desc: true
    max_records: 500
    max_pages: 1
    rate_limit_seconds: 1.0
    daily_call_limit: 450
    max_retries: 1
  world_bank:
    enabled: true
    base_url: https://api.worldbank.org/v2
    indicators: [NY.GDP.MKTP.CD]
    per_page: 1000
    max_pages: 5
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
    data_root = tmp_path / "data"
    settings = Settings(
        comtrade_api_key=real_settings.comtrade_api_key,
        database_url=real_settings.database_url,
        data_root=data_root,
        log_dir=tmp_path / "logs",
    )
    ctx = load_ingestion_context(repo_root=tmp_path)

    def _row(pc: int, piso: str, desc: str) -> dict:
        return {
            "reporterCode": 699,
            "reporterISO": "IND",
            "reporterDesc": "India",
            "partnerCode": pc,
            "partnerISO": piso,
            "partnerDesc": desc,
            "partner2Code": 0,
            "partner2ISO": "W00",
            "partner2Desc": "World",
            "customsCode": "C00",
            "customsDesc": "All",
            "motCode": 0,
            "motDesc": "All",
            "typeCode": "C",
            "freqCode": "A",
            "flowCode": "M",
            "flowDesc": "Import",
            "period": "2023",
            "refPeriodId": 20230101,
            "refYear": 2023,
            "refMonth": 52,
            "classificationCode": "H6",
            "classificationSearchCode": "HS",
            "isOriginalClassification": True,
            "cmdCode": "151211",
            "cmdDesc": "Crude sunflower oil",
            "aggrLevel": 6,
            "isLeaf": True,
            "primaryValue": 500.0,
            "cifvalue": 500.0,
            "fobvalue": None,
            "netWgt": 250.0,
            "grossWgt": None,
            "qty": 250.0,
            "altQty": None,
            "qtyUnitCode": 8,
            "qtyUnitAbbr": "kg",
            "altQtyUnitCode": -1,
            "altQtyUnitAbbr": "N/A",
            "mosCode": "0",
            "isReported": pc != 0,
            "isAggregate": pc == 0,
            "legacyEstimationFlag": 0,
            "isQtyEstimated": False,
            "isNetWgtEstimated": False,
            "isGrossWgtEstimated": False,
            "isAltQtyEstimated": False,
        }

    ct_params = build_comtrade_query_params(
        cmd_code="151211", period=2023, flow_code="M", reporter_code=699, partner_code=None
    )
    archive_response(
        bronze_root=data_root / "bronze/comtrade",
        endpoint_url=ctx.config.sources.comtrade.endpoint_url,
        params=ct_params,
        raw_bytes=json.dumps(
            {"data": [_row(0, "W00", "World"), _row(804, "UKR", "Ukraine")]}
        ).encode("utf-8"),
        http_status=200,
        record_count=2,
        retry_count=0,
        elapsed_ms=10.0,
        page_index=1,
        provider="comtrade",
        ingestion_run_id="run-ct-1",
    )

    wb_endpoint = build_world_bank_endpoint(
        ctx.config.sources.world_bank.base_url, ["IND", "UKR"], "NY.GDP.MKTP.CD"
    )
    wb_params = build_world_bank_query_params(date_range="2023:2023", per_page=1000, page=1)
    wb_payload = [
        {"page": 1, "pages": 1, "per_page": 1000, "total": 2},
        [
            {
                "indicator": {"id": "NY.GDP.MKTP.CD", "value": "GDP (current US$)"},
                "country": {"id": "IN", "value": "India"},
                "countryiso3code": "IND",
                "date": "2023",
                "value": 3500000.0,
                "unit": "",
                "obs_status": "",
                "decimal": 0,
            },
            {
                "indicator": {"id": "NY.GDP.MKTP.CD", "value": "GDP (current US$)"},
                "country": {"id": "UA", "value": "Ukraine"},
                "countryiso3code": "UKR",
                "date": "2023",
                "value": None,
                "unit": "",
                "obs_status": "",
                "decimal": 0,
            },
        ],
    ]
    archive_response(
        bronze_root=data_root / "bronze/world_bank",
        endpoint_url=wb_endpoint,
        params=wb_params,
        raw_bytes=json.dumps(wb_payload).encode("utf-8"),
        http_status=200,
        record_count=2,
        retry_count=0,
        elapsed_ms=8.0,
        page_index=1,
        provider="world_bank",
        ingestion_run_id="run-wb-1",
        period_label="2023-2023",
    )
    return settings, ctx


@pytest.mark.integration
def test_alembic_upgrade_constraints_nulls_and_idempotent_reload(tmp_path: Path) -> None:
    """Verify full DDL migration, constraint rejection, NULLs, and idempotent reload."""
    real_settings = load_settings()
    db_url = real_settings.database_url.get_secret_value()
    test_schema = f"tradelens_test_{uuid.uuid4().hex[:10]}"

    admin_engine = create_db_engine(db_url)
    with admin_engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA {test_schema}"))

    try:
        run_alembic_upgrade(database_url=db_url, schema=test_schema)
        engine = create_db_engine(db_url, schema=test_schema)
        try:
            inspector = inspect(engine)
            assert set(inspector.get_table_names(schema=test_schema)) == EXPECTED_TABLES

            isolated_settings, ctx = _seed_db_test_workspace(tmp_path, real_settings)
            run_bronze_processing(isolated_settings, ctx)
            run_silver_processing(
                isolated_settings, ctx, pipeline_run_id="db-test-1", use_spark=False
            )
            run_gold_processing(
                isolated_settings, ctx, pipeline_run_id="db-test-1", use_spark=False
            )

            first = load_database(isolated_settings, repo_root=tmp_path, schema=test_schema)
            assert first.total_inserted > 0
            assert first.total_rejected == 0

            counts1 = get_table_row_counts(
                engine,
                [
                    "countries",
                    "commodities",
                    "trade_records",
                    "economic_indicators",
                    "supplier_metrics",
                    "global_exporter_metrics",
                    "backtest_inputs",
                    "data_quality_results",
                ],
            )
            assert counts1["trade_records"] == 2
            assert counts1["economic_indicators"] == 2
            assert counts1["backtest_inputs"] == 2
            assert counts1["data_quality_results"] == 10

            # Verify simulation_inputs lossless SQL reconstruction
            sim_parquet = pd.read_parquet(isolated_settings.data_root / "gold/simulation_inputs")
            sim_db = reconstruct_simulation_inputs_from_db(engine)
            assert len(sim_db) == len(sim_parquet) == 1
            assert (
                sim_db.iloc[0]["baseline_suppliers_json"]
                == sim_parquet.iloc[0]["baseline_suppliers_json"]
            )
            assert (
                sim_db.iloc[0]["candidate_pool_json"] == sim_parquet.iloc[0]["candidate_pool_json"]
            )

            # Verify backtest_inputs stores explicit event/window metadata matching Parquet
            with engine.connect() as conn:
                bt_rows = conn.execute(
                    text(
                        "SELECT event_name, window_type, window_name, "
                        "commodity_code, supplier_code FROM backtest_inputs "
                        "ORDER BY window_name"
                    )
                ).all()
            assert bt_rows == [
                ("ukraine_sunflower_oil_2022", "observation", "2022_2023_avg", "151211", 804),
                ("ukraine_sunflower_oil_2022", "observation", "2023", "151211", 804),
            ]

            # Empty-supplier concentration slice persists NULL HHI and reloads idempotently
            empty_sm_df = pd.DataFrame(
                [
                    {
                        "importer_code": 699,
                        "commodity_code": "151211",
                        "hs_regime": "H2_H6_1TO1",
                        "supplier_code": None,
                        "supplier_type": None,
                        "year": 2022,
                        "import_value_usd": None,
                        "net_weight_kg": None,
                        "share": None,
                        "rank": None,
                        "total_import_value_usd": None,
                        "hhi": None,
                        "top1_share": None,
                        "top3_share": None,
                        "supplier_count": 0,
                        "yoy_growth": None,
                        "share_change": None,
                        "entry_exit_flag": "empty_slice",
                        "volatility": None,
                        "is_reexport_hub": False,
                        "processing_version": "0.3.0",
                        "config_hash": "c",
                        "pipeline_run_id": "db-test-1",
                    }
                ]
            )
            e1 = bulk_upsert_supplier_metrics(engine, empty_sm_df)
            e2 = bulk_upsert_supplier_metrics(engine, empty_sm_df)
            assert (e1.inserted, e1.updated, e1.skipped) == (1, 0, 0)
            assert (e2.inserted, e2.updated, e2.skipped) == (0, 0, 1)
            with engine.connect() as conn:
                es_row = conn.execute(
                    text(
                        "SELECT hhi, supplier_count, entry_exit_flag FROM supplier_metrics "
                        "WHERE supplier_code IS NULL AND year = 2022"
                    )
                ).one()
                assert es_row[0] is None
                assert es_row[1] == 0
                assert es_row[2] == "empty_slice"
                conn.execute(
                    text("DELETE FROM supplier_metrics WHERE supplier_code IS NULL AND year = 2022")
                )
                conn.commit()

            # Verify quality JSON, Markdown, Parquet, and data_quality_results consistency
            qr_json = json.loads(
                (isolated_settings.data_root / "silver/quality/quality_report.json").read_text(
                    encoding="utf-8"
                )
            )
            assert qr_json["world_bank_missing_by_indicator"] == {"NY.GDP.MKTP.CD": 1}
            with engine.connect() as conn:
                wb_dq = conn.execute(
                    text(
                        "SELECT flagged_rows, metrics_json FROM data_quality_results "
                        "WHERE layer = 'world_bank' AND rule_id = 'rule_wb_1'"
                    )
                ).one()
                assert wb_dq[0] == 1
                assert json.loads(wb_dq[1])["missing_by_indicator"] == {"NY.GDP.MKTP.CD": 1}

            with engine.connect() as conn:
                ukr_val = conn.execute(
                    text(
                        "SELECT value, value_status FROM economic_indicators "
                        "WHERE country_code = 804"
                    )
                ).one()
                assert ukr_val[0] is None
                assert ukr_val[1] == "missing"

            second = load_database(
                isolated_settings, repo_root=tmp_path, schema=test_schema, upgrade=False
            )
            assert second.total_inserted == 0
            non_run_updates = sum(
                r.updated for r in second.table_results if r.table != "pipeline_runs"
            )
            assert non_run_updates == 0
            assert second.total_skipped + second.total_updated == first.total_inserted

            counts2 = get_table_row_counts(engine, list(counts1.keys()))
            assert counts1 == counts2

            # Foreign-key violation rejected
            with pytest.raises(IntegrityError), session_scope(engine) as sess:
                sess.add(
                    TradeRecord(
                        observation_id="bad" + "0" * 61,
                        reporter_code=999999,
                        partner_code=804,
                        partner_type="country",
                        partner2_code=0,
                        customs_code="C00",
                        mot_code=0,
                        flow="import",
                        year=2023,
                        period_basis="calendar",
                        classification="H6",
                        commodity_code="151211",
                        commodity_code_harmonized="151211",
                        hs_regime="H2_H6_1TO1",
                        trade_value_usd=100.0,
                        value_status="reported",
                        is_mirror_fallback=False,
                        is_reexport_hub=False,
                        source_is_aggregate=False,
                        source_is_reported=True,
                        legacy_estimation_flag=0,
                        is_qty_estimated=False,
                        is_net_wgt_estimated=False,
                        mirror_status="matched",
                        dq_flags_json="[]",
                        source_run_id="run-ct-1",
                        source_request_hash="a" * 64,
                        processing_version="0.3.0",
                        pipeline_run_id="db-test-1",
                    )
                )

            # Negative trade value rejected by CHECK constraint
            with pytest.raises(IntegrityError), session_scope(engine) as sess:
                sess.add(
                    TradeRecord(
                        observation_id="neg" + "0" * 61,
                        reporter_code=699,
                        partner_code=804,
                        partner_type="country",
                        partner2_code=0,
                        customs_code="C00",
                        mot_code=0,
                        flow="import",
                        year=2023,
                        period_basis="calendar",
                        classification="H6",
                        commodity_code="151211",
                        commodity_code_harmonized="151211",
                        hs_regime="H2_H6_1TO1",
                        trade_value_usd=-5.0,
                        value_status="invalid",
                        is_mirror_fallback=False,
                        is_reexport_hub=False,
                        source_is_aggregate=False,
                        source_is_reported=True,
                        legacy_estimation_flag=0,
                        is_qty_estimated=False,
                        is_net_wgt_estimated=False,
                        mirror_status="matched",
                        dq_flags_json="[]",
                        source_run_id="run-ct-1",
                        source_request_hash="a" * 64,
                        processing_version="0.3.0",
                        pipeline_run_id="db-test-1",
                    )
                )
        finally:
            engine.dispose()
    finally:
        with admin_engine.begin() as conn:
            conn.execute(text(f"DROP SCHEMA IF EXISTS {test_schema} CASCADE"))
        admin_engine.dispose()
