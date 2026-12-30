"""Database parity tests verifying Stage 4.5 SQL queries match Gold Parquet & NULLs."""

import uuid
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import text
from tests.database.test_database import _seed_db_test_workspace

from tradelens.analytics import discover_alternative_suppliers
from tradelens.common.settings import load_settings
from tradelens.database import (
    create_db_engine,
    load_database,
    query_alternative_suppliers,
    query_concentration_trends,
    query_market_concentration,
    query_supplier_dependency,
    query_supplier_trends,
    resolve_database_url,
    run_alembic_upgrade,
)
from tradelens.pipeline.bronze import run_bronze_processing
from tradelens.pipeline.gold import run_gold_processing
from tradelens.pipeline.silver import run_silver_processing


def test_phase4_queries_reproduce_gold_and_preserve_nulls(tmp_path: Path) -> None:
    """Verify PostgreSQL Phase 4 queries match Gold Parquet across values, labels, and NULLs."""
    real_settings = load_settings()
    try:
        probe_engine = create_db_engine(settings=real_settings)
        with probe_engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as exc:
        pytest.skip(f"PostgreSQL unavailable in environment: {exc}")

    isolated_settings, ctx = _seed_db_test_workspace(tmp_path, real_settings)
    schema = f"tradelens_p4_test_{uuid.uuid4().hex[:10]}"
    admin_engine = create_db_engine(settings=isolated_settings)
    with admin_engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA {schema}"))

    engine = create_db_engine(settings=isolated_settings, schema=schema)
    try:
        run_alembic_upgrade(
            database_url=resolve_database_url(settings=isolated_settings), schema=schema
        )
        run_bronze_processing(isolated_settings, ctx, repo_root=tmp_path)
        _, _, _, silver_manifest = run_silver_processing(
            isolated_settings, ctx, repo_root=tmp_path, use_spark=False
        )
        gold_datasets, _ = run_gold_processing(
            isolated_settings,
            ctx,
            repo_root=tmp_path,
            pipeline_run_id=silver_manifest.pipeline_run_id,
            use_spark=False,
        )
        first_load = load_database(isolated_settings, schema=schema, repo_root=tmp_path)
        assert first_load.total_inserted > 0
        reload_res = load_database(isolated_settings, schema=schema, repo_root=tmp_path)
        for tbl_res in reload_res.table_results:
            if tbl_res.table != "pipeline_runs":
                assert tbl_res.inserted == 0
                assert tbl_res.updated == 0

        # Inject 2020 empty slice + mixed missing/zero/active 2022 rows + static-only exporter
        with engine.begin() as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO countries (
                        country_code, iso3, name, entity_type,
                        is_aggregate, is_reexport_hub, include_in_value_totals
                    ) VALUES
                        (32, 'ARG', 'Argentina', 'country', FALSE, FALSE, TRUE),
                        (643, 'RUS', 'Russia', 'country', FALSE, FALSE, TRUE)
                    ON CONFLICT (country_code) DO NOTHING
                    """
                )
            )
            conn.execute(
                text(
                    """
                    INSERT INTO supplier_metrics (
                        importer_code, commodity_code, hs_regime, supplier_code, supplier_type,
                        year, import_value_usd, net_weight_kg, share, rank,
                        total_import_value_usd, hhi, top1_share, top3_share, supplier_count,
                        missing_supplier_count, reported_zero_count,
                        yoy_growth, share_change, rank_change, entry_exit_flag,
                        observation_status, volatility, is_reexport_hub,
                        processing_version, config_hash, pipeline_run_id
                    ) VALUES
                        (
                            699, '151211', 'H2_H6_1TO1', NULL, NULL,
                            2020, NULL, NULL, NULL, NULL,
                            NULL, NULL, NULL, NULL, 0,
                            0, 0,
                            NULL, NULL, NULL, 'empty_slice',
                            'empty_slice', NULL, FALSE,
                            '0.4.0', 'test-cfg', :run_id
                        ),
                        (
                            699, '151211', 'H2_H6_1TO1', 32, 'country',
                            2022, 0.0, NULL, NULL, NULL,
                            900.0, 10000.0, 1.0, 1.0, 1,
                            1, 1,
                            NULL, NULL, NULL, 'zero_reported',
                            'zero_reported', NULL, FALSE,
                            '0.4.0', 'test-cfg', :run_id
                        ),
                        (
                            699, '151211', 'H2_H6_1TO1', 643, 'country',
                            2022, NULL, NULL, NULL, NULL,
                            900.0, 10000.0, 1.0, 1.0, 1,
                            1, 1,
                            NULL, NULL, NULL, 'unavailable',
                            'unavailable', NULL, FALSE,
                            '0.4.0', 'test-cfg', :run_id
                        ),
                        (
                            699, '151211', 'H2_H6_1TO1', 804, 'country',
                            2022, 900.0, 400.0, 1.0, 1,
                            900.0, 10000.0, 1.0, 1.0, 1,
                            1, 1,
                            NULL, NULL, NULL, 'initial',
                            'active', NULL, FALSE,
                            '0.4.0', 'test-cfg', :run_id
                        )
                    """
                ),
                {"run_id": silver_manifest.pipeline_run_id},
            )
            conn.execute(
                text(
                    """
                    UPDATE global_exporter_metrics
                    SET world_exports_usd = 950.0, exporter_rank = 1,
                        world_export_share = 0.95, cumulative_world_share = 0.95,
                        in_dynamic_top90 = TRUE, in_top90_pool = TRUE
                    WHERE importer_code = 699 AND commodity_code = '151211'
                      AND exporter_code = 804 AND year = 2023
                    """
                )
            )
            conn.execute(
                text(
                    """
                    INSERT INTO global_exporter_metrics (
                        importer_code, commodity_code, hs_regime, exporter_code, exporter_type,
                        year, world_exports_usd, exports_to_importer_usd, divertible_base_usd,
                        exporter_rank, world_export_share, cumulative_world_share,
                        availability_status, is_reexport_hub, is_existing_supplier,
                        in_top90_pool, in_dynamic_top90, supplier_label,
                        processing_version, config_hash, pipeline_run_id
                    ) VALUES (
                        699, '151211', 'H2_H6_1TO1', 32, 'country',
                        2023, 50.0, NULL, NULL,
                        2, 0.05, 1.0,
                        'missing_bilateral_exports', FALSE, FALSE,
                        TRUE, FALSE, 'potential_supplier',
                        '0.4.0', 'test-cfg', :run_id
                    )
                    """
                ),
                {"run_id": silver_manifest.pipeline_run_id},
            )

        # 1. Dependency query parity vs Gold dependency & active-vs-zero-vs-unavailable modes
        dep_pq = gold_datasets["dependency"]
        dep_db = query_supplier_dependency(
            eng_q := engine, importer_code=699, commodity_code="151211", year=2023
        )
        assert len(dep_db) == len(dep_pq) == 1
        assert int(dep_db.iloc[0]["supplier_code"]) == int(dep_pq.iloc[0]["supplier_code"])
        assert float(dep_db.iloc[0]["share"]) == pytest.approx(float(dep_pq.iloc[0]["share"]))

        dep_22_active = query_supplier_dependency(eng_q, importer_code=699, year=2022)
        assert dep_22_active["supplier_code"].tolist() == [804]
        assert dep_22_active.iloc[0]["share"] == pytest.approx(1.0)

        dep_22_all = query_supplier_dependency(
            eng_q, importer_code=699, year=2022, include_unavailable=True
        ).set_index("supplier_code")
        assert dep_22_all.loc[804, "observation_status"] == "active"
        assert dep_22_all.loc[804, "share"] == pytest.approx(1.0)
        assert dep_22_all.loc[32, "observation_status"] == "zero_reported"
        assert dep_22_all.loc[32, "import_value_usd"] == 0.0
        assert pd.isna(dep_22_all.loc[32, "share"]) and pd.isna(dep_22_all.loc[32, "rank"])
        assert dep_22_all.loc[643, "observation_status"] == "unavailable"
        assert pd.isna(dep_22_all.loc[643, "import_value_usd"])
        assert pd.isna(dep_22_all.loc[643, "share"]) and pd.isna(dep_22_all.loc[643, "rank"])

        # 2. Concentration query preserves 2020 NULL slice + 2022 completeness counts
        conc_all = query_market_concentration(eng_q, importer_code=699, include_empty_slices=True)
        assert conc_all["year"].tolist() == [2020, 2022, 2023]
        assert conc_all.iloc[0]["supplier_count"] == 0
        assert pd.isna(conc_all.iloc[0]["hhi"])
        assert pd.isna(conc_all.iloc[0]["top1_share"])
        assert pd.isna(conc_all.iloc[0]["top3_share"])
        c22 = conc_all.set_index("year").loc[2022]
        assert int(c22["supplier_count"]) == 1
        assert int(c22["missing_supplier_count"]) == 1
        assert int(c22["reported_zero_count"]) == 1

        conc_nonempty = query_market_concentration(
            eng_q, importer_code=699, include_empty_slices=False
        )
        assert len(conc_nonempty) == 2
        assert float(conc_nonempty.set_index("year").loc[2023, "hhi"]) == pytest.approx(
            float(gold_datasets["concentration"].iloc[0]["hhi"]), abs=1e-4
        )

        # Concentration trends keep hhi_change = NULL across missing/NULL periods
        ct = query_concentration_trends(eng_q, importer_code=699, commodity_code="151211")
        assert pd.isna(ct.loc[ct["year"] == 2020, "hhi_change"]).all()
        assert pd.isna(ct.loc[ct["year"] == 2022, "hhi_change"]).all()
        assert float(ct.loc[ct["year"] == 2023, "hhi_change"].iloc[0]) == pytest.approx(0.0)

        # 3. Supplier trends parity including nullable rank_change (unavailable/zero excluded)
        tr_pq = gold_datasets["trends"]
        tr_db = query_supplier_trends(eng_q, importer_code=699, commodity_code="151211", year=2023)
        assert len(tr_db) == len(tr_pq) == 1
        assert tr_db.iloc[0]["entry_exit_flag"] == tr_pq.iloc[0]["entry_exit_flag"]
        assert pd.isna(tr_db.iloc[0]["rank_change"])

        # 4. Alternative supplier discovery parity + dynamic 90% pool vs static in_top90_pool
        exp_all_23 = query_alternative_suppliers(eng_q, importer_code=699, year=2023)
        assert exp_all_23["exporter_code"].tolist() == [32, 804]
        assert bool(exp_all_23.set_index("exporter_code").loc[32, "in_top90_pool"]) is True
        assert bool(exp_all_23.set_index("exporter_code").loc[32, "in_dynamic_top90"]) is False

        exp_dyn_db = query_alternative_suppliers(
            eng_q, importer_code=699, year=2023, top90_only=True
        )
        exp_dyn_analytics = discover_alternative_suppliers(
            exp_all_23,
            importer_code=699,
            commodity_code="151211",
            hs_regime="H2_H6_1TO1",
            year=2023,
            candidate_pool_only=True,
        )
        assert exp_dyn_db["exporter_code"].tolist() == [804]
        assert exp_dyn_analytics["exporter_code"].tolist() == [804]

        # Filter by label excludes unrelated rows
        assert (
            len(
                query_alternative_suppliers(eng_q, importer_code=699, supplier_labels=["disrupted"])
            )
            == 0
        )
    finally:
        engine.dispose()
        with admin_engine.begin() as conn:
            conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        admin_engine.dispose()
