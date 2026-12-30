"""Initial Phase 3 relational schema (Section 8).

Revision ID: 0001_initial_phase3_schema
Revises:
Create Date: 2026-12-29
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0001_initial_phase3_schema"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "countries",
        sa.Column("country_code", sa.Integer(), primary_key=True),
        sa.Column("iso3", sa.String(length=8), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("entity_type", sa.String(length=32), nullable=False),
        sa.Column("is_aggregate", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("is_reexport_hub", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column(
            "include_in_value_totals", sa.Boolean(), nullable=False, server_default=sa.true()
        ),
        sa.CheckConstraint("country_code >= 0", name="ck_countries_code_nonneg"),
        sa.CheckConstraint(
            "entity_type IN ('country', 'world_aggregate', 'region_or_group', 'special')",
            name="ck_countries_entity_type",
        ),
    )
    op.create_index("ix_countries_iso3", "countries", ["iso3"])

    op.create_table(
        "commodities",
        sa.Column("commodity_code", sa.String(length=16), primary_key=True),
        sa.Column("level", sa.Integer(), nullable=False),
        sa.Column("description", sa.String(length=255), nullable=False),
        sa.Column("role", sa.String(length=64), nullable=False),
        sa.Column("hs_regime", sa.String(length=64), nullable=False),
        sa.CheckConstraint("level IN (4, 6)", name="ck_commodities_level"),
    )

    op.create_table(
        "hs_classifications",
        sa.Column("classification", sa.String(length=8), primary_key=True),
        sa.Column("edition_name", sa.String(length=64), nullable=False),
        sa.Column("year_from", sa.Integer(), nullable=False),
        sa.Column("year_to", sa.Integer(), nullable=True),
        sa.CheckConstraint("year_from >= 1988", name="ck_hs_cls_year_from"),
    )

    op.create_table(
        "hs_correspondence_mappings",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column(
            "commodity_code",
            sa.String(length=16),
            sa.ForeignKey("commodities.commodity_code"),
            nullable=False,
        ),
        sa.Column(
            "source_classification",
            sa.String(length=8),
            sa.ForeignKey("hs_classifications.classification"),
            nullable=False,
        ),
        sa.Column("target_regime", sa.String(length=64), nullable=False),
        sa.Column("mapping_type", sa.String(length=32), nullable=False),
        sa.Column(
            "cross_regime_merge_allowed",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
        ),
        sa.Column("notes", sa.Text(), nullable=True),
        sa.UniqueConstraint(
            "commodity_code",
            "source_classification",
            "target_regime",
            name="uq_hs_mapping_cmd_cls_regime",
        ),
        sa.CheckConstraint(
            "mapping_type IN ('1:1', 'n:1_internal', 'regime_separated', 'incompatible')",
            name="ck_hs_mapping_type",
        ),
    )
    op.create_index(
        "ix_hs_correspondence_mappings_commodity_code",
        "hs_correspondence_mappings",
        ["commodity_code"],
    )

    op.create_table(
        "ingestion_runs",
        sa.Column("run_id", sa.String(length=128), primary_key=True),
        sa.Column("provider", sa.String(length=32), nullable=False),
        sa.Column("config_hash", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("total_requests", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("completed_requests", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("skipped_requests", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("empty_responses", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("partial_requests", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("failed_requests", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("started_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("notes_json", sa.Text(), nullable=True),
    )

    op.create_table(
        "pipeline_runs",
        sa.Column("pipeline_run_id", sa.String(length=128), primary_key=True),
        sa.Column("stage", sa.String(length=32), nullable=False),
        sa.Column("config_hash", sa.String(length=64), nullable=False),
        sa.Column("input_manifest_hash", sa.String(length=64), nullable=False),
        sa.Column("output_hash", sa.String(length=64), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("input_rows", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("output_rows", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("rejected_rows", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("processing_version", sa.String(length=32), nullable=False),
        sa.Column("quality_report_path", sa.Text(), nullable=True),
        sa.Column("spark_info_json", sa.Text(), nullable=True),
        sa.Column("errors_json", sa.Text(), nullable=True),
        sa.Column("started_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_utc", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_table(
        "data_quality_results",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column(
            "pipeline_run_id",
            sa.String(length=128),
            sa.ForeignKey("pipeline_runs.pipeline_run_id"),
            nullable=False,
        ),
        sa.Column("rule_id", sa.String(length=32), nullable=False),
        sa.Column("rule_name", sa.String(length=64), nullable=False),
        sa.Column("layer", sa.String(length=16), nullable=False),
        sa.Column("severity", sa.String(length=16), nullable=False),
        sa.Column("input_rows", sa.Integer(), nullable=False),
        sa.Column("output_rows", sa.Integer(), nullable=False),
        sa.Column("flagged_rows", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("rejected_rows", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("metrics_json", sa.Text(), nullable=False),
        sa.Column("config_hash", sa.String(length=64), nullable=False),
        sa.Column("recorded_utc", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("pipeline_run_id", "rule_id", "layer", name="uq_dq_run_rule_layer"),
    )
    op.create_index(
        "ix_data_quality_results_pipeline_run_id", "data_quality_results", ["pipeline_run_id"]
    )

    op.create_table(
        "trade_records",
        sa.Column("observation_id", sa.String(length=64), primary_key=True),
        sa.Column(
            "reporter_code",
            sa.Integer(),
            sa.ForeignKey("countries.country_code"),
            nullable=False,
        ),
        sa.Column(
            "partner_code",
            sa.Integer(),
            sa.ForeignKey("countries.country_code"),
            nullable=False,
        ),
        sa.Column("partner_type", sa.String(length=32), nullable=False),
        sa.Column("partner2_code", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("customs_code", sa.String(length=16), nullable=False, server_default="C00"),
        sa.Column("mot_code", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("flow", sa.String(length=16), nullable=False),
        sa.Column("year", sa.Integer(), nullable=False),
        sa.Column("period_basis", sa.String(length=16), nullable=False),
        sa.Column(
            "classification",
            sa.String(length=8),
            sa.ForeignKey("hs_classifications.classification"),
            nullable=False,
        ),
        sa.Column(
            "commodity_code",
            sa.String(length=16),
            sa.ForeignKey("commodities.commodity_code"),
            nullable=False,
        ),
        sa.Column("commodity_code_harmonized", sa.String(length=16), nullable=True),
        sa.Column("hs_regime", sa.String(length=64), nullable=False),
        sa.Column("trade_value_usd", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.Column("net_weight_kg", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.Column("quantity", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.Column("quantity_unit", sa.String(length=32), nullable=True),
        sa.Column("value_status", sa.String(length=16), nullable=False),
        sa.Column("is_mirror_fallback", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("is_reexport_hub", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("source_is_aggregate", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("source_is_reported", sa.Boolean(), nullable=False, server_default=sa.true()),
        sa.Column("legacy_estimation_flag", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("is_qty_estimated", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("is_net_wgt_estimated", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("mirror_ratio", sa.Numeric(precision=16, scale=6), nullable=True),
        sa.Column("mirror_status", sa.String(length=64), nullable=False),
        sa.Column("dq_flags_json", sa.Text(), nullable=False, server_default="[]"),
        sa.Column(
            "source_run_id",
            sa.String(length=128),
            sa.ForeignKey("ingestion_runs.run_id"),
            nullable=False,
        ),
        sa.Column("source_request_hash", sa.String(length=64), nullable=False),
        sa.Column("processing_version", sa.String(length=32), nullable=False),
        sa.Column(
            "pipeline_run_id",
            sa.String(length=128),
            sa.ForeignKey("pipeline_runs.pipeline_run_id"),
            nullable=False,
        ),
        sa.UniqueConstraint(
            "reporter_code",
            "partner_code",
            "partner2_code",
            "flow",
            "year",
            "classification",
            "commodity_code",
            "customs_code",
            "mot_code",
            name="uq_trade_records_obs_key",
        ),
        sa.CheckConstraint(
            "flow IN ('import', 'export', 'reimport', 'reexport')",
            name="ck_trade_records_flow",
        ),
        sa.CheckConstraint("year >= 1990 AND year <= 2100", name="ck_trade_records_year"),
        sa.CheckConstraint(
            "value_status IN ('reported', 'missing', 'invalid')",
            name="ck_trade_records_value_status",
        ),
        sa.CheckConstraint(
            "trade_value_usd IS NULL OR trade_value_usd >= 0",
            name="ck_trade_records_val_nonneg",
        ),
        sa.CheckConstraint(
            "net_weight_kg IS NULL OR net_weight_kg >= 0",
            name="ck_trade_records_wgt_nonneg",
        ),
        sa.CheckConstraint(
            "quantity IS NULL OR quantity >= 0",
            name="ck_trade_records_qty_nonneg",
        ),
    )
    op.create_index("ix_trade_records_reporter_code", "trade_records", ["reporter_code"])
    op.create_index("ix_trade_records_partner_code", "trade_records", ["partner_code"])
    op.create_index("ix_trade_records_flow", "trade_records", ["flow"])
    op.create_index("ix_trade_records_year", "trade_records", ["year"])
    op.create_index("ix_trade_records_commodity_code", "trade_records", ["commodity_code"])
    op.create_index("ix_trade_records_source_run_id", "trade_records", ["source_run_id"])
    op.create_index(
        "ix_trade_flow_rep_cmd_yr",
        "trade_records",
        ["flow", "reporter_code", "commodity_code", "year"],
    )
    op.create_index(
        "ix_trade_cmd_regime_yr",
        "trade_records",
        ["commodity_code", "hs_regime", "year"],
    )

    op.create_table(
        "economic_indicators",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column(
            "country_code",
            sa.Integer(),
            sa.ForeignKey("countries.country_code"),
            nullable=False,
        ),
        sa.Column("indicator_code", sa.String(length=64), nullable=False),
        sa.Column("indicator_name", sa.String(length=255), nullable=False),
        sa.Column("year", sa.Integer(), nullable=False),
        sa.Column("value", sa.Numeric(precision=24, scale=4), nullable=True),
        sa.Column("value_status", sa.String(length=16), nullable=False),
        sa.Column(
            "source_run_id",
            sa.String(length=128),
            sa.ForeignKey("ingestion_runs.run_id"),
            nullable=False,
        ),
        sa.Column("source_request_hash", sa.String(length=64), nullable=False),
        sa.Column("processing_version", sa.String(length=32), nullable=False),
        sa.Column(
            "pipeline_run_id",
            sa.String(length=128),
            sa.ForeignKey("pipeline_runs.pipeline_run_id"),
            nullable=False,
        ),
        sa.UniqueConstraint(
            "country_code", "indicator_code", "year", name="uq_econ_country_ind_yr"
        ),
        sa.CheckConstraint("year >= 1990 AND year <= 2100", name="ck_econ_year"),
        sa.CheckConstraint(
            "value_status IN ('reported', 'missing', 'invalid')",
            name="ck_econ_value_status",
        ),
    )
    op.create_index("ix_economic_indicators_country_code", "economic_indicators", ["country_code"])
    op.create_index(
        "ix_economic_indicators_indicator_code", "economic_indicators", ["indicator_code"]
    )
    op.create_index("ix_economic_indicators_year", "economic_indicators", ["year"])

    op.create_table(
        "supplier_metrics",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column(
            "importer_code",
            sa.Integer(),
            sa.ForeignKey("countries.country_code"),
            nullable=False,
        ),
        sa.Column(
            "commodity_code",
            sa.String(length=16),
            sa.ForeignKey("commodities.commodity_code"),
            nullable=False,
        ),
        sa.Column("hs_regime", sa.String(length=64), nullable=False),
        sa.Column(
            "supplier_code",
            sa.Integer(),
            sa.ForeignKey("countries.country_code"),
            nullable=False,
        ),
        sa.Column("supplier_type", sa.String(length=32), nullable=False),
        sa.Column("year", sa.Integer(), nullable=False),
        sa.Column("import_value_usd", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.Column("net_weight_kg", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.Column("share", sa.Numeric(precision=12, scale=8), nullable=True),
        sa.Column("rank", sa.Integer(), nullable=True),
        sa.Column("total_import_value_usd", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.Column("hhi", sa.Numeric(precision=12, scale=4), nullable=True),
        sa.Column("top1_share", sa.Numeric(precision=12, scale=8), nullable=True),
        sa.Column("top3_share", sa.Numeric(precision=12, scale=8), nullable=True),
        sa.Column("supplier_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("yoy_growth", sa.Numeric(precision=18, scale=8), nullable=True),
        sa.Column("share_change", sa.Numeric(precision=12, scale=8), nullable=True),
        sa.Column("entry_exit_flag", sa.String(length=16), nullable=False),
        sa.Column("volatility", sa.Numeric(precision=18, scale=8), nullable=True),
        sa.Column("is_reexport_hub", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("processing_version", sa.String(length=32), nullable=False),
        sa.Column("config_hash", sa.String(length=64), nullable=False),
        sa.Column(
            "pipeline_run_id",
            sa.String(length=128),
            sa.ForeignKey("pipeline_runs.pipeline_run_id"),
            nullable=False,
        ),
        sa.UniqueConstraint(
            "importer_code",
            "commodity_code",
            "hs_regime",
            "supplier_code",
            "year",
            name="uq_supplier_metrics_key",
        ),
        sa.CheckConstraint("share IS NULL OR (share >= 0 AND share <= 1.0001)", name="ck_sm_share"),
        sa.CheckConstraint("hhi IS NULL OR (hhi >= 0 AND hhi <= 10000.0001)", name="ck_sm_hhi"),
        sa.CheckConstraint(
            "entry_exit_flag IN ('initial', 'continuing', 'entry', 'exit')",
            name="ck_sm_entry_exit",
        ),
    )
    op.create_index("ix_supplier_metrics_importer_code", "supplier_metrics", ["importer_code"])
    op.create_index("ix_supplier_metrics_commodity_code", "supplier_metrics", ["commodity_code"])
    op.create_index("ix_supplier_metrics_supplier_code", "supplier_metrics", ["supplier_code"])
    op.create_index("ix_supplier_metrics_year", "supplier_metrics", ["year"])
    op.create_index(
        "ix_sm_imp_cmd_yr", "supplier_metrics", ["importer_code", "commodity_code", "year"]
    )

    op.create_table(
        "global_exporter_metrics",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column(
            "importer_code",
            sa.Integer(),
            sa.ForeignKey("countries.country_code"),
            nullable=False,
        ),
        sa.Column(
            "commodity_code",
            sa.String(length=16),
            sa.ForeignKey("commodities.commodity_code"),
            nullable=False,
        ),
        sa.Column("hs_regime", sa.String(length=64), nullable=False),
        sa.Column(
            "exporter_code",
            sa.Integer(),
            sa.ForeignKey("countries.country_code"),
            nullable=False,
        ),
        sa.Column("year", sa.Integer(), nullable=False),
        sa.Column("world_exports_usd", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.Column("exports_to_importer_usd", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.Column("divertible_base_usd", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.Column("availability_status", sa.String(length=64), nullable=False),
        sa.Column("is_reexport_hub", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("in_top90_pool", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("processing_version", sa.String(length=32), nullable=False),
        sa.Column("config_hash", sa.String(length=64), nullable=False),
        sa.Column(
            "pipeline_run_id",
            sa.String(length=128),
            sa.ForeignKey("pipeline_runs.pipeline_run_id"),
            nullable=False,
        ),
        sa.UniqueConstraint(
            "importer_code",
            "commodity_code",
            "hs_regime",
            "exporter_code",
            "year",
            name="uq_global_exp_metrics_key",
        ),
        sa.CheckConstraint(
            "divertible_base_usd IS NULL OR divertible_base_usd >= 0",
            name="ck_gem_div_base_nonneg",
        ),
    )
    op.create_index(
        "ix_global_exporter_metrics_importer_code", "global_exporter_metrics", ["importer_code"]
    )
    op.create_index(
        "ix_global_exporter_metrics_commodity_code", "global_exporter_metrics", ["commodity_code"]
    )
    op.create_index(
        "ix_global_exporter_metrics_exporter_code", "global_exporter_metrics", ["exporter_code"]
    )
    op.create_index("ix_global_exporter_metrics_year", "global_exporter_metrics", ["year"])
    op.create_index(
        "ix_gem_imp_cmd_yr", "global_exporter_metrics", ["importer_code", "commodity_code", "year"]
    )

    op.create_table(
        "disruption_scenarios",
        sa.Column("scenario_id", sa.String(length=64), primary_key=True),
        sa.Column("name", sa.String(length=128), nullable=False),
        sa.Column(
            "importer_code",
            sa.Integer(),
            sa.ForeignKey("countries.country_code"),
            nullable=False,
        ),
        sa.Column(
            "commodity_code",
            sa.String(length=16),
            sa.ForeignKey("commodities.commodity_code"),
            nullable=False,
        ),
        sa.Column("hs_regime", sa.String(length=64), nullable=False),
        sa.Column("baseline_year", sa.Integer(), nullable=False),
        sa.Column(
            "disrupted_supplier_code",
            sa.Integer(),
            sa.ForeignKey("countries.country_code"),
            nullable=False,
        ),
        sa.Column("severity", sa.Numeric(precision=8, scale=6), nullable=False),
        sa.Column("beta", sa.Numeric(precision=8, scale=6), nullable=False),
        sa.Column("weighting_strategy", sa.String(length=32), nullable=False),
        sa.Column("hybrid_alpha", sa.Numeric(precision=8, scale=6), nullable=True),
        sa.Column("include_hubs", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("exclusions_json", sa.Text(), nullable=False, server_default="[]"),
        sa.Column("config_hash", sa.String(length=64), nullable=False),
        sa.Column("created_utc", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("severity >= 0 AND severity <= 1", name="ck_ds_severity"),
        sa.CheckConstraint("beta > 0 AND beta <= 1", name="ck_ds_beta"),
    )
    op.create_index(
        "ix_disruption_scenarios_importer_code", "disruption_scenarios", ["importer_code"]
    )
    op.create_index(
        "ix_disruption_scenarios_commodity_code", "disruption_scenarios", ["commodity_code"]
    )

    op.create_table(
        "scenario_allocations",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column(
            "scenario_id",
            sa.String(length=64),
            sa.ForeignKey("disruption_scenarios.scenario_id"),
            nullable=False,
        ),
        sa.Column(
            "supplier_code",
            sa.Integer(),
            sa.ForeignKey("countries.country_code"),
            nullable=False,
        ),
        sa.Column("capacity_usd", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.Column("weight", sa.Numeric(precision=16, scale=8), nullable=True),
        sa.Column("allocation_usd", sa.Numeric(precision=20, scale=4), nullable=False),
        sa.Column("capped", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.UniqueConstraint("scenario_id", "supplier_code", name="uq_scenario_alloc_key"),
        sa.CheckConstraint("allocation_usd >= 0", name="ck_sa_alloc_nonneg"),
    )
    op.create_index("ix_scenario_allocations_scenario_id", "scenario_allocations", ["scenario_id"])

    op.create_table(
        "scenario_results",
        sa.Column(
            "scenario_id",
            sa.String(length=64),
            sa.ForeignKey("disruption_scenarios.scenario_id"),
            primary_key=True,
        ),
        sa.Column("baseline_total_usd", sa.Numeric(precision=20, scale=4), nullable=False),
        sa.Column("affected_value_usd", sa.Numeric(precision=20, scale=4), nullable=False),
        sa.Column("reallocated_value_usd", sa.Numeric(precision=20, scale=4), nullable=False),
        sa.Column("unmet_value_usd", sa.Numeric(precision=20, scale=4), nullable=False),
        sa.Column("baseline_hhi", sa.Numeric(precision=12, scale=4), nullable=True),
        sa.Column("new_hhi", sa.Numeric(precision=12, scale=4), nullable=True),
        sa.Column("weight_fallback", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("sensitivity_json", sa.Text(), nullable=False, server_default="{}"),
        sa.CheckConstraint(
            "baseline_hhi IS NULL OR (baseline_hhi >= 0 AND baseline_hhi <= 10000.0001)",
            name="ck_sr_base_hhi",
        ),
        sa.CheckConstraint(
            "new_hhi IS NULL OR (new_hhi >= 0 AND new_hhi <= 10000.0001)",
            name="ck_sr_new_hhi",
        ),
    )

    op.create_table(
        "backtest_results",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("experiment", sa.String(length=64), nullable=False),
        sa.Column("event_name", sa.String(length=64), nullable=False),
        sa.Column(
            "commodity_code",
            sa.String(length=16),
            sa.ForeignKey("commodities.commodity_code"),
            nullable=False,
        ),
        sa.Column("config_hash", sa.String(length=64), nullable=False),
        sa.Column("git_commit", sa.String(length=64), nullable=True),
        sa.Column("severity", sa.Numeric(precision=8, scale=6), nullable=True),
        sa.Column("beta", sa.Numeric(precision=8, scale=6), nullable=False),
        sa.Column("weighting_strategy", sa.String(length=32), nullable=False),
        sa.Column("baseline_name", sa.String(length=32), nullable=False),
        sa.Column("observation_window", sa.String(length=32), nullable=False),
        sa.Column("evaluation_view", sa.String(length=8), nullable=False),
        sa.Column("measure", sa.String(length=16), nullable=False),
        sa.Column("baseline_method", sa.String(length=32), nullable=True),
        sa.Column("eval_status", sa.String(length=32), nullable=False),
        sa.Column("not_evaluable_reason", sa.String(length=128), nullable=True),
        sa.Column("l1", sa.Numeric(precision=16, scale=6), nullable=True),
        sa.Column("l1_norm", sa.Numeric(precision=16, scale=6), nullable=True),
        sa.Column("spearman", sa.Numeric(precision=16, scale=6), nullable=True),
        sa.Column("kendall", sa.Numeric(precision=16, scale=6), nullable=True),
        sa.Column("topk_overlap", sa.Numeric(precision=16, scale=6), nullable=True),
        sa.Column("n_suppliers", sa.Integer(), nullable=True),
        sa.Column("created_utc", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("evaluation_view IN ('V1', 'V2')", name="ck_bt_eval_view"),
        sa.CheckConstraint("measure IN ('value', 'quantity')", name="ck_bt_measure"),
        sa.CheckConstraint(
            "eval_status IN ('evaluable', 'not_evaluable')", name="ck_bt_eval_status"
        ),
    )
    op.create_index("ix_backtest_results_event_name", "backtest_results", ["event_name"])
    op.create_index("ix_backtest_results_commodity_code", "backtest_results", ["commodity_code"])


def downgrade() -> None:
    for tbl in (
        "backtest_results",
        "scenario_results",
        "scenario_allocations",
        "disruption_scenarios",
        "global_exporter_metrics",
        "supplier_metrics",
        "economic_indicators",
        "trade_records",
        "data_quality_results",
        "pipeline_runs",
        "ingestion_runs",
        "hs_correspondence_mappings",
        "hs_classifications",
        "commodities",
        "countries",
    ):
        op.drop_table(tbl)
