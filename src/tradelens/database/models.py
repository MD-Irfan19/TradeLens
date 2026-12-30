"""SQLAlchemy 2.x ORM models implementing the full Section 8 database schema."""

from datetime import datetime

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Declarative base for all TradeLens database tables."""


class Country(Base):
    """Reference table of UN M49/Comtrade reporters, partners, hubs, and special entities."""

    __tablename__ = "countries"
    __table_args__ = (
        CheckConstraint("country_code >= 0", name="ck_countries_code_nonneg"),
        CheckConstraint(
            "entity_type IN ('country', 'world_aggregate', 'region_or_group', 'special')",
            name="ck_countries_entity_type",
        ),
    )

    country_code: Mapped[int] = mapped_column(Integer, primary_key=True)
    iso3: Mapped[str] = mapped_column(String(8), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    entity_type: Mapped[str] = mapped_column(String(32), nullable=False)
    is_aggregate: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_reexport_hub: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    include_in_value_totals: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)


class Commodity(Base):
    """Reference table of tracked HS commodities."""

    __tablename__ = "commodities"
    __table_args__ = (CheckConstraint("level IN (4, 6)", name="ck_commodities_level"),)

    commodity_code: Mapped[str] = mapped_column(String(16), primary_key=True)
    level: Mapped[int] = mapped_column(Integer, nullable=False)
    description: Mapped[str] = mapped_column(String(255), nullable=False)
    role: Mapped[str] = mapped_column(String(64), nullable=False)
    hs_regime: Mapped[str] = mapped_column(String(64), nullable=False)


class HsClassification(Base):
    """Reference table of HS revision editions (H2-H6)."""

    __tablename__ = "hs_classifications"
    __table_args__ = (CheckConstraint("year_from >= 1988", name="ck_hs_cls_year_from"),)

    classification: Mapped[str] = mapped_column(String(8), primary_key=True)
    edition_name: Mapped[str] = mapped_column(String(64), nullable=False)
    year_from: Mapped[int] = mapped_column(Integer, nullable=False)
    year_to: Mapped[int | None] = mapped_column(Integer, nullable=True)


class HsCorrespondenceMapping(Base):
    """Documented commodity-by-edition regime and correspondence rules."""

    __tablename__ = "hs_correspondence_mappings"
    __table_args__ = (
        UniqueConstraint(
            "commodity_code",
            "source_classification",
            "target_regime",
            name="uq_hs_mapping_cmd_cls_regime",
        ),
        CheckConstraint(
            "mapping_type IN ('1:1', 'n:1_internal', 'regime_separated', 'incompatible')",
            name="ck_hs_mapping_type",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    commodity_code: Mapped[str] = mapped_column(
        String(16), ForeignKey("commodities.commodity_code"), nullable=False, index=True
    )
    source_classification: Mapped[str] = mapped_column(
        String(8), ForeignKey("hs_classifications.classification"), nullable=False
    )
    target_regime: Mapped[str] = mapped_column(String(64), nullable=False)
    mapping_type: Mapped[str] = mapped_column(String(32), nullable=False)
    cross_regime_merge_allowed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)


class IngestionRun(Base):
    """Operational metadata tracking API ingestion provenance."""

    __tablename__ = "ingestion_runs"

    run_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    provider: Mapped[str] = mapped_column(String(32), nullable=False)
    config_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    total_requests: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    completed_requests: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    skipped_requests: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    empty_responses: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    partial_requests: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_requests: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    started_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    notes_json: Mapped[str | None] = mapped_column(Text, nullable=True)


class PipelineRun(Base):
    """Operational provenance and determinism hashes for Bronze/Silver/Gold runs."""

    __tablename__ = "pipeline_runs"

    pipeline_run_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    stage: Mapped[str] = mapped_column(String(32), nullable=False)
    config_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    input_manifest_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    output_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    input_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    output_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    rejected_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)
    quality_report_path: Mapped[str | None] = mapped_column(Text, nullable=True)
    spark_info_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    errors_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    started_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class DataQualityResult(Base):
    """Persisted per-rule data quality metrics linked to pipeline_runs."""

    __tablename__ = "data_quality_results"
    __table_args__ = (
        UniqueConstraint("pipeline_run_id", "rule_id", "layer", name="uq_dq_run_rule_layer"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_run_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("pipeline_runs.pipeline_run_id"), nullable=False, index=True
    )
    rule_id: Mapped[str] = mapped_column(String(32), nullable=False)
    rule_name: Mapped[str] = mapped_column(String(64), nullable=False)
    layer: Mapped[str] = mapped_column(String(16), nullable=False)
    severity: Mapped[str] = mapped_column(String(16), nullable=False)
    input_rows: Mapped[int] = mapped_column(Integer, nullable=False)
    output_rows: Mapped[int] = mapped_column(Integer, nullable=False)
    flagged_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    rejected_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    metrics_json: Mapped[str] = mapped_column(Text, nullable=False)
    config_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    recorded_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class TradeRecord(Base):
    """Cleaned, harmonized Silver trade observations preserving nulls and flags."""

    __tablename__ = "trade_records"
    __table_args__ = (
        UniqueConstraint(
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
        CheckConstraint(
            "flow IN ('import', 'export', 'reimport', 'reexport')",
            name="ck_trade_records_flow",
        ),
        CheckConstraint("year >= 1990 AND year <= 2100", name="ck_trade_records_year"),
        CheckConstraint(
            "value_status IN ('reported', 'missing', 'invalid')",
            name="ck_trade_records_value_status",
        ),
        CheckConstraint(
            "trade_value_usd IS NULL OR trade_value_usd >= 0",
            name="ck_trade_records_val_nonneg",
        ),
        CheckConstraint(
            "net_weight_kg IS NULL OR net_weight_kg >= 0",
            name="ck_trade_records_wgt_nonneg",
        ),
        CheckConstraint(
            "quantity IS NULL OR quantity >= 0",
            name="ck_trade_records_qty_nonneg",
        ),
        Index("ix_trade_flow_rep_cmd_yr", "flow", "reporter_code", "commodity_code", "year"),
        Index("ix_trade_cmd_regime_yr", "commodity_code", "hs_regime", "year"),
    )

    observation_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    reporter_code: Mapped[int] = mapped_column(
        Integer, ForeignKey("countries.country_code"), nullable=False, index=True
    )
    partner_code: Mapped[int] = mapped_column(
        Integer, ForeignKey("countries.country_code"), nullable=False, index=True
    )
    partner_type: Mapped[str] = mapped_column(String(32), nullable=False)
    partner2_code: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    customs_code: Mapped[str] = mapped_column(String(16), nullable=False, default="C00")
    mot_code: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    flow: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    year: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    period_basis: Mapped[str] = mapped_column(String(16), nullable=False)
    classification: Mapped[str] = mapped_column(
        String(8), ForeignKey("hs_classifications.classification"), nullable=False
    )
    commodity_code: Mapped[str] = mapped_column(
        String(16), ForeignKey("commodities.commodity_code"), nullable=False, index=True
    )
    commodity_code_harmonized: Mapped[str | None] = mapped_column(String(16), nullable=True)
    hs_regime: Mapped[str] = mapped_column(String(64), nullable=False)
    trade_value_usd: Mapped[float | None] = mapped_column(Numeric(20, 4), nullable=True)
    net_weight_kg: Mapped[float | None] = mapped_column(Numeric(20, 4), nullable=True)
    quantity: Mapped[float | None] = mapped_column(Numeric(20, 4), nullable=True)
    quantity_unit: Mapped[str | None] = mapped_column(String(32), nullable=True)
    value_status: Mapped[str] = mapped_column(String(16), nullable=False)
    is_mirror_fallback: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_reexport_hub: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    source_is_aggregate: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    source_is_reported: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    legacy_estimation_flag: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    is_qty_estimated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_net_wgt_estimated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    mirror_ratio: Mapped[float | None] = mapped_column(Numeric(16, 6), nullable=True)
    mirror_status: Mapped[str] = mapped_column(String(64), nullable=False)
    dq_flags_json: Mapped[str] = mapped_column(Text, nullable=False, default="[]")
    source_run_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("ingestion_runs.run_id"), nullable=False, index=True
    )
    source_request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)
    pipeline_run_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("pipeline_runs.pipeline_run_id"), nullable=False
    )


class EconomicIndicator(Base):
    """World Bank macro context indicators keyed by M49 country, indicator, year."""

    __tablename__ = "economic_indicators"
    __table_args__ = (
        UniqueConstraint("country_code", "indicator_code", "year", name="uq_econ_country_ind_yr"),
        CheckConstraint("year >= 1990 AND year <= 2100", name="ck_econ_year"),
        CheckConstraint(
            "value_status IN ('reported', 'missing', 'invalid')",
            name="ck_econ_value_status",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    country_code: Mapped[int] = mapped_column(
        Integer, ForeignKey("countries.country_code"), nullable=False, index=True
    )
    indicator_code: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    indicator_name: Mapped[str] = mapped_column(String(255), nullable=False)
    year: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    value: Mapped[float | None] = mapped_column(Numeric(24, 4), nullable=True)
    value_status: Mapped[str] = mapped_column(String(16), nullable=False)
    source_run_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("ingestion_runs.run_id"), nullable=False
    )
    source_request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)
    pipeline_run_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("pipeline_runs.pipeline_run_id"), nullable=False
    )


class SupplierMetric(Base):
    """Gold dependency, concentration, and trends per importer-commodity-supplier-year."""

    __tablename__ = "supplier_metrics"
    __table_args__ = (
        UniqueConstraint(
            "importer_code",
            "commodity_code",
            "hs_regime",
            "supplier_code",
            "year",
            name="uq_supplier_metrics_key",
        ),
        CheckConstraint("share IS NULL OR (share >= 0 AND share <= 1.0001)", name="ck_sm_share"),
        CheckConstraint("hhi IS NULL OR (hhi >= 0 AND hhi <= 10000.0001)", name="ck_sm_hhi"),
        CheckConstraint(
            "entry_exit_flag IN ('initial', 'continuing', 'entry', 'exit', "
            "'empty_slice', 'zero_reported', 'unavailable')",
            name="ck_sm_entry_exit",
        ),
        CheckConstraint(
            "observation_status IN "
            "('active', 'zero_reported', 'unavailable', 'exit', 'empty_slice')",
            name="ck_sm_obs_status",
        ),
        CheckConstraint("missing_supplier_count >= 0", name="ck_sm_miss_sup_nonneg"),
        CheckConstraint("reported_zero_count >= 0", name="ck_sm_zero_sup_nonneg"),
        Index("ix_sm_imp_cmd_yr", "importer_code", "commodity_code", "year"),
        Index(
            "uq_sm_empty_slice",
            "importer_code",
            "commodity_code",
            "hs_regime",
            "year",
            unique=True,
            postgresql_where=text("supplier_code IS NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    importer_code: Mapped[int] = mapped_column(
        Integer, ForeignKey("countries.country_code"), nullable=False, index=True
    )
    commodity_code: Mapped[str] = mapped_column(
        String(16), ForeignKey("commodities.commodity_code"), nullable=False, index=True
    )
    hs_regime: Mapped[str] = mapped_column(String(64), nullable=False)
    supplier_code: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("countries.country_code"), nullable=True, index=True
    )
    supplier_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    year: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    import_value_usd: Mapped[float | None] = mapped_column(Numeric(20, 4), nullable=True)
    net_weight_kg: Mapped[float | None] = mapped_column(Numeric(20, 4), nullable=True)
    share: Mapped[float | None] = mapped_column(Numeric(12, 8), nullable=True)
    rank: Mapped[int | None] = mapped_column(Integer, nullable=True)
    total_import_value_usd: Mapped[float | None] = mapped_column(Numeric(20, 4), nullable=True)
    hhi: Mapped[float | None] = mapped_column(Numeric(12, 4), nullable=True)
    top1_share: Mapped[float | None] = mapped_column(Numeric(12, 8), nullable=True)
    top3_share: Mapped[float | None] = mapped_column(Numeric(12, 8), nullable=True)
    supplier_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    yoy_growth: Mapped[float | None] = mapped_column(Numeric(18, 8), nullable=True)
    share_change: Mapped[float | None] = mapped_column(Numeric(12, 8), nullable=True)
    rank_change: Mapped[int | None] = mapped_column(Integer, nullable=True)
    entry_exit_flag: Mapped[str] = mapped_column(String(16), nullable=False)
    observation_status: Mapped[str] = mapped_column(String(24), nullable=False, default="active")
    missing_supplier_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    reported_zero_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    volatility: Mapped[float | None] = mapped_column(Numeric(18, 8), nullable=True)
    is_reexport_hub: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)
    config_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    pipeline_run_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("pipeline_runs.pipeline_run_id"), nullable=False
    )


class GlobalExporterMetric(Base):
    """Gold global exporter rankings and potentially divertible export value base W_j^(-i)."""

    __tablename__ = "global_exporter_metrics"
    __table_args__ = (
        UniqueConstraint(
            "importer_code",
            "commodity_code",
            "hs_regime",
            "exporter_code",
            "year",
            name="uq_global_exp_metrics_key",
        ),
        CheckConstraint(
            "divertible_base_usd IS NULL OR divertible_base_usd >= 0",
            name="ck_gem_div_base_nonneg",
        ),
        CheckConstraint(
            "exporter_type IN ('country', 'special')",
            name="ck_gem_exp_type",
        ),
        CheckConstraint(
            "exporter_rank IS NULL OR exporter_rank >= 1",
            name="ck_gem_exp_rank",
        ),
        CheckConstraint(
            "world_export_share IS NULL OR "
            "(world_export_share >= 0 AND world_export_share <= 1.0001)",
            name="ck_gem_world_share",
        ),
        CheckConstraint(
            "cumulative_world_share IS NULL OR "
            "(cumulative_world_share >= 0 AND cumulative_world_share <= 1.0001)",
            name="ck_gem_cum_share",
        ),
        CheckConstraint(
            "supplier_label IN ('existing_supplier', 'potential_supplier', "
            "'reexport_hub', 'disrupted', 'excluded')",
            name="ck_gem_supplier_label",
        ),
        Index("ix_gem_imp_cmd_yr", "importer_code", "commodity_code", "year"),
        Index(
            "ix_gem_imp_cmd_yr_lbl",
            "importer_code",
            "commodity_code",
            "year",
            "supplier_label",
        ),
        Index(
            "ix_gem_imp_cmd_yr_dyn90",
            "importer_code",
            "commodity_code",
            "year",
            "in_dynamic_top90",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    importer_code: Mapped[int] = mapped_column(
        Integer, ForeignKey("countries.country_code"), nullable=False, index=True
    )
    commodity_code: Mapped[str] = mapped_column(
        String(16), ForeignKey("commodities.commodity_code"), nullable=False, index=True
    )
    hs_regime: Mapped[str] = mapped_column(String(64), nullable=False)
    exporter_code: Mapped[int] = mapped_column(
        Integer, ForeignKey("countries.country_code"), nullable=False, index=True
    )
    exporter_type: Mapped[str] = mapped_column(String(32), nullable=False, default="country")
    year: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    world_exports_usd: Mapped[float | None] = mapped_column(Numeric(20, 4), nullable=True)
    exports_to_importer_usd: Mapped[float | None] = mapped_column(Numeric(20, 4), nullable=True)
    divertible_base_usd: Mapped[float | None] = mapped_column(Numeric(20, 4), nullable=True)
    exporter_rank: Mapped[int | None] = mapped_column(Integer, nullable=True)
    world_export_share: Mapped[float | None] = mapped_column(Numeric(12, 8), nullable=True)
    cumulative_world_share: Mapped[float | None] = mapped_column(Numeric(12, 8), nullable=True)
    availability_status: Mapped[str] = mapped_column(String(64), nullable=False)
    is_reexport_hub: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_existing_supplier: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    in_top90_pool: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    in_dynamic_top90: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    supplier_label: Mapped[str] = mapped_column(
        String(32), nullable=False, default="potential_supplier"
    )
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)
    config_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    pipeline_run_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("pipeline_runs.pipeline_run_id"), nullable=False
    )


class DisruptionScenario(Base):
    """Saved disruption simulation configuration parameters (populated in Phase 5)."""

    __tablename__ = "disruption_scenarios"
    __table_args__ = (
        CheckConstraint("severity >= 0 AND severity <= 1", name="ck_ds_severity"),
        CheckConstraint("beta > 0 AND beta <= 1", name="ck_ds_beta"),
    )

    scenario_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    importer_code: Mapped[int] = mapped_column(
        Integer, ForeignKey("countries.country_code"), nullable=False, index=True
    )
    commodity_code: Mapped[str] = mapped_column(
        String(16), ForeignKey("commodities.commodity_code"), nullable=False, index=True
    )
    hs_regime: Mapped[str] = mapped_column(String(64), nullable=False)
    baseline_year: Mapped[int] = mapped_column(Integer, nullable=False)
    disrupted_supplier_code: Mapped[int] = mapped_column(
        Integer, ForeignKey("countries.country_code"), nullable=False
    )
    severity: Mapped[float] = mapped_column(Numeric(8, 6), nullable=False)
    beta: Mapped[float] = mapped_column(Numeric(8, 6), nullable=False)
    weighting_strategy: Mapped[str] = mapped_column(String(32), nullable=False)
    hybrid_alpha: Mapped[float | None] = mapped_column(Numeric(8, 6), nullable=True)
    include_hubs: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    exclusions_json: Mapped[str] = mapped_column(Text, nullable=False, default="[]")
    config_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    created_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class ScenarioAllocation(Base):
    """Supplier-level reallocation outputs per disruption scenario (populated in Phase 5)."""

    __tablename__ = "scenario_allocations"
    __table_args__ = (
        UniqueConstraint("scenario_id", "supplier_code", name="uq_scenario_alloc_key"),
        CheckConstraint("allocation_usd >= 0", name="ck_sa_alloc_nonneg"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    scenario_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("disruption_scenarios.scenario_id"), nullable=False, index=True
    )
    supplier_code: Mapped[int] = mapped_column(
        Integer, ForeignKey("countries.country_code"), nullable=False
    )
    capacity_usd: Mapped[float | None] = mapped_column(Numeric(20, 4), nullable=True)
    weight: Mapped[float | None] = mapped_column(Numeric(16, 8), nullable=True)
    allocation_usd: Mapped[float] = mapped_column(Numeric(20, 4), nullable=False)
    capped: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)


class ScenarioResult(Base):
    """Aggregate simulation outcomes and sensitivity bounds (populated in Phase 5)."""

    __tablename__ = "scenario_results"
    __table_args__ = (
        CheckConstraint(
            "baseline_hhi IS NULL OR (baseline_hhi >= 0 AND baseline_hhi <= 10000.0001)",
            name="ck_sr_base_hhi",
        ),
        CheckConstraint(
            "new_hhi IS NULL OR (new_hhi >= 0 AND new_hhi <= 10000.0001)",
            name="ck_sr_new_hhi",
        ),
    )

    scenario_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("disruption_scenarios.scenario_id"), primary_key=True
    )
    baseline_total_usd: Mapped[float] = mapped_column(Numeric(20, 4), nullable=False)
    affected_value_usd: Mapped[float] = mapped_column(Numeric(20, 4), nullable=False)
    reallocated_value_usd: Mapped[float] = mapped_column(Numeric(20, 4), nullable=False)
    unmet_value_usd: Mapped[float] = mapped_column(Numeric(20, 4), nullable=False)
    baseline_hhi: Mapped[float | None] = mapped_column(Numeric(12, 4), nullable=True)
    new_hhi: Mapped[float | None] = mapped_column(Numeric(12, 4), nullable=True)
    weight_fallback: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    sensitivity_json: Mapped[str] = mapped_column(Text, nullable=False, default="{}")


class BacktestResult(Base):
    """Historical backtest evaluation outcomes with explicit not_evaluable status (Phase 6)."""

    __tablename__ = "backtest_results"
    __table_args__ = (
        CheckConstraint("evaluation_view IN ('V1', 'V2')", name="ck_bt_eval_view"),
        CheckConstraint("measure IN ('value', 'quantity')", name="ck_bt_measure"),
        CheckConstraint(
            "eval_status IN ('evaluable', 'not_evaluable')",
            name="ck_bt_eval_status",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    experiment: Mapped[str] = mapped_column(String(64), nullable=False)
    event_name: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    commodity_code: Mapped[str] = mapped_column(
        String(16), ForeignKey("commodities.commodity_code"), nullable=False, index=True
    )
    config_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    git_commit: Mapped[str | None] = mapped_column(String(64), nullable=True)
    severity: Mapped[float | None] = mapped_column(Numeric(8, 6), nullable=True)
    beta: Mapped[float] = mapped_column(Numeric(8, 6), nullable=False)
    weighting_strategy: Mapped[str] = mapped_column(String(32), nullable=False)
    baseline_name: Mapped[str] = mapped_column(String(32), nullable=False)
    observation_window: Mapped[str] = mapped_column(String(32), nullable=False)
    evaluation_view: Mapped[str] = mapped_column(String(8), nullable=False)
    measure: Mapped[str] = mapped_column(String(16), nullable=False)
    baseline_method: Mapped[str | None] = mapped_column(String(32), nullable=True)
    eval_status: Mapped[str] = mapped_column(String(32), nullable=False)
    not_evaluable_reason: Mapped[str | None] = mapped_column(String(128), nullable=True)
    l1: Mapped[float | None] = mapped_column(Numeric(16, 6), nullable=True)
    l1_norm: Mapped[float | None] = mapped_column(Numeric(16, 6), nullable=True)
    spearman: Mapped[float | None] = mapped_column(Numeric(16, 6), nullable=True)
    kendall: Mapped[float | None] = mapped_column(Numeric(16, 6), nullable=True)
    topk_overlap: Mapped[float | None] = mapped_column(Numeric(16, 6), nullable=True)
    n_suppliers: Mapped[int | None] = mapped_column(Integer, nullable=True)
    created_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class BacktestInput(Base):
    """Persisted Gold backtesting window baselines & observations with explicit window metadata."""

    __tablename__ = "backtest_inputs"
    __table_args__ = (
        UniqueConstraint(
            "event_name",
            "window_type",
            "window_name",
            "importer_code",
            "commodity_code",
            "supplier_code",
            "year",
            name="uq_backtest_inputs_key",
        ),
        CheckConstraint("window_type IN ('baseline', 'observation')", name="ck_bi_window_type"),
        CheckConstraint("share IS NULL OR (share >= 0 AND share <= 1.0001)", name="ck_bi_share"),
        CheckConstraint(
            "weight_share IS NULL OR (weight_share >= 0 AND weight_share <= 1.0001)",
            name="ck_bi_weight_share",
        ),
        CheckConstraint(
            "import_value_usd IS NULL OR import_value_usd >= 0", name="ck_bi_val_nonneg"
        ),
        CheckConstraint("net_weight_kg IS NULL OR net_weight_kg >= 0", name="ck_bi_wgt_nonneg"),
        Index(
            "ix_bi_event_window_cmd", "event_name", "window_type", "window_name", "commodity_code"
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    event_name: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    window_type: Mapped[str] = mapped_column(String(16), nullable=False)
    window_name: Mapped[str] = mapped_column(String(32), nullable=False)
    importer_code: Mapped[int] = mapped_column(
        Integer, ForeignKey("countries.country_code"), nullable=False, index=True
    )
    commodity_code: Mapped[str] = mapped_column(
        String(16), ForeignKey("commodities.commodity_code"), nullable=False, index=True
    )
    hs_regime: Mapped[str] = mapped_column(String(64), nullable=False)
    supplier_code: Mapped[int] = mapped_column(
        Integer, ForeignKey("countries.country_code"), nullable=False, index=True
    )
    year: Mapped[int] = mapped_column(Integer, nullable=False)
    import_value_usd: Mapped[float | None] = mapped_column(Numeric(20, 4), nullable=True)
    share: Mapped[float | None] = mapped_column(Numeric(12, 8), nullable=True)
    net_weight_kg: Mapped[float | None] = mapped_column(Numeric(20, 4), nullable=True)
    weight_share: Mapped[float | None] = mapped_column(Numeric(12, 8), nullable=True)
    is_reexport_hub: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)
    config_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    pipeline_run_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("pipeline_runs.pipeline_run_id"), nullable=False
    )
