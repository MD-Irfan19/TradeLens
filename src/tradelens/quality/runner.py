"""Sequential orchestrator applying Silver Quality Rules 1 through 9 in exact order."""

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from tradelens.quality.models import (
    DEFAULT_MIRROR_DISCREPANCY_THRESHOLD,
    SILVER_PROCESSING_VERSION,
    QualityRuleResult,
)
from tradelens.quality.reference import ReferenceCatalog, build_reference_catalog
from tradelens.quality.rule1_schema_validation import apply_schema_validation
from tradelens.quality.rule2_identifier_normalization import apply_identifier_normalization
from tradelens.quality.rule3_partner_classification import apply_partner_classification
from tradelens.quality.rule4_deduplication import apply_deduplication
from tradelens.quality.rule5_missing_invalid import apply_missing_and_invalid_values
from tradelens.quality.rule6_hs_harmonization import apply_hs_harmonization
from tradelens.quality.rule7_mirror_comparison import apply_mirror_comparison
from tradelens.quality.rule8_reexport_hubs import apply_reexport_hub_flagging
from tradelens.quality.rule9_quality_reporting import (
    QualityReport,
    build_quality_report,
    summarize_world_bank_quality,
    write_quality_report,
)


@dataclass(slots=True)
class SilverQualityOutcome:
    """Complete output of applying Silver quality rules 1 to 9."""

    silver_df: pd.DataFrame
    invalid_df: pd.DataFrame
    dropped_duplicates_df: pd.DataFrame
    rule_results: list[QualityRuleResult]
    report: QualityReport
    catalog: ReferenceCatalog


def apply_silver_quality_rules(
    bronze_df: pd.DataFrame,
    *,
    reporters_cfg: Mapping[str, Any] | None,
    hs_mappings: Mapping[str, Any],
    run_id: str,
    config_hash: str,
    econ_df: pd.DataFrame | None = None,
    quality_dir: Path | None = None,
    pipeline_run_id: str | None = None,
    mirror_discrepancy_threshold: float = DEFAULT_MIRROR_DISCREPANCY_THRESHOLD,
    processing_version: str = SILVER_PROCESSING_VERSION,
) -> SilverQualityOutcome:
    """Run all nine quality rules in strict documented sequence on Bronze trade rows."""
    raw_count = len(bronze_df)
    rule_results: list[QualityRuleResult] = []

    # Rule 1: Schema validation
    df1, invalid_df, r1 = apply_schema_validation(bronze_df)
    rule_results.append(r1)

    # Build canonical entity catalog from reporters.yaml + observed valid Bronze rows
    catalog = build_reference_catalog(reporters_cfg=reporters_cfg, observed_rows=df1)

    # Rule 2: Identifier normalization
    df2, r2 = apply_identifier_normalization(df1, catalog)
    rule_results.append(r2)

    # Rule 3: Partner classification (World aggregate retained and tagged)
    df3, r3 = apply_partner_classification(df2, catalog)
    rule_results.append(r3)

    # Rule 4: Complete observation-key deduplication
    df4, dropped_dups, r4 = apply_deduplication(df3)
    rule_results.append(r4)

    # Rule 5: Missing and invalid values (NULL never coerced to 0)
    df5, r5 = apply_missing_and_invalid_values(df4)
    rule_results.append(r5)

    # Rule 6: Version-aware HS harmonization
    df6, r6 = apply_hs_harmonization(df5, hs_mappings)
    rule_results.append(r6)

    # Rule 7: Bilateral mirror comparison
    df7, r7 = apply_mirror_comparison(df6, discrepancy_threshold=mirror_discrepancy_threshold)
    rule_results.append(r7)

    # Rule 8: Re-export hub flagging
    df8, r8 = apply_reexport_hub_flagging(df7, catalog)
    rule_results.append(r8)

    # Finalize Silver contract columns
    silver_df = df8.copy()
    silver_df["period_basis"] = "calendar"
    silver_df["processing_version"] = processing_version
    silver_df["pipeline_run_id"] = pipeline_run_id or run_id
    silver_df["source_is_aggregate"] = (
        silver_df["isAggregate"].fillna(False).astype(bool)
        if "isAggregate" in silver_df.columns
        else False
    )
    silver_df["source_is_reported"] = (
        silver_df["isReported"].fillna(False).astype(bool)
        if "isReported" in silver_df.columns
        else True
    )
    silver_df["legacy_estimation_flag"] = (
        silver_df["legacyEstimationFlag"].fillna(0).astype(int)
        if "legacyEstimationFlag" in silver_df.columns
        else 0
    )
    silver_df["is_qty_estimated"] = (
        silver_df["isQtyEstimated"].fillna(False).astype(bool)
        if "isQtyEstimated" in silver_df.columns
        else False
    )
    silver_df["is_net_wgt_estimated"] = (
        silver_df["isNetWgtEstimated"].fillna(False).astype(bool)
        if "isNetWgtEstimated" in silver_df.columns
        else False
    )

    # Rule 9: Quality report (record Rule 9 summary metrics alongside Rules 1..8 & World Bank)
    prelim_report = build_quality_report(
        silver_df=silver_df,
        rule_results=rule_results,
        raw_records=raw_count,
        schema_rejected_count=len(invalid_df),
        duplicate_count=len(dropped_dups),
        run_id=run_id,
        config_hash=config_hash,
        econ_df=econ_df,
        processing_version=processing_version,
    )
    r9 = QualityRuleResult(
        rule_id="rule_9",
        rule_name="quality_reporting",
        input_rows=len(silver_df),
        output_rows=len(silver_df),
        flagged_rows=0,
        layer="silver",
        metrics={
            "missing_trade_value_rows": prelim_report.missing_trade_value_rows,
            "missing_net_weight_rows": prelim_report.missing_net_weight_rows,
            "missing_quantity_rows": prelim_report.missing_quantity_rows,
            "distinct_comtrade_rows_with_any_missing_field": (
                prelim_report.distinct_comtrade_rows_with_any_missing_field
            ),
            "duplicate_records": prelim_report.duplicate_records,
            "aggregate_records": prelim_report.aggregate_records,
            "unknown_identifiers": prelim_report.unknown_identifiers,
            "harmonization_failures": prelim_report.harmonization_failures,
            "mirror_discrepancies": prelim_report.mirror_discrepancies,
            "hub_flagged_records": prelim_report.hub_flagged_records,
            "world_bank_missing_rows": prelim_report.world_bank_missing_rows,
        },
    )
    rule_results.append(r9)
    _, wb_rule = summarize_world_bank_quality(econ_df)
    if wb_rule is not None:
        rule_results.append(wb_rule)

    final_report = build_quality_report(
        silver_df=silver_df,
        rule_results=rule_results,
        raw_records=raw_count,
        schema_rejected_count=len(invalid_df),
        duplicate_count=len(dropped_dups),
        run_id=run_id,
        config_hash=config_hash,
        econ_df=econ_df,
        processing_version=processing_version,
    )
    if quality_dir is not None:
        final_report = write_quality_report(final_report, quality_dir)

    return SilverQualityOutcome(
        silver_df=silver_df,
        invalid_df=invalid_df,
        dropped_duplicates_df=dropped_dups,
        rule_results=rule_results,
        report=final_report,
        catalog=catalog,
    )
