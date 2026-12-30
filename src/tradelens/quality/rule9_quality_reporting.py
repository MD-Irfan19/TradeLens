"""Silver Quality Rule 9: Quality report aggregation and persistence."""

import json
import os
import tempfile
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd

from tradelens.ingestion.archive import atomic_write_bytes, atomic_write_json
from tradelens.quality.models import SILVER_PROCESSING_VERSION, QualityRuleResult


@dataclass(slots=True)
class QualityReport:
    """Comprehensive Silver quality report across Comtrade and World Bank datasets."""

    run_id: str
    generated_utc: str
    processing_version: str
    config_hash: str
    input_dataset: str
    raw_records: int
    valid_records: int
    invalid_records: int
    invalid_numeric_observations: int
    missing_trade_value_rows: int
    missing_net_weight_rows: int
    missing_quantity_rows: int
    missing_net_weight_and_quantity_overlap_rows: int
    distinct_comtrade_rows_with_any_missing_field: int
    zero_trade_value_rows: int
    zero_net_weight_rows: int
    zero_quantity_rows: int
    duplicate_records: int
    aggregate_records: int
    world_aggregate_records: int
    unknown_identifiers: int
    unmapped_hs_codes: int
    ambiguous_hs_mappings: int
    harmonization_failures: int
    mirror_discrepancies: int
    hub_flagged_records: int
    world_bank_total_rows: int = 0
    world_bank_reported_rows: int = 0
    world_bank_missing_rows: int = 0
    world_bank_zero_rows: int = 0
    world_bank_missing_by_indicator: dict[str, int] = field(default_factory=dict)
    rule_results: list[dict[str, Any]] = field(default_factory=list)
    by_commodity_year: list[dict[str, Any]] = field(default_factory=list)
    json_path: str = ""
    parquet_path: str = ""
    markdown_path: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _has_flag(flags: Any, target: str) -> bool:
    return isinstance(flags, (list, tuple)) and target in flags


def summarize_world_bank_quality(
    econ_df: pd.DataFrame | None,
) -> tuple[dict[str, Any], QualityRuleResult | None]:
    """Compute exact World Bank completeness and indicator-level missingness metrics."""
    if econ_df is None:
        return (
            {
                "world_bank_total_rows": 0,
                "world_bank_reported_rows": 0,
                "world_bank_missing_rows": 0,
                "world_bank_zero_rows": 0,
                "world_bank_missing_by_indicator": {},
            },
            None,
        )

    total_rows = len(econ_df)
    if econ_df.empty:
        summary = {
            "world_bank_total_rows": 0,
            "world_bank_reported_rows": 0,
            "world_bank_missing_rows": 0,
            "world_bank_zero_rows": 0,
            "world_bank_missing_by_indicator": {},
        }
        rule = QualityRuleResult(
            rule_id="rule_wb_1",
            rule_name="world_bank_missing_values",
            input_rows=0,
            output_rows=0,
            flagged_rows=0,
            layer="world_bank",
            metrics=dict(summary),
        )
        return summary, rule

    val_col = econ_df["value"] if "value" in econ_df.columns else pd.Series(dtype="float64")
    ind_col = (
        econ_df["indicator_code"]
        if "indicator_code" in econ_df.columns
        else econ_df.get("indicator_id", pd.Series("UNKNOWN", index=econ_df.index))
    )
    miss_mask = val_col.isna()
    zero_mask = (~miss_mask) & (val_col == 0.0)
    missing_cnt = int(miss_mask.sum())
    zero_cnt = int(zero_mask.sum())
    reported_cnt = int((~miss_mask).sum())

    by_indicator: dict[str, int] = {}
    for ind in sorted(ind_col.astype(str).unique()):
        sub_mask = (ind_col.astype(str) == ind) & miss_mask
        by_indicator[ind] = int(sub_mask.sum())

    summary = {
        "world_bank_total_rows": total_rows,
        "world_bank_reported_rows": reported_cnt,
        "world_bank_missing_rows": missing_cnt,
        "world_bank_zero_rows": zero_cnt,
        "world_bank_missing_by_indicator": by_indicator,
    }
    rule = QualityRuleResult(
        rule_id="rule_wb_1",
        rule_name="world_bank_missing_values",
        input_rows=total_rows,
        output_rows=total_rows,
        flagged_rows=missing_cnt,
        layer="world_bank",
        metrics={
            "reported_rows": reported_cnt,
            "missing_rows": missing_cnt,
            "zero_rows": zero_cnt,
            "missing_by_indicator": by_indicator,
        },
    )
    return summary, rule


def build_quality_report(
    *,
    silver_df: pd.DataFrame,
    rule_results: Sequence[QualityRuleResult],
    raw_records: int,
    schema_rejected_count: int,
    duplicate_count: int,
    run_id: str,
    config_hash: str,
    econ_df: pd.DataFrame | None = None,
    input_dataset: str | None = None,
    processing_version: str = SILVER_PROCESSING_VERSION,
) -> QualityReport:
    """Aggregate exact non-mutually-exclusive rule metrics across Comtrade & World Bank."""
    flags_col = (
        silver_df["dq_flags"] if "dq_flags" in silver_df.columns else pd.Series([], dtype=object)
    )

    miss_val_mask = (
        silver_df["value_status"] == "missing"
        if "value_status" in silver_df.columns
        else pd.Series(False, index=silver_df.index)
    )
    inv_val_mask = (
        silver_df["value_status"] == "invalid"
        if "value_status" in silver_df.columns
        else pd.Series(False, index=silver_df.index)
    )
    miss_wgt_mask = (
        silver_df["net_weight_kg"].isna()
        if "net_weight_kg" in silver_df.columns
        else pd.Series(False, index=silver_df.index)
    )
    miss_qty_mask = (
        silver_df["quantity"].isna()
        if "quantity" in silver_df.columns
        else pd.Series(False, index=silver_df.index)
    )
    zero_val_mask = (
        (~miss_val_mask) & (~inv_val_mask) & (silver_df["trade_value_usd"] == 0.0)
        if "trade_value_usd" in silver_df.columns
        else pd.Series(False, index=silver_df.index)
    )
    zero_wgt_mask = (
        (~miss_wgt_mask) & (silver_df["net_weight_kg"] == 0.0)
        if "net_weight_kg" in silver_df.columns
        else pd.Series(False, index=silver_df.index)
    )
    zero_qty_mask = (
        (~miss_qty_mask) & (silver_df["quantity"] == 0.0)
        if "quantity" in silver_df.columns
        else pd.Series(False, index=silver_df.index)
    )
    inv_numeric_mask = pd.Series(
        [
            _has_flag(f, "invalid_trade_value")
            or _has_flag(f, "invalid_net_weight")
            or _has_flag(f, "invalid_quantity")
            for f in flags_col
        ],
        index=silver_df.index,
        dtype=bool,
    )

    miss_val_cnt = int(miss_val_mask.sum())
    miss_wgt_cnt = int(miss_wgt_mask.sum())
    miss_qty_cnt = int(miss_qty_mask.sum())
    overlap_cnt = int((miss_wgt_mask & miss_qty_mask).sum())
    distinct_miss_cnt = int((miss_val_mask | miss_wgt_mask | miss_qty_mask).sum())
    inv_numeric_cnt = int(inv_numeric_mask.sum()) + schema_rejected_count

    world_agg_cnt = (
        int((silver_df["partner_type"] == "world_aggregate").sum())
        if "partner_type" in silver_df.columns
        else 0
    )
    source_agg_col = (
        silver_df["isAggregate"].fillna(False).astype(bool)
        if "isAggregate" in silver_df.columns
        else pd.Series(False, index=silver_df.index)
    )
    agg_cnt = (
        int(
            (
                (silver_df["partner_type"].isin(["world_aggregate", "region_or_group"]))
                | source_agg_col
            ).sum()
        )
        if "partner_type" in silver_df.columns
        else 0
    )
    unknown_id_cnt = int(
        sum(
            1
            for f in flags_col
            if _has_flag(f, "unknown_reporter_identifier")
            or _has_flag(f, "unknown_partner_identifier")
        )
    )
    unmapped_hs_cnt = int(sum(1 for f in flags_col if _has_flag(f, "unmapped_hs_code")))
    ambig_hs_cnt = int(sum(1 for f in flags_col if _has_flag(f, "ambiguous_hs_mapping")))
    mirror_disc_cnt = (
        int((silver_df["mirror_status"] == "discrepancy").sum())
        if "mirror_status" in silver_df.columns
        else 0
    )
    hub_cnt = (
        int(silver_df["is_reexport_hub"].fillna(False).astype(bool).sum())
        if "is_reexport_hub" in silver_df.columns
        else 0
    )

    wb_summary, _ = summarize_world_bank_quality(econ_df)
    resolved_input_dataset = input_dataset or (
        "bronze_comtrade+bronze_world_bank" if econ_df is not None else "bronze_comtrade"
    )

    by_cy: list[dict[str, Any]] = []
    if not silver_df.empty and {"commodity_code", "year"}.issubset(silver_df.columns):
        for (cmd, yr), grp in silver_df.groupby(["commodity_code", "year"], sort=True):
            g_flags = grp["dq_flags"]
            g_val_miss = grp["value_status"] == "missing"
            g_wgt_miss = grp["net_weight_kg"].isna()
            g_qty_miss = grp["quantity"].isna()
            by_cy.append(
                {
                    "commodity_code": str(cmd),
                    "year": int(yr),
                    "silver_records": len(grp),
                    "missing_trade_value_rows": int(g_val_miss.sum()),
                    "missing_net_weight_rows": int(g_wgt_miss.sum()),
                    "missing_quantity_rows": int(g_qty_miss.sum()),
                    "distinct_missing_field_rows": int(
                        (g_val_miss | g_wgt_miss | g_qty_miss).sum()
                    ),
                    "invalid_values": int((grp["value_status"] == "invalid").sum()),
                    "world_aggregate_records": int(
                        (grp["partner_type"] == "world_aggregate").sum()
                    ),
                    "unmapped_hs_codes": int(
                        sum(1 for f in g_flags if _has_flag(f, "unmapped_hs_code"))
                    ),
                    "ambiguous_hs_mappings": int(
                        sum(1 for f in g_flags if _has_flag(f, "ambiguous_hs_mapping"))
                    ),
                    "mirror_discrepancies": int((grp["mirror_status"] == "discrepancy").sum()),
                    "hub_flagged_records": int(grp["is_reexport_hub"].astype(bool).sum()),
                }
            )

    return QualityReport(
        run_id=run_id,
        generated_utc=datetime.now(UTC).isoformat(),
        processing_version=processing_version,
        config_hash=config_hash,
        input_dataset=resolved_input_dataset,
        raw_records=raw_records,
        valid_records=len(silver_df),
        invalid_records=schema_rejected_count + int(inv_val_mask.sum()),
        invalid_numeric_observations=inv_numeric_cnt,
        missing_trade_value_rows=miss_val_cnt,
        missing_net_weight_rows=miss_wgt_cnt,
        missing_quantity_rows=miss_qty_cnt,
        missing_net_weight_and_quantity_overlap_rows=overlap_cnt,
        distinct_comtrade_rows_with_any_missing_field=distinct_miss_cnt,
        zero_trade_value_rows=int(zero_val_mask.sum()),
        zero_net_weight_rows=int(zero_wgt_mask.sum()),
        zero_quantity_rows=int(zero_qty_mask.sum()),
        duplicate_records=duplicate_count,
        aggregate_records=agg_cnt,
        world_aggregate_records=world_agg_cnt,
        unknown_identifiers=unknown_id_cnt,
        unmapped_hs_codes=unmapped_hs_cnt,
        ambiguous_hs_mappings=ambig_hs_cnt,
        harmonization_failures=unmapped_hs_cnt + ambig_hs_cnt,
        mirror_discrepancies=mirror_disc_cnt,
        hub_flagged_records=hub_cnt,
        world_bank_total_rows=int(wb_summary["world_bank_total_rows"]),
        world_bank_reported_rows=int(wb_summary["world_bank_reported_rows"]),
        world_bank_missing_rows=int(wb_summary["world_bank_missing_rows"]),
        world_bank_zero_rows=int(wb_summary["world_bank_zero_rows"]),
        world_bank_missing_by_indicator=dict(wb_summary["world_bank_missing_by_indicator"]),
        rule_results=[asdict(r) for r in rule_results],
        by_commodity_year=by_cy,
    )


def write_quality_report(report: QualityReport, quality_dir: Path) -> QualityReport:
    """Persist QualityReport atomically to JSON, Parquet, and Markdown under quality_dir."""
    quality_dir.mkdir(parents=True, exist_ok=True)
    json_path = quality_dir / "quality_report.json"
    parquet_path = quality_dir / "quality_report.parquet"
    md_path = quality_dir / "QUALITY_SUMMARY.md"

    report.json_path = str(json_path)
    report.parquet_path = str(parquet_path)
    report.markdown_path = str(md_path)

    atomic_write_json(json_path, report.to_dict())

    rules_df = pd.DataFrame(
        [
            {
                "run_id": report.run_id,
                "generated_utc": report.generated_utc,
                "processing_version": report.processing_version,
                "config_hash": report.config_hash,
                "input_dataset": report.input_dataset,
                "layer": r.get("layer", "silver"),
                "rule_id": r["rule_id"],
                "rule_name": r["rule_name"],
                "input_rows": r["input_rows"],
                "output_rows": r["output_rows"],
                "flagged_rows": r["flagged_rows"],
                "rejected_rows": r["rejected_rows"],
                "metrics_json": json.dumps(r["metrics"], sort_keys=True),
            }
            for r in report.rule_results
        ]
    )
    fd, tmp_name = tempfile.mkstemp(prefix=".qr_", suffix=".parquet", dir=quality_dir)
    os.close(fd)
    tmp_pq = Path(tmp_name)
    try:
        rules_df.to_parquet(tmp_pq, index=False)
        os.replace(tmp_pq, parquet_path)
    except Exception:
        tmp_pq.unlink(missing_ok=True)
        raise

    lines = [
        "# Silver Data Quality Summary",
        "",
        f"- **Run ID:** `{report.run_id}`",
        f"- **Generated (UTC):** `{report.generated_utc}`",
        f"- **Processing Version:** `{report.processing_version}`",
        f"- **Config Hash:** `{report.config_hash}`",
        f"- **Input Datasets:** `{report.input_dataset}`",
        "",
        "> Note: Field-level missing counts and rule flags are **not** mutually exclusive "
        "(a row missing both net weight and quantity contributes to both field counts and once to "
        "distinct affected rows). Genuine zero values are tracked separately from `NULL` missing "
        "values.",
        "",
        "## Comtrade Overall & Missing-Field Metrics",
        "",
        "| Metric | Count |",
        "|---|---:|",
        f"| Raw records | {report.raw_records:,} |",
        f"| Valid Silver trade records | {report.valid_records:,} |",
        "| Invalid trade records (schema + invalid `trade_value_usd`) | "
        f"{report.invalid_records:,} |",
        f"| Invalid numeric observations (any field) | {report.invalid_numeric_observations:,} |",
        f"| Missing `trade_value_usd` rows (`NULL`) | {report.missing_trade_value_rows:,} |",
        f"| Missing `net_weight_kg` rows (`NULL`) | {report.missing_net_weight_rows:,} |",
        f"| Missing `quantity` rows (`NULL`) | {report.missing_quantity_rows:,} |",
        "| Overlap: missing both `net_weight_kg` and `quantity` | "
        f"{report.missing_net_weight_and_quantity_overlap_rows:,} |",
        "| Distinct Comtrade rows with any missing field | "
        f"{report.distinct_comtrade_rows_with_any_missing_field:,} |",
        f"| Explicitly reported zero `trade_value_usd` rows | {report.zero_trade_value_rows:,} |",
        f"| Explicitly reported zero `net_weight_kg` rows | {report.zero_net_weight_rows:,} |",
        f"| Explicitly reported zero `quantity` rows | {report.zero_quantity_rows:,} |",
        f"| Duplicate records removed | {report.duplicate_records:,} |",
        f"| Aggregate records (World/Region/`isAggregate`) | {report.aggregate_records:,} |",
        f"| World aggregate records (`partner_code=0`) | {report.world_aggregate_records:,} |",
        f"| Unknown identifiers | {report.unknown_identifiers:,} |",
        f"| Unmapped HS codes | {report.unmapped_hs_codes:,} |",
        f"| Ambiguous / cross-regime HS rows | {report.ambiguous_hs_mappings:,} |",
        f"| Mirror discrepancies | {report.mirror_discrepancies:,} |",
        f"| Re-export hub flagged records | {report.hub_flagged_records:,} |",
        "",
        "## World Bank Indicator Completeness",
        "",
        "| Metric | Count |",
        "|---|---:|",
        f"| Total World Bank indicator rows | {report.world_bank_total_rows:,} |",
        f"| Reported non-null rows | {report.world_bank_reported_rows:,} |",
        f"| Missing indicator values (`NULL` preserved) | {report.world_bank_missing_rows:,} |",
        f"| Explicitly reported zero indicator rows | {report.world_bank_zero_rows:,} |",
    ]
    if report.world_bank_missing_by_indicator:
        lines.extend(
            [
                "",
                "| Indicator | Missing (`NULL`) Count |",
                "|---|---:|",
            ]
        )
        for ind, cnt in sorted(report.world_bank_missing_by_indicator.items()):
            lines.append(f"| `{ind}` | {cnt:,} |")

    lines.extend(
        [
            "",
            "## Rule Execution Breakdown",
            "",
            "| Layer | Rule | Name | Input | Output | Flagged | Rejected |",
            "|---|---|---|---:|---:|---:|---:|",
        ]
    )
    for r in report.rule_results:
        lines.append(
            f"| {r.get('layer', 'silver')} | {r['rule_id']} | {r['rule_name']} | "
            f"{r['input_rows']:,} | {r['output_rows']:,} | "
            f"{r['flagged_rows']:,} | {r['rejected_rows']:,} |"
        )
    atomic_write_bytes(md_path, ("\n".join(lines) + "\n").encode("utf-8"))
    return report
