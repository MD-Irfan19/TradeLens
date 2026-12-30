"""Silver Quality Rule 7: Bilateral mirror comparison without silent fallback."""

import pandas as pd

from tradelens.quality.models import (
    DEFAULT_MIRROR_DISCREPANCY_THRESHOLD,
    QualityRuleResult,
    add_dq_flag,
    ensure_dq_flags_column,
)


def apply_mirror_comparison(
    df: pd.DataFrame,
    *,
    discrepancy_threshold: float = DEFAULT_MIRROR_DISCREPANCY_THRESHOLD,
) -> tuple[pd.DataFrame, QualityRuleResult]:
    """Compare exporter FOB vs importer CIF rows; preserve both sides and flag spreads."""
    if discrepancy_threshold <= 0 or discrepancy_threshold >= 1:
        raise ValueError("mirror_discrepancy_threshold must be strictly between 0 and 1.")

    out = ensure_dq_flags_column(df)
    if out.empty:
        out["mirror_ratio"] = pd.Series(dtype="float64")
        out["mirror_status"] = pd.Series(dtype="object")
        out["is_mirror_fallback"] = pd.Series(dtype="bool")
        return out, QualityRuleResult(
            rule_id="rule_7",
            rule_name="mirror_comparison",
            input_rows=0,
            output_rows=0,
            metrics={
                "mirror_matched": 0,
                "mirror_discrepancies": 0,
                "mirror_regime_mismatch": 0,
                "mirror_unavailable": 0,
                "discrepancy_threshold": discrepancy_threshold,
            },
        )

    # Index bilateral trade observations (exclude World aggregates and non-reported values)
    bilateral_mask = out["partner_type"] != "world_aggregate"
    imp_lookup: dict[tuple[int, int, str, int], list[tuple[str, float | None, str]]] = {}
    exp_lookup: dict[tuple[int, int, str, int], list[tuple[str, float | None, str]]] = {}

    for row in out[bilateral_mask].itertuples(index=False):
        rc = int(row.reporter_code)
        pc = int(row.partner_code)
        cmd = str(row.commodity_code)
        yr = int(row.year)
        regime = str(row.hs_regime)
        val = None if pd.isna(row.trade_value_usd) else float(row.trade_value_usd)
        status = str(row.value_status)
        if row.flow == "import":
            # Importer=rc, Exporter=pc -> key=(exporter, importer, cmd, year)
            imp_lookup.setdefault((pc, rc, cmd, yr), []).append((regime, val, status))
        elif row.flow == "export":
            # Exporter=rc, Importer=pc -> key=(exporter, importer, cmd, year)
            exp_lookup.setdefault((rc, pc, cmd, yr), []).append((regime, val, status))

    ratios: list[float | None] = []
    statuses: list[str] = []

    for row in out.itertuples(index=False):
        if row.partner_type == "world_aggregate" or row.flow not in ("import", "export"):
            ratios.append(None)
            statuses.append("not_applicable_aggregate")
            continue

        rc = int(row.reporter_code)
        pc = int(row.partner_code)
        cmd = str(row.commodity_code)
        yr = int(row.year)
        own_regime = str(row.hs_regime)
        own_val = None if pd.isna(row.trade_value_usd) else float(row.trade_value_usd)

        if row.flow == "import":
            key = (pc, rc, cmd, yr)
            counterparts = exp_lookup.get(key, [])
            missing_reason = "unavailable_no_exporter_report"
        else:
            key = (rc, pc, cmd, yr)
            counterparts = imp_lookup.get(key, [])
            missing_reason = "unavailable_no_importer_report"

        if not counterparts:
            ratios.append(None)
            statuses.append(missing_reason)
            continue

        if own_val is None or row.value_status != "reported":
            ratios.append(None)
            statuses.append("unavailable_invalid_or_missing_own_value")
            continue

        compat_vals = [
            v
            for reg, v, st in counterparts
            if reg == own_regime and reg != "UNMAPPED" and st == "reported" and v is not None
        ]
        if not compat_vals:
            # Check if counterpart existed under an incompatible regime
            has_other_regime = any(reg != own_regime for reg, _, _ in counterparts)
            ratios.append(None)
            statuses.append(
                "regime_mismatch" if has_other_regime else "unavailable_missing_counterpart_value"
            )
            continue

        other_val = compat_vals[0]
        imp_val = own_val if row.flow == "import" else other_val
        exp_val = other_val if row.flow == "import" else own_val

        if exp_val == 0.0:
            ratios.append(None)
            statuses.append("unavailable_zero_exporter_value")
            continue

        ratio = imp_val / exp_val
        denom = max(imp_val, exp_val)
        rel_diff = abs(imp_val - exp_val) / denom if denom > 0.0 else 0.0
        ratios.append(round(ratio, 6))
        statuses.append("discrepancy" if rel_diff > discrepancy_threshold else "matched")

    out["mirror_ratio"] = pd.Series(ratios, index=out.index, dtype="float64")
    out["mirror_status"] = pd.Series(statuses, index=out.index, dtype="object")
    out["is_mirror_fallback"] = False

    disc_mask = out["mirror_status"] == "discrepancy"
    mismatch_mask = out["mirror_status"] == "regime_mismatch"
    out = add_dq_flag(out, disc_mask, "mirror_discrepancy")
    out = add_dq_flag(out, mismatch_mask, "mirror_regime_mismatch")

    unavail_mask = out["mirror_status"].str.startswith("unavailable_")
    matched_mask = out["mirror_status"] == "matched"

    return out, QualityRuleResult(
        rule_id="rule_7",
        rule_name="mirror_comparison",
        input_rows=len(df),
        output_rows=len(out),
        flagged_rows=int((disc_mask | mismatch_mask).sum()),
        metrics={
            "mirror_matched": int(matched_mask.sum()),
            "mirror_discrepancies": int(disc_mask.sum()),
            "mirror_regime_mismatch": int(mismatch_mask.sum()),
            "mirror_unavailable": int(unavail_mask.sum()),
            "discrepancy_threshold": discrepancy_threshold,
        },
    )
