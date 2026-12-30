"""Silver Quality Rule 6: Version-aware HS classification harmonization."""

from collections.abc import Mapping
from typing import Any

import pandas as pd

from tradelens.quality.models import QualityRuleResult, add_dq_flag, ensure_dq_flags_column


def apply_hs_harmonization(
    df: pd.DataFrame,
    hs_mappings: Mapping[str, Any],
) -> tuple[pd.DataFrame, QualityRuleResult]:
    """Harmonize commodity codes strictly inside compatible HS regimes."""
    out = ensure_dq_flags_column(df)
    if out.empty:
        out["hs_regime"] = pd.Series(dtype="object")
        out["commodity_code_harmonized"] = pd.Series(dtype="object")
        return out, QualityRuleResult(
            rule_id="rule_6",
            rule_name="hs_harmonization",
            input_rows=0,
            output_rows=0,
            metrics={"unmapped_hs_codes": 0, "ambiguous_hs_mappings": 0},
        )

    cmd_rules: Mapping[str, Any] = hs_mappings.get("commodities", {})
    regimes: list[str] = []
    harmonized: list[str | None] = []
    unmapped_mask_vals: list[bool] = []
    ambiguous_mask_vals: list[bool] = []
    caveat_3102_vals: list[bool] = []
    transition_2017_vals: list[bool] = []

    for cmd_raw, cls_raw, yr_raw in zip(
        out["commodity_code"], out["classification"], out["year"], strict=True
    ):
        cmd = str(cmd_raw).strip()
        cls = str(cls_raw).strip().upper()
        year = int(yr_raw)
        rule = cmd_rules.get(cmd)

        if not isinstance(rule, Mapping):
            regimes.append("UNMAPPED")
            harmonized.append(None)
            unmapped_mask_vals.append(True)
            ambiguous_mask_vals.append(False)
            caveat_3102_vals.append(False)
            transition_2017_vals.append(False)
            continue

        # Multi-regime commodities (e.g. HS 8542) define explicit edition_to_regime + yearly_rules
        if "edition_to_regime" in rule:
            ed_map: Mapping[str, str] = rule["edition_to_regime"]
            regime = ed_map.get(cls)
            if regime is None:
                regimes.append("UNMAPPED")
                harmonized.append(None)
                unmapped_mask_vals.append(True)
                ambiguous_mask_vals.append(False)
                caveat_3102_vals.append(False)
                transition_2017_vals.append(False)
                continue

            yearly = rule.get("yearly_rules", {}).get(year) or rule.get("yearly_rules", {}).get(
                str(year)
            )
            compat_eds = set(yearly.get("compatible_editions", [])) if yearly else set()
            is_ambig = regime == "8542_H2_LEGACY" or (cls not in compat_eds)
            is_trans_2017 = year == 2017

            regimes.append(regime)
            harmonized.append(None if is_ambig else cmd)
            unmapped_mask_vals.append(False)
            ambiguous_mask_vals.append(is_ambig)
            caveat_3102_vals.append(False)
            transition_2017_vals.append(is_trans_2017)
        else:
            compat_eds = {str(e).upper() for e in rule.get("compatible_editions", [])}
            target_regime = str(rule.get("target_regime", "UNKNOWN"))
            if cls in compat_eds:
                regimes.append(target_regime)
                harmonized.append(cmd)
                unmapped_mask_vals.append(False)
                ambiguous_mask_vals.append(False)
                caveat_3102_vals.append(bool(rule.get("internal_subheading_caveat")))
                transition_2017_vals.append(False)
            else:
                regimes.append("UNMAPPED")
                harmonized.append(None)
                unmapped_mask_vals.append(True)
                ambiguous_mask_vals.append(False)
                caveat_3102_vals.append(False)
                transition_2017_vals.append(False)

    out["hs_regime"] = pd.Series(regimes, index=out.index, dtype="object")
    out["commodity_code_harmonized"] = pd.Series(harmonized, index=out.index, dtype="object")

    unmapped_mask = pd.Series(unmapped_mask_vals, index=out.index)
    ambig_mask = pd.Series(ambiguous_mask_vals, index=out.index)
    caveat_mask = pd.Series(caveat_3102_vals, index=out.index)
    trans_mask = pd.Series(transition_2017_vals, index=out.index)

    out = add_dq_flag(out, unmapped_mask, "unmapped_hs_code")
    out = add_dq_flag(out, ambig_mask, "ambiguous_hs_mapping")
    out = add_dq_flag(out, ambig_mask, "hs_incompatible_regime")
    out = add_dq_flag(out, caveat_mask, "hs_3102_70_internal_merge_caveat")
    out = add_dq_flag(out, trans_mask, "hs_8542_2017_transition_year")

    return out, QualityRuleResult(
        rule_id="rule_6",
        rule_name="hs_harmonization",
        input_rows=len(df),
        output_rows=len(out),
        flagged_rows=int((unmapped_mask | ambig_mask | caveat_mask | trans_mask).sum()),
        metrics={
            "unmapped_hs_codes": int(unmapped_mask.sum()),
            "ambiguous_hs_mappings": int(ambig_mask.sum()),
            "harmonization_failures": int((unmapped_mask | ambig_mask).sum()),
            "hs_3102_caveat_rows": int(caveat_mask.sum()),
            "hs_8542_2017_transition_rows": int(trans_mask.sum()),
        },
    )
