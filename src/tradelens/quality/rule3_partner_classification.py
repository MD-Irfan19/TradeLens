"""Silver Quality Rule 3: Partner classification and aggregate separation."""

import pandas as pd

from tradelens.quality.models import QualityRuleResult, add_dq_flag, ensure_dq_flags_column
from tradelens.quality.reference import ReferenceCatalog


def apply_partner_classification(
    df: pd.DataFrame,
    catalog: ReferenceCatalog,
) -> tuple[pd.DataFrame, QualityRuleResult]:
    """Classify partner_type using M49 catalog without discarding World rows from Silver."""
    out = ensure_dq_flags_column(df)
    if out.empty:
        out["partner_type"] = pd.Series(dtype="object")
        return out, QualityRuleResult(
            rule_id="rule_3",
            rule_name="partner_classification",
            input_rows=0,
            output_rows=0,
            metrics={"world_aggregate_rows": 0, "aggregate_rows": 0},
        )

    partner_types: list[str] = []
    is_stat_terr: list[bool] = []
    is_unalloc: list[bool] = []

    for p_code_raw, p_iso_raw in zip(out["partner_code"], out["partner_iso3"], strict=True):
        p_code = int(p_code_raw)
        ref = catalog.get(p_code)
        if ref is not None:
            partner_types.append(ref.partner_type)
            is_stat_terr.append(p_code == 490)
            is_unalloc.append(ref.partner_type == "special" and p_code != 490)
        elif str(p_iso_raw).strip() in ("W00", "WLD"):
            partner_types.append("world_aggregate")
            is_stat_terr.append(False)
            is_unalloc.append(False)
        else:
            partner_types.append("special")
            is_stat_terr.append(False)
            is_unalloc.append(True)

    out["partner_type"] = partner_types
    world_mask = out["partner_type"] == "world_aggregate"
    region_mask = out["partner_type"] == "region_or_group"
    stat_mask = pd.Series(is_stat_terr, index=out.index)
    unalloc_mask = pd.Series(is_unalloc, index=out.index)
    self_mask = out["reporter_code"] == out["partner_code"]

    out = add_dq_flag(out, world_mask, "world_aggregate")
    out = add_dq_flag(out, region_mask, "region_or_group_partner")
    out = add_dq_flag(out, stat_mask, "statistical_territory")
    out = add_dq_flag(out, unalloc_mask, "special_unallocated_partner")
    out = add_dq_flag(out, self_mask, "self_partner")

    source_agg_col = (
        out["isAggregate"].fillna(False).astype(bool)
        if "isAggregate" in out.columns
        else pd.Series(False, index=out.index)
    )
    aggregate_rows = int((world_mask | region_mask | source_agg_col).sum())

    return out, QualityRuleResult(
        rule_id="rule_3",
        rule_name="partner_classification",
        input_rows=len(df),
        output_rows=len(out),
        flagged_rows=int((world_mask | region_mask | stat_mask | unalloc_mask | self_mask).sum()),
        metrics={
            "world_aggregate_rows": int(world_mask.sum()),
            "region_or_group_rows": int(region_mask.sum()),
            "special_rows": int((out["partner_type"] == "special").sum()),
            "statistical_territory_rows": int(stat_mask.sum()),
            "self_partner_rows": int(self_mask.sum()),
            "aggregate_rows": aggregate_rows,
        },
    )
