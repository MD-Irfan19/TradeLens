"""Silver Quality Rule 8: Transparency flagging for known re-export hubs."""

import pandas as pd

from tradelens.quality.models import QualityRuleResult, add_dq_flag, ensure_dq_flags_column
from tradelens.quality.reference import ReferenceCatalog


def apply_reexport_hub_flagging(
    df: pd.DataFrame,
    catalog: ReferenceCatalog,
) -> tuple[pd.DataFrame, QualityRuleResult]:
    """Flag records involving known re-export hubs without dropping observations."""
    out = ensure_dq_flags_column(df)
    if out.empty:
        out["is_reexport_hub"] = pd.Series(dtype="bool")
        return out, QualityRuleResult(
            rule_id="rule_8",
            rule_name="reexport_hub_flagging",
            input_rows=0,
            output_rows=0,
            metrics={"hub_flagged_records": 0},
        )

    hub_set = set(catalog.hub_codes)
    rep_hub = out["reporter_code"].isin(hub_set)
    part_hub = out["partner_code"].isin(hub_set)
    either_hub = rep_hub | part_hub

    out["is_reexport_hub"] = either_hub.astype(bool)
    out = add_dq_flag(out, either_hub, "reexport_hub")

    return out, QualityRuleResult(
        rule_id="rule_8",
        rule_name="reexport_hub_flagging",
        input_rows=len(df),
        output_rows=len(out),
        flagged_rows=int(either_hub.sum()),
        metrics={
            "hub_flagged_records": int(either_hub.sum()),
            "hub_reporter_records": int(rep_hub.sum()),
            "hub_partner_records": int(part_hub.sum()),
        },
    )
