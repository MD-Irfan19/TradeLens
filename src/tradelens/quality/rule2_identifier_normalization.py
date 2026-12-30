"""Silver Quality Rule 2: Reporter and partner identifier normalization."""

import pandas as pd

from tradelens.quality.models import QualityRuleResult, add_dq_flag, ensure_dq_flags_column
from tradelens.quality.reference import ReferenceCatalog


def apply_identifier_normalization(
    df: pd.DataFrame,
    catalog: ReferenceCatalog,
) -> tuple[pd.DataFrame, QualityRuleResult]:
    """Normalize reporter/partner M49 and ISO3 codes against catalog; flag unknowns."""
    out = ensure_dq_flags_column(df)
    if out.empty:
        out["reporter_code"] = pd.Series(dtype="int64")
        out["reporter_iso3"] = pd.Series(dtype="object")
        out["partner_code"] = pd.Series(dtype="int64")
        out["partner_iso3"] = pd.Series(dtype="object")
        return out, QualityRuleResult(
            rule_id="rule_2",
            rule_name="identifier_normalization",
            input_rows=0,
            output_rows=0,
            metrics={"unknown_identifiers": 0},
        )

    rep_codes: list[int] = []
    rep_isos: list[str] = []
    unknown_rep: list[bool] = []

    part_codes: list[int] = []
    part_isos: list[str] = []
    unknown_part: list[bool] = []

    for r_code_raw, r_iso_raw, p_code_raw, p_iso_raw in zip(
        out["reporterCode"],
        out["reporterISO"],
        out["partnerCode"],
        out["partnerISO"],
        strict=True,
    ):
        r_code = int(r_code_raw)
        r_ref = catalog.get(r_code)
        r_iso_clean = str(r_iso_raw or "").strip().upper()
        rep_codes.append(r_code)
        if r_ref is not None:
            rep_isos.append(r_ref.iso3)
            unknown_rep.append(False)
        else:
            rep_isos.append(r_iso_clean or "UNK")
            unknown_rep.append(True)

        p_code = int(p_code_raw)
        p_ref = catalog.get(p_code)
        p_iso_clean = str(p_iso_raw or "").strip().upper()
        part_codes.append(p_code)
        if p_ref is not None:
            part_isos.append(p_ref.iso3)
            unknown_part.append(False)
        else:
            part_isos.append(p_iso_clean or "UNK")
            unknown_part.append(True)

    out["reporter_code"] = rep_codes
    out["reporter_iso3"] = rep_isos
    out["partner_code"] = part_codes
    out["partner_iso3"] = part_isos

    rep_mask = pd.Series(unknown_rep, index=out.index)
    part_mask = pd.Series(unknown_part, index=out.index)
    out = add_dq_flag(out, rep_mask, "unknown_reporter_identifier")
    out = add_dq_flag(out, part_mask, "unknown_partner_identifier")
    any_unknown = rep_mask | part_mask

    return out, QualityRuleResult(
        rule_id="rule_2",
        rule_name="identifier_normalization",
        input_rows=len(df),
        output_rows=len(out),
        flagged_rows=int(any_unknown.sum()),
        metrics={
            "unknown_reporters": int(rep_mask.sum()),
            "unknown_partners": int(part_mask.sum()),
            "unknown_identifiers": int(any_unknown.sum()),
        },
    )
