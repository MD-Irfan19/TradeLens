"""Silver Quality Rule 4: Complete observation-key deduplication with provenance."""

import hashlib

import pandas as pd

from tradelens.quality.models import QualityRuleResult, ensure_dq_flags_column

_FLOW_CANONICAL = {"M": "import", "X": "export", "RM": "reimport", "RX": "reexport"}


def compute_observation_id(
    *,
    reporter_code: int,
    partner_code: int,
    partner2_code: int,
    flow: str,
    year: int,
    classification: str,
    commodity_code: str,
    customs_code: str,
    mot_code: int,
) -> str:
    """Compute a deterministic SHA-256 hash over the complete natural observation key."""
    key_str = "|".join(
        [
            str(int(reporter_code)),
            str(int(partner_code)),
            str(int(partner2_code)),
            str(flow).strip().lower(),
            str(int(year)),
            str(classification).strip().upper(),
            str(commodity_code).strip(),
            str(customs_code).strip().upper(),
            str(int(mot_code)),
        ]
    )
    return hashlib.sha256(key_str.encode("utf-8")).hexdigest()


def apply_deduplication(
    df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, QualityRuleResult]:
    """Deduplicate strictly by full observation key; preserve identical values on distinct keys."""
    out = ensure_dq_flags_column(df)
    if out.empty:
        out["flow"] = pd.Series(dtype="object")
        out["observation_id"] = pd.Series(dtype="object")
        empty_dups = out.iloc[0:0].copy()
        empty_dups["kept_observation_id"] = pd.Series(dtype="object")
        empty_dups["kept_source_request_hash"] = pd.Series(dtype="object")
        return (
            out,
            empty_dups,
            QualityRuleResult(
                rule_id="rule_4",
                rule_name="deduplication",
                input_rows=0,
                output_rows=0,
                metrics={"duplicate_records": 0},
            ),
        )

    out["flow"] = [
        _FLOW_CANONICAL.get(str(fc).strip().upper(), str(fc).strip().lower())
        for fc in out["flowCode"]
    ]
    out["year"] = out["year"].astype(int)
    out["classification"] = out["classificationCode"].astype(str).str.strip().str.upper()
    out["commodity_code"] = out["cmdCode"].astype(str).str.strip()

    partner2_vals = (
        out["partner2Code"].astype(int)
        if "partner2Code" in out.columns
        else pd.Series(0, index=out.index)
    )
    customs_vals = (
        out["customsCode"].astype(str).str.strip()
        if "customsCode" in out.columns
        else pd.Series("C00", index=out.index)
    )
    mot_vals = (
        out["motCode"].astype(int) if "motCode" in out.columns else pd.Series(0, index=out.index)
    )

    out["observation_id"] = [
        compute_observation_id(
            reporter_code=rc,
            partner_code=pc,
            partner2_code=p2,
            flow=fl,
            year=yr,
            classification=cls,
            commodity_code=cmd,
            customs_code=cust,
            mot_code=mot,
        )
        for rc, pc, p2, fl, yr, cls, cmd, cust, mot in zip(
            out["reporter_code"],
            out["partner_code"],
            partner2_vals,
            out["flow"],
            out["year"],
            out["classification"],
            out["commodity_code"],
            customs_vals,
            mot_vals,
            strict=True,
        )
    ]

    sort_cols = ["observation_id", "source_request_hash", "source_ingestion_timestamp"]
    available_sort = [c for c in sort_cols if c in out.columns]
    out = out.sort_values(available_sort, ascending=True, kind="mergesort").reset_index(drop=True)

    dup_mask = out.duplicated(subset=["observation_id"], keep="first")
    dropped = out[dup_mask].copy()
    deduped = out[~dup_mask].reset_index(drop=True)

    if not dropped.empty:
        kept_lookup = deduped.set_index("observation_id")["source_request_hash"].to_dict()
        dropped["kept_observation_id"] = dropped["observation_id"]
        dropped["kept_source_request_hash"] = [
            kept_lookup.get(oid, "") for oid in dropped["observation_id"]
        ]
    else:
        dropped["kept_observation_id"] = pd.Series(dtype="object")
        dropped["kept_source_request_hash"] = pd.Series(dtype="object")

    return (
        deduped,
        dropped.reset_index(drop=True),
        QualityRuleResult(
            rule_id="rule_4",
            rule_name="deduplication",
            input_rows=len(df),
            output_rows=len(deduped),
            rejected_rows=len(dropped),
            metrics={"duplicate_records": len(dropped)},
        ),
    )
