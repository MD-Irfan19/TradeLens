"""Silver Quality Rule 5: Missing, genuine zero, and invalid value validation."""

import math
from typing import Any

import pandas as pd

from tradelens.quality.models import QualityRuleResult, add_dq_flag, ensure_dq_flags_column


def _parse_numeric_cell(raw: Any) -> tuple[float | None, str]:
    """Classify a numeric cell into ('reported', 'missing', 'invalid') without zero-filling."""
    if raw is None:
        return None, "missing"
    if isinstance(raw, bool):
        return None, "invalid"
    try:
        if pd.isna(raw):
            return None, "missing"
    except (TypeError, ValueError):
        pass
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None, "invalid"
    if not math.isfinite(val) or val < 0.0:
        return None, "invalid"
    return val, "reported"


def apply_missing_and_invalid_values(
    df: pd.DataFrame,
) -> tuple[pd.DataFrame, QualityRuleResult]:
    """Preserve missing and genuine zero values; flag invalid numeric observations."""
    out = ensure_dq_flags_column(df)
    if out.empty:
        out["trade_value_usd"] = pd.Series(dtype="float64")
        out["net_weight_kg"] = pd.Series(dtype="float64")
        out["quantity"] = pd.Series(dtype="float64")
        out["quantity_unit"] = pd.Series(dtype="object")
        out["value_status"] = pd.Series(dtype="object")
        return out, QualityRuleResult(
            rule_id="rule_5",
            rule_name="missing_and_invalid_values",
            input_rows=0,
            output_rows=0,
            metrics={
                "reported_values": 0,
                "missing_values": 0,
                "invalid_values": 0,
                "zero_trade_values": 0,
            },
        )

    trade_vals: list[float | None] = []
    val_statuses: list[str] = []
    net_wgts: list[float | None] = []
    wgt_missing: list[bool] = []
    wgt_invalid: list[bool] = []
    qtys: list[float | None] = []
    qty_units: list[str | None] = []
    qty_missing: list[bool] = []
    qty_invalid: list[bool] = []

    raw_net = out["netWgt"] if "netWgt" in out.columns else [None] * len(out)
    raw_qty = out["qty"] if "qty" in out.columns else [None] * len(out)
    raw_qu_code = out["qtyUnitCode"] if "qtyUnitCode" in out.columns else [-1] * len(out)
    raw_qu_abbr = out["qtyUnitAbbr"] if "qtyUnitAbbr" in out.columns else ["N/A"] * len(out)

    for pv_raw, nw_raw, q_raw, qu_code, qu_abbr in zip(
        out["primaryValue"], raw_net, raw_qty, raw_qu_code, raw_qu_abbr, strict=True
    ):
        pv, pv_status = _parse_numeric_cell(pv_raw)
        trade_vals.append(pv)
        val_statuses.append(pv_status)

        nw, nw_status = _parse_numeric_cell(nw_raw)
        net_wgts.append(nw)
        wgt_missing.append(nw_status == "missing")
        wgt_invalid.append(nw_status == "invalid")

        qu_abbr_clean = str(qu_abbr or "").strip()
        try:
            qu_code_int = int(qu_code) if qu_code is not None and not pd.isna(qu_code) else -1
        except (TypeError, ValueError):
            qu_code_int = -1

        q_val, q_status = _parse_numeric_cell(q_raw)
        if qu_code_int == -1 or qu_abbr_clean.upper() in ("", "N/A"):
            qtys.append(q_val if q_status == "reported" else None)
            qty_units.append(None)
            qty_missing.append(q_status == "missing")
            qty_invalid.append(q_status == "invalid")
        else:
            qtys.append(q_val)
            qty_units.append(qu_abbr_clean)
            qty_missing.append(q_status == "missing")
            qty_invalid.append(q_status == "invalid")

    out["trade_value_usd"] = pd.Series(trade_vals, index=out.index, dtype="float64")
    out["net_weight_kg"] = pd.Series(net_wgts, index=out.index, dtype="float64")
    out["quantity"] = pd.Series(qtys, index=out.index, dtype="float64")
    out["quantity_unit"] = pd.Series(qty_units, index=out.index, dtype="object")
    out["value_status"] = pd.Series(val_statuses, index=out.index, dtype="object")

    missing_val_mask = out["value_status"] == "missing"
    invalid_val_mask = out["value_status"] == "invalid"
    zero_val_mask = (out["value_status"] == "reported") & (out["trade_value_usd"] == 0.0)
    wgt_miss_mask = pd.Series(wgt_missing, index=out.index)
    wgt_inv_mask = pd.Series(wgt_invalid, index=out.index)
    qty_miss_mask = pd.Series(qty_missing, index=out.index)
    qty_inv_mask = pd.Series(qty_invalid, index=out.index)

    out = add_dq_flag(out, missing_val_mask, "missing_trade_value")
    out = add_dq_flag(out, invalid_val_mask, "invalid_trade_value")
    out = add_dq_flag(out, zero_val_mask, "zero_trade_value")
    out = add_dq_flag(out, wgt_miss_mask, "missing_net_weight")
    out = add_dq_flag(out, wgt_inv_mask, "invalid_net_weight")
    out = add_dq_flag(out, qty_miss_mask, "missing_quantity")
    out = add_dq_flag(out, qty_inv_mask, "invalid_quantity")

    zero_wgt_mask = (out["net_weight_kg"].notna()) & (out["net_weight_kg"] == 0.0)
    zero_qty_mask = (out["quantity"].notna()) & (out["quantity"] == 0.0)
    wgt_qty_overlap_mask = wgt_miss_mask & qty_miss_mask
    any_missing_field_mask = missing_val_mask | wgt_miss_mask | qty_miss_mask
    any_invalid_field_mask = invalid_val_mask | wgt_inv_mask | qty_inv_mask
    any_flagged = any_missing_field_mask | any_invalid_field_mask

    return out, QualityRuleResult(
        rule_id="rule_5",
        rule_name="missing_and_invalid_values",
        input_rows=len(df),
        output_rows=len(out),
        flagged_rows=int(any_flagged.sum()),
        metrics={
            "reported_values": int((out["value_status"] == "reported").sum()),
            "missing_values": int(missing_val_mask.sum()),
            "missing_trade_values": int(missing_val_mask.sum()),
            "invalid_values": int(invalid_val_mask.sum()),
            "zero_trade_values": int(zero_val_mask.sum()),
            "missing_net_weight": int(wgt_miss_mask.sum()),
            "invalid_net_weight": int(wgt_inv_mask.sum()),
            "zero_net_weight": int(zero_wgt_mask.sum()),
            "missing_quantity": int(qty_miss_mask.sum()),
            "invalid_quantity": int(qty_inv_mask.sum()),
            "zero_quantity": int(zero_qty_mask.sum()),
            "missing_net_weight_and_quantity_overlap": int(wgt_qty_overlap_mask.sum()),
            "distinct_rows_with_any_missing_trade_field": int(any_missing_field_mask.sum()),
            "invalid_numeric_observations": int(any_invalid_field_mask.sum()),
        },
    )
