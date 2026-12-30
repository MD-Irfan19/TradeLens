"""Stage 4.2 market concentration, HHI, and concentration trend analytics (Section 9.1)."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

CONCENTRATION_COLUMNS: tuple[str, ...] = (
    "importer_code",
    "importer_iso3",
    "commodity_code",
    "hs_regime",
    "year",
    "total_import_value_usd",
    "hhi",
    "top1_share",
    "top3_share",
    "supplier_count",
    "missing_supplier_count",
    "reported_zero_count",
    "processing_version",
    "config_hash",
    "pipeline_run_id",
)

CONCENTRATION_TREND_COLUMNS: tuple[str, ...] = (
    "importer_code",
    "importer_iso3",
    "commodity_code",
    "hs_regime",
    "year",
    "total_import_value_usd",
    "hhi",
    "top1_share",
    "top3_share",
    "supplier_count",
    "hhi_change",
    "top1_share_change",
    "top3_share_change",
    "supplier_count_change",
)


def compute_concentration_metrics(
    dependency_df: pd.DataFrame,
    *,
    observed_slices: pd.DataFrame | None = None,
    processing_version: str = "0.4.0",
    config_hash: str = "analytics",
    pipeline_run_id: str = "analytics-run",
) -> pd.DataFrame:
    """Compute HHI, top-1/top-3 shares, and active supplier counts per importer-commodity-year.

    Active suppliers are those with valid, non-missing import_value_usd > 0 and non-null share.
    When the active supplier set is empty OR total imports <= 0, HHI, top1_share, and
    top3_share are strictly None (NULL), never 0.
    """
    key_cols = ["importer_code", "commodity_code", "hs_regime", "year"]
    rows: list[dict[str, Any]] = []
    seen_keys: set[tuple[int, str, str, int]] = set()

    if not dependency_df.empty:
        sorted_dep = dependency_df.sort_values(
            [*key_cols, "import_value_usd", "supplier_code"],
            ascending=[True, True, True, True, False, True],
            na_position="last",
        ).reset_index(drop=True)

        for key, grp in sorted_dep.groupby(key_cols, sort=True):
            imp_c, cmd, reg, yr = key
            typed_key = (int(imp_c), str(cmd), str(reg), int(yr))
            seen_keys.add(typed_key)

            imp_iso3 = str(grp["importer_iso3"].iloc[0])
            vals = grp["import_value_usd"]
            if "observation_status" in grp.columns:
                obs_status = grp["observation_status"].astype(str)
                active_mask = (
                    (obs_status == "active")
                    & vals.notna()
                    & (vals.astype(float) > 0.0)
                    & grp["share"].notna()
                )
                miss_cnt = int((obs_status == "unavailable").sum())
                zero_cnt = int((obs_status == "zero_reported").sum())
                valid_mask = obs_status.isin(["active", "zero_reported"]) & vals.notna()
            else:
                valid_mask = vals.notna() & np.isfinite(vals.astype(float))
                active_mask = valid_mask & (vals.astype(float) > 0.0) & grp["share"].notna()
                miss_cnt = int((~valid_mask).sum())
                zero_cnt = int((valid_mask & (vals.astype(float) == 0.0)).sum())

            valid_vals = vals[valid_mask].astype(float)
            total_val: float | None = float(valid_vals.sum()) if not valid_vals.empty else None
            active = grp[active_mask].sort_values(
                ["import_value_usd", "supplier_code"], ascending=[False, True]
            )
            sup_cnt = len(active)

            if sup_cnt > 0 and total_val is not None and total_val > 0.0:
                shares = active["share"].astype(float)
                raw_hhi = float(10000.0 * (shares**2).sum())
                floor_hhi = 10000.0 / float(sup_cnt)
                # Guard only against sub-ULP floating-point drift past [10000/n, 10000]
                bounded_hhi = min(10000.0, max(floor_hhi, raw_hhi))
                hhi: float | None = bounded_hhi
                top1: float | None = min(1.0, float(shares.iloc[0]))
                top3: float | None = min(1.0, float(shares.iloc[:3].sum()))
            else:
                hhi = None
                top1 = None
                top3 = None

            rows.append(
                {
                    "importer_code": typed_key[0],
                    "importer_iso3": imp_iso3,
                    "commodity_code": typed_key[1],
                    "hs_regime": typed_key[2],
                    "year": typed_key[3],
                    "total_import_value_usd": total_val,
                    "hhi": hhi,
                    "top1_share": top1,
                    "top3_share": top3,
                    "supplier_count": sup_cnt,
                    "missing_supplier_count": miss_cnt,
                    "reported_zero_count": zero_cnt,
                    "processing_version": processing_version,
                    "config_hash": config_hash,
                    "pipeline_run_id": pipeline_run_id,
                }
            )

    if observed_slices is not None and not observed_slices.empty:
        col_imp = "importer_code" if "importer_code" in observed_slices.columns else "reporter_code"
        col_iso = "importer_iso3" if "importer_iso3" in observed_slices.columns else "reporter_iso3"
        unique_slices = observed_slices[
            [col_imp, col_iso, "commodity_code", "hs_regime", "year"]
        ].drop_duplicates()
        for r in unique_slices.itertuples(index=False):
            typed_key = (int(r[0]), str(r[2]), str(r[3]), int(r[4]))
            if typed_key in seen_keys:
                continue
            seen_keys.add(typed_key)
            rows.append(
                {
                    "importer_code": typed_key[0],
                    "importer_iso3": str(r[1]),
                    "commodity_code": typed_key[1],
                    "hs_regime": typed_key[2],
                    "year": typed_key[3],
                    "total_import_value_usd": None,
                    "hhi": None,
                    "top1_share": None,
                    "top3_share": None,
                    "supplier_count": 0,
                    "missing_supplier_count": 0,
                    "reported_zero_count": 0,
                    "processing_version": processing_version,
                    "config_hash": config_hash,
                    "pipeline_run_id": pipeline_run_id,
                }
            )

    if not rows:
        return pd.DataFrame(columns=list(CONCENTRATION_COLUMNS))

    out = pd.DataFrame(rows)[list(CONCENTRATION_COLUMNS)]
    return out.sort_values(key_cols).reset_index(drop=True)


def compute_concentration_trends(concentration_df: pd.DataFrame) -> pd.DataFrame:
    """Compute chronological year-over-year concentration changes within each HS regime.

    Respects HS classification regime boundaries and calendar gaps: whenever year t-1
    is missing from the regime or either HHI is NULL, deltas remain None (NULL).
    """
    if concentration_df.empty:
        return pd.DataFrame(columns=list(CONCENTRATION_TREND_COLUMNS))

    out_rows: list[dict[str, Any]] = []
    for (imp_c, cmd, reg), grp in concentration_df.groupby(
        ["importer_code", "commodity_code", "hs_regime"], sort=True
    ):
        ordered = grp.sort_values("year").reset_index(drop=True)
        by_year: dict[int, Any] = {int(r.year): r for r in ordered.itertuples(index=False)}
        for yr in sorted(by_year):
            curr = by_year[yr]
            prev = by_year.get(yr - 1)

            curr_hhi = None if pd.isna(curr.hhi) else float(curr.hhi)
            curr_t1 = None if pd.isna(curr.top1_share) else float(curr.top1_share)
            curr_t3 = None if pd.isna(curr.top3_share) else float(curr.top3_share)
            curr_cnt = int(curr.supplier_count)

            if prev is None:
                hhi_chg = None
                t1_chg = None
                t3_chg = None
                cnt_chg = None
            else:
                prev_hhi = None if pd.isna(prev.hhi) else float(prev.hhi)
                prev_t1 = None if pd.isna(prev.top1_share) else float(prev.top1_share)
                prev_t3 = None if pd.isna(prev.top3_share) else float(prev.top3_share)
                hhi_chg = (
                    (curr_hhi - prev_hhi)
                    if (curr_hhi is not None and prev_hhi is not None)
                    else None
                )
                t1_chg = (
                    (curr_t1 - prev_t1) if (curr_t1 is not None and prev_t1 is not None) else None
                )
                t3_chg = (
                    (curr_t3 - prev_t3) if (curr_t3 is not None and prev_t3 is not None) else None
                )
                cnt_chg = curr_cnt - int(prev.supplier_count)

            out_rows.append(
                {
                    "importer_code": int(imp_c),
                    "importer_iso3": str(curr.importer_iso3),
                    "commodity_code": str(cmd),
                    "hs_regime": str(reg),
                    "year": yr,
                    "total_import_value_usd": None
                    if pd.isna(curr.total_import_value_usd)
                    else float(curr.total_import_value_usd),
                    "hhi": curr_hhi,
                    "top1_share": curr_t1,
                    "top3_share": curr_t3,
                    "supplier_count": curr_cnt,
                    "hhi_change": hhi_chg,
                    "top1_share_change": t1_chg,
                    "top3_share_change": t3_chg,
                    "supplier_count_change": cnt_chg,
                }
            )

    return (
        pd.DataFrame(out_rows)[list(CONCENTRATION_TREND_COLUMNS)]
        .sort_values(["importer_code", "commodity_code", "hs_regime", "year"])
        .reset_index(drop=True)
    )
