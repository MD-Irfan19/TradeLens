"""Stage 4.3 historical supplier trends, rank changes, entry/exit, and volatility."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import numpy as np
import pandas as pd

TRENDS_COLUMNS: tuple[str, ...] = (
    "importer_code",
    "importer_iso3",
    "commodity_code",
    "hs_regime",
    "supplier_code",
    "supplier_iso3",
    "year",
    "import_value_usd",
    "share",
    "rank",
    "yoy_growth",
    "share_change",
    "rank_change",
    "entry_exit_flag",
    "volatility",
    "processing_version",
    "config_hash",
    "pipeline_run_id",
)


def compute_historical_trends(
    dependency_df: pd.DataFrame,
    *,
    observed_years_by_slice: Mapping[tuple[int, str, str], set[int]] | None = None,
    processing_version: str = "0.4.0",
    config_hash: str = "analytics",
    pipeline_run_id: str = "analytics-run",
) -> pd.DataFrame:
    """Compute YoY growth, share/rank changes, entry/exit, and trailing 3y volatility.

    - Strictly partitioned by (importer_code, commodity_code, hs_regime) so growth is
      never computed across incompatible HS regimes.
    - Respects missing historical calendar years: if yr - 1 has no observed data for the
      slice, YoY growth, share_change, and rank_change remain NULL and returning suppliers
      that already existed earlier in that regime are not mislabeled as new entries.
    - rank_change = previous_rank - current_rank (positive means rank improved).
    - Exited suppliers emit explicit rows with import_value_usd=NULL (never zero).
    """
    cols = list(TRENDS_COLUMNS)
    if dependency_df.empty:
        return pd.DataFrame(columns=cols)

    out_rows: list[dict[str, Any]] = []
    series_cols = ["importer_code", "commodity_code", "hs_regime"]

    for (imp_code, cmd, regime), s_grp in dependency_df.groupby(series_cols, sort=True):
        slice_key = (int(imp_code), str(cmd), str(regime))
        imp_iso3 = str(s_grp["importer_iso3"].iloc[0])

        extra_years = (
            observed_years_by_slice.get(slice_key, set()) if observed_years_by_slice else set()
        )
        observed_years = sorted(
            {int(y) for y in s_grp["year"].unique()} | {int(y) for y in extra_years}
        )
        if not observed_years:
            continue
        min_year = observed_years[0]
        observed_year_set = set(observed_years)

        sup_names: dict[int, str] = {}
        active_by_year: dict[int, dict[int, tuple[float, float | None, int | None]]] = {
            y: {} for y in observed_years
        }
        for row in s_grp.itertuples(index=False):
            sc = int(row.supplier_code)
            yr = int(row.year)
            sup_names[sc] = str(row.supplier_iso3)
            val = None if pd.isna(row.import_value_usd) else float(row.import_value_usd)
            if val is None or val <= 0.0:
                continue
            sh = None if pd.isna(row.share) else float(row.share)
            rk = (
                None
                if (not hasattr(row, "rank") or row.rank is None or pd.isna(row.rank))
                else int(row.rank)
            )
            active_by_year[yr][sc] = (val, sh, rk)

        for sc in sorted(sup_names):
            sup_iso3 = sup_names[sc]
            growth_history: dict[int, float | None] = {}
            seen_earlier = False

            for yr in observed_years:
                curr = active_by_year[yr].get(sc)
                prior_year_observed = (yr - 1) in observed_year_set
                prev = active_by_year[yr - 1].get(sc) if prior_year_observed else None

                if curr is not None:
                    val, share, rk = curr
                    if yr == min_year:
                        flag = "initial"
                        yoy: float | None = None
                        sh_chg: float | None = None
                        rk_chg: int | None = None
                    elif not prior_year_observed:
                        flag = "continuing" if seen_earlier else "entry"
                        yoy = None
                        sh_chg = None
                        rk_chg = None
                    elif prev is not None:
                        flag = "continuing"
                        prev_val, prev_share, prev_rk = prev
                        yoy = (val - prev_val) / prev_val if prev_val > 0.0 else None
                        sh_chg = (
                            (share - prev_share)
                            if (share is not None and prev_share is not None)
                            else None
                        )
                        rk_chg = (
                            (prev_rk - rk) if (rk is not None and prev_rk is not None) else None
                        )
                    else:
                        flag = "entry"
                        yoy = None
                        sh_chg = None
                        rk_chg = None

                    growth_history[yr] = yoy
                    seen_earlier = True

                    window_vals = [
                        g
                        for wy in (yr - 2, yr - 1, yr)
                        if (g := growth_history.get(wy)) is not None
                    ]
                    vol = float(np.std(window_vals, ddof=1)) if len(window_vals) >= 2 else None
                    out_rows.append(
                        {
                            "importer_code": slice_key[0],
                            "importer_iso3": imp_iso3,
                            "commodity_code": slice_key[1],
                            "hs_regime": slice_key[2],
                            "supplier_code": sc,
                            "supplier_iso3": sup_iso3,
                            "year": yr,
                            "import_value_usd": val,
                            "share": share,
                            "rank": rk,
                            "yoy_growth": yoy,
                            "share_change": sh_chg,
                            "rank_change": rk_chg,
                            "entry_exit_flag": flag,
                            "volatility": vol,
                            "processing_version": processing_version,
                            "config_hash": config_hash,
                            "pipeline_run_id": pipeline_run_id,
                        }
                    )
                elif prev is not None:
                    growth_history[yr] = None
                    out_rows.append(
                        {
                            "importer_code": slice_key[0],
                            "importer_iso3": imp_iso3,
                            "commodity_code": slice_key[1],
                            "hs_regime": slice_key[2],
                            "supplier_code": sc,
                            "supplier_iso3": sup_iso3,
                            "year": yr,
                            "import_value_usd": None,
                            "share": None,
                            "rank": None,
                            "yoy_growth": None,
                            "share_change": None,
                            "rank_change": None,
                            "entry_exit_flag": "exit",
                            "volatility": None,
                            "processing_version": processing_version,
                            "config_hash": config_hash,
                            "pipeline_run_id": pipeline_run_id,
                        }
                    )

    if not out_rows:
        return pd.DataFrame(columns=cols)

    out = (
        pd.DataFrame(out_rows)[cols]
        .sort_values(["importer_code", "commodity_code", "hs_regime", "supplier_code", "year"])
        .reset_index(drop=True)
    )
    out["rank"] = pd.Series(out["rank"], dtype="Int64")
    out["rank_change"] = pd.Series(out["rank_change"], dtype="Int64")
    return out
