"""Stage 4.1 supplier dependency and import share analytics (Section 9.1)."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

DEPENDENCY_COLUMNS: tuple[str, ...] = (
    "importer_code",
    "importer_iso3",
    "commodity_code",
    "hs_regime",
    "supplier_code",
    "supplier_iso3",
    "supplier_type",
    "year",
    "import_value_usd",
    "net_weight_kg",
    "share",
    "rank",
    "observation_status",
    "is_reexport_hub",
    "processing_version",
    "config_hash",
    "pipeline_run_id",
)


@dataclass(frozen=True, slots=True)
class SliceObservationState:
    """Explicit classification of why a slice has active, zero, missing, or empty imports."""

    importer_code: int
    commodity_code: str
    hs_regime: str
    year: int
    slice_state: str
    active_supplier_count: int
    reported_zero_count: int
    missing_count: int
    total_import_value_usd: float | None


def filter_bilateral_imports(
    silver_df: pd.DataFrame,
    configured_importer_codes: set[int] | None = None,
    *,
    include_zero_reported: bool = False,
    include_missing: bool = False,
) -> pd.DataFrame:
    """Filter Silver trade rows to eligible foreign bilateral import observations.

    Excludes World aggregates (partner_code=0), region_or_group rows, unallocated 899/_X,
    self-partner rows (reporter_code == partner_code), and incompatible cross-regime rows
    (commodity_code_harmonized is NULL). Special statistical territories such as 490/S19
    remain included per config/reporters.yaml.

    By default returns only active positive reported imports (trade_value_usd > 0).
    Set include_zero_reported=True and/or include_missing=True to retain observed zero-valued
    or unavailable/missing bilateral observations without fabricating absent suppliers.
    """
    if silver_df.empty:
        return silver_df.copy()

    df = silver_df.copy()
    df["flow"] = df["flow"].astype(str)
    df["year"] = df["year"].astype(int)

    base_mask = (
        (df["flow"] == "import")
        & (df["partner_type"].isin(["country", "special"]))
        & (df["partner_code"].astype(int) != 899)
        & (df["reporter_code"].astype(int) != df["partner_code"].astype(int))
    )
    if configured_importer_codes is not None:
        base_mask = base_mask & df["reporter_code"].astype(int).isin(configured_importer_codes)
    if "commodity_code_harmonized" in df.columns:
        base_mask = base_mask & df["commodity_code_harmonized"].notna()

    is_reported = df["value_status"].astype(str) == "reported"
    has_val = df["trade_value_usd"].notna()
    vals = pd.to_numeric(df["trade_value_usd"], errors="coerce")

    status_mask = is_reported & has_val & (vals > 0.0)
    if include_zero_reported:
        status_mask = status_mask | (is_reported & has_val & (vals == 0.0))
    if include_missing:
        status_mask = status_mask | (~is_reported) | (~has_val)

    return df.loc[base_mask & status_mask].copy().reset_index(drop=True)


def inspect_slice_observation_state(
    silver_df: pd.DataFrame,
    *,
    importer_code: int,
    commodity_code: str,
    hs_regime: str,
    year: int,
) -> SliceObservationState:
    """Distinguish active, reported-zero, missing-only, and genuinely empty import slices."""
    if silver_df.empty:
        return SliceObservationState(
            importer_code=importer_code,
            commodity_code=commodity_code,
            hs_regime=hs_regime,
            year=year,
            slice_state="empty_set",
            active_supplier_count=0,
            reported_zero_count=0,
            missing_count=0,
            total_import_value_usd=None,
        )

    sub = silver_df[
        (silver_df["flow"].astype(str) == "import")
        & (silver_df["reporter_code"].astype(int) == int(importer_code))
        & (silver_df["commodity_code"].astype(str) == str(commodity_code))
        & (silver_df["hs_regime"].astype(str) == str(hs_regime))
        & (silver_df["year"].astype(int) == int(year))
        & (silver_df["partner_type"].astype(str).isin(["country", "special"]))
        & (silver_df["partner_code"].astype(int) != 899)
        & (silver_df["reporter_code"].astype(int) != silver_df["partner_code"].astype(int))
    ]
    if "commodity_code_harmonized" in sub.columns:
        sub = sub[sub["commodity_code_harmonized"].notna()]

    if sub.empty:
        return SliceObservationState(
            importer_code=importer_code,
            commodity_code=commodity_code,
            hs_regime=hs_regime,
            year=year,
            slice_state="empty_set",
            active_supplier_count=0,
            reported_zero_count=0,
            missing_count=0,
            total_import_value_usd=None,
        )

    is_reported = sub["value_status"].astype(str) == "reported"
    vals = sub["trade_value_usd"]
    active = sub[is_reported & vals.notna() & (vals.astype(float) > 0.0)]
    zeros = sub[is_reported & vals.notna() & (vals.astype(float) == 0.0)]
    missing = sub[(sub["value_status"].astype(str) != "reported") | vals.isna()]

    active_cnt = int(active["partner_code"].nunique())
    zero_cnt = int(zeros["partner_code"].nunique())
    miss_cnt = int(missing["partner_code"].nunique())

    if active_cnt > 0:
        state = "active"
        total_val: float | None = float(active["trade_value_usd"].astype(float).sum())
    elif zero_cnt > 0:
        state = "zero_reported_only"
        total_val = 0.0
    elif miss_cnt > 0:
        state = "missing_only"
        total_val = None
    else:
        state = "empty_set"
        total_val = None

    return SliceObservationState(
        importer_code=importer_code,
        commodity_code=commodity_code,
        hs_regime=hs_regime,
        year=year,
        slice_state=state,
        active_supplier_count=active_cnt,
        reported_zero_count=zero_cnt,
        missing_count=miss_cnt,
        total_import_value_usd=total_val,
    )


def compute_supplier_shares(
    bilateral_df: pd.DataFrame,
    *,
    processing_version: str = "0.4.0",
    config_hash: str = "analytics",
    pipeline_run_id: str = "analytics-run",
) -> pd.DataFrame:
    """Compute supplier import totals, shares in [0, 1], ranks, and observation_status.

    Preserves the Section 9.1 active-supplier denominator: only active suppliers
    (reported & import_value_usd > 0) contribute to the denominator and receive ranks and
    shares. Reported zeros carry observation_status='zero_reported' (import_value_usd=0.0,
    share=NULL, rank=NULL). Missing/invalid observations carry observation_status='unavailable'
    (import_value_usd=NULL, share=NULL, rank=NULL). Zero denominators yield NULL shares.
    """
    if bilateral_df.empty:
        out = pd.DataFrame(columns=list(DEPENDENCY_COLUMNS))
        out["rank"] = pd.Series(dtype="Int64")
        return out

    df = bilateral_df.copy()
    if "importer_code" in df.columns:
        df = df.rename(
            columns={
                "importer_code": "reporter_code",
                "importer_iso3": "reporter_iso3",
                "supplier_code": "partner_code",
                "supplier_iso3": "partner_iso3",
                "supplier_type": "partner_type",
                "import_value_usd": "trade_value_usd",
            }
        )

    if "value_status" not in df.columns:
        df["value_status"] = np.where(df["trade_value_usd"].notna(), "reported", "missing")
    if "net_weight_kg" not in df.columns:
        df["net_weight_kg"] = np.nan
    if "is_reexport_hub" not in df.columns:
        df["is_reexport_hub"] = False

    grouped = (
        df.groupby(
            [
                "reporter_code",
                "reporter_iso3",
                "commodity_code",
                "hs_regime",
                "partner_code",
                "partner_iso3",
                "partner_type",
                "year",
            ],
            as_index=False,
        )
        .agg(
            import_value_usd=("trade_value_usd", lambda s: s.sum(min_count=1)),
            net_weight_kg=("net_weight_kg", lambda s: s.sum(min_count=1)),
            is_reexport_hub=("is_reexport_hub", "max"),
            has_reported=("value_status", lambda s: (s.astype(str) == "reported").any()),
            has_unavailable=("value_status", lambda s: (s.astype(str) != "reported").any()),
        )
        .rename(
            columns={
                "reporter_code": "importer_code",
                "reporter_iso3": "importer_iso3",
                "partner_code": "supplier_code",
                "partner_iso3": "supplier_iso3",
                "partner_type": "supplier_type",
            }
        )
    )

    is_active = (
        grouped["has_reported"]
        & grouped["import_value_usd"].notna()
        & (grouped["import_value_usd"].astype(float) > 0.0)
    )
    is_zero = (
        grouped["has_reported"]
        & grouped["import_value_usd"].notna()
        & (grouped["import_value_usd"].astype(float) == 0.0)
    )
    grouped["observation_status"] = np.where(
        is_active, "active", np.where(is_zero, "zero_reported", "unavailable")
    )
    grouped.loc[grouped["observation_status"] == "unavailable", "import_value_usd"] = np.nan

    key_cols = ["importer_code", "commodity_code", "hs_regime", "year"]
    grouped["_active_val"] = np.where(
        grouped["observation_status"] == "active",
        grouped["import_value_usd"].astype(float),
        0.0,
    )
    grouped["_total"] = grouped.groupby(key_cols)["_active_val"].transform("sum")
    grouped["share"] = np.where(
        (grouped["observation_status"] == "active") & (grouped["_total"].astype(float) > 0.0),
        grouped["_active_val"] / grouped["_total"].astype(float),
        np.nan,
    )

    grouped["_sort_active"] = np.where(grouped["observation_status"] == "active", 0, 1)
    grouped["_sort_val"] = np.where(
        grouped["import_value_usd"].notna(), -grouped["import_value_usd"].astype(float), 1.0
    )
    grouped = grouped.sort_values(
        [*key_cols, "_sort_active", "_sort_val", "supplier_code"],
        ascending=[True, True, True, True, True, True, True],
    ).reset_index(drop=True)

    active_ranks = (
        grouped[grouped["observation_status"] == "active"].groupby(key_cols).cumcount() + 1
    )
    grouped["rank"] = pd.Series(pd.NA, index=grouped.index, dtype="Int64")
    grouped.loc[active_ranks.index, "rank"] = active_ranks.astype("Int64")

    grouped["processing_version"] = processing_version
    grouped["config_hash"] = config_hash
    grouped["pipeline_run_id"] = pipeline_run_id

    result: pd.DataFrame = grouped[list(DEPENDENCY_COLUMNS)].reset_index(drop=True)
    result["rank"] = pd.Series(result["rank"], dtype="Int64")
    return result
