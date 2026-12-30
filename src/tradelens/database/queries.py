"""Stage 4.5 parameterized PostgreSQL analytical query functions."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import pandas as pd
from sqlalchemy import Engine, bindparam, text

from tradelens.analytics.concentration import compute_concentration_trends


def _to_opt_float(val: Any) -> float | None:
    return None if val is None or pd.isna(val) else float(val)


def _to_opt_int(val: Any) -> int | None:
    return None if val is None or pd.isna(val) else int(val)


def _rows_to_frame(
    rows: Sequence[MappingRow],
    *,
    columns: Sequence[str],
    float_cols: Sequence[str] = (),
    int64_cols: Sequence[str] = (),
    int_cols: Sequence[str] = (),
    bool_cols: Sequence[str] = (),
) -> pd.DataFrame:
    if not rows:
        data: dict[str, pd.Series] = {}
        for col in columns:
            if col in float_cols:
                data[col] = pd.Series(dtype="float64")
            elif col in int64_cols:
                data[col] = pd.Series(dtype="Int64")
            elif col in int_cols:
                data[col] = pd.Series(dtype="int64")
            elif col in bool_cols:
                data[col] = pd.Series(dtype="bool")
            else:
                data[col] = pd.Series(dtype="object")
        return pd.DataFrame(data)

    records: list[dict[str, Any]] = []
    float_set = set(float_cols)
    int64_set = set(int64_cols)
    int_set = set(int_cols)
    bool_set = set(bool_cols)
    for row in rows:
        rec: dict[str, Any] = {}
        for col in columns:
            v = row[col]
            if col in float_set:
                rec[col] = _to_opt_float(v)
            elif col in int64_set:
                rec[col] = _to_opt_int(v)
            elif col in int_set:
                rec[col] = int(v)
            elif col in bool_set:
                rec[col] = bool(v)
            else:
                rec[col] = None if v is None else str(v)
        records.append(rec)

    df = pd.DataFrame.from_records(records, columns=list(columns))
    for col in float_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
    for col in int64_cols:
        df[col] = pd.Series(df[col], dtype="Int64")
    for col in int_cols:
        df[col] = df[col].astype("int64")
    for col in bool_cols:
        df[col] = df[col].astype("bool")
    return df


MappingRow = Any


def query_supplier_dependency(
    engine: Engine,
    *,
    importer_code: int | None = None,
    commodity_code: str | None = None,
    hs_regime: str | None = None,
    year: int | None = None,
    supplier_code: int | None = None,
    include_unavailable: bool = False,
) -> pd.DataFrame:
    """Query foreign supplier dependencies and optional zero/unavailable observations.

    When include_unavailable=False (default), returns only active bilateral suppliers
    (observation_status = 'active', share IS NOT NULL). When include_unavailable=True,
    also returns observed zero_reported (import_value_usd=0.0, share=NULL) and
    unavailable (import_value_usd=NULL, share=NULL) supplier rows cleanly.
    """
    if include_unavailable:
        clauses = [
            "sm.supplier_code IS NOT NULL",
            "sm.observation_status IN ('active', 'zero_reported', 'unavailable')",
        ]
    else:
        clauses = [
            "sm.supplier_code IS NOT NULL",
            "sm.observation_status = 'active'",
            "sm.share IS NOT NULL",
        ]
    params: dict[str, Any] = {}
    if importer_code is not None:
        clauses.append("sm.importer_code = :importer_code")
        params["importer_code"] = int(importer_code)
    if commodity_code is not None:
        clauses.append("sm.commodity_code = :commodity_code")
        params["commodity_code"] = str(commodity_code)
    if hs_regime is not None:
        clauses.append("sm.hs_regime = :hs_regime")
        params["hs_regime"] = str(hs_regime)
    if year is not None:
        clauses.append("sm.year = :year")
        params["year"] = int(year)
    if supplier_code is not None:
        clauses.append("sm.supplier_code = :supplier_code")
        params["supplier_code"] = int(supplier_code)

    sql = f"""
        SELECT
            sm.importer_code,
            ci.iso3 AS importer_iso3,
            sm.commodity_code,
            sm.hs_regime,
            sm.supplier_code,
            cs.iso3 AS supplier_iso3,
            sm.supplier_type,
            sm.year,
            sm.import_value_usd,
            sm.net_weight_kg,
            sm.share,
            sm.rank,
            sm.observation_status,
            sm.is_reexport_hub
        FROM supplier_metrics sm
        JOIN countries ci ON ci.country_code = sm.importer_code
        JOIN countries cs ON cs.country_code = sm.supplier_code
        WHERE {" AND ".join(clauses)}
        ORDER BY
            sm.importer_code,
            sm.commodity_code,
            sm.hs_regime,
            sm.year,
            sm.rank NULLS LAST,
            sm.supplier_code
    """
    with engine.connect() as conn:
        rows = conn.execute(text(sql), params).mappings().all()

    return _rows_to_frame(
        rows,
        columns=(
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
        ),
        float_cols=("import_value_usd", "net_weight_kg", "share"),
        int_cols=("importer_code", "supplier_code", "year"),
        int64_cols=("rank",),
        bool_cols=("is_reexport_hub",),
    )


def query_market_concentration(
    engine: Engine,
    *,
    importer_code: int | None = None,
    commodity_code: str | None = None,
    hs_regime: str | None = None,
    year: int | None = None,
    include_empty_slices: bool = True,
) -> pd.DataFrame:
    """Query market concentration, HHI, and slice completeness counts preserving SQL NULLs."""
    clauses: list[str] = ["1 = 1"]
    params: dict[str, Any] = {}
    if importer_code is not None:
        clauses.append("sm.importer_code = :importer_code")
        params["importer_code"] = int(importer_code)
    if commodity_code is not None:
        clauses.append("sm.commodity_code = :commodity_code")
        params["commodity_code"] = str(commodity_code)
    if hs_regime is not None:
        clauses.append("sm.hs_regime = :hs_regime")
        params["hs_regime"] = str(hs_regime)
    if year is not None:
        clauses.append("sm.year = :year")
        params["year"] = int(year)
    if not include_empty_slices:
        clauses.append("sm.supplier_count > 0")

    sql = f"""
        SELECT DISTINCT
            sm.importer_code,
            ci.iso3 AS importer_iso3,
            sm.commodity_code,
            sm.hs_regime,
            sm.year,
            sm.total_import_value_usd,
            sm.hhi,
            sm.top1_share,
            sm.top3_share,
            sm.supplier_count,
            sm.missing_supplier_count,
            sm.reported_zero_count
        FROM supplier_metrics sm
        JOIN countries ci ON ci.country_code = sm.importer_code
        WHERE {" AND ".join(clauses)}
        ORDER BY sm.importer_code, sm.commodity_code, sm.hs_regime, sm.year
    """
    with engine.connect() as conn:
        rows = conn.execute(text(sql), params).mappings().all()

    return _rows_to_frame(
        rows,
        columns=(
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
        ),
        float_cols=("total_import_value_usd", "hhi", "top1_share", "top3_share"),
        int_cols=(
            "importer_code",
            "year",
            "supplier_count",
            "missing_supplier_count",
            "reported_zero_count",
        ),
    )


def query_concentration_trends(
    engine: Engine,
    *,
    importer_code: int | None = None,
    commodity_code: str | None = None,
    hs_regime: str | None = None,
    year_from: int | None = None,
    year_to: int | None = None,
) -> pd.DataFrame:
    """Query historical concentration trends respecting HS regime boundaries and missing years."""
    conc_df = query_market_concentration(
        engine,
        importer_code=importer_code,
        commodity_code=commodity_code,
        hs_regime=hs_regime,
    )
    trends_df = compute_concentration_trends(conc_df)
    if trends_df.empty:
        return trends_df
    if year_from is not None:
        trends_df = trends_df[trends_df["year"] >= int(year_from)]
    if year_to is not None:
        trends_df = trends_df[trends_df["year"] <= int(year_to)]
    return trends_df.reset_index(drop=True)


def query_supplier_trends(
    engine: Engine,
    *,
    importer_code: int | None = None,
    commodity_code: str | None = None,
    hs_regime: str | None = None,
    year: int | None = None,
    supplier_code: int | None = None,
    entry_exit_flags: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Query historical supplier trends (YoY growth, share/rank changes, entry/exit, volatility)."""
    clauses = ["sm.supplier_code IS NOT NULL"]
    params: dict[str, Any] = {}
    expanding_params: list[Any] = []

    if importer_code is not None:
        clauses.append("sm.importer_code = :importer_code")
        params["importer_code"] = int(importer_code)
    if commodity_code is not None:
        clauses.append("sm.commodity_code = :commodity_code")
        params["commodity_code"] = str(commodity_code)
    if hs_regime is not None:
        clauses.append("sm.hs_regime = :hs_regime")
        params["hs_regime"] = str(hs_regime)
    if year is not None:
        clauses.append("sm.year = :year")
        params["year"] = int(year)
    if supplier_code is not None:
        clauses.append("sm.supplier_code = :supplier_code")
        params["supplier_code"] = int(supplier_code)
    if entry_exit_flags:
        clauses.append("sm.entry_exit_flag IN :flags")
        params["flags"] = [str(f) for f in entry_exit_flags]
        expanding_params.append(bindparam("flags", expanding=True))
    else:
        clauses.append("sm.entry_exit_flag IN ('initial', 'continuing', 'entry', 'exit')")

    sql = f"""
        SELECT
            sm.importer_code,
            ci.iso3 AS importer_iso3,
            sm.commodity_code,
            sm.hs_regime,
            sm.supplier_code,
            cs.iso3 AS supplier_iso3,
            sm.year,
            sm.import_value_usd,
            sm.share,
            sm.rank,
            sm.yoy_growth,
            sm.share_change,
            sm.rank_change,
            sm.entry_exit_flag,
            sm.volatility
        FROM supplier_metrics sm
        JOIN countries ci ON ci.country_code = sm.importer_code
        JOIN countries cs ON cs.country_code = sm.supplier_code
        WHERE {" AND ".join(clauses)}
        ORDER BY sm.importer_code, sm.commodity_code, sm.hs_regime, sm.supplier_code, sm.year
    """
    stmt = text(sql)
    if expanding_params:
        stmt = stmt.bindparams(*expanding_params)

    with engine.connect() as conn:
        rows = conn.execute(stmt, params).mappings().all()

    return _rows_to_frame(
        rows,
        columns=(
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
        ),
        float_cols=("import_value_usd", "share", "yoy_growth", "share_change", "volatility"),
        int_cols=("importer_code", "supplier_code", "year"),
        int64_cols=("rank", "rank_change"),
    )


def query_alternative_suppliers(
    engine: Engine,
    *,
    importer_code: int | None = None,
    commodity_code: str | None = None,
    hs_regime: str | None = None,
    year: int | None = None,
    exporter_code: int | None = None,
    supplier_labels: Sequence[str] | None = None,
    top90_only: bool = False,
    exclude_hubs: bool = False,
) -> pd.DataFrame:
    """Query global exporter discovery pool & Section 9.2 labels with SQL filters.

    When top90_only=True, filters on the dynamic per-year >=90% world-export prefix
    (in_dynamic_top90 = TRUE) per Section 9.2, while still returning static in_top90_pool.
    """
    clauses = ["gem.exporter_code <> gem.importer_code"]
    params: dict[str, Any] = {}
    expanding_params: list[Any] = []

    if importer_code is not None:
        clauses.append("gem.importer_code = :importer_code")
        params["importer_code"] = int(importer_code)
    if commodity_code is not None:
        clauses.append("gem.commodity_code = :commodity_code")
        params["commodity_code"] = str(commodity_code)
    if hs_regime is not None:
        clauses.append("gem.hs_regime = :hs_regime")
        params["hs_regime"] = str(hs_regime)
    if year is not None:
        clauses.append("gem.year = :year")
        params["year"] = int(year)
    if exporter_code is not None:
        clauses.append("gem.exporter_code = :exporter_code")
        params["exporter_code"] = int(exporter_code)
    if top90_only:
        clauses.append("gem.in_dynamic_top90 = TRUE")
    if exclude_hubs:
        clauses.append("gem.is_reexport_hub = FALSE")
    if supplier_labels:
        clauses.append("gem.supplier_label IN :labels")
        params["labels"] = [str(lbl) for lbl in supplier_labels]
        expanding_params.append(bindparam("labels", expanding=True))

    sql = f"""
        SELECT
            gem.importer_code,
            ci.iso3 AS importer_iso3,
            gem.commodity_code,
            gem.hs_regime,
            gem.exporter_code,
            ce.iso3 AS exporter_iso3,
            gem.exporter_type,
            gem.year,
            gem.world_exports_usd,
            gem.exports_to_importer_usd,
            gem.divertible_base_usd,
            gem.exporter_rank,
            gem.world_export_share,
            gem.cumulative_world_share,
            gem.availability_status,
            gem.is_reexport_hub,
            gem.is_existing_supplier,
            gem.in_top90_pool,
            gem.in_dynamic_top90,
            gem.supplier_label
        FROM global_exporter_metrics gem
        JOIN countries ci ON ci.country_code = gem.importer_code
        JOIN countries ce ON ce.country_code = gem.exporter_code
        WHERE {" AND ".join(clauses)}
        ORDER BY
            gem.importer_code,
            gem.commodity_code,
            gem.hs_regime,
            gem.year,
            gem.exporter_code
    """
    stmt = text(sql)
    if expanding_params:
        stmt = stmt.bindparams(*expanding_params)

    with engine.connect() as conn:
        rows = conn.execute(stmt, params).mappings().all()

    return _rows_to_frame(
        rows,
        columns=(
            "importer_code",
            "importer_iso3",
            "commodity_code",
            "hs_regime",
            "exporter_code",
            "exporter_iso3",
            "exporter_type",
            "year",
            "world_exports_usd",
            "exports_to_importer_usd",
            "divertible_base_usd",
            "exporter_rank",
            "world_export_share",
            "cumulative_world_share",
            "availability_status",
            "is_reexport_hub",
            "is_existing_supplier",
            "in_top90_pool",
            "in_dynamic_top90",
            "supplier_label",
        ),
        float_cols=(
            "world_exports_usd",
            "exports_to_importer_usd",
            "divertible_base_usd",
            "world_export_share",
            "cumulative_world_share",
        ),
        int_cols=("importer_code", "exporter_code", "year"),
        int64_cols=("exporter_rank",),
        bool_cols=(
            "is_reexport_hub",
            "is_existing_supplier",
            "in_top90_pool",
            "in_dynamic_top90",
        ),
    )
