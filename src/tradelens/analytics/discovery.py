"""Stage 4.4 supplier discovery, ranking, 90% pool, and Section 9.2 labels."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

import pandas as pd

from tradelens.quality.reference import (
    DEFAULT_REEXPORT_HUB_CODES,
    REGION_OR_GROUP_CODES,
    SPECIAL_ENTITY_CODES,
    WORLD_AGGREGATE_CODES,
)

REEXPORT_HUB_CODES: frozenset[int] = DEFAULT_REEXPORT_HUB_CODES  # HKG=344, NLD=528, SGP=702

VALID_SUPPLIER_LABELS: frozenset[str] = frozenset(
    {
        "existing_supplier",
        "potential_supplier",
        "disrupted",
        "excluded",
        "reexport_hub",
    }
)


def resolve_entity_type(code: int) -> str:
    """Resolve entity_type ('country', 'special', 'world_aggregate', 'region_or_group')."""
    c = int(code)
    if c in WORLD_AGGREGATE_CODES:
        return "world_aggregate"
    if c in REGION_OR_GROUP_CODES:
        return "region_or_group"
    if c in SPECIAL_ENTITY_CODES:
        return "special"
    return "country"


EXPORTERS_COLUMNS: tuple[str, ...] = (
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
    "processing_version",
    "config_hash",
    "pipeline_run_id",
)


def classify_supplier_label(
    *,
    exporter_code: int,
    is_existing_supplier: bool,
    is_reexport_hub: bool,
    disrupted_supplier_code: int | None = None,
    excluded_codes: set[int] | frozenset[int] = frozenset(),
) -> str:
    """Assign exact Section 9.2 supplier classification label deterministically."""
    if disrupted_supplier_code is not None and int(exporter_code) == int(disrupted_supplier_code):
        return "disrupted"
    if int(exporter_code) in excluded_codes:
        return "excluded"
    if is_reexport_hub:
        return "reexport_hub"
    if is_existing_supplier:
        return "existing_supplier"
    return "potential_supplier"


def compute_exporter_discovery(
    silver_df: pd.DataFrame,
    dep_df: pd.DataFrame,
    *,
    importers: list[tuple[int, str]],
    commodity_codes: list[str],
    years: list[int],
    selected_top90_by_cmd: Mapping[str, Mapping[int, tuple[str, bool]]],
    primary_regime_by_cy: Mapping[tuple[str, int], str],
    processing_version: str = "0.4.0",
    config_hash: str = "analytics",
    pipeline_run_id: str = "analytics-run",
) -> pd.DataFrame:
    """Build deterministic Gold exporter discovery & Section 9.2 label dataset.

    - Excludes World aggregate (0), region_or_group rows, unallocated 899/_X, and
      self-partner rows.
    - Distinguishes special statistical territories (e.g. 490/S19 -> exporter_type='special')
      from sovereign countries ('country').
    - Excludes each importer from its own alternative-supplier rows.
    - Preserves missing/incompatible exporter evidence as NULL with explicit status.
    - Ranks reported exporters globally per (commodity_code, hs_regime, year) by
      world_exports_usd DESC, exporter_code ASC.
    """
    cols = list(EXPORTERS_COLUMNS)
    if silver_df.empty:
        return pd.DataFrame(columns=cols)

    df = silver_df.copy()
    df["flow"] = df["flow"].astype(str)
    if "reporter_type" not in df.columns:
        df["reporter_type"] = df["reporter_code"].astype(int).map(resolve_entity_type)
    exp_rows = df[
        (df["flow"] == "export")
        & (df["reporter_type"].astype(str).isin(["country", "special"]))
        & (df["reporter_code"].astype(int) != 899)
        & (df["reporter_code"].astype(int) != df["partner_code"].astype(int))
        & (df["value_status"].astype(str) == "reported")
        & (df["trade_value_usd"].notna())
    ]

    world_map: dict[tuple[str, str, int, int], tuple[float, str, bool, str]] = {}
    world_regimes: dict[tuple[str, int, int], set[str]] = {}
    bilat_map: dict[tuple[int, str, str, int, int], float] = {}
    bilat_regimes: dict[tuple[int, str, int, int], set[str]] = {}
    iso3_lookup: dict[int, str] = {}
    type_lookup: dict[int, str] = {}
    hub_lookup: dict[int, bool] = {}

    for row in exp_rows.itertuples(index=False):
        rc = int(row.reporter_code)
        pc = int(row.partner_code)
        cmd = str(row.commodity_code)
        yr = int(row.year)
        reg = str(row.hs_regime)
        rtype = str(row.reporter_type)
        riso = str(row.reporter_iso3)
        is_hub = bool(row.is_reexport_hub) or (rc in REEXPORT_HUB_CODES)
        iso3_lookup[rc] = riso
        type_lookup[rc] = rtype
        hub_lookup[rc] = is_hub

        val = float(row.trade_value_usd)
        compat = row.commodity_code_harmonized is not None
        if pc == 0:
            world_regimes.setdefault((cmd, rc, yr), set()).add(reg)
            if compat:
                world_map[(cmd, reg, rc, yr)] = (val, riso, is_hub, rtype)
        elif pc > 0:
            bilat_regimes.setdefault((pc, cmd, rc, yr), set()).add(reg)
            if compat:
                bilat_map[(pc, cmd, reg, rc, yr)] = val

    existing_suppliers: dict[tuple[int, str, str, int], set[int]] = {}
    if not dep_df.empty:
        for row in dep_df.itertuples(index=False):
            if hasattr(row, "observation_status") and row.observation_status != "active":
                continue
            key = (
                int(row.importer_code),
                str(row.commodity_code),
                str(row.hs_regime),
                int(row.year),
            )
            existing_suppliers.setdefault(key, set()).add(int(row.supplier_code))

    slices_exporters: dict[tuple[str, str, int], set[int]] = {}
    for cmd in commodity_codes:
        pool = selected_top90_by_cmd.get(cmd, {})
        for ec, (e_iso, e_hub) in pool.items():
            iso3_lookup.setdefault(ec, e_iso)
            type_lookup.setdefault(ec, "special" if ec == 490 else "country")
            hub_lookup.setdefault(ec, e_hub or (ec in REEXPORT_HUB_CODES))
        for yr in years:
            preg = primary_regime_by_cy[(cmd, yr)]
            slices_exporters.setdefault((cmd, preg, yr), set()).update(pool.keys())

    for cmd, reg, rc, yr in world_map:
        if cmd in commodity_codes and yr in years:
            slices_exporters.setdefault((cmd, reg, yr), set()).add(rc)
    for _pc, cmd, reg, rc, yr in bilat_map:
        if cmd in commodity_codes and yr in years:
            slices_exporters.setdefault((cmd, reg, yr), set()).add(rc)

    # Precompute global exporter rank and world share per (commodity, regime, year)
    rank_stats: dict[tuple[str, str, int, int], tuple[int, float, float]] = {}
    for (cmd, reg, yr), exporter_set in sorted(slices_exporters.items()):
        world_items: list[tuple[int, float]] = []
        for ec in exporter_set:
            w_entry = world_map.get((cmd, reg, ec, yr))
            if w_entry is not None and w_entry[0] >= 0.0:
                world_items.append((ec, float(w_entry[0])))
        world_items.sort(key=lambda item: (-item[1], item[0]))
        total_world = sum(v for _, v in world_items)
        cum_val = 0.0
        for idx, (ec, val) in enumerate(world_items, start=1):
            if total_world > 0.0:
                share = min(1.0, val / total_world)
                cum_val += val
                cum_share = min(1.0, cum_val / total_world)
                rank_stats[(cmd, reg, yr, ec)] = (idx, share, cum_share)
            else:
                rank_stats[(cmd, reg, yr, ec)] = (idx, 0.0, 0.0)

    out_rows: list[dict[str, Any]] = []
    for (cmd, reg, yr), exporter_set in sorted(slices_exporters.items()):
        top90_pool = selected_top90_by_cmd.get(cmd, {})
        for imp_code, imp_iso3 in importers:
            existing_set = existing_suppliers.get((imp_code, cmd, reg, yr), set())
            # Dynamic per-year >=90% world-export prefix excluding the importer itself (Sec 9.2)
            dyn_items: list[tuple[int, float]] = []
            for ec in exporter_set:
                if ec == imp_code:
                    continue
                we = world_map.get((cmd, reg, ec, yr))
                if we is not None and float(we[0]) >= 0.0:
                    dyn_items.append((ec, float(we[0])))
            dyn_items.sort(key=lambda item: (-item[1], item[0]))
            dyn_total = sum(v for _, v in dyn_items)
            dyn_top90_set: set[int] = set()
            dyn_cum = 0.0
            dyn_reached = False
            for ec, val in dyn_items:
                if dyn_total > 0.0 and not dyn_reached:
                    dyn_top90_set.add(ec)
                    dyn_cum += val / dyn_total
                    if dyn_cum >= 0.90 - 1e-12:
                        dyn_reached = True

            for exp_code in sorted(exporter_set):
                if exp_code == imp_code:
                    continue

                exp_iso3 = iso3_lookup.get(exp_code, str(exp_code))
                exp_type = type_lookup.get(exp_code, "special" if exp_code == 490 else "country")
                is_hub = hub_lookup.get(exp_code, False) or (exp_code in REEXPORT_HUB_CODES)
                in_top90 = exp_code in top90_pool
                in_dyn90 = exp_code in dyn_top90_set
                is_existing = exp_code in existing_set

                w_entry = world_map.get((cmd, reg, exp_code, yr))
                w_val: float | None = w_entry[0] if w_entry is not None else None
                b_val: float | None = bilat_map.get((imp_code, cmd, reg, exp_code, yr))

                other_w = world_regimes.get((cmd, exp_code, yr), set()) - {reg}
                other_b = bilat_regimes.get((imp_code, cmd, exp_code, yr), set()) - {reg}
                div_base: float | None = None

                if (w_val is None and other_w) or (b_val is None and other_b):
                    status = "regime_mismatch"
                elif w_val is None and b_val is None:
                    status = "missing_both"
                elif w_val is None:
                    status = "missing_world_exports"
                elif b_val is None:
                    status = "missing_bilateral_exports"
                else:
                    diff = w_val - b_val
                    if diff < 0.0:
                        status = "negative_divertible_base"
                    else:
                        status = "available"
                        div_base = diff

                rstat = rank_stats.get((cmd, reg, yr, exp_code))
                exp_rank: int | None = rstat[0] if rstat is not None else None
                exp_world_share: float | None = rstat[1] if rstat is not None else None
                exp_cum_share: float | None = rstat[2] if rstat is not None else None
                label = classify_supplier_label(
                    exporter_code=exp_code,
                    is_existing_supplier=is_existing,
                    is_reexport_hub=is_hub,
                )

                out_rows.append(
                    {
                        "importer_code": imp_code,
                        "importer_iso3": imp_iso3,
                        "commodity_code": cmd,
                        "hs_regime": reg,
                        "exporter_code": exp_code,
                        "exporter_iso3": exp_iso3,
                        "exporter_type": exp_type,
                        "year": yr,
                        "world_exports_usd": w_val,
                        "exports_to_importer_usd": b_val,
                        "divertible_base_usd": div_base,
                        "exporter_rank": exp_rank,
                        "world_export_share": exp_world_share,
                        "cumulative_world_share": exp_cum_share,
                        "availability_status": status,
                        "is_reexport_hub": is_hub,
                        "is_existing_supplier": is_existing,
                        "in_top90_pool": in_top90,
                        "in_dynamic_top90": in_dyn90,
                        "supplier_label": label,
                        "processing_version": processing_version,
                        "config_hash": config_hash,
                        "pipeline_run_id": pipeline_run_id,
                    }
                )

    if not out_rows:
        return pd.DataFrame(columns=cols)
    out = (
        pd.DataFrame(out_rows)[cols]
        .sort_values(["importer_code", "commodity_code", "hs_regime", "year", "exporter_code"])
        .reset_index(drop=True)
    )
    out["exporter_rank"] = pd.Series(out["exporter_rank"], dtype="Int64")
    return out


def discover_alternative_suppliers(
    exporters_df: pd.DataFrame,
    *,
    importer_code: int,
    commodity_code: str,
    hs_regime: str,
    year: int,
    disrupted_supplier_code: int | None = None,
    excluded_codes: Iterable[int] = (),
    include_hubs: bool = True,
    coverage_threshold: float = 0.90,
    candidate_pool_only: bool = False,
) -> pd.DataFrame:
    """Rank exporters, apply Section 9.2 labels, and mark the >=90% candidate pool.

    Always excludes importer_code from its own alternative-supplier results, preserves
    missing/unavailable evidence as NULL (never 0), and distinguishes re-export hubs and
    special territories cleanly.
    """
    if exporters_df.empty:
        return exporters_df.copy()

    sub = exporters_df[
        (exporters_df["importer_code"].astype(int) == int(importer_code))
        & (exporters_df["commodity_code"].astype(str) == str(commodity_code))
        & (exporters_df["hs_regime"].astype(str) == str(hs_regime))
        & (exporters_df["year"].astype(int) == int(year))
        & (exporters_df["exporter_code"].astype(int) != int(importer_code))
    ].copy()

    if sub.empty:
        return sub

    excluded_set = {int(c) for c in excluded_codes}
    sub["is_reexport_hub"] = sub["is_reexport_hub"].astype(bool) | sub["exporter_code"].astype(
        int
    ).isin(REEXPORT_HUB_CODES)
    if "is_existing_supplier" not in sub.columns:
        sub["is_existing_supplier"] = False

    # Recompute deterministic world ranking on the non-importer slice when needed
    non_null_world = sub[sub["world_exports_usd"].notna()].copy()
    non_null_world = non_null_world.sort_values(
        ["world_exports_usd", "exporter_code"], ascending=[False, True]
    )
    total_world = (
        float(non_null_world["world_exports_usd"].astype(float).sum())
        if not non_null_world.empty
        else 0.0
    )

    in_dynamic_90: set[int] = set()
    cum = 0.0
    reached = False
    for r in non_null_world.itertuples(index=False):
        ec = int(r.exporter_code)
        val = float(r.world_exports_usd)
        if total_world > 0.0 and not reached:
            in_dynamic_90.add(ec)
            cum += val / total_world
            if cum >= coverage_threshold - 1e-12:
                reached = True

    labels: list[str] = []
    eligible_candidate: list[bool] = []
    for r in sub.itertuples(index=False):
        ec = int(r.exporter_code)
        is_hub = bool(r.is_reexport_hub)
        is_exist = bool(r.is_existing_supplier)
        lbl = classify_supplier_label(
            exporter_code=ec,
            is_existing_supplier=is_exist,
            is_reexport_hub=is_hub,
            disrupted_supplier_code=disrupted_supplier_code,
            excluded_codes=excluded_set,
        )
        labels.append(lbl)
        # Candidate pool uses the dynamic per-year >=90% world-export prefix (Section 9.2),
        # while static in_top90_pool remains preserved separately.
        in_dyn = ec in in_dynamic_90
        if (
            coverage_threshold == 0.90
            and "in_dynamic_top90" in sub.columns
            and pd.notna(r.in_dynamic_top90)
        ):
            in_dyn = bool(r.in_dynamic_top90)
        is_ok = in_dyn and lbl not in ("disrupted", "excluded") and (include_hubs or not is_hub)
        eligible_candidate.append(is_ok)

    sub["supplier_label"] = labels
    sub["in_dynamic_top90"] = sub["exporter_code"].astype(int).isin(in_dynamic_90)
    sub["is_candidate_pool"] = eligible_candidate

    if candidate_pool_only:
        sub = sub[sub["is_candidate_pool"]].copy()

    sort_col = "exporter_rank" if "exporter_rank" in sub.columns else "world_exports_usd"
    asc = sort_col == "exporter_rank"
    return sub.sort_values(
        [sort_col, "exporter_code"], ascending=[asc, True], na_position="last"
    ).reset_index(drop=True)
