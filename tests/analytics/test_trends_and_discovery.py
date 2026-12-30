"""Tests for Stage 4.3 historical trends and Stage 4.4 supplier discovery & labels."""

import numpy as np
import pandas as pd
import pytest

from tradelens.analytics import (
    classify_supplier_label,
    compute_concentration_metrics,
    compute_concentration_trends,
    compute_exporter_discovery,
    compute_historical_trends,
    compute_supplier_shares,
    discover_alternative_suppliers,
    filter_bilateral_imports,
)


def _dep_row(
    *,
    importer_code: int = 699,
    importer_iso3: str = "IND",
    commodity_code: str = "8542",
    hs_regime: str = "8542_POST2017_H5_H6",
    supplier_code: int,
    supplier_iso3: str,
    year: int,
    val: float,
    total: float,
    rank: int,
    is_hub: bool = False,
) -> dict:
    return {
        "importer_code": importer_code,
        "importer_iso3": importer_iso3,
        "commodity_code": commodity_code,
        "hs_regime": hs_regime,
        "supplier_code": supplier_code,
        "supplier_iso3": supplier_iso3,
        "supplier_type": "special" if supplier_code == 490 else "country",
        "year": year,
        "import_value_usd": val,
        "net_weight_kg": 10.0,
        "share": val / total,
        "rank": rank,
        "is_reexport_hub": is_hub,
        "processing_version": "0.4.0",
        "config_hash": "c",
        "pipeline_run_id": "p",
    }


def test_historical_trends_growth_rank_ties_volatility_gaps_and_regimes() -> None:
    """Verify growth, volatility, entry/exit, ties, missing years, and regime separation."""
    rows = [
        # Regime A (pre-2017): UKR in 2016
        _dep_row(
            hs_regime="8542_PRE2017_H3_H4",
            supplier_code=804,
            supplier_iso3="UKR",
            year=2016,
            val=500.0,
            total=500.0,
            rank=1,
        ),
        # Regime B (post-2017): MUST NOT compare 2017 against 2016 in Regime A!
        # 2017: UKR 100 (rank 1), ARG 100 (tied -> rank 2 by supplier_code ASC: 32 < 804 -> ARG=1!)
        _dep_row(
            supplier_code=32,
            supplier_iso3="ARG",
            year=2017,
            val=100.0,
            total=200.0,
            rank=1,
        ),
        _dep_row(
            supplier_code=804,
            supplier_iso3="UKR",
            year=2017,
            val=100.0,
            total=200.0,
            rank=2,
        ),
        # 2018: UKR climbs from 100 -> 150 (+50%), ARG stays 100 (0%), ROU enters (50, rank 3)
        # UKR rank 2 -> 1 (rank_change = +1), ARG rank 1 -> 2 (rank_change = -1)
        _dep_row(
            supplier_code=804,
            supplier_iso3="UKR",
            year=2018,
            val=150.0,
            total=300.0,
            rank=1,
        ),
        _dep_row(
            supplier_code=32,
            supplier_iso3="ARG",
            year=2018,
            val=100.0,
            total=300.0,
            rank=2,
        ),
        _dep_row(
            supplier_code=642,
            supplier_iso3="ROU",
            year=2018,
            val=50.0,
            total=300.0,
            rank=3,
        ),
        # 2019: ROU exits, UKR drops 150 -> 120 (-20%), ARG 100 -> 200 (+100%, climbs 2->1)
        _dep_row(
            supplier_code=32,
            supplier_iso3="ARG",
            year=2019,
            val=200.0,
            total=320.0,
            rank=1,
        ),
        _dep_row(
            supplier_code=804,
            supplier_iso3="UKR",
            year=2019,
            val=120.0,
            total=320.0,
            rank=2,
        ),
        # Missing calendar year 2020; data resumes in 2021 for UKR & ARG
        _dep_row(
            supplier_code=804,
            supplier_iso3="UKR",
            year=2021,
            val=240.0,
            total=340.0,
            rank=1,
        ),
        _dep_row(
            supplier_code=32,
            supplier_iso3="ARG",
            year=2021,
            val=100.0,
            total=340.0,
            rank=2,
        ),
    ]
    dep = pd.DataFrame(rows)

    # Confirm deterministic tie-breaking in compute_supplier_shares
    tied_silver = pd.DataFrame(
        [
            {
                "reporter_code": 699,
                "reporter_iso3": "IND",
                "partner_code": 804,
                "partner_iso3": "UKR",
                "partner_type": "country",
                "flow": "import",
                "year": 2017,
                "commodity_code": "8542",
                "hs_regime": "8542_POST2017_H5_H6",
                "trade_value_usd": 100.0,
                "net_weight_kg": 10.0,
                "value_status": "reported",
                "is_reexport_hub": False,
            },
            {
                "reporter_code": 699,
                "reporter_iso3": "IND",
                "partner_code": 32,
                "partner_iso3": "ARG",
                "partner_type": "country",
                "flow": "import",
                "year": 2017,
                "commodity_code": "8542",
                "hs_regime": "8542_POST2017_H5_H6",
                "trade_value_usd": 100.0,
                "net_weight_kg": 10.0,
                "value_status": "reported",
                "is_reexport_hub": False,
            },
        ]
    )
    tied_shares = compute_supplier_shares(filter_bilateral_imports(tied_silver, {699}))
    assert tied_shares.sort_values("rank")["supplier_code"].tolist() == [32, 804]

    trends = compute_historical_trends(dep)
    post = trends[trends["hs_regime"] == "8542_POST2017_H5_H6"].set_index(["supplier_code", "year"])

    # Regime separation: 2017 is initial with undefined growth/rank_change (never compared to 2016)
    assert post.loc[(804, 2017), "entry_exit_flag"] == "initial"
    assert pd.isna(post.loc[(804, 2017), "yoy_growth"])
    assert pd.isna(post.loc[(804, 2017), "rank_change"])

    # Positive & negative growth + rank_change
    assert post.loc[(804, 2018), "entry_exit_flag"] == "continuing"
    assert pytest.approx(post.loc[(804, 2018), "yoy_growth"]) == 0.5
    assert int(post.loc[(804, 2018), "rank_change"]) == 1  # rank 2 -> 1
    assert int(post.loc[(32, 2018), "rank_change"]) == -1  # rank 1 -> 2
    assert pd.isna(post.loc[(804, 2018), "volatility"])  # only 1 growth point in window

    assert pytest.approx(post.loc[(804, 2019), "yoy_growth"]) == -0.2
    assert pytest.approx(post.loc[(804, 2019), "volatility"]) == pytest.approx(
        float(np.std([0.5, -0.2], ddof=1))
    )
    assert pytest.approx(post.loc[(32, 2019), "yoy_growth"]) == 1.0
    assert int(post.loc[(32, 2019), "rank_change"]) == 1

    # Entry and explicit exit with NULL value
    assert post.loc[(642, 2018), "entry_exit_flag"] == "entry"
    assert pd.isna(post.loc[(642, 2018), "yoy_growth"])
    assert post.loc[(642, 2019), "entry_exit_flag"] == "exit"
    assert pd.isna(post.loc[(642, 2019), "import_value_usd"])
    assert pd.isna(post.loc[(642, 2019), "rank_change"])

    # Missing historical year 2020 -> 2021 has NULL growth/rank_change, NOT mislabeled 'entry'
    assert post.loc[(804, 2021), "entry_exit_flag"] == "continuing"
    assert pd.isna(post.loc[(804, 2021), "yoy_growth"])
    assert pd.isna(post.loc[(804, 2021), "share_change"])
    assert pd.isna(post.loc[(804, 2021), "rank_change"])

    # Concentration trends also stay NULL across HS regime boundaries & gap years
    conc = compute_concentration_metrics(dep)
    c_trends = compute_concentration_trends(conc)
    post_c = c_trends[c_trends["hs_regime"] == "8542_POST2017_H5_H6"].set_index("year")
    assert pd.isna(post_c.loc[2017, "hhi_change"])  # does not cross from 2016 Regime A
    assert pd.isna(post_c.loc[2021, "hhi_change"])  # 2020 gap year


def _exp_row(
    idx: int,
    *,
    rc: int,
    riso: str,
    pc: int,
    piso: str,
    ptype: str,
    flow: str,
    val: float | None,
    status: str = "reported",
    hub: bool = False,
) -> dict:
    return {
        "observation_id": f"{idx:064x}",
        "reporter_code": rc,
        "reporter_iso3": riso,
        "partner_code": pc,
        "partner_iso3": piso,
        "partner_type": ptype,
        "flow": flow,
        "year": 2021,
        "commodity_code": "151211",
        "commodity_code_harmonized": "151211",
        "hs_regime": "H2_H6_1TO1",
        "trade_value_usd": val,
        "net_weight_kg": 100.0,
        "value_status": status,
        "is_reexport_hub": hub,
    }


def test_supplier_discovery_labels_importer_exclusion_hubs_special_and_zero_vs_missing() -> None:
    """Verify Section 9.2 labels, importer exclusion, hubs, 490/S19 special type, and NULLs."""
    silver = pd.DataFrame(
        [
            # Importer IND (699) imports from ARG (existing), zero from MYS (excluded from active),
            # and IND also reports global exports (MUST be excluded from its own pool!)
            _exp_row(
                1, rc=699, riso="IND", pc=32, piso="ARG", ptype="country", flow="import", val=200.0
            ),
            _exp_row(
                2,
                rc=699,
                riso="IND",
                pc=0,
                piso="W00",
                ptype="world_aggregate",
                flow="export",
                val=9999.0,
            ),
            # UKR (804): potential_supplier; world=600, bilateral=None -> missing_bilateral
            _exp_row(
                3,
                rc=804,
                riso="UKR",
                pc=0,
                piso="W00",
                ptype="world_aggregate",
                flow="export",
                val=600.0,
            ),
            # ARG (32): existing_supplier; world=300, bilat=200 -> available (W=100)
            _exp_row(
                4,
                rc=32,
                riso="ARG",
                pc=0,
                piso="W00",
                ptype="world_aggregate",
                flow="export",
                val=300.0,
            ),
            _exp_row(
                5, rc=32, riso="ARG", pc=699, piso="IND", ptype="country", flow="export", val=200.0
            ),
            # NLD (528): reexport_hub; world=100, bilat=20 -> available (W=80)
            _exp_row(
                6,
                rc=528,
                riso="NLD",
                pc=0,
                piso="W00",
                ptype="world_aggregate",
                flow="export",
                val=100.0,
                hub=True,
            ),
            _exp_row(
                7,
                rc=528,
                riso="NLD",
                pc=699,
                piso="IND",
                ptype="country",
                flow="export",
                val=20.0,
                hub=True,
            ),
            # 490 (S19): statistical territory -> exporter_type='special'; world=0, bilat=0 -> W=0.0
            _exp_row(
                8,
                rc=490,
                riso="S19",
                pc=0,
                piso="W00",
                ptype="world_aggregate",
                flow="export",
                val=0.0,
            ),
            _exp_row(
                9, rc=490, riso="S19", pc=699, piso="IND", ptype="country", flow="export", val=0.0
            ),
            # 899 (_X) and 473 region_or_group: excluded from global exporter table
            _exp_row(
                10,
                rc=899,
                riso="_X",
                pc=0,
                piso="W00",
                ptype="world_aggregate",
                flow="export",
                val=500.0,
            ),
            _exp_row(
                11,
                rc=473,
                riso="A79",
                ptype="region_or_group",
                pc=0,
                piso="W00",
                flow="export",
                val=500.0,
            ),
            # KOR (410): missing world exports (`value_status='missing'`) in selected pool
            _exp_row(
                12,
                rc=410,
                riso="KOR",
                pc=0,
                piso="W00",
                ptype="world_aggregate",
                flow="export",
                val=None,
                status="missing",
            ),
        ]
    )

    dep = compute_supplier_shares(filter_bilateral_imports(silver, {699}))
    exp = compute_exporter_discovery(
        silver,
        dep,
        importers=[(699, "IND")],
        commodity_codes=["151211"],
        years=[2021],
        selected_top90_by_cmd={
            "151211": {804: ("UKR", False), 32: ("ARG", False), 410: ("KOR", False)}
        },
        primary_regime_by_cy={("151211", 2021): "H2_H6_1TO1"},
    )

    # 1. Importer 699, unallocated 899, and region 473 must NEVER appear
    assert 699 not in set(exp["exporter_code"])
    assert 899 not in set(exp["exporter_code"])
    assert 473 not in set(exp["exporter_code"])

    by_code = exp.set_index("exporter_code")
    # 2. Exact Section 9.2 baseline labels + exporter_type
    assert by_code.loc[32, "supplier_label"] == "existing_supplier"
    assert by_code.loc[804, "supplier_label"] == "potential_supplier"
    assert by_code.loc[528, "supplier_label"] == "reexport_hub"
    assert bool(by_code.loc[528, "is_reexport_hub"]) is True
    assert by_code.loc[490, "exporter_type"] == "special"

    # 3. Missing exporter evidence preserved as NULL, zero exporter values stay available 0.0
    assert by_code.loc[804, "availability_status"] == "missing_bilateral_exports"
    assert pd.isna(by_code.loc[804, "divertible_base_usd"])
    assert by_code.loc[410, "availability_status"] == "missing_both"
    assert pd.isna(by_code.loc[410, "exporter_rank"])
    assert by_code.loc[490, "availability_status"] == "available"
    assert by_code.loc[490, "divertible_base_usd"] == 0.0

    # 4. Dynamic discovery labels for disrupted / excluded / hub filtering
    assert (
        classify_supplier_label(
            exporter_code=804,
            is_existing_supplier=False,
            is_reexport_hub=False,
            disrupted_supplier_code=804,
        )
        == "disrupted"
    )
    pool_no_hubs = discover_alternative_suppliers(
        exp,
        importer_code=699,
        commodity_code="151211",
        hs_regime="H2_H6_1TO1",
        year=2021,
        disrupted_supplier_code=32,
        excluded_codes=[410],
        include_hubs=False,
        candidate_pool_only=True,
    )
    assert pool_no_hubs["exporter_code"].tolist() == [804]

    full_labeled = discover_alternative_suppliers(
        exp,
        importer_code=699,
        commodity_code="151211",
        hs_regime="H2_H6_1TO1",
        year=2021,
        disrupted_supplier_code=32,
        excluded_codes=[410],
        include_hubs=True,
        candidate_pool_only=False,
    ).set_index("exporter_code")
    assert full_labeled.loc[32, "supplier_label"] == "disrupted"
    assert full_labeled.loc[410, "supplier_label"] == "excluded"
    assert full_labeled.loc[528, "supplier_label"] == "reexport_hub"
    assert full_labeled.loc[804, "supplier_label"] == "potential_supplier"


def test_dynamic_top90_pool_excludes_static_only_tail_exporter() -> None:
    """Supplier in static reporters union but outside year's 90% prefix is excluded."""
    silver = pd.DataFrame(
        [
            # Exporter 804: 910 out of 1000 (91.0% -> reaches >=90% alone!)
            _exp_row(
                1,
                rc=804,
                riso="UKR",
                pc=0,
                piso="W00",
                ptype="world_aggregate",
                flow="export",
                val=910.0,
            ),
            # Exporter 32: 90 out of 1000 (9.0%, in static union, OUTSIDE 2021's 90% prefix)
            _exp_row(
                2,
                rc=32,
                riso="ARG",
                pc=0,
                piso="W00",
                ptype="world_aggregate",
                flow="export",
                val=90.0,
            ),
        ]
    )
    exp = compute_exporter_discovery(
        silver,
        pd.DataFrame(),
        importers=[(699, "IND")],
        commodity_codes=["151211"],
        years=[2021],
        selected_top90_by_cmd={"151211": {804: ("UKR", False), 32: ("ARG", False)}},
        primary_regime_by_cy={("151211", 2021): "H2_H6_1TO1"},
    )
    by_code = exp.set_index("exporter_code")
    assert bool(by_code.loc[804, "in_top90_pool"]) is True
    assert bool(by_code.loc[32, "in_top90_pool"]) is True
    assert bool(by_code.loc[804, "in_dynamic_top90"]) is True
    assert bool(by_code.loc[32, "in_dynamic_top90"]) is False

    cand = discover_alternative_suppliers(
        exp,
        importer_code=699,
        commodity_code="151211",
        hs_regime="H2_H6_1TO1",
        year=2021,
        candidate_pool_only=True,
    )
    assert cand["exporter_code"].tolist() == [804]
