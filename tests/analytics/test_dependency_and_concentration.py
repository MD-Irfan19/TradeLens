"""Unit and Hypothesis property tests for Stage 4.1 & 4.2 dependency/HHI analytics."""

import ast
from pathlib import Path

import pandas as pd
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from tradelens.analytics import (
    compute_concentration_metrics,
    compute_concentration_trends,
    compute_supplier_shares,
    filter_bilateral_imports,
    inspect_slice_observation_state,
)


def _silver_import_row(
    *,
    partner_code: int,
    partner_iso3: str,
    partner_type: str = "country",
    val: float | None,
    wgt: float | None = 100.0,
    value_status: str = "reported",
    importer_code: int = 699,
    importer_iso3: str = "IND",
    commodity_code: str = "151211",
    hs_regime: str = "H2_H6_1TO1",
    year: int = 2021,
    harmonized: str | None = "151211",
    is_hub: bool = False,
) -> dict:
    return {
        "reporter_code": importer_code,
        "reporter_iso3": importer_iso3,
        "partner_code": partner_code,
        "partner_iso3": partner_iso3,
        "partner_type": partner_type,
        "flow": "import",
        "year": year,
        "commodity_code": commodity_code,
        "commodity_code_harmonized": harmonized,
        "hs_regime": hs_regime,
        "trade_value_usd": val,
        "net_weight_kg": wgt,
        "value_status": value_status,
        "is_reexport_hub": is_hub,
    }


def test_analytics_has_no_fastapi_or_sqlalchemy_dependencies() -> None:
    analytics_dir = Path("src/tradelens/analytics")
    forbidden = {"fastapi", "sqlalchemy", "psycopg", "alembic"}
    for py_file in analytics_dir.glob("*.py"):
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] not in forbidden, py_file
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert node.module.split(".")[0] not in forbidden, py_file


def test_hand_calculated_three_supplier_dependency_and_hhi() -> None:
    """Verify exact Section 9.1 shares, deterministic rank, and HHI against manual math."""
    silver = pd.DataFrame(
        [
            # World aggregate & self-partner MUST be excluded
            _silver_import_row(
                partner_code=0, partner_iso3="W00", partner_type="world_aggregate", val=1000.0
            ),
            _silver_import_row(
                partner_code=699, partner_iso3="IND", partner_type="country", val=250.0
            ),
            # Unallocated 899/_X and region_or_group excluded; 490/S19 included
            _silver_import_row(
                partner_code=899, partner_iso3="_X", partner_type="special", val=999.0
            ),
            _silver_import_row(
                partner_code=473, partner_iso3="A79", partner_type="region_or_group", val=888.0
            ),
            # 3 valid bilateral suppliers: 500 + 300 + 200 = 1000
            _silver_import_row(partner_code=804, partner_iso3="UKR", val=500.0),
            _silver_import_row(partner_code=32, partner_iso3="ARG", val=300.0),
            _silver_import_row(
                partner_code=490, partner_iso3="S19", partner_type="special", val=200.0
            ),
        ]
    )

    bilateral = filter_bilateral_imports(silver, {699})
    dep = compute_supplier_shares(bilateral).sort_values("rank").reset_index(drop=True)
    conc = compute_concentration_metrics(dep)

    # Hand calculations:
    # Total = 500 + 300 + 200 = 1000
    # Shares = 0.5, 0.3, 0.2
    # HHI = 10000 * (0.5^2 + 0.3^2 + 0.2^2) = 10000 * (0.25 + 0.09 + 0.04) = 3800.0
    assert len(dep) == 3
    assert dep["supplier_code"].tolist() == [804, 32, 490]
    assert dep["rank"].tolist() == [1, 2, 3]
    assert pytest.approx(dep["share"].tolist(), abs=1e-12) == [0.5, 0.3, 0.2]
    assert pytest.approx(dep["share"].sum(), abs=1e-12) == 1.0

    row = conc.iloc[0]
    assert row["supplier_count"] == 3
    assert pytest.approx(row["total_import_value_usd"], abs=1e-12) == 1000.0
    assert pytest.approx(row["hhi"], abs=1e-12) == 3800.0
    assert pytest.approx(row["top1_share"], abs=1e-12) == 0.5
    assert pytest.approx(row["top3_share"], abs=1e-12) == 1.0


@given(
    st.lists(
        st.floats(min_value=1.0, max_value=1e9, allow_nan=False, allow_infinity=False),
        min_size=1,
        max_size=25,
    )
)
@settings(max_examples=75, deadline=None)
def test_share_and_hhi_properties(values: list[float]) -> None:
    """Property test: shares in [0, 1], sum ~ 1, HHI in [10000/n, 10000]."""
    silver = pd.DataFrame(
        [
            _silver_import_row(partner_code=100 + idx, partner_iso3=f"C{idx:02d}", val=v)
            for idx, v in enumerate(values)
        ]
    )
    dep = compute_supplier_shares(filter_bilateral_imports(silver, {699}))
    conc = compute_concentration_metrics(dep)

    n = len(values)
    assert len(dep) == n
    assert (dep["share"] >= 0.0).all()
    assert (dep["share"] <= 1.0 + 1e-12).all()
    assert dep["share"].sum() == pytest.approx(1.0, rel=1e-9, abs=1e-9)

    c_row = conc.iloc[0]
    assert c_row["supplier_count"] == n
    assert 10000.0 / float(n) - 1e-6 <= float(c_row["hhi"]) <= 10000.0 + 1e-6
    assert 0.0 <= float(c_row["top1_share"]) <= float(c_row["top3_share"]) <= 1.0 + 1e-12


def test_empty_zero_total_missing_and_reported_zero_distinction() -> None:
    """Empty, zero-total, and missing slices stay strictly distinguishable and yield NULL HHI."""
    silver = pd.DataFrame(
        [
            # Year 2020: only a missing value observation
            _silver_import_row(
                partner_code=804, partner_iso3="UKR", val=None, value_status="missing", year=2020
            ),
            # Year 2021: only a genuinely reported zero observation
            _silver_import_row(
                partner_code=804, partner_iso3="UKR", val=0.0, value_status="reported", year=2021
            ),
            # Year 2022: one active (100.0) + one reported zero (0.0) + one missing (None)
            _silver_import_row(
                partner_code=804, partner_iso3="UKR", val=100.0, value_status="reported", year=2022
            ),
            _silver_import_row(
                partner_code=32, partner_iso3="ARG", val=0.0, value_status="reported", year=2022
            ),
            _silver_import_row(
                partner_code=643, partner_iso3="RUS", val=None, value_status="missing", year=2022
            ),
        ]
    )

    s20 = inspect_slice_observation_state(
        silver, importer_code=699, commodity_code="151211", hs_regime="H2_H6_1TO1", year=2020
    )
    s21 = inspect_slice_observation_state(
        silver, importer_code=699, commodity_code="151211", hs_regime="H2_H6_1TO1", year=2021
    )
    s22 = inspect_slice_observation_state(
        silver, importer_code=699, commodity_code="151211", hs_regime="H2_H6_1TO1", year=2022
    )
    s23 = inspect_slice_observation_state(
        silver, importer_code=699, commodity_code="151211", hs_regime="H2_H6_1TO1", year=2023
    )

    assert s20.slice_state == "missing_only" and s20.total_import_value_usd is None
    assert s21.slice_state == "zero_reported_only" and s21.total_import_value_usd == 0.0
    assert s22.slice_state == "active" and s22.active_supplier_count == 1
    assert s23.slice_state == "empty_set" and s23.total_import_value_usd is None

    # Zero-denominator shares stay NULL
    dep_with_zero = compute_supplier_shares(
        filter_bilateral_imports(silver[silver["year"] == 2021], {699}, include_zero_reported=True)
    )
    assert len(dep_with_zero) == 1
    assert dep_with_zero.iloc[0]["import_value_usd"] == 0.0
    assert pd.isna(dep_with_zero.iloc[0]["share"])

    conc_zero = compute_concentration_metrics(dep_with_zero)
    assert conc_zero.iloc[0]["supplier_count"] == 0
    assert conc_zero.iloc[0]["total_import_value_usd"] == 0.0
    assert pd.isna(conc_zero.iloc[0]["hhi"])
    assert pd.isna(conc_zero.iloc[0]["top1_share"])
    assert pd.isna(conc_zero.iloc[0]["top3_share"])

    # Mixed slice (active=100 + reported zero=0 + unavailable=None):
    # Active denominator stays 100.0 while non-active rows carry status & NULL share
    dep_mixed = compute_supplier_shares(
        filter_bilateral_imports(
            silver[silver["year"] == 2022], {699}, include_zero_reported=True, include_missing=True
        )
    )
    by_sup22 = dep_mixed.set_index("supplier_code")
    assert by_sup22.loc[804, "observation_status"] == "active"
    assert by_sup22.loc[804, "share"] == pytest.approx(1.0)
    assert int(by_sup22.loc[804, "rank"]) == 1
    assert by_sup22.loc[32, "observation_status"] == "zero_reported"
    assert by_sup22.loc[32, "import_value_usd"] == 0.0
    assert pd.isna(by_sup22.loc[32, "share"]) and pd.isna(by_sup22.loc[32, "rank"])
    assert by_sup22.loc[643, "observation_status"] == "unavailable"
    assert pd.isna(by_sup22.loc[643, "import_value_usd"])
    assert pd.isna(by_sup22.loc[643, "share"]) and pd.isna(by_sup22.loc[643, "rank"])

    conc_mixed = compute_concentration_metrics(dep_mixed)
    assert conc_mixed.iloc[0]["supplier_count"] == 1
    assert conc_mixed.iloc[0]["missing_supplier_count"] == 1
    assert conc_mixed.iloc[0]["reported_zero_count"] == 1
    assert conc_mixed.iloc[0]["hhi"] == pytest.approx(10000.0)

    # Empty active supplier set when passing all observed slices
    dep_active = compute_supplier_shares(
        filter_bilateral_imports(silver, {699}, include_zero_reported=True, include_missing=True)
    )
    conc_all = compute_concentration_metrics(dep_active, observed_slices=silver)
    assert conc_all["year"].tolist() == [2020, 2021, 2022]
    assert conc_all.set_index("year").loc[2020, "supplier_count"] == 0
    assert conc_all.set_index("year").loc[2020, "missing_supplier_count"] == 1
    assert conc_all.set_index("year").loc[2021, "reported_zero_count"] == 1
    assert pd.isna(conc_all.set_index("year").loc[2020, "hhi"])
    assert conc_all.set_index("year").loc[2022, "supplier_count"] == 1
    assert conc_all.set_index("year").loc[2022, "hhi"] == pytest.approx(10000.0)

    # Concentration trends must preserve NULL when either endpoint is NULL or year is missing
    c_trends = compute_concentration_trends(conc_all)
    assert pd.isna(c_trends.set_index("year").loc[2021, "hhi_change"])
    assert pd.isna(c_trends.set_index("year").loc[2022, "hhi_change"])
