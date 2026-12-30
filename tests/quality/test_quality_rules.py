"""Independent unit tests for all nine Silver data quality rules."""

import math
from pathlib import Path

import pandas as pd
import yaml

from tradelens.quality import (
    ReferenceCatalog,
    apply_deduplication,
    apply_hs_harmonization,
    apply_identifier_normalization,
    apply_mirror_comparison,
    apply_missing_and_invalid_values,
    apply_partner_classification,
    apply_reexport_hub_flagging,
    apply_schema_validation,
    apply_silver_quality_rules,
    build_reference_catalog,
)


def _bronze_row(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "reporterCode": 699,
        "reporterISO": "IND",
        "reporterDesc": "India",
        "partnerCode": 804,
        "partnerISO": "UKR",
        "partnerDesc": "Ukraine",
        "partner2Code": 0,
        "customsCode": "C00",
        "motCode": 0,
        "flowCode": "M",
        "flow": "imports",
        "period": "2023",
        "year": 2023,
        "refYear": 2023,
        "classificationCode": "H6",
        "cmdCode": "151211",
        "cmdDesc": "Crude sunflower oil",
        "aggrLevel": 6,
        "primaryValue": 1000.0,
        "cifvalue": 1000.0,
        "fobvalue": None,
        "netWgt": 500.0,
        "grossWgt": None,
        "qty": 500.0,
        "altQty": None,
        "qtyUnitCode": 8,
        "qtyUnitAbbr": "kg",
        "isReported": True,
        "isAggregate": False,
        "legacyEstimationFlag": 0,
        "isQtyEstimated": False,
        "isNetWgtEstimated": False,
        "source_request_hash": "a" * 64,
        "source_request_type": "importer_bilateral",
        "source_run_id": "run-1",
        "source_ingestion_timestamp": "2026-12-29T00:00:00Z",
        "source_checksum": "b" * 64,
        "source_raw_path": "data/bronze/test.json",
    }
    base.update(overrides)
    return base


def _load_hs_mappings() -> dict:
    return yaml.safe_load(Path("config/hs_mappings.yaml").read_text(encoding="utf-8"))


def _load_reporters_cfg() -> dict:
    return yaml.safe_load(Path("config/reporters.yaml").read_text(encoding="utf-8"))


def test_rule1_schema_validation_isolates_invalid_rows() -> None:
    df = pd.DataFrame(
        [
            _bronze_row(),
            _bronze_row(flowCode="INVALID_FLOW", reporterCode=842),
        ]
    )
    valid_df, invalid_df, res = apply_schema_validation(df)

    assert res.rule_id == "rule_1"
    assert res.input_rows == 2
    assert res.output_rows == 1
    assert res.rejected_rows == 1
    assert len(valid_df) == 1
    assert len(invalid_df) == 1
    assert "flowCode" in invalid_df.iloc[0]["validation_error"]


def test_rule2_identifier_normalization_and_unknown_flag() -> None:
    catalog = build_reference_catalog(reporters_cfg=_load_reporters_cfg())
    df = pd.DataFrame(
        [
            _bronze_row(partnerCode=899, partnerISO="_X ", partnerDesc="Areas, nes"),
            _bronze_row(partnerCode=999999, partnerISO="", partnerDesc="Unknown"),
        ]
    )
    out, res = apply_identifier_normalization(df, catalog)

    assert out.iloc[0]["partner_iso3"] == "_X"
    assert "unknown_partner_identifier" not in out.iloc[0]["dq_flags"]
    assert out.iloc[1]["partner_iso3"] == "UNK"
    assert "unknown_partner_identifier" in out.iloc[1]["dq_flags"]
    assert res.metrics["unknown_identifiers"] == 1


def test_rule3_partner_classification_preserves_world_and_special() -> None:
    catalog = build_reference_catalog(reporters_cfg=_load_reporters_cfg())
    df = pd.DataFrame(
        [
            _bronze_row(partnerCode=0, partnerISO="W00", isAggregate=True, isReported=False),
            _bronze_row(partnerCode=490, partnerISO="S19", cmdCode="8542"),
            _bronze_row(partnerCode=473, partnerISO="A79"),
            _bronze_row(partnerCode=699, partnerISO="IND"),  # self_partner
        ]
    )
    df, _ = apply_identifier_normalization(df, catalog)
    out, res = apply_partner_classification(df, catalog)

    assert len(out) == 4  # World aggregate retained in Silver
    assert list(out["partner_type"]) == ["world_aggregate", "special", "region_or_group", "country"]
    assert "world_aggregate" in out.iloc[0]["dq_flags"]
    assert "statistical_territory" in out.iloc[1]["dq_flags"]
    assert "region_or_group_partner" in out.iloc[2]["dq_flags"]
    assert "self_partner" in out.iloc[3]["dq_flags"]
    assert res.metrics["world_aggregate_rows"] == 1
    assert res.metrics["self_partner_rows"] == 1


def test_rule4_deduplication_uses_complete_key_and_is_order_independent() -> None:
    catalog = ReferenceCatalog(entities={}, hub_codes=frozenset())
    catalog = build_reference_catalog(reporters_cfg=_load_reporters_cfg(), observed_rows=None)

    row_a = _bronze_row(partnerCode=804, partnerISO="UKR", primaryValue=123.0)
    row_a_dup = _bronze_row(
        partnerCode=804,
        partnerISO="UKR",
        primaryValue=123.0,
        source_request_hash="z" * 64,
    )
    # Different key (partner=643) with identical primaryValue must NOT be dropped!
    row_b = _bronze_row(partnerCode=643, partnerISO="RUS", primaryValue=123.0)

    df_order1 = pd.DataFrame([row_a, row_a_dup, row_b])
    df_order2 = pd.DataFrame([row_b, row_a_dup, row_a])

    for frame in (df_order1, df_order2):
        n1, _ = apply_identifier_normalization(frame, catalog)
        n2, _ = apply_partner_classification(n1, catalog)
        deduped, dropped, res = apply_deduplication(n2)
        assert len(deduped) == 2
        assert len(dropped) == 1
        assert res.metrics["duplicate_records"] == 1
        assert set(deduped["partner_code"]) == {643, 804}
        kept_a = deduped[deduped["partner_code"] == 804].iloc[0]
        assert kept_a["source_request_hash"] == "a" * 64
        assert dropped.iloc[0]["kept_observation_id"] == kept_a["observation_id"]


def test_rule5_missing_zero_and_invalid_values() -> None:
    df = pd.DataFrame(
        [
            _bronze_row(
                primaryValue=None, netWgt=None, qty=None, qtyUnitCode=-1, qtyUnitAbbr="N/A"
            ),
            _bronze_row(primaryValue=0.0, netWgt=0.0, qty=0.0),
            _bronze_row(primaryValue=-50.0, netWgt=math.inf, qty="bad"),
        ]
    )
    out, res = apply_missing_and_invalid_values(df)

    assert pd.isna(out.iloc[0]["trade_value_usd"])
    assert out.iloc[0]["value_status"] == "missing"
    assert pd.isna(out.iloc[0]["net_weight_kg"])
    assert "missing_trade_value" in out.iloc[0]["dq_flags"]
    assert "missing_net_weight" in out.iloc[0]["dq_flags"]

    # Genuine zero must remain 0.0 and 'reported'
    assert out.iloc[1]["trade_value_usd"] == 0.0
    assert out.iloc[1]["value_status"] == "reported"
    assert "zero_trade_value" in out.iloc[1]["dq_flags"]

    # Negative / non-finite / non-numeric flagged invalid
    assert pd.isna(out.iloc[2]["trade_value_usd"])
    assert out.iloc[2]["value_status"] == "invalid"
    assert "invalid_trade_value" in out.iloc[2]["dq_flags"]
    assert "invalid_net_weight" in out.iloc[2]["dq_flags"]
    assert "invalid_quantity" in out.iloc[2]["dq_flags"]
    assert res.metrics == {
        "reported_values": 1,
        "missing_values": 1,
        "missing_trade_values": 1,
        "invalid_values": 1,
        "zero_trade_values": 1,
        "missing_net_weight": 1,
        "invalid_net_weight": 1,
        "zero_net_weight": 1,
        "missing_quantity": 1,
        "invalid_quantity": 1,
        "zero_quantity": 1,
        "missing_net_weight_and_quantity_overlap": 1,
        "distinct_rows_with_any_missing_trade_field": 1,
        "invalid_numeric_observations": 1,
    }


def test_rule6_hs_harmonization_preserves_regimes_and_flags_unmapped_ambiguous() -> None:
    hs_mappings = _load_hs_mappings()
    df = pd.DataFrame(
        [
            {"commodity_code": "151211", "classification": "H5", "year": 2019},
            {"commodity_code": "3102", "classification": "H2", "year": 2015},
            {"commodity_code": "8542", "classification": "H5", "year": 2021},
            {"commodity_code": "8542", "classification": "H4", "year": 2015},
            # Post-2017 incompatible legacy edition -> ambiguous/incompatible
            {"commodity_code": "8542", "classification": "H4", "year": 2017},
            {"commodity_code": "8542", "classification": "H2", "year": 2015},
            {"commodity_code": "999999", "classification": "H6", "year": 2023},
        ]
    )
    out, res = apply_hs_harmonization(df, hs_mappings)

    assert out.iloc[0]["hs_regime"] == "H2_H6_1TO1"
    assert out.iloc[0]["commodity_code_harmonized"] == "151211"

    assert out.iloc[1]["hs_regime"] == "H2_H6_4DIGIT_HEADING"
    assert out.iloc[1]["commodity_code_harmonized"] == "3102"
    assert "hs_3102_70_internal_merge_caveat" in out.iloc[1]["dq_flags"]

    assert out.iloc[2]["hs_regime"] == "8542_POST2017_H5_H6"
    assert out.iloc[2]["commodity_code_harmonized"] == "8542"

    assert out.iloc[3]["hs_regime"] == "8542_PRE2017_H3_H4"
    assert out.iloc[3]["commodity_code_harmonized"] == "8542"

    # Incompatible 8542 regimes are NOT forced into a cross-regime harmonized code
    assert out.iloc[4]["hs_regime"] == "8542_PRE2017_H3_H4"
    assert out.iloc[4]["commodity_code_harmonized"] is None
    assert "ambiguous_hs_mapping" in out.iloc[4]["dq_flags"]
    assert "hs_8542_2017_transition_year" in out.iloc[4]["dq_flags"]

    assert out.iloc[5]["hs_regime"] == "8542_H2_LEGACY"
    assert out.iloc[5]["commodity_code_harmonized"] is None
    assert "ambiguous_hs_mapping" in out.iloc[5]["dq_flags"]

    assert out.iloc[6]["hs_regime"] == "UNMAPPED"
    assert out.iloc[6]["commodity_code_harmonized"] is None
    assert "unmapped_hs_code" in out.iloc[6]["dq_flags"]

    assert res.metrics["unmapped_hs_codes"] == 1
    assert res.metrics["ambiguous_hs_mappings"] == 2


def test_rule7_mirror_comparison_handles_cif_fob_mismatch_and_missing() -> None:
    df = pd.DataFrame(
        [
            # Matched within 25% CIF/FOB spread
            {
                "reporter_code": 699,
                "partner_code": 804,
                "flow": "import",
                "commodity_code": "151211",
                "year": 2021,
                "hs_regime": "H2_H6_1TO1",
                "partner_type": "country",
                "trade_value_usd": 110.0,
                "value_status": "reported",
            },
            {
                "reporter_code": 804,
                "partner_code": 699,
                "flow": "export",
                "commodity_code": "151211",
                "year": 2021,
                "hs_regime": "H2_H6_1TO1",
                "partner_type": "country",
                "trade_value_usd": 100.0,
                "value_status": "reported",
            },
            # Discrepancy > 25%
            {
                "reporter_code": 699,
                "partner_code": 100,
                "flow": "import",
                "commodity_code": "151211",
                "year": 2022,
                "hs_regime": "H2_H6_1TO1",
                "partner_type": "country",
                "trade_value_usd": 200.0,
                "value_status": "reported",
            },
            {
                "reporter_code": 100,
                "partner_code": 699,
                "flow": "export",
                "commodity_code": "151211",
                "year": 2022,
                "hs_regime": "H2_H6_1TO1",
                "partner_type": "country",
                "trade_value_usd": 100.0,
                "value_status": "reported",
            },
            # Missing exporter report (never replaced with zero or importer value)
            {
                "reporter_code": 699,
                "partner_code": 643,
                "flow": "import",
                "commodity_code": "151211",
                "year": 2023,
                "hs_regime": "H2_H6_1TO1",
                "partner_type": "country",
                "trade_value_usd": 300.0,
                "value_status": "reported",
            },
            # Regime mismatch (8542 H4 vs H5)
            {
                "reporter_code": 699,
                "partner_code": 608,
                "flow": "import",
                "commodity_code": "8542",
                "year": 2018,
                "hs_regime": "8542_POST2017_H5_H6",
                "partner_type": "country",
                "trade_value_usd": 500.0,
                "value_status": "reported",
            },
            {
                "reporter_code": 608,
                "partner_code": 699,
                "flow": "export",
                "commodity_code": "8542",
                "year": 2018,
                "hs_regime": "8542_PRE2017_H3_H4",
                "partner_type": "country",
                "trade_value_usd": 490.0,
                "value_status": "reported",
            },
        ]
    )
    out, res = apply_mirror_comparison(df, discrepancy_threshold=0.25)

    assert out.iloc[0]["mirror_status"] == "matched"
    assert round(float(out.iloc[0]["mirror_ratio"]), 4) == 1.1
    assert out.iloc[2]["mirror_status"] == "discrepancy"
    assert "mirror_discrepancy" in out.iloc[2]["dq_flags"]
    assert out.iloc[4]["mirror_status"] == "unavailable_no_exporter_report"
    assert pd.isna(out.iloc[4]["mirror_ratio"])
    assert not out["is_mirror_fallback"].any()
    assert out.iloc[5]["mirror_status"] == "regime_mismatch"
    assert "mirror_regime_mismatch" in out.iloc[5]["dq_flags"]
    assert res.metrics["mirror_matched"] == 2
    assert res.metrics["mirror_discrepancies"] == 2
    assert res.metrics["mirror_regime_mismatch"] == 2


def test_rule8_reexport_hub_flagging_preserves_records() -> None:
    catalog = build_reference_catalog(reporters_cfg=_load_reporters_cfg())
    df = pd.DataFrame(
        [
            {"reporter_code": 699, "partner_code": 344},
            {"reporter_code": 702, "partner_code": 699},
            {"reporter_code": 699, "partner_code": 804},
        ]
    )
    out, res = apply_reexport_hub_flagging(df, catalog)

    assert list(out["is_reexport_hub"]) == [True, True, False]
    assert "reexport_hub" in out.iloc[0]["dq_flags"]
    assert res.metrics["hub_flagged_records"] == 2


def test_rule9_and_full_sequence_quality_reporting(tmp_path: Path) -> None:
    bronze_df = pd.DataFrame(
        [
            _bronze_row(partnerCode=0, partnerISO="W00", primaryValue=1000.0, isAggregate=True),
            _bronze_row(partnerCode=804, partnerISO="UKR", primaryValue=800.0),
            _bronze_row(
                partnerCode=804, partnerISO="UKR", primaryValue=800.0, source_request_hash="c" * 64
            ),
            _bronze_row(partnerCode=344, partnerISO="HKG", primaryValue=None),
        ]
    )
    outcome = apply_silver_quality_rules(
        bronze_df,
        reporters_cfg=_load_reporters_cfg(),
        hs_mappings=_load_hs_mappings(),
        run_id="dq-test-run",
        config_hash="cfg-hash-123",
        quality_dir=tmp_path / "quality",
    )

    assert [r.rule_id for r in outcome.rule_results] == [f"rule_{i}" for i in range(1, 10)]
    rep = outcome.report
    assert rep.raw_records == 4
    assert rep.duplicate_records == 1
    assert rep.valid_records == 3
    assert rep.missing_trade_value_rows == 1
    assert rep.distinct_comtrade_rows_with_any_missing_field == 1
    assert rep.world_aggregate_records == 1
    assert rep.hub_flagged_records == 1
    assert Path(rep.json_path).is_file()
    assert Path(rep.parquet_path).is_file()
    assert Path(rep.markdown_path).is_file()


def test_rule9_reports_overlapping_missing_fields_zeros_and_world_bank_by_indicator(
    tmp_path: Path,
) -> None:
    bronze_df = pd.DataFrame(
        [
            # Missing netWgt only
            _bronze_row(
                partnerCode=804, partnerISO="UKR", primaryValue=100.0, netWgt=None, qty=50.0
            ),
            # Missing qty only
            _bronze_row(
                partnerCode=32, partnerISO="ARG", primaryValue=200.0, netWgt=10.0, qty=None
            ),
            # Missing BOTH netWgt and qty (overlap!)
            _bronze_row(
                partnerCode=100, partnerISO="BGR", primaryValue=300.0, netWgt=None, qty=None
            ),
            # Genuine zeros must remain reported, never missing
            _bronze_row(partnerCode=792, partnerISO="TUR", primaryValue=0.0, netWgt=0.0, qty=0.0),
        ]
    )
    econ_df = pd.DataFrame(
        [
            {
                "indicator_code": "NY.GDP.MKTP.CD",
                "country_iso3": "IND",
                "year": 2023,
                "value": 10.0,
            },
            {
                "indicator_code": "NE.TRD.GNFS.ZS",
                "country_iso3": "IND",
                "year": 2023,
                "value": None,
            },
            {
                "indicator_code": "NE.TRD.GNFS.ZS",
                "country_iso3": "UKR",
                "year": 2023,
                "value": None,
            },
            {"indicator_code": "SP.POP.TOTL", "country_iso3": "IND", "year": 2023, "value": 0.0},
        ]
    )
    outcome = apply_silver_quality_rules(
        bronze_df,
        reporters_cfg=_load_reporters_cfg(),
        hs_mappings=_load_hs_mappings(),
        run_id="dq-overlap-wb",
        config_hash="cfg-hash-wb",
        econ_df=econ_df,
        quality_dir=tmp_path / "quality",
    )

    rep = outcome.report
    assert not hasattr(rep, "missing_values")
    assert rep.missing_trade_value_rows == 0
    assert rep.missing_net_weight_rows == 2
    assert rep.missing_quantity_rows == 2
    assert rep.missing_net_weight_and_quantity_overlap_rows == 1
    assert rep.distinct_comtrade_rows_with_any_missing_field == 3
    assert rep.zero_trade_value_rows == 1
    assert rep.zero_net_weight_rows == 1
    assert rep.zero_quantity_rows == 1
    assert rep.world_bank_total_rows == 4
    assert rep.world_bank_reported_rows == 2
    assert rep.world_bank_missing_rows == 2
    assert rep.world_bank_zero_rows == 1
    assert rep.world_bank_missing_by_indicator == {
        "NE.TRD.GNFS.ZS": 2,
        "NY.GDP.MKTP.CD": 0,
        "SP.POP.TOTL": 0,
    }
    assert outcome.rule_results[-1].layer == "world_bank"
    assert outcome.rule_results[-1].flagged_rows == 2

    md_text = Path(rep.markdown_path).read_text(encoding="utf-8")
    assert "Overlap: missing both `net_weight_kg` and `quantity` | 1" in md_text
    assert "Distinct Comtrade rows with any missing field | 3" in md_text
    assert "`NE.TRD.GNFS.ZS` | 2" in md_text
    pq_df = pd.read_parquet(rep.parquet_path)
    assert set(pq_df["layer"]) == {"silver", "world_bank"}
