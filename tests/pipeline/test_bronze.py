"""Unit tests for Stage 3.1 Bronze archive validation and Parquet extraction."""

import json
from pathlib import Path

import pandas as pd
import pytest

from tradelens.common.exceptions import BronzeProcessingError
from tradelens.common.settings import Settings
from tradelens.ingestion.archive import archive_response
from tradelens.ingestion.comtrade_client import build_comtrade_query_params
from tradelens.ingestion.config import LoadedIngestionContext, load_ingestion_context
from tradelens.ingestion.world_bank_client import (
    build_world_bank_endpoint,
    build_world_bank_query_params,
)
from tradelens.pipeline.bronze import run_bronze_processing


def _write_minimal_configs(root: Path) -> Path:
    cfg_dir = root / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    (cfg_dir / "reporters.yaml").write_text(
        """
version: '1.0'
importers:
  primary:
    reporter_code: 699
    reporter_iso3: IND
    reporter_desc: India
    entity_type: country
  additional: []
unique_selected_exporters:
  - reporter_code: 804
    reporter_iso3: UKR
    reporter_desc: Ukraine
    entity_type: country
    is_reexport_hub: false
commodities:
  '151211':
    selected_exporters:
      - reporter_code: 804
        reporter_iso3: UKR
""",
        encoding="utf-8",
    )
    (cfg_dir / "commodities.yaml").write_text(
        """
version: '1.0'
commodities:
  - code: '151211'
    level: 6
    description: Sunflower oil crude
    role: backtest_primary
    hs_regime: H2_H6_1TO1
""",
        encoding="utf-8",
    )
    (cfg_dir / "hs_mappings.yaml").write_text(
        """
version: '1.0'
commodities:
  '151211':
    target_regime: H2_H6_1TO1
    compatible_editions: [H4, H5, H6]
""",
        encoding="utf-8",
    )
    ing_path = cfg_dir / "ingestion.yaml"
    ing_path.write_text(
        """
version: '1.0'
phase: Phase 2
references:
  reporters: config/reporters.yaml
  commodities: config/commodities.yaml
  hs_mappings: config/hs_mappings.yaml
scope:
  years: [2023]
sources:
  comtrade:
    enabled: true
    endpoint_url: https://comtradeapi.un.org/data/v1/get/C/A/HS
    request_patterns:
      - importer_bilateral
    customs_code: C00
    mot_code: 0
    partner2_code: 0
    include_desc: true
    max_records: 500
    max_pages: 1
    rate_limit_seconds: 1.0
    daily_call_limit: 450
    max_retries: 1
  world_bank:
    enabled: true
    base_url: https://api.worldbank.org/v2
    indicators:
      - NY.GDP.MKTP.CD
    per_page: 1000
    max_pages: 5
storage:
  comtrade_bronze_subdir: bronze/comtrade
  world_bank_bronze_subdir: bronze/world_bank
  checkpoint_path: cache/ingestion_checkpoints.json
  lock_path: cache/ingestion.lock
  call_state_path: cache/comtrade_daily_calls.json
  summaries_dir: cache/ingestion_runs
""",
        encoding="utf-8",
    )
    return ing_path


def _sample_comtrade_row(
    *,
    partner_code: int,
    partner_iso: str,
    partner_desc: str,
    value: float | None,
    is_agg: bool = False,
) -> dict[str, object]:
    return {
        "reporterCode": 699,
        "reporterISO": "IND",
        "reporterDesc": "India",
        "partnerCode": partner_code,
        "partnerISO": partner_iso,
        "partnerDesc": partner_desc,
        "partner2Code": 0,
        "partner2ISO": "W00",
        "partner2Desc": "World",
        "customsCode": "C00",
        "customsDesc": "All",
        "motCode": 0,
        "motDesc": "All",
        "typeCode": "C",
        "freqCode": "A",
        "flowCode": "M",
        "flowDesc": "Import",
        "period": "2023",
        "refPeriodId": 20230101,
        "refYear": 2023,
        "refMonth": 52,
        "classificationCode": "H6",
        "classificationSearchCode": "HS",
        "isOriginalClassification": True,
        "cmdCode": "151211",
        "cmdDesc": "Crude sunflower oil",
        "aggrLevel": 6,
        "isLeaf": True,
        "primaryValue": value,
        "cifvalue": value,
        "fobvalue": None,
        "netWgt": 1000.0,
        "grossWgt": None,
        "qty": 1000.0,
        "altQty": None,
        "qtyUnitCode": 8,
        "qtyUnitAbbr": "kg",
        "altQtyUnitCode": -1,
        "altQtyUnitAbbr": "N/A",
        "mosCode": "0",
        "isReported": not is_agg,
        "isAggregate": is_agg,
        "legacyEstimationFlag": 0,
        "isQtyEstimated": False,
        "isNetWgtEstimated": False,
        "isGrossWgtEstimated": False,
        "isAltQtyEstimated": False,
    }


def _seed_valid_bronze(tmp_path: Path) -> tuple[Settings, LoadedIngestionContext]:
    _write_minimal_configs(tmp_path)
    data_root = tmp_path / "data"
    settings = Settings(data_root=data_root, log_dir=tmp_path / "logs")
    ctx = load_ingestion_context(repo_root=tmp_path)

    ct_params = build_comtrade_query_params(
        cmd_code="151211",
        period=2023,
        flow_code="M",
        reporter_code=699,
        partner_code=None,
    )
    ct_payload = {
        "data": [
            _sample_comtrade_row(
                partner_code=0, partner_iso="W00", partner_desc="World", value=500.0, is_agg=True
            ),
            _sample_comtrade_row(
                partner_code=804, partner_iso="UKR", partner_desc="Ukraine", value=500.0
            ),
        ]
    }
    archive_response(
        bronze_root=data_root / "bronze/comtrade",
        endpoint_url=ctx.config.sources.comtrade.endpoint_url,
        params=ct_params,
        raw_bytes=json.dumps(ct_payload).encode("utf-8"),
        http_status=200,
        record_count=2,
        retry_count=0,
        elapsed_ms=10.0,
        page_index=1,
        provider="comtrade",
        ingestion_run_id="run-ct-1",
    )

    wb_endpoint = build_world_bank_endpoint(
        ctx.config.sources.world_bank.base_url, ["IND", "UKR"], "NY.GDP.MKTP.CD"
    )
    wb_params = build_world_bank_query_params(date_range="2023:2023", per_page=1000, page=1)
    wb_payload = [
        {"page": 1, "pages": 1, "per_page": 1000, "total": 2},
        [
            {
                "indicator": {"id": "NY.GDP.MKTP.CD", "value": "GDP (current US$)"},
                "country": {"id": "IN", "value": "India"},
                "countryiso3code": "IND",
                "date": "2023",
                "value": 3500000.0,
                "unit": "",
                "obs_status": "",
                "decimal": 0,
            },
            {
                "indicator": {"id": "NY.GDP.MKTP.CD", "value": "GDP (current US$)"},
                "country": {"id": "UA", "value": "Ukraine"},
                "countryiso3code": "UKR",
                "date": "2023",
                "value": None,
                "unit": "",
                "obs_status": "",
                "decimal": 0,
            },
        ],
    ]
    archive_response(
        bronze_root=data_root / "bronze/world_bank",
        endpoint_url=wb_endpoint,
        params=wb_params,
        raw_bytes=json.dumps(wb_payload).encode("utf-8"),
        http_status=200,
        record_count=2,
        retry_count=0,
        elapsed_ms=8.0,
        page_index=1,
        provider="world_bank",
        ingestion_run_id="run-wb-1",
        period_label="2023-2023",
    )
    return settings, ctx


def test_bronze_processing_writes_typed_parquet_and_preserves_nulls(tmp_path: Path) -> None:
    settings, ctx = _seed_valid_bronze(tmp_path)
    manifest = run_bronze_processing(settings, ctx)

    assert manifest.configured_archive_count == 2
    assert manifest.configured_valid_count == 2
    assert manifest.comtrade_record_count == 2
    assert manifest.world_bank_record_count == 2
    assert manifest.comtrade_partitions_written == 1
    assert manifest.archive_errors == []

    ct_df = pd.read_parquet(manifest.comtrade_parquet_dir)
    assert len(ct_df) == 2
    assert set(ct_df["partnerCode"]) == {0, 804}
    assert set(ct_df["source_run_id"]) == {"run-ct-1"}
    assert ct_df["fobvalue"].isna().all()

    wb_df = pd.read_parquet(manifest.world_bank_parquet_path)
    assert len(wb_df) == 2
    ukr_row = wb_df[wb_df["country_iso3"] == "UKR"].iloc[0]
    assert pd.isna(ukr_row["value"])

    # Rerun must replace cleanly without accumulating duplicates
    manifest_2 = run_bronze_processing(settings, ctx)
    assert manifest_2.comtrade_record_count == 2
    assert len(pd.read_parquet(manifest_2.comtrade_parquet_dir)) == 2


def test_bronze_processing_detects_corrupt_archive_strictly(tmp_path: Path) -> None:
    settings, ctx = _seed_valid_bronze(tmp_path)
    raw_files = sorted((tmp_path / "data/bronze/comtrade").rglob("*.json"))
    raw_json = next(p for p in raw_files if not p.name.endswith(".meta.json"))
    raw_json.write_text("{corrupt", encoding="utf-8")

    with pytest.raises(BronzeProcessingError, match="missing_or_invalid_archive"):
        run_bronze_processing(settings, ctx, strict=True)

    non_strict = run_bronze_processing(settings, ctx, strict=False)
    assert len(non_strict.archive_errors) == 1
    assert non_strict.comtrade_record_count == 0


def test_bronze_processing_isolates_out_of_scope_files(tmp_path: Path) -> None:
    settings, ctx = _seed_valid_bronze(tmp_path)
    extra_params = build_comtrade_query_params(
        cmd_code="151211",
        period=2023,
        flow_code="M",
        reporter_code=699,
        partner_code=0,
        max_records=10,
    )
    archive_response(
        bronze_root=tmp_path / "data/bronze/comtrade",
        endpoint_url=ctx.config.sources.comtrade.endpoint_url,
        params=extra_params,
        raw_bytes=b'{"data": []}',
        http_status=200,
        record_count=0,
        retry_count=0,
        elapsed_ms=5.0,
        page_index=1,
        provider="comtrade",
    )

    manifest = run_bronze_processing(settings, ctx)
    assert manifest.comtrade_record_count == 2
    assert len(manifest.out_of_scope_archives) == 1
