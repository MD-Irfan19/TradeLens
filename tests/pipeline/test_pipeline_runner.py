"""End-to-end fixture tests for Stage 3.7 pipeline runner and provenance hashes."""

import json
from pathlib import Path

from tradelens.common.settings import Settings
from tradelens.ingestion.archive import archive_response
from tradelens.ingestion.comtrade_client import build_comtrade_query_params
from tradelens.ingestion.config import LoadedIngestionContext, load_ingestion_context
from tradelens.ingestion.world_bank_client import (
    build_world_bank_endpoint,
    build_world_bank_query_params,
)
from tradelens.pipeline import run_pipeline


def _seed_runner_workspace(tmp_path: Path) -> tuple[Settings, LoadedIngestionContext]:
    cfg_dir = tmp_path / "config"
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
    (cfg_dir / "ingestion.yaml").write_text(
        """
version: '1.0'
phase: Phase 2
references:
  reporters: config/reporters.yaml
  commodities: config/commodities.yaml
  hs_mappings: config/hs_mappings.yaml
scope:
  years: [2021]
sources:
  comtrade:
    enabled: true
    endpoint_url: https://comtradeapi.un.org/data/v1/get/C/A/HS
    request_patterns: [importer_bilateral]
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
    indicators: [NY.GDP.MKTP.CD]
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
    data_root = tmp_path / "data"
    settings = Settings(data_root=data_root, log_dir=tmp_path / "logs")
    ctx = load_ingestion_context(repo_root=tmp_path)

    row = {
        "reporterCode": 699,
        "reporterISO": "IND",
        "reporterDesc": "India",
        "partnerCode": 804,
        "partnerISO": "UKR",
        "partnerDesc": "Ukraine",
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
        "period": "2021",
        "refPeriodId": 20210101,
        "refYear": 2021,
        "refMonth": 52,
        "classificationCode": "H5",
        "classificationSearchCode": "HS",
        "isOriginalClassification": True,
        "cmdCode": "151211",
        "cmdDesc": "Crude sunflower oil",
        "aggrLevel": 6,
        "isLeaf": True,
        "primaryValue": 900.0,
        "cifvalue": 900.0,
        "fobvalue": None,
        "netWgt": 400.0,
        "grossWgt": None,
        "qty": 400.0,
        "altQty": None,
        "qtyUnitCode": 8,
        "qtyUnitAbbr": "kg",
        "altQtyUnitCode": -1,
        "altQtyUnitAbbr": "N/A",
        "mosCode": "0",
        "isReported": True,
        "isAggregate": False,
        "legacyEstimationFlag": 0,
        "isQtyEstimated": False,
        "isNetWgtEstimated": False,
        "isGrossWgtEstimated": False,
        "isAltQtyEstimated": False,
    }
    ct_params = build_comtrade_query_params(
        cmd_code="151211", period=2021, flow_code="M", reporter_code=699, partner_code=None
    )
    archive_response(
        bronze_root=data_root / "bronze/comtrade",
        endpoint_url=ctx.config.sources.comtrade.endpoint_url,
        params=ct_params,
        raw_bytes=json.dumps({"data": [row]}).encode("utf-8"),
        http_status=200,
        record_count=1,
        retry_count=0,
        elapsed_ms=10.0,
        page_index=1,
        provider="comtrade",
        ingestion_run_id="run-ct-1",
    )

    wb_endpoint = build_world_bank_endpoint(
        ctx.config.sources.world_bank.base_url, ["IND", "UKR"], "NY.GDP.MKTP.CD"
    )
    wb_params = build_world_bank_query_params(date_range="2021:2021", per_page=1000, page=1)
    wb_payload = [
        {"page": 1, "pages": 1, "per_page": 1000, "total": 1},
        [
            {
                "indicator": {"id": "NY.GDP.MKTP.CD", "value": "GDP (current US$)"},
                "country": {"id": "IN", "value": "India"},
                "countryiso3code": "IND",
                "date": "2021",
                "value": 3100000.0,
                "unit": "",
                "obs_status": "",
                "decimal": 0,
            }
        ],
    ]
    archive_response(
        bronze_root=data_root / "bronze/world_bank",
        endpoint_url=wb_endpoint,
        params=wb_params,
        raw_bytes=json.dumps(wb_payload).encode("utf-8"),
        http_status=200,
        record_count=1,
        retry_count=0,
        elapsed_ms=8.0,
        page_index=1,
        provider="world_bank",
        ingestion_run_id="run-wb-1",
        period_label="2021-2021",
    )
    return settings, ctx


def test_pipeline_runner_dry_run_and_deterministic_full_reruns(tmp_path: Path) -> None:
    settings, _ = _seed_runner_workspace(tmp_path)

    dry = run_pipeline(settings, stage="full", dry_run=True, use_spark=False, repo_root=tmp_path)
    assert dry.dry_run is True
    assert dry.errors == []
    assert dry.summary_path is None
    assert not (tmp_path / "data/bronze/parquet").exists()

    s1 = run_pipeline(settings, stage="full", dry_run=False, use_spark=False, repo_root=tmp_path)
    assert s1.errors == []
    assert s1.output_counts["silver_trade_rows"] == 1
    assert s1.output_counts["gold_dependency"] == 1
    assert Path(s1.quality_report_location["json"]).is_file()
    assert Path(s1.summary_path or "").is_file()

    # Stage-by-stage repeat and determinism verification
    s2 = run_pipeline(settings, stage="full", dry_run=False, use_spark=False, repo_root=tmp_path)
    assert s1.config_hash == s2.config_hash
    assert s1.input_manifest_hash == s2.input_manifest_hash
    assert s1.output_hash == s2.output_hash

    q_only = run_pipeline(
        settings, stage="quality", dry_run=False, use_spark=False, repo_root=tmp_path
    )
    assert q_only.output_counts["quality_valid_rows"] == 1
