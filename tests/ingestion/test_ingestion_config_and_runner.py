"""Mocked integration tests for Phase 2 ingestion config, planner, runner, and CLI."""

import json
from pathlib import Path

import httpx
import pytest
import respx
import yaml
from scripts import run_ingestion as run_ingestion_cli

from tradelens.common.exceptions import IngestionConfigError
from tradelens.common.settings import Settings
from tradelens.ingestion.archive import compute_request_hash
from tradelens.ingestion.config import load_ingestion_context
from tradelens.ingestion.runner import plan_ingestion, run_ingestion

COMTRADE_URL = "https://comtradeapi.un.org/data/v1/get/C/A/HS"
WB_BASE_URL = "https://api.worldbank.org/v2"


def _write_test_repo(tmp_path: Path, *, max_records: int = 500) -> Path:
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)

    reporters = {
        "importers": {
            "primary": {
                "reporter_code": 699,
                "reporter_iso3": "IND",
                "reporter_desc": "India",
                "entity_type": "country",
            },
            "additional": [
                {
                    "reporter_code": 156,
                    "reporter_iso3": "CHN",
                    "reporter_desc": "China",
                    "entity_type": "country",
                }
            ],
        },
        "unique_selected_exporters": [
            {
                "reporter_code": 804,
                "reporter_iso3": "UKR",
                "reporter_desc": "Ukraine",
                "entity_type": "country",
            },
            {
                "reporter_code": 490,
                "reporter_iso3": "S19",
                "reporter_desc": "Other Asia, nes",
                "entity_type": "statistical_territory",
            },
        ],
    }
    commodities = {
        "commodities": [
            {"code": "151211", "level": 6, "description": "Sunflower oil, crude"},
            {"code": "8542", "level": 4, "description": "Integrated circuits"},
        ]
    }
    hs_mappings = {
        "commodities": {
            "151211": {"target_regime": "H2_H6_1TO1"},
            "8542": {"primary_selection_regime": "8542_POST2017_H5_H6"},
        }
    }
    ingestion = {
        "version": "1.0",
        "phase": "Phase 2 Test",
        "references": {
            "reporters": "config/reporters.yaml",
            "commodities": "config/commodities.yaml",
            "hs_mappings": "config/hs_mappings.yaml",
        },
        "scope": {"years": [2022, 2023], "importers": None, "commodities": None},
        "sources": {
            "comtrade": {
                "enabled": True,
                "endpoint_url": COMTRADE_URL,
                "request_patterns": ["global_exporter_world", "importer_bilateral"],
                "customs_code": "C00",
                "mot_code": 0,
                "partner2_code": 0,
                "include_desc": True,
                "max_records": max_records,
                "max_pages": 1,
                "fail_on_truncation": True,
                "rate_limit_seconds": 1.0,
                "daily_call_limit": 450,
                "max_retries": 1,
                "timeout_seconds": 10.0,
            },
            "world_bank": {
                "enabled": True,
                "base_url": WB_BASE_URL,
                "indicators": ["NY.GDP.MKTP.CD"],
                "per_page": 1000,
                "max_pages": 5,
                "rate_limit_seconds": 0.0,
                "max_retries": 1,
                "timeout_seconds": 10.0,
                "exclude_entity_types": ["statistical_territory"],
                "batch_size": 75,
            },
        },
        "storage": {
            "comtrade_bronze_subdir": "bronze/comtrade",
            "world_bank_bronze_subdir": "bronze/world_bank",
            "checkpoint_path": "cache/ingestion_checkpoints.json",
            "lock_path": "cache/ingestion.lock",
            "call_state_path": "cache/comtrade_daily_calls.json",
            "summaries_dir": "cache/ingestion_runs",
        },
    }

    (cfg_dir / "reporters.yaml").write_text(yaml.safe_dump(reporters), encoding="utf-8")
    (cfg_dir / "commodities.yaml").write_text(yaml.safe_dump(commodities), encoding="utf-8")
    (cfg_dir / "hs_mappings.yaml").write_text(yaml.safe_dump(hs_mappings), encoding="utf-8")
    (cfg_dir / "ingestion.yaml").write_text(yaml.safe_dump(ingestion), encoding="utf-8")
    return tmp_path


def _test_settings(tmp_path: Path) -> Settings:
    return Settings(
        _env_file=None,  # type: ignore[call-arg]
        comtrade_api_key="test-comtrade-secret-key",
        database_url="postgresql+psycopg://u:p@localhost:5432/tradelens",
        data_root=tmp_path / "data",
        log_dir=tmp_path / "logs",
    )


def test_config_validation_rejects_unsafe_limits_and_unknown_overrides(tmp_path: Path) -> None:
    repo = _write_test_repo(tmp_path)
    ctx = load_ingestion_context(repo_root=repo)
    # S19 excluded; sovereign countries are CHN, IND, UKR
    assert ctx.sovereign_iso3_codes == ["CHN", "IND", "UKR"]

    bad_cfg = yaml.safe_load((repo / "config" / "ingestion.yaml").read_text(encoding="utf-8"))
    bad_cfg["sources"]["comtrade"]["max_records"] = 600
    (repo / "config" / "ingestion.yaml").write_text(yaml.safe_dump(bad_cfg), encoding="utf-8")
    with pytest.raises(IngestionConfigError, match="max_records"):
        load_ingestion_context(repo_root=repo)

    bad_cfg["sources"]["comtrade"]["max_records"] = 500
    bad_cfg["scope"]["commodities"] = ["999999"]
    (repo / "config" / "ingestion.yaml").write_text(yaml.safe_dump(bad_cfg), encoding="utf-8")
    with pytest.raises(IngestionConfigError, match="Unknown commodities"):
        load_ingestion_context(repo_root=repo)


def test_dry_run_makes_no_http_calls_or_state_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _write_test_repo(tmp_path)
    ctx = load_ingestion_context(repo_root=repo)
    settings = _test_settings(tmp_path)
    monkeypatch.setattr("time.sleep", lambda _s: None)

    summary = run_ingestion(ctx, settings, dry_run=True)
    # Comtrade: 2 global_exporter_world * 2 years (4) + 2 importers * 2 cmds * 2 years (8) = 12
    # World Bank: 1 batch * 1 indicator = 1 -> total 13
    assert summary.dry_run is True
    assert summary.total_planned_requests == 13
    assert summary.pending_requests == 13
    assert summary.live_api_calls == 0
    assert not (settings.data_root / "cache" / "ingestion_checkpoints.json").exists()
    assert not (settings.data_root / "cache" / "ingestion.lock").exists()
    assert not (settings.data_root / "cache" / "ingestion_runs").exists()


@respx.mock
def test_execution_idempotency_empty_partial_failed_and_rerun(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _write_test_repo(tmp_path, max_records=2)
    # Narrow scope for crisp classification verification: IND + 151211 + [2022, 2023]
    cfg = yaml.safe_load((repo / "config" / "ingestion.yaml").read_text(encoding="utf-8"))
    cfg["scope"]["importers"] = ["IND"]
    cfg["scope"]["commodities"] = ["151211"]
    cfg["sources"]["comtrade"]["request_patterns"] = ["global_exporter_world", "importer_bilateral"]
    (repo / "config" / "ingestion.yaml").write_text(yaml.safe_dump(cfg), encoding="utf-8")

    ctx = load_ingestion_context(repo_root=repo)
    settings = _test_settings(tmp_path)
    monkeypatch.setattr("time.sleep", lambda _s: None)

    # 4 Comtrade requests (global 2022, global 2023, ind_imp 2022, ind_imp 2023) + 1 WB request
    def comtrade_handler(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        period = params["period"]
        reporter = params.get("reporterCode")
        if reporter is None and period == "2022":
            return httpx.Response(
                200, json={"count": 1, "data": [{"id": 1, "classificationCode": "H6"}]}
            )
        if reporter is None and period == "2023":
            # Empty response (distinct from failure)
            return httpx.Response(200, json={"count": 0, "data": []})
        if reporter == "699" and period == "2022":
            # Hits max_records=2 without totalRecords -> partial!
            return httpx.Response(
                200,
                json={"count": 2, "data": [{"id": 10}, {"id": 11}]},
            )
        # Permanent 400 error on reporter=699, period=2023
        return httpx.Response(400, json={"error": "bad query"})

    ct_route = respx.get(COMTRADE_URL).mock(side_effect=comtrade_handler)
    wb_url = f"{WB_BASE_URL}/country/IND;UKR/indicator/NY.GDP.MKTP.CD"
    wb_route = respx.get(wb_url).mock(
        return_value=httpx.Response(
            200,
            json=[{"page": 1, "pages": 1, "per_page": 1000, "total": 1}, [{"value": 100}]],
        )
    )

    run1 = run_ingestion(ctx, settings)
    assert run1.total_planned_requests == 5
    assert run1.completed_requests == 2  # global 2022 + WB
    assert run1.empty_responses == 1  # global 2023
    assert run1.partial_requests == 1  # IND 2022 (hit max_records=2)
    assert run1.failed_requests == 1  # IND 2023 HTTP 400
    assert run1.skipped_requests == 0
    assert run1.pending_requests == 0
    assert run1.live_api_calls == 5
    assert "test-comtrade-secret-key" not in json.dumps(run1.to_dict())

    # Normal rerun skips complete + empty, skips failed without --retry-failed, retries partial
    ct_route.reset()
    wb_route.reset()

    def comtrade_rerun_handler(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        if params.get("reporterCode") == "699" and params["period"] == "2022":
            # Now recovers with 1 complete record
            return httpx.Response(200, json={"count": 1, "data": [{"id": 10}]})
        raise AssertionError(f"Unexpected Comtrade call for {params}")

    ct_route_2 = respx.get(COMTRADE_URL).mock(side_effect=comtrade_rerun_handler)
    run2 = run_ingestion(ctx, settings, retry_failed=False)
    assert wb_route.call_count == 0
    assert ct_route_2.call_count == 1  # Only the partial request ran!
    assert run2.skipped_requests == 3  # global 2022 + global 2023 (empty) + WB
    assert run2.completed_requests == 1  # recovered partial IND 2022
    assert run2.failed_requests == 1  # IND 2023 still failed, not endlessly retried

    # Explicit --retry-failed recovers IND 2023, then Run 4 makes 0 live calls
    respx.get(COMTRADE_URL).mock(
        return_value=httpx.Response(200, json={"count": 1, "data": [{"id": 99}]})
    )
    run3 = run_ingestion(ctx, settings, retry_failed=True)
    assert run3.skipped_requests == 4
    assert run3.completed_requests == 1
    assert run3.failed_requests == 0

    run4 = run_ingestion(ctx, settings)
    assert run4.skipped_requests == 5
    assert run4.live_api_calls == 0


@respx.mock
def test_interrupted_run_resumes_cleanly_without_duplicates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _write_test_repo(tmp_path)
    cfg = yaml.safe_load((repo / "config" / "ingestion.yaml").read_text(encoding="utf-8"))
    cfg["scope"]["importers"] = ["IND"]
    cfg["scope"]["commodities"] = ["151211"]
    cfg["sources"]["comtrade"]["request_patterns"] = ["global_exporter_world", "importer_bilateral"]
    (repo / "config" / "ingestion.yaml").write_text(yaml.safe_dump(cfg), encoding="utf-8")

    ctx = load_ingestion_context(repo_root=repo)
    settings = _test_settings(tmp_path)
    monkeypatch.setattr("time.sleep", lambda _s: None)

    ct_route = respx.get(COMTRADE_URL).mock(
        return_value=httpx.Response(200, json={"count": 1, "data": [{"id": 1}]})
    )
    wb_url = f"{WB_BASE_URL}/country/IND;UKR/indicator/NY.GDP.MKTP.CD"
    wb_route = respx.get(wb_url).mock(
        return_value=httpx.Response(
            200,
            json=[{"page": 1, "pages": 1, "per_page": 1000, "total": 1}, [{"value": 1}]],
        )
    )

    # First run stops after 2 requests (--max-calls=2)
    run1 = run_ingestion(ctx, settings, max_calls=2)
    assert run1.completed_requests == 2
    assert run1.pending_requests == 3
    assert run1.live_api_calls == 2

    # Resume finishes the remaining 3 without repeating the first 2
    run2 = run_ingestion(ctx, settings)
    assert run2.skipped_requests == 2
    assert run2.completed_requests == 3
    assert run2.live_api_calls == 3
    assert ct_route.call_count + wb_route.call_count == 5


@respx.mock
def test_budget_exhaustion_halts_comtrade_safely(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _write_test_repo(tmp_path)
    cfg = yaml.safe_load((repo / "config" / "ingestion.yaml").read_text(encoding="utf-8"))
    cfg["scope"]["importers"] = ["IND"]
    cfg["scope"]["commodities"] = ["151211"]
    cfg["sources"]["comtrade"]["request_patterns"] = ["global_exporter_world"]
    cfg["sources"]["comtrade"]["daily_call_limit"] = 1
    cfg["sources"]["world_bank"]["enabled"] = False
    (repo / "config" / "ingestion.yaml").write_text(yaml.safe_dump(cfg), encoding="utf-8")

    ctx = load_ingestion_context(repo_root=repo)
    settings = _test_settings(tmp_path)
    monkeypatch.setattr("time.sleep", lambda _s: None)

    respx.get(COMTRADE_URL).mock(
        return_value=httpx.Response(200, json={"count": 1, "data": [{"id": 1}]})
    )
    run1 = run_ingestion(ctx, settings)
    assert run1.completed_requests == 1
    assert run1.pending_requests == 1
    assert run1.budget_exhausted is True


@respx.mock
def test_checkpoint_without_valid_archive_is_requeued(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _write_test_repo(tmp_path)
    cfg = yaml.safe_load((repo / "config" / "ingestion.yaml").read_text(encoding="utf-8"))
    cfg["scope"]["importers"] = ["IND"]
    cfg["scope"]["commodities"] = ["151211"]
    cfg["scope"]["years"] = [2023]
    cfg["sources"]["comtrade"]["request_patterns"] = ["global_exporter_world"]
    cfg["sources"]["world_bank"]["enabled"] = False
    (repo / "config" / "ingestion.yaml").write_text(yaml.safe_dump(cfg), encoding="utf-8")

    ctx = load_ingestion_context(repo_root=repo)
    settings = _test_settings(tmp_path)
    monkeypatch.setattr("time.sleep", lambda _s: None)

    respx.get(COMTRADE_URL).mock(
        return_value=httpx.Response(200, json={"count": 1, "data": [{"id": 1}]})
    )
    run_ingestion(ctx, settings)

    # Delete the raw Bronze JSON while checkpoint still claims complete
    for json_file in (settings.data_root / "bronze").rglob("*.json"):
        if not json_file.name.endswith(".meta.json"):
            json_file.unlink()

    plan = plan_ingestion(ctx, settings)
    assert plan.requests[0].initial_status == "pending"
    assert any("missing or checksum mismatched" in w for w in plan.warnings)


def test_real_project_config_dry_run_cli(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DATA_ROOT", str(tmp_path / "empty_data"))
    monkeypatch.setenv("COMTRADE_API_KEY", "dummy-cli-key")
    code = run_ingestion_cli.main(["--dry-run", "--json"])
    assert code == 0
    captured = capsys.readouterr().out
    payload = json.loads(captured)
    assert payload["dry_run"] is True
    assert payload["total_planned_requests"] == 706
    assert payload["counts_by_provider"] == {"comtrade": 702, "world_bank": 4}
    assert "dummy-cli-key" not in captured
    # Confirm hash function imported cleanly
    assert len(compute_request_hash(COMTRADE_URL, {"period": "2023"})) == 64
