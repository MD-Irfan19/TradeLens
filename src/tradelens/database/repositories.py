"""PostgreSQL repositories, reference loaders, and idempotent staging COPY upserts."""

import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy import Engine, text

from tradelens.common.exceptions import DatabaseLoadError
from tradelens.quality.reference import (
    DEFAULT_REEXPORT_HUB_CODES,
    REGION_OR_GROUP_CODES,
    SPECIAL_ENTITY_CODES,
    WORLD_AGGREGATE_CODES,
)

_PG_NUMERIC_ROUND_SCALE = 8


@dataclass(slots=True)
class TableLoadResult:
    """Inserted, updated, skipped, and rejected counts for one database load target."""

    table: str
    input_rows: int
    inserted: int = 0
    updated: int = 0
    skipped: int = 0
    rejected: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class DatabaseLoadSummary:
    """Complete summary of an idempotent database load execution."""

    started_utc: str
    finished_utc: str
    schema: str
    validated_gold_datasets: list[str] = field(default_factory=list)
    table_results: list[TableLoadResult] = field(default_factory=list)
    total_inserted: int = 0
    total_updated: int = 0
    total_skipped: int = 0
    total_rejected: int = 0

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["table_results"] = [r.to_dict() for r in self.table_results]
        return data


def _clean_val(val: Any, *, as_int: bool = False, as_bool: bool = False) -> Any:
    """Convert pandas/numpy missing values cleanly to Python None (SQL NULL)."""
    if val is None:
        return None
    if isinstance(val, (list, dict)):
        return json.dumps(val)
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(val, float) and not math.isfinite(val):
        return None
    if as_bool:
        return bool(val)
    if as_int:
        return int(val)
    if hasattr(val, "item"):
        return val.item()
    return val


def _table_count_diff(inserted: int, updated: int, total: int) -> int:
    return max(0, total - inserted - updated)


def _upsert_via_staging(
    engine: Engine,
    *,
    table_name: str,
    staging_cols_ddl: Sequence[tuple[str, str]],
    conflict_cols: Sequence[str],
    update_cols: Sequence[str],
    rows: list[tuple[Any, ...]],
) -> TableLoadResult:
    """Bulk COPY rows into a TEMP staging table and perform idempotent IS DISTINCT FROM upsert."""
    if not rows:
        return TableLoadResult(table=table_name, input_rows=0)

    stg_name = f"_stg_{table_name}"
    col_names = [name for name, _ in staging_cols_ddl]
    cols_ddl = ", ".join(f"{name} {sql_type}" for name, sql_type in staging_cols_ddl)
    cols_csv = ", ".join(col_names)
    conflict_csv = ", ".join(conflict_cols)

    update_set = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)
    distinct_pred = " OR ".join(
        f"{table_name}.{c} IS DISTINCT FROM EXCLUDED.{c}" for c in update_cols
    )

    upsert_sql = f"""
        INSERT INTO {table_name} ({cols_csv})
        SELECT {cols_csv} FROM {stg_name}
        ON CONFLICT ({conflict_csv}) DO UPDATE
        SET {update_set}
        WHERE {distinct_pred}
        RETURNING (xmax = 0) AS was_inserted
    """

    with engine.begin() as sa_conn:
        sa_conn.execute(text(f"CREATE TEMP TABLE {stg_name} ({cols_ddl}) ON COMMIT DROP"))
        raw_conn = sa_conn.connection.driver_connection
        with (
            raw_conn.cursor() as cur,  # type: ignore[union-attr]
            cur.copy(f"COPY {stg_name} ({cols_csv}) FROM STDIN") as copy,
        ):
            for row in rows:
                copy.write_row(row)
        res = sa_conn.execute(text(upsert_sql)).fetchall()

    inserted = sum(1 for (was_ins,) in res if bool(was_ins))
    updated = sum(1 for (was_ins,) in res if not bool(was_ins))
    skipped = _table_count_diff(inserted, updated, len(rows))
    return TableLoadResult(
        table=table_name,
        input_rows=len(rows),
        inserted=inserted,
        updated=updated,
        skipped=skipped,
        rejected=0,
    )


def upsert_reference_tables(
    engine: Engine,
    *,
    reporters_cfg: Mapping[str, Any],
    commodities_cfg: Mapping[str, Any],
    hs_mappings_cfg: Mapping[str, Any],
    silver_trade_df: pd.DataFrame | None = None,
    silver_econ_df: pd.DataFrame | None = None,
) -> list[TableLoadResult]:
    """Load countries, commodities, hs_classifications, and hs_correspondence_mappings."""
    results: list[TableLoadResult] = []

    # 1. Countries
    hub_codes: set[int] = set(DEFAULT_REEXPORT_HUB_CODES)
    for c in reporters_cfg.get("summary", {}).get("reexport_hub_codes", []):
        hub_codes.add(int(c))

    countries: dict[int, tuple[int, str, str, str, bool, bool, bool]] = {}
    for code, (iso, name) in WORLD_AGGREGATE_CODES.items():
        countries[code] = (code, iso, name, "world_aggregate", True, False, False)
    for code, (iso, name, inc) in SPECIAL_ENTITY_CODES.items():
        countries[code] = (code, iso, name, "special", False, code in hub_codes, inc)
    for code, (iso, name) in REGION_OR_GROUP_CODES.items():
        countries[code] = (code, iso, name, "region_or_group", True, False, False)

    def _add_country(code: int, iso: str, name: str, is_hub: bool) -> None:
        if code in countries:
            return
        iso_clean = iso.strip().upper() or "UNK"
        countries[code] = (
            code,
            iso_clean,
            name.strip() or iso_clean,
            "country",
            False,
            is_hub or (code in hub_codes),
            True,
        )

    importers = reporters_cfg.get("importers", {})
    if isinstance(importers.get("primary"), Mapping):
        p = importers["primary"]
        _add_country(
            int(p["reporter_code"]),
            str(p["reporter_iso3"]),
            str(p.get("reporter_desc", p["reporter_iso3"])),
            bool(p.get("is_reexport_hub", False)),
        )
    for entry in importers.get("additional", []):
        if isinstance(entry, Mapping):
            _add_country(
                int(entry["reporter_code"]),
                str(entry["reporter_iso3"]),
                str(entry.get("reporter_desc", entry["reporter_iso3"])),
                bool(entry.get("is_reexport_hub", False)),
            )
    for entry in reporters_cfg.get("unique_selected_exporters", []):
        if isinstance(entry, Mapping):
            _add_country(
                int(entry["reporter_code"]),
                str(entry["reporter_iso3"]),
                str(entry.get("reporter_desc", entry["reporter_iso3"])),
                bool(entry.get("is_reexport_hub", False)),
            )

    if silver_trade_df is not None and not silver_trade_df.empty:
        for rc, riso, pc, piso, ptype in zip(
            silver_trade_df["reporter_code"],
            silver_trade_df["reporter_iso3"],
            silver_trade_df["partner_code"],
            silver_trade_df["partner_iso3"],
            silver_trade_df["partner_type"],
            strict=True,
        ):
            _add_country(int(rc), str(riso), str(riso), int(rc) in hub_codes)
            if int(pc) not in countries:
                countries[int(pc)] = (
                    int(pc),
                    str(piso).strip() or "UNK",
                    str(piso).strip() or str(pc),
                    str(ptype),
                    str(ptype) in ("world_aggregate", "region_or_group"),
                    int(pc) in hub_codes,
                    str(ptype) == "country",
                )

    if silver_econ_df is not None and not silver_econ_df.empty:
        for cc, ciso in zip(
            silver_econ_df["country_code"], silver_econ_df["country_iso3"], strict=True
        ):
            _add_country(int(cc), str(ciso), str(ciso), int(cc) in hub_codes)

    country_rows = [countries[k] for k in sorted(countries)]
    results.append(
        _upsert_via_staging(
            engine,
            table_name="countries",
            staging_cols_ddl=[
                ("country_code", "INTEGER"),
                ("iso3", "VARCHAR(8)"),
                ("name", "VARCHAR(255)"),
                ("entity_type", "VARCHAR(32)"),
                ("is_aggregate", "BOOLEAN"),
                ("is_reexport_hub", "BOOLEAN"),
                ("include_in_value_totals", "BOOLEAN"),
            ],
            conflict_cols=["country_code"],
            update_cols=[
                "iso3",
                "name",
                "entity_type",
                "is_aggregate",
                "is_reexport_hub",
                "include_in_value_totals",
            ],
            rows=country_rows,
        )
    )

    # 2. Commodities
    cmd_rows = [
        (
            str(item["code"]),
            int(item["level"]),
            str(item["description"]),
            str(item.get("role", "core")),
            str(item.get("hs_regime", "H2_H6_1TO1")),
        )
        for item in commodities_cfg.get("commodities", [])
    ]
    results.append(
        _upsert_via_staging(
            engine,
            table_name="commodities",
            staging_cols_ddl=[
                ("commodity_code", "VARCHAR(16)"),
                ("level", "INTEGER"),
                ("description", "VARCHAR(255)"),
                ("role", "VARCHAR(64)"),
                ("hs_regime", "VARCHAR(64)"),
            ],
            conflict_cols=["commodity_code"],
            update_cols=["level", "description", "role", "hs_regime"],
            rows=cmd_rows,
        )
    )

    # 3. HS Classifications
    edition_years = {
        "H2": (2002, 2006),
        "H3": (2007, 2011),
        "H4": (2012, 2016),
        "H5": (2017, 2021),
        "H6": (2022, None),
    }
    editions_raw = hs_mappings_cfg.get(
        "classification_editions",
        {"H2": "HS 2002", "H3": "HS 2007", "H4": "HS 2012", "H5": "HS 2017", "H6": "HS 2022"},
    )
    hs_cls_rows = [
        (
            str(cls_code),
            str(ed_name),
            edition_years.get(str(cls_code), (1996, None))[0],
            edition_years.get(str(cls_code), (1996, None))[1],
        )
        for cls_code, ed_name in sorted(editions_raw.items())
    ]
    results.append(
        _upsert_via_staging(
            engine,
            table_name="hs_classifications",
            staging_cols_ddl=[
                ("classification", "VARCHAR(8)"),
                ("edition_name", "VARCHAR(64)"),
                ("year_from", "INTEGER"),
                ("year_to", "INTEGER"),
            ],
            conflict_cols=["classification"],
            update_cols=["edition_name", "year_from", "year_to"],
            rows=hs_cls_rows,
        )
    )

    # 4. HS Correspondence Mappings
    map_rows: list[tuple[Any, ...]] = []
    for cmd_code, rule in sorted(hs_mappings_cfg.get("commodities", {}).items()):
        if "edition_to_regime" in rule:
            for cls_code, target_reg in sorted(rule["edition_to_regime"].items()):
                m_type = "incompatible" if cls_code == "H2" else "regime_separated"
                map_rows.append(
                    (
                        str(cmd_code),
                        str(cls_code),
                        str(target_reg),
                        m_type,
                        False,
                        str(rule.get("separation_policy", "")) or None,
                    )
                )
        else:
            target_reg = str(rule.get("target_regime", "H2_H6_1TO1"))
            m_type = "n:1_internal" if rule.get("internal_subheading_caveat") else "1:1"
            notes = (
                str(rule["internal_subheading_caveat"].get("note", ""))
                if rule.get("internal_subheading_caveat")
                else None
            )
            for cls_code in rule.get("compatible_editions", []):
                map_rows.append((str(cmd_code), str(cls_code), target_reg, m_type, False, notes))

    results.append(
        _upsert_via_staging(
            engine,
            table_name="hs_correspondence_mappings",
            staging_cols_ddl=[
                ("commodity_code", "VARCHAR(16)"),
                ("source_classification", "VARCHAR(8)"),
                ("target_regime", "VARCHAR(64)"),
                ("mapping_type", "VARCHAR(32)"),
                ("cross_regime_merge_allowed", "BOOLEAN"),
                ("notes", "TEXT"),
            ],
            conflict_cols=["commodity_code", "source_classification", "target_regime"],
            update_cols=["mapping_type", "cross_regime_merge_allowed", "notes"],
            rows=map_rows,
        )
    )

    return results


def upsert_ingestion_runs(
    engine: Engine,
    *,
    run_ids: Sequence[str],
    runs_dir: Path | None = None,
) -> TableLoadResult:
    """Ensure every referenced source_run_id exists in ingestion_runs cleanly."""
    run_meta_by_id: dict[str, dict[str, Any]] = {}
    if runs_dir is not None and runs_dir.is_dir():
        for path in sorted(runs_dir.glob("*.json")):
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(data, dict) and data.get("run_id"):
                    run_meta_by_id[str(data["run_id"])] = data
            except (OSError, json.JSONDecodeError):
                continue

    rows: list[tuple[Any, ...]] = []
    for rid in sorted(set(run_ids)):
        info = run_meta_by_id.get(rid)
        if info:
            rows.append(
                (
                    rid,
                    "multi" if len(info.get("live_calls_by_provider", {})) > 1 else "configured",
                    str(info.get("config_hash", "")),
                    "completed" if info.get("failed_requests", 0) == 0 else "partial_or_failed",
                    int(info.get("total_planned_requests", 0)),
                    int(info.get("completed_requests", 0)),
                    int(info.get("skipped_requests", 0)),
                    int(info.get("empty_responses", 0)),
                    int(info.get("partial_requests", 0)),
                    int(info.get("failed_requests", 0)),
                    info.get("started_utc"),
                    info.get("finished_utc"),
                    json.dumps({"warnings": info.get("warnings", [])}),
                )
            )
        else:
            rows.append(
                (
                    rid,
                    "legacy_or_smoke",
                    "legacy",
                    "archived",
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    None,
                    None,
                    json.dumps({"note": "Historical Phase 1/2 archive run_id"}),
                )
            )

    return _upsert_via_staging(
        engine,
        table_name="ingestion_runs",
        staging_cols_ddl=[
            ("run_id", "VARCHAR(128)"),
            ("provider", "VARCHAR(32)"),
            ("config_hash", "VARCHAR(64)"),
            ("status", "VARCHAR(32)"),
            ("total_requests", "INTEGER"),
            ("completed_requests", "INTEGER"),
            ("skipped_requests", "INTEGER"),
            ("empty_responses", "INTEGER"),
            ("partial_requests", "INTEGER"),
            ("failed_requests", "INTEGER"),
            ("started_utc", "TIMESTAMPTZ"),
            ("finished_utc", "TIMESTAMPTZ"),
            ("notes_json", "TEXT"),
        ],
        conflict_cols=["run_id"],
        update_cols=["provider", "config_hash", "status", "total_requests", "completed_requests"],
        rows=rows,
    )


def upsert_pipeline_run_and_quality(
    engine: Engine,
    *,
    pipeline_run_id: str,
    stage: str,
    config_hash: str,
    input_manifest_hash: str,
    output_hash: str | None,
    status: str,
    input_rows: int,
    output_rows: int,
    rejected_rows: int,
    processing_version: str,
    quality_report: Mapping[str, Any],
    spark_info: Mapping[str, Any],
    started_utc: datetime,
    finished_utc: datetime,
    errors: Sequence[Any] = (),
) -> list[TableLoadResult]:
    """Persist pipeline run metadata and per-rule data quality results idempotently."""
    pr_rows = [
        (
            pipeline_run_id,
            stage,
            config_hash,
            input_manifest_hash,
            output_hash,
            status,
            int(input_rows),
            int(output_rows),
            int(rejected_rows),
            processing_version,
            str(quality_report.get("json_path", "")) or None,
            json.dumps(dict(spark_info), sort_keys=True),
            json.dumps(list(errors), sort_keys=True) if errors else None,
            started_utc.isoformat(),
            finished_utc.isoformat(),
        )
    ]
    r_run = _upsert_via_staging(
        engine,
        table_name="pipeline_runs",
        staging_cols_ddl=[
            ("pipeline_run_id", "VARCHAR(128)"),
            ("stage", "VARCHAR(32)"),
            ("config_hash", "VARCHAR(64)"),
            ("input_manifest_hash", "VARCHAR(64)"),
            ("output_hash", "VARCHAR(64)"),
            ("status", "VARCHAR(32)"),
            ("input_rows", "INTEGER"),
            ("output_rows", "INTEGER"),
            ("rejected_rows", "INTEGER"),
            ("processing_version", "VARCHAR(32)"),
            ("quality_report_path", "TEXT"),
            ("spark_info_json", "TEXT"),
            ("errors_json", "TEXT"),
            ("started_utc", "TIMESTAMPTZ"),
            ("finished_utc", "TIMESTAMPTZ"),
        ],
        conflict_cols=["pipeline_run_id"],
        update_cols=["status", "output_hash", "output_rows", "rejected_rows", "finished_utc"],
        rows=pr_rows,
    )

    now_iso = datetime.now(UTC).isoformat()
    dq_rows: list[tuple[Any, ...]] = []
    for rule in quality_report.get("rule_results", []):
        severity = (
            "warning" if (rule.get("flagged_rows", 0) or rule.get("rejected_rows", 0)) else "info"
        )
        dq_rows.append(
            (
                pipeline_run_id,
                str(rule["rule_id"]),
                str(rule["rule_name"]),
                str(rule.get("layer", "silver")),
                severity,
                int(rule["input_rows"]),
                int(rule["output_rows"]),
                int(rule.get("flagged_rows", 0)),
                int(rule.get("rejected_rows", 0)),
                json.dumps(rule.get("metrics", {}), sort_keys=True),
                config_hash,
                now_iso,
            )
        )

    r_dq = _upsert_via_staging(
        engine,
        table_name="data_quality_results",
        staging_cols_ddl=[
            ("pipeline_run_id", "VARCHAR(128)"),
            ("rule_id", "VARCHAR(32)"),
            ("rule_name", "VARCHAR(64)"),
            ("layer", "VARCHAR(16)"),
            ("severity", "VARCHAR(16)"),
            ("input_rows", "INTEGER"),
            ("output_rows", "INTEGER"),
            ("flagged_rows", "INTEGER"),
            ("rejected_rows", "INTEGER"),
            ("metrics_json", "TEXT"),
            ("config_hash", "VARCHAR(64)"),
            ("recorded_utc", "TIMESTAMPTZ"),
        ],
        conflict_cols=["pipeline_run_id", "rule_id", "layer"],
        update_cols=[
            "input_rows",
            "output_rows",
            "flagged_rows",
            "rejected_rows",
            "metrics_json",
            "config_hash",
        ],
        rows=dq_rows,
    )
    return [r_run, r_dq]


def bulk_upsert_trade_records(engine: Engine, df: pd.DataFrame) -> TableLoadResult:
    """Bulk COPY and idempotently upsert Silver trade_records preserving NULLs."""
    if df.empty:
        return TableLoadResult(table="trade_records", input_rows=0)

    def _round_opt(v: Any, scale: int = 4) -> float | None:
        c = _clean_val(v)
        return None if c is None else round(float(c), scale)

    rows = [
        (
            str(r.observation_id),
            int(r.reporter_code),
            int(r.partner_code),
            str(r.partner_type),
            int(r.partner2_code),
            str(r.customs_code),
            int(r.mot_code),
            str(r.flow),
            int(r.year),
            str(r.period_basis),
            str(r.classification),
            str(r.commodity_code),
            _clean_val(r.commodity_code_harmonized),
            str(r.hs_regime),
            _round_opt(r.trade_value_usd, 4),
            _round_opt(r.net_weight_kg, 4),
            _round_opt(r.quantity, 4),
            _clean_val(r.quantity_unit),
            str(r.value_status),
            bool(r.is_mirror_fallback),
            bool(r.is_reexport_hub),
            bool(r.source_is_aggregate),
            bool(r.source_is_reported),
            int(r.legacy_estimation_flag),
            bool(r.is_qty_estimated),
            bool(r.is_net_wgt_estimated),
            _round_opt(r.mirror_ratio, 6),
            str(r.mirror_status),
            json.dumps(list(r.dq_flags)) if isinstance(r.dq_flags, (list, tuple)) else "[]",
            str(r.source_run_id),
            str(r.source_request_hash),
            str(r.processing_version),
            str(r.pipeline_run_id),
        )
        for r in df.itertuples(index=False)
    ]

    return _upsert_via_staging(
        engine,
        table_name="trade_records",
        staging_cols_ddl=[
            ("observation_id", "VARCHAR(64)"),
            ("reporter_code", "INTEGER"),
            ("partner_code", "INTEGER"),
            ("partner_type", "VARCHAR(32)"),
            ("partner2_code", "INTEGER"),
            ("customs_code", "VARCHAR(16)"),
            ("mot_code", "INTEGER"),
            ("flow", "VARCHAR(16)"),
            ("year", "INTEGER"),
            ("period_basis", "VARCHAR(16)"),
            ("classification", "VARCHAR(8)"),
            ("commodity_code", "VARCHAR(16)"),
            ("commodity_code_harmonized", "VARCHAR(16)"),
            ("hs_regime", "VARCHAR(64)"),
            ("trade_value_usd", "NUMERIC(20,4)"),
            ("net_weight_kg", "NUMERIC(20,4)"),
            ("quantity", "NUMERIC(20,4)"),
            ("quantity_unit", "VARCHAR(32)"),
            ("value_status", "VARCHAR(16)"),
            ("is_mirror_fallback", "BOOLEAN"),
            ("is_reexport_hub", "BOOLEAN"),
            ("source_is_aggregate", "BOOLEAN"),
            ("source_is_reported", "BOOLEAN"),
            ("legacy_estimation_flag", "INTEGER"),
            ("is_qty_estimated", "BOOLEAN"),
            ("is_net_wgt_estimated", "BOOLEAN"),
            ("mirror_ratio", "NUMERIC(16,6)"),
            ("mirror_status", "VARCHAR(64)"),
            ("dq_flags_json", "TEXT"),
            ("source_run_id", "VARCHAR(128)"),
            ("source_request_hash", "VARCHAR(64)"),
            ("processing_version", "VARCHAR(32)"),
            ("pipeline_run_id", "VARCHAR(128)"),
        ],
        conflict_cols=["observation_id"],
        update_cols=[
            "commodity_code_harmonized",
            "hs_regime",
            "trade_value_usd",
            "net_weight_kg",
            "quantity",
            "value_status",
            "mirror_ratio",
            "mirror_status",
            "dq_flags_json",
            "processing_version",
        ],
        rows=rows,
    )


def bulk_upsert_economic_indicators(engine: Engine, df: pd.DataFrame) -> TableLoadResult:
    """Bulk COPY and idempotently upsert World Bank economic indicators preserving NULLs."""
    if df.empty:
        return TableLoadResult(table="economic_indicators", input_rows=0)

    rows = [
        (
            int(r.country_code),
            str(r.indicator_code),
            str(r.indicator_name),
            int(r.year),
            None if _clean_val(r.value) is None else round(float(_clean_val(r.value)), 4),
            str(r.value_status),
            str(r.source_run_id),
            str(r.source_request_hash),
            str(r.processing_version),
            str(r.pipeline_run_id),
        )
        for r in df.itertuples(index=False)
    ]

    return _upsert_via_staging(
        engine,
        table_name="economic_indicators",
        staging_cols_ddl=[
            ("country_code", "INTEGER"),
            ("indicator_code", "VARCHAR(64)"),
            ("indicator_name", "VARCHAR(255)"),
            ("year", "INTEGER"),
            ("value", "NUMERIC(24,4)"),
            ("value_status", "VARCHAR(16)"),
            ("source_run_id", "VARCHAR(128)"),
            ("source_request_hash", "VARCHAR(64)"),
            ("processing_version", "VARCHAR(32)"),
            ("pipeline_run_id", "VARCHAR(128)"),
        ],
        conflict_cols=["country_code", "indicator_code", "year"],
        update_cols=["indicator_name", "value", "value_status", "processing_version"],
        rows=rows,
    )


def build_supplier_metrics_frame(
    *,
    dep_df: pd.DataFrame,
    conc_df: pd.DataFrame,
    trends_df: pd.DataFrame,
    pipeline_run_id: str,
) -> pd.DataFrame:
    """Combine Gold dependency (active + zero_reported/unavailable), concentration, and trends."""
    key_cols = ["importer_code", "commodity_code", "hs_regime", "supplier_code", "year"]
    if not trends_df.empty or not dep_df.empty:
        base = trends_df.copy() if not trends_df.empty else dep_df.copy()
        if "rank_change" not in base.columns:
            base["rank_change"] = None
        if "entry_exit_flag" not in base.columns:
            base["entry_exit_flag"] = (
                base["observation_status"] if "observation_status" in base.columns else "initial"
            )
        if "yoy_growth" not in base.columns:
            base["yoy_growth"] = None
        if "share_change" not in base.columns:
            base["share_change"] = None
        if "volatility" not in base.columns:
            base["volatility"] = None

        if not dep_df.empty and not trends_df.empty:
            dep_cols = [*key_cols, "supplier_type", "net_weight_kg", "is_reexport_hub"]
            if "rank" not in base.columns:
                dep_cols.append("rank")
            if "observation_status" in dep_df.columns:
                dep_cols.append("observation_status")
            dep_extra = dep_df[dep_cols]
            merged = base.merge(dep_extra, on=key_cols, how="left")
        else:
            merged = base
            if "supplier_type" not in merged.columns:
                merged["supplier_type"] = "country"
            if "net_weight_kg" not in merged.columns:
                merged["net_weight_kg"] = None
            if "rank" not in merged.columns:
                merged["rank"] = None
            if "is_reexport_hub" not in merged.columns:
                merged["is_reexport_hub"] = False

        if "observation_status" not in merged.columns:
            merged["observation_status"] = None
        merged["observation_status"] = merged["observation_status"].fillna(
            merged["entry_exit_flag"].map(lambda f: "exit" if str(f) == "exit" else "active")
        )

        # Append any non-active Gold dependency rows (zero_reported / unavailable) not in trends_df
        if not trends_df.empty and not dep_df.empty and "observation_status" in dep_df.columns:
            non_active_dep = dep_df[
                dep_df["observation_status"].isin(["zero_reported", "unavailable"])
            ].copy()
            if not non_active_dep.empty:
                existing_keys = set(
                    zip(
                        merged["importer_code"].astype(int),
                        merged["commodity_code"].astype(str),
                        merged["hs_regime"].astype(str),
                        merged["supplier_code"].astype(int),
                        merged["year"].astype(int),
                        strict=True,
                    )
                )
                extra_rows: list[dict[str, Any]] = []
                for dr in non_active_dep.itertuples(index=False):
                    dk = (
                        int(dr.importer_code),
                        str(dr.commodity_code),
                        str(dr.hs_regime),
                        int(dr.supplier_code),
                        int(dr.year),
                    )
                    if dk in existing_keys:
                        continue
                    extra_rows.append(
                        {
                            "importer_code": dk[0],
                            "commodity_code": dk[1],
                            "hs_regime": dk[2],
                            "supplier_code": dk[3],
                            "supplier_type": str(dr.supplier_type),
                            "year": dk[4],
                            "import_value_usd": _clean_val(dr.import_value_usd),
                            "net_weight_kg": _clean_val(dr.net_weight_kg),
                            "share": None,
                            "rank": None,
                            "yoy_growth": None,
                            "share_change": None,
                            "rank_change": None,
                            "entry_exit_flag": str(dr.observation_status),
                            "observation_status": str(dr.observation_status),
                            "volatility": None,
                            "is_reexport_hub": bool(dr.is_reexport_hub),
                            "processing_version": str(dr.processing_version),
                            "config_hash": str(dr.config_hash),
                        }
                    )
                if extra_rows:
                    merged = pd.concat([merged, pd.DataFrame(extra_rows)], ignore_index=True)

        merged["supplier_type"] = merged["supplier_type"].fillna(
            merged["supplier_code"].map(lambda c: "special" if int(c) == 490 else "country")
        )
        merged["is_reexport_hub"] = (
            merged["is_reexport_hub"]
            .astype("boolean")
            .fillna(
                pd.Series(merged["supplier_code"].isin(DEFAULT_REEXPORT_HUB_CODES), dtype="boolean")
            )
            .astype(bool)
        )

        if not conc_df.empty:
            conc_cols = [
                "importer_code",
                "commodity_code",
                "hs_regime",
                "year",
                "total_import_value_usd",
                "hhi",
                "top1_share",
                "top3_share",
                "supplier_count",
            ]
            if "missing_supplier_count" in conc_df.columns:
                conc_cols.append("missing_supplier_count")
            if "reported_zero_count" in conc_df.columns:
                conc_cols.append("reported_zero_count")
            merged = merged.merge(
                conc_df[conc_cols],
                on=["importer_code", "commodity_code", "hs_regime", "year"],
                how="left",
            )
            if "missing_supplier_count" not in merged.columns:
                merged["missing_supplier_count"] = 0
            if "reported_zero_count" not in merged.columns:
                merged["reported_zero_count"] = 0
            merged["missing_supplier_count"] = (
                merged["missing_supplier_count"].fillna(0).astype(int)
            )
            merged["reported_zero_count"] = merged["reported_zero_count"].fillna(0).astype(int)
        else:
            merged["total_import_value_usd"] = None
            merged["hhi"] = None
            merged["top1_share"] = None
            merged["top3_share"] = None
            merged["supplier_count"] = 0
            merged["missing_supplier_count"] = 0
            merged["reported_zero_count"] = 0
    else:
        merged = pd.DataFrame()

    # Preserve empty-supplier concentration slices (supplier_count == 0 -> supplier_code NULL)
    if not conc_df.empty:
        existing_slices = (
            set(
                zip(
                    merged["importer_code"].astype(int),
                    merged["commodity_code"].astype(str),
                    merged["hs_regime"].astype(str),
                    merged["year"].astype(int),
                    strict=True,
                )
            )
            if not merged.empty
            else set()
        )
        empty_slice_rows: list[dict[str, Any]] = []
        for row in conc_df.itertuples(index=False):
            sk = (
                int(row.importer_code),
                str(row.commodity_code),
                str(row.hs_regime),
                int(row.year),
            )
            if sk in existing_slices:
                continue
            empty_slice_rows.append(
                {
                    "importer_code": sk[0],
                    "commodity_code": sk[1],
                    "hs_regime": sk[2],
                    "supplier_code": None,
                    "supplier_type": None,
                    "year": sk[3],
                    "import_value_usd": None,
                    "net_weight_kg": None,
                    "share": None,
                    "rank": None,
                    "total_import_value_usd": _clean_val(row.total_import_value_usd),
                    "hhi": _clean_val(row.hhi),
                    "top1_share": _clean_val(row.top1_share),
                    "top3_share": _clean_val(row.top3_share),
                    "supplier_count": int(row.supplier_count),
                    "missing_supplier_count": int(getattr(row, "missing_supplier_count", 0)),
                    "reported_zero_count": int(getattr(row, "reported_zero_count", 0)),
                    "yoy_growth": None,
                    "share_change": None,
                    "rank_change": None,
                    "entry_exit_flag": "empty_slice",
                    "observation_status": "empty_slice",
                    "volatility": None,
                    "is_reexport_hub": False,
                    "processing_version": str(row.processing_version),
                    "config_hash": str(row.config_hash),
                }
            )
        if empty_slice_rows:
            empty_df = pd.DataFrame(empty_slice_rows)
            merged = empty_df if merged.empty else pd.concat([merged, empty_df], ignore_index=True)

    if merged.empty:
        return merged

    merged["pipeline_run_id"] = pipeline_run_id
    return merged


def _upsert_supplier_empty_slices(
    engine: Engine,
    staging_cols_ddl: Sequence[tuple[str, str]],
    update_cols: Sequence[str],
    rows: list[tuple[Any, ...]],
) -> tuple[int, int, int]:
    if not rows:
        return 0, 0, 0
    stg_name = "_stg_supplier_metrics_empty"
    col_names = [name for name, _ in staging_cols_ddl]
    cols_ddl = ", ".join(f"{name} {sql_type}" for name, sql_type in staging_cols_ddl)
    cols_csv = ", ".join(col_names)
    update_set = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)
    distinct_pred = " OR ".join(
        f"supplier_metrics.{c} IS DISTINCT FROM EXCLUDED.{c}" for c in update_cols
    )
    upsert_sql = f"""
        INSERT INTO supplier_metrics ({cols_csv})
        SELECT {cols_csv} FROM {stg_name}
        ON CONFLICT (importer_code, commodity_code, hs_regime, year)
        WHERE supplier_code IS NULL DO UPDATE
        SET {update_set}
        WHERE {distinct_pred}
        RETURNING (xmax = 0) AS was_inserted
    """
    with engine.begin() as sa_conn:
        sa_conn.execute(text(f"CREATE TEMP TABLE {stg_name} ({cols_ddl}) ON COMMIT DROP"))
        raw_conn = sa_conn.connection.driver_connection
        with (
            raw_conn.cursor() as cur,  # type: ignore[union-attr]
            cur.copy(f"COPY {stg_name} ({cols_csv}) FROM STDIN") as copy,
        ):
            for row in rows:
                copy.write_row(row)
        res = sa_conn.execute(text(upsert_sql)).fetchall()
    ins = sum(1 for (was_ins,) in res if bool(was_ins))
    upd = sum(1 for (was_ins,) in res if not bool(was_ins))
    skp = _table_count_diff(ins, upd, len(rows))
    return ins, upd, skp


def bulk_upsert_supplier_metrics(engine: Engine, df: pd.DataFrame) -> TableLoadResult:
    """Bulk COPY and idempotently upsert combined Gold supplier_metrics preserving NULLs."""
    if df.empty:
        return TableLoadResult(table="supplier_metrics", input_rows=0)

    def _rnd(v: Any, scale: int) -> float | None:
        c = _clean_val(v)
        return None if c is None else round(float(c), scale)

    staging_cols_ddl = [
        ("importer_code", "INTEGER"),
        ("commodity_code", "VARCHAR(16)"),
        ("hs_regime", "VARCHAR(64)"),
        ("supplier_code", "INTEGER"),
        ("supplier_type", "VARCHAR(32)"),
        ("year", "INTEGER"),
        ("import_value_usd", "NUMERIC(20,4)"),
        ("net_weight_kg", "NUMERIC(20,4)"),
        ("share", "NUMERIC(12,8)"),
        ("rank", "INTEGER"),
        ("total_import_value_usd", "NUMERIC(20,4)"),
        ("hhi", "NUMERIC(12,4)"),
        ("top1_share", "NUMERIC(12,8)"),
        ("top3_share", "NUMERIC(12,8)"),
        ("supplier_count", "INTEGER"),
        ("missing_supplier_count", "INTEGER"),
        ("reported_zero_count", "INTEGER"),
        ("yoy_growth", "NUMERIC(18,8)"),
        ("share_change", "NUMERIC(12,8)"),
        ("rank_change", "INTEGER"),
        ("entry_exit_flag", "VARCHAR(16)"),
        ("observation_status", "VARCHAR(24)"),
        ("volatility", "NUMERIC(18,8)"),
        ("is_reexport_hub", "BOOLEAN"),
        ("processing_version", "VARCHAR(32)"),
        ("config_hash", "VARCHAR(64)"),
        ("pipeline_run_id", "VARCHAR(128)"),
    ]
    update_cols = [
        "import_value_usd",
        "net_weight_kg",
        "share",
        "rank",
        "total_import_value_usd",
        "hhi",
        "top1_share",
        "top3_share",
        "supplier_count",
        "missing_supplier_count",
        "reported_zero_count",
        "yoy_growth",
        "share_change",
        "rank_change",
        "entry_exit_flag",
        "observation_status",
        "volatility",
        "config_hash",
    ]

    non_empty_rows: list[tuple[Any, ...]] = []
    empty_rows: list[tuple[Any, ...]] = []
    for r in df.itertuples(index=False):
        sc = _clean_val(r.supplier_code, as_int=True)
        st = _clean_val(r.supplier_type)
        tup = (
            int(r.importer_code),
            str(r.commodity_code),
            str(r.hs_regime),
            sc,
            str(st) if st is not None else None,
            int(r.year),
            _rnd(r.import_value_usd, 4),
            _rnd(r.net_weight_kg, 4),
            _rnd(r.share, 8),
            _clean_val(r.rank, as_int=True),
            _rnd(r.total_import_value_usd, 4),
            _rnd(r.hhi, 4),
            _rnd(r.top1_share, 8),
            _rnd(r.top3_share, 8),
            int(r.supplier_count) if _clean_val(r.supplier_count) is not None else 0,
            int(getattr(r, "missing_supplier_count", 0) or 0),
            int(getattr(r, "reported_zero_count", 0) or 0),
            _rnd(r.yoy_growth, 8),
            _rnd(r.share_change, 8),
            _clean_val(getattr(r, "rank_change", None), as_int=True),
            str(r.entry_exit_flag),
            str(
                getattr(
                    r,
                    "observation_status",
                    "empty_slice"
                    if sc is None
                    else ("exit" if str(r.entry_exit_flag) == "exit" else "active"),
                )
            ),
            _rnd(r.volatility, 8),
            bool(r.is_reexport_hub),
            str(r.processing_version),
            str(r.config_hash),
            str(r.pipeline_run_id),
        )
        if sc is None:
            empty_rows.append(tup)
        else:
            non_empty_rows.append(tup)

    res_main = _upsert_via_staging(
        engine,
        table_name="supplier_metrics",
        staging_cols_ddl=staging_cols_ddl,
        conflict_cols=["importer_code", "commodity_code", "hs_regime", "supplier_code", "year"],
        update_cols=update_cols,
        rows=non_empty_rows,
    )
    ins_e, upd_e, skp_e = _upsert_supplier_empty_slices(
        engine, staging_cols_ddl, update_cols, empty_rows
    )
    return TableLoadResult(
        table="supplier_metrics",
        input_rows=res_main.input_rows + len(empty_rows),
        inserted=res_main.inserted + ins_e,
        updated=res_main.updated + upd_e,
        skipped=res_main.skipped + skp_e,
        rejected=0,
    )


def bulk_upsert_global_exporter_metrics(
    engine: Engine,
    df: pd.DataFrame,
    *,
    pipeline_run_id: str,
) -> TableLoadResult:
    """Bulk COPY and idempotently upsert Gold exporters into global_exporter_metrics."""
    if df.empty:
        return TableLoadResult(table="global_exporter_metrics", input_rows=0)

    def _rnd(v: Any, scale: int = 4) -> float | None:
        c = _clean_val(v)
        return None if c is None else round(float(c), scale)

    rows = [
        (
            int(r.importer_code),
            str(r.commodity_code),
            str(r.hs_regime),
            int(r.exporter_code),
            str(
                getattr(r, "exporter_type", "special" if int(r.exporter_code) == 490 else "country")
            ),
            int(r.year),
            _rnd(r.world_exports_usd),
            _rnd(r.exports_to_importer_usd),
            _rnd(r.divertible_base_usd),
            _clean_val(getattr(r, "exporter_rank", None), as_int=True),
            _rnd(getattr(r, "world_export_share", None), 8),
            _rnd(getattr(r, "cumulative_world_share", None), 8),
            str(r.availability_status),
            bool(r.is_reexport_hub),
            bool(getattr(r, "is_existing_supplier", False)),
            bool(r.in_top90_pool),
            bool(getattr(r, "in_dynamic_top90", False)),
            str(getattr(r, "supplier_label", "potential_supplier")),
            str(r.processing_version),
            str(r.config_hash),
            pipeline_run_id,
        )
        for r in df.itertuples(index=False)
    ]

    return _upsert_via_staging(
        engine,
        table_name="global_exporter_metrics",
        staging_cols_ddl=[
            ("importer_code", "INTEGER"),
            ("commodity_code", "VARCHAR(16)"),
            ("hs_regime", "VARCHAR(64)"),
            ("exporter_code", "INTEGER"),
            ("exporter_type", "VARCHAR(32)"),
            ("year", "INTEGER"),
            ("world_exports_usd", "NUMERIC(20,4)"),
            ("exports_to_importer_usd", "NUMERIC(20,4)"),
            ("divertible_base_usd", "NUMERIC(20,4)"),
            ("exporter_rank", "INTEGER"),
            ("world_export_share", "NUMERIC(12,8)"),
            ("cumulative_world_share", "NUMERIC(12,8)"),
            ("availability_status", "VARCHAR(64)"),
            ("is_reexport_hub", "BOOLEAN"),
            ("is_existing_supplier", "BOOLEAN"),
            ("in_top90_pool", "BOOLEAN"),
            ("in_dynamic_top90", "BOOLEAN"),
            ("supplier_label", "VARCHAR(32)"),
            ("processing_version", "VARCHAR(32)"),
            ("config_hash", "VARCHAR(64)"),
            ("pipeline_run_id", "VARCHAR(128)"),
        ],
        conflict_cols=["importer_code", "commodity_code", "hs_regime", "exporter_code", "year"],
        update_cols=[
            "exporter_type",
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
            "config_hash",
        ],
        rows=rows,
    )


def bulk_upsert_backtest_inputs(
    engine: Engine,
    df: pd.DataFrame,
    *,
    pipeline_run_id: str,
) -> TableLoadResult:
    """Bulk COPY and idempotently upsert Gold backtesting window inputs into backtest_inputs."""
    if df.empty:
        return TableLoadResult(table="backtest_inputs", input_rows=0)

    def _rnd(v: Any, scale: int) -> float | None:
        c = _clean_val(v)
        return None if c is None else round(float(c), scale)

    rows = [
        (
            str(r.event_name),
            str(r.window_type),
            str(r.window_name),
            int(r.importer_code),
            str(r.commodity_code),
            str(r.hs_regime),
            int(r.supplier_code),
            int(r.year),
            _rnd(r.import_value_usd, 4),
            _rnd(r.share, 8),
            _rnd(r.net_weight_kg, 4),
            _rnd(r.weight_share, 8),
            bool(r.is_reexport_hub),
            str(r.processing_version),
            str(r.config_hash),
            pipeline_run_id,
        )
        for r in df.itertuples(index=False)
    ]

    return _upsert_via_staging(
        engine,
        table_name="backtest_inputs",
        staging_cols_ddl=[
            ("event_name", "VARCHAR(64)"),
            ("window_type", "VARCHAR(16)"),
            ("window_name", "VARCHAR(32)"),
            ("importer_code", "INTEGER"),
            ("commodity_code", "VARCHAR(16)"),
            ("hs_regime", "VARCHAR(64)"),
            ("supplier_code", "INTEGER"),
            ("year", "INTEGER"),
            ("import_value_usd", "NUMERIC(20,4)"),
            ("share", "NUMERIC(12,8)"),
            ("net_weight_kg", "NUMERIC(20,4)"),
            ("weight_share", "NUMERIC(12,8)"),
            ("is_reexport_hub", "BOOLEAN"),
            ("processing_version", "VARCHAR(32)"),
            ("config_hash", "VARCHAR(64)"),
            ("pipeline_run_id", "VARCHAR(128)"),
        ],
        conflict_cols=[
            "event_name",
            "window_type",
            "window_name",
            "importer_code",
            "commodity_code",
            "supplier_code",
            "year",
        ],
        update_cols=[
            "hs_regime",
            "import_value_usd",
            "share",
            "net_weight_kg",
            "weight_share",
            "is_reexport_hub",
            "config_hash",
        ],
        rows=rows,
    )


def reconstruct_simulation_inputs_from_db(engine: Engine) -> pd.DataFrame:
    """Losslessly reconstruct Gold simulation_inputs slices from PostgreSQL Section 8 tables."""
    with engine.connect() as conn:
        countries = {
            int(r[0]): str(r[1])
            for r in conn.execute(text("SELECT country_code, iso3 FROM countries")).all()
        }
        sm_df = pd.read_sql(text("SELECT * FROM supplier_metrics"), conn)
        gem_df = pd.read_sql(text("SELECT * FROM global_exporter_metrics"), conn)

    if sm_df.empty:
        return pd.DataFrame()

    slices: dict[tuple[int, str, str, int], dict[str, Any]] = {}
    sup_groups: dict[tuple[int, str, str, int], list[dict[str, Any]]] = {}
    existing_sets: dict[tuple[int, str, str, int], set[int]] = {}

    for r in sm_df.itertuples(index=False):
        key = (int(r.importer_code), str(r.commodity_code), str(r.hs_regime), int(r.year))
        slices[key] = {
            "importer_code": key[0],
            "importer_iso3": countries[key[0]],
            "commodity_code": key[1],
            "hs_regime": key[2],
            "year": key[3],
            "baseline_total_import_usd": _clean_val(r.total_import_value_usd),
            "active_supplier_count": int(r.supplier_count),
            "processing_version": str(r.processing_version),
            "config_hash": str(r.config_hash),
            "pipeline_run_id": str(r.pipeline_run_id),
        }
        if (
            r.supplier_code is not None
            and not pd.isna(r.supplier_code)
            and r.rank is not None
            and not pd.isna(r.rank)
        ):
            sc = int(r.supplier_code)
            existing_sets.setdefault(key, set()).add(sc)
            sup_groups.setdefault(key, []).append(
                {
                    "supplier_code": sc,
                    "supplier_iso3": countries[sc],
                    "supplier_type": str(r.supplier_type),
                    "import_value_usd": float(r.import_value_usd),
                    "net_weight_kg": None if pd.isna(r.net_weight_kg) else float(r.net_weight_kg),
                    "share": None if pd.isna(r.share) else float(r.share),
                    "rank": int(r.rank),
                    "is_reexport_hub": bool(r.is_reexport_hub),
                }
            )

    cand_groups: dict[tuple[int, str, str, int], list[dict[str, Any]]] = {}
    if not gem_df.empty:
        for r in gem_df.itertuples(index=False):
            key = (int(r.importer_code), str(r.commodity_code), str(r.hs_regime), int(r.year))
            ec = int(r.exporter_code)
            cand_groups.setdefault(key, []).append(
                {
                    "exporter_code": ec,
                    "exporter_iso3": countries[ec],
                    "exporter_type": str(r.exporter_type),
                    "world_exports_usd": None
                    if pd.isna(r.world_exports_usd)
                    else float(r.world_exports_usd),
                    "exports_to_importer_usd": None
                    if pd.isna(r.exports_to_importer_usd)
                    else float(r.exports_to_importer_usd),
                    "divertible_base_usd": None
                    if pd.isna(r.divertible_base_usd)
                    else float(r.divertible_base_usd),
                    "exporter_rank": None if pd.isna(r.exporter_rank) else int(r.exporter_rank),
                    "world_export_share": None
                    if pd.isna(r.world_export_share)
                    else float(r.world_export_share),
                    "cumulative_world_share": None
                    if pd.isna(r.cumulative_world_share)
                    else float(r.cumulative_world_share),
                    "availability_status": str(r.availability_status),
                    "is_reexport_hub": bool(r.is_reexport_hub),
                    "in_top90_pool": bool(r.in_top90_pool),
                    "in_dynamic_top90": bool(getattr(r, "in_dynamic_top90", False)),
                    "is_existing_supplier": ec in existing_sets.get(key, set()),
                    "supplier_label": str(r.supplier_label),
                }
            )

    out_rows: list[dict[str, Any]] = []
    for key in sorted(slices):
        meta = slices[key]
        sups = sorted(sup_groups.get(key, []), key=lambda x: (x["rank"], x["supplier_code"]))
        cands = sorted(cand_groups.get(key, []), key=lambda x: x["exporter_code"])
        out_rows.append(
            {
                **meta,
                "candidate_pool_size": len(cands),
                "baseline_suppliers_json": json.dumps(sups, sort_keys=True, separators=(",", ":")),
                "candidate_pool_json": json.dumps(cands, sort_keys=True, separators=(",", ":")),
            }
        )
    return pd.DataFrame(out_rows)


def get_table_row_counts(engine: Engine, table_names: Sequence[str]) -> dict[str, int]:
    """Return exact row counts for requested tables inside the active schema."""
    counts: dict[str, int] = {}
    with engine.connect() as conn:
        for name in table_names:
            if not name.replace("_", "").isalnum():
                raise DatabaseLoadError(f"Invalid table name: {name!r}")
            val = conn.execute(text(f"SELECT COUNT(*) FROM {name}")).scalar_one()
            counts[name] = int(val)
    return counts
