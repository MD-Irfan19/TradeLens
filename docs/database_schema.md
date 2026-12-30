# TradeLens PostgreSQL Database Schema (Phase 3 / Section 8)

**Database Engine:** PostgreSQL `18.3` (`tradelens`)  
**Migration Tool:** Alembic (`alembic.ini`, `0001_initial_phase3_schema.py`, `0002_phase3_gold_completeness.py`, `0003_phase4_analytics_completeness.py`, `0004_phase4_compl_dyn90.py`)  
**ORM Layer:** SQLAlchemy 2.x ([models.py](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/src/tradelens/database/models.py))  
**Bulk Loader & Query Layer:** Staging `psycopg` `COPY` + idempotent `ON CONFLICT ... DO UPDATE` ([repositories.py](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/src/tradelens/database/repositories.py), [queries.py](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/src/tradelens/database/queries.py), [load_database.py](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/scripts/load_database.py))

---

## 1. Entity-Relationship Overview

```mermaid
erDiagram
    countries ||--o{ trade_records : "reporter / partner"
    commodities ||--o{ trade_records : "commodity_code"
    hs_classifications ||--o{ trade_records : "classification"
    commodities ||--o{ hs_correspondence_mappings : "commodity"
    hs_classifications ||--o{ hs_correspondence_mappings : "source_classification"
    ingestion_runs ||--o{ trade_records : "source_run_id"
    pipeline_runs ||--o{ trade_records : "pipeline_run_id"
    countries ||--o{ economic_indicators : "country_code"
    ingestion_runs ||--o{ economic_indicators : "source_run_id"
    pipeline_runs ||--o{ economic_indicators : "pipeline_run_id"
    countries ||--o{ supplier_metrics : "importer / supplier"
    commodities ||--o{ supplier_metrics : "commodity_code"
    pipeline_runs ||--o{ supplier_metrics : "pipeline_run_id"
    countries ||--o{ global_exporter_metrics : "importer / exporter"
    commodities ||--o{ global_exporter_metrics : "commodity_code"
    pipeline_runs ||--o{ global_exporter_metrics : "pipeline_run_id"
    countries ||--o{ backtest_inputs : "importer / supplier"
    commodities ||--o{ backtest_inputs : "commodity_code"
    pipeline_runs ||--o{ backtest_inputs : "pipeline_run_id"
    pipeline_runs ||--o{ data_quality_results : "pipeline_run_id"
    disruption_scenarios ||--o{ scenario_allocations : "scenario_id"
    disruption_scenarios ||--|| scenario_results : "scenario_id"
    commodities ||--o{ backtest_results : "commodity_code"
```

---

## 2. Table Specifications (16 Application Tables + `alembic_version`)

### Reference Group
1. **`countries`** (`country_code` PK M49 `INTEGER`): `iso3` (`VARCHAR(8)` indexed, non-unique because M49 `473` and `636` both carry UN Comtrade code `A79`), `name`, `entity_type` (`CHECK IN ('country','world_aggregate','region_or_group','special')`), `is_aggregate`, `is_reexport_hub`, `include_in_value_totals`, `CHECK (country_code >= 0)`.
2. **`commodities`** (`commodity_code` PK `VARCHAR(16)`): `level` (`CHECK IN (4, 6)`), `description`, `role`, `hs_regime`.
3. **`hs_classifications`** (`classification` PK `VARCHAR(8)`): `edition_name`, `year_from` (`CHECK >= 1988`), `year_to` (`NULL` for current edition `H6`).
4. **`hs_correspondence_mappings`** (`id` PK, `UNIQUE (commodity_code, source_classification, target_regime)`): FKs to `commodities` and `hs_classifications`, `mapping_type` (`CHECK IN ('1:1','n:1_internal','regime_separated','incompatible')`), `cross_regime_merge_allowed`, `notes`.

### Operations & Provenance Group
5. **`ingestion_runs`** (`run_id` PK `VARCHAR(128)`): `provider`, `config_hash`, `status`, request counts, `started_utc`, `finished_utc`, `notes_json`.
6. **`pipeline_runs`** (`pipeline_run_id` PK `VARCHAR(128)`): `stage`, `config_hash`, `input_manifest_hash`, `output_hash`, `status`, row counts, `processing_version`, `quality_report_path`, `spark_info_json`, `errors_json`, timestamps.
7. **`data_quality_results`** (`id` PK, `UNIQUE (pipeline_run_id, rule_id, layer)`): FK `pipeline_run_id`, rule ID/name, `layer`, `severity`, `input_rows`, `output_rows`, `flagged_rows`, `rejected_rows`, `metrics_json`, `config_hash`, `recorded_utc`.

### Trade & Economic Group
8. **`trade_records`** (`observation_id` PK `VARCHAR(64)`):
   - **Natural Key Unique Constraint:** `(reporter_code, partner_code, partner2_code, flow, year, classification, commodity_code, customs_code, mot_code)`.
   - **Foreign Keys:** `reporter_code -> countries`, `partner_code -> countries`, `classification -> hs_classifications`, `commodity_code -> commodities`, `source_run_id -> ingestion_runs`, `pipeline_run_id -> pipeline_runs`.
   - **Numeric Precision & NULL Safety:** `trade_value_usd`, `net_weight_kg`, `quantity` are nullable `NUMERIC(20,4)` (`CHECK IS NULL OR >= 0`); `mirror_ratio` nullable `NUMERIC(16,6)`; `value_status` (`CHECK IN ('reported','missing','invalid')`).
   - **Indexes:** Single-column indexes on `reporter_code`, `partner_code`, `flow`, `year`, `commodity_code`, `source_run_id`, plus composite indexes `(flow, reporter_code, commodity_code, year)` and `(commodity_code, hs_regime, year)`.
9. **`economic_indicators`** (`id` PK, `UNIQUE (country_code, indicator_code, year)`): FK `country_code -> countries`, `value` nullable `NUMERIC(24,4)`, `value_status`, FKs to `ingestion_runs` and `pipeline_runs`.

### Gold Analytics Group
10. **`supplier_metrics`** (`id` PK, `UNIQUE (importer_code, commodity_code, hs_regime, supplier_code, year)` + partial unique index `uq_sm_empty_slice (importer_code, commodity_code, hs_regime, year) WHERE supplier_code IS NULL`): Combines Gold `dependency` (active + explicit `zero_reported` / `unavailable` bilateral rows via `observation_status`), `concentration` (including zero-supplier `empty_slice` rows where `hhi`/`top1_share`/`top3_share` are `NULL` and `supplier_code` is `NULL`, plus `missing_supplier_count` & `reported_zero_count`), and `trends` (`import_value_usd`, `net_weight_kg`, `share`, `rank`, `total_import_value_usd`, `hhi`, `top1_share`, `top3_share`, `supplier_count`, `yoy_growth`, `share_change`, `rank_change`, `entry_exit_flag`, `volatility`, `is_reexport_hub`, provenance). `CHECK` constraints enforce `share IN [0, 1.0001]`, `hhi IN [0, 10000.0001]`, `missing_supplier_count >= 0`, `reported_zero_count >= 0`, valid `observation_status`, and valid `entry_exit_flag`. Composite index `(importer_code, commodity_code, year)`.
11. **`global_exporter_metrics`** (`id` PK, `UNIQUE (importer_code, commodity_code, hs_regime, exporter_code, year)`): Stores `exporter_type` (`country`/`special`), `world_exports_usd`, `exports_to_importer_usd`, nullable `divertible_base_usd` (`CHECK IS NULL OR >= 0`), `exporter_rank`, `world_export_share`, `cumulative_world_share`, `availability_status`, `is_reexport_hub`, `is_existing_supplier`, `in_top90_pool` (static Phase 1 commodity union), `in_dynamic_top90` (per-year `>= 90%` prefix excluding importer), `supplier_label` (`existing_supplier`/`potential_supplier`/`reexport_hub`/`disrupted`/`excluded`), and provenance. Composite indexes `(importer_code, commodity_code, year)`, `(importer_code, commodity_code, year, supplier_label)`, and `(importer_code, commodity_code, year, in_dynamic_top90)`. Together with `supplier_metrics`, reconstructs `simulation_inputs` losslessly via [`reconstruct_simulation_inputs_from_db()`](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/src/tradelens/database/repositories.py).
12. **`backtest_inputs`** (`id` PK, `UNIQUE (event_name, window_type, window_name, importer_code, commodity_code, supplier_code, year)`): Persists Gold `backtesting` rows directly with explicit `event_name`, `window_type` (`'baseline'`/`'observation'`), `window_name`, `hs_regime`, `import_value_usd`, `share`, `net_weight_kg`, `weight_share`, `is_reexport_hub`, and provenance. Composite index `(event_name, window_type, window_name, commodity_code)`.

### Simulation & Validation Tables (DDL Ready for Phases 5 & 6)
13. **`disruption_scenarios`** (`scenario_id` PK): Simulation scenario inputs with FKs and `CHECK` constraints (`severity IN [0,1]`, `beta IN (0,1]`).
14. **`scenario_allocations`** (`id` PK, `UNIQUE (scenario_id, supplier_code)`): Supplier-level capacity, weight, allocation (`>= 0`), capped, status.
15. **`scenario_results`** (`scenario_id` PK/FK): Aggregate simulation metrics and nullable `baseline_hhi` / `new_hhi` (`CHECK IN [0, 10000.0001]`).
16. **`backtest_results`** (`id` PK): Experiment/event/commodity/config metadata, `evaluation_view` (`V1`/`V2`), `measure` (`value`/`quantity`), `eval_status` (`evaluable`/`not_evaluable`), `not_evaluable_reason`, and nullable metric columns (`l1`, `l1_norm`, `spearman`, `kendall`, `topk_overlap`, `n_suppliers`).

---

## 3. Idempotent Bulk Load Pattern

1. Run `alembic upgrade head` (no destructive drops).
2. Pandera-validate Silver and all six Gold Parquet datasets before starting transactions.
3. Upsert reference tables (`countries`, `commodities`, `hs_classifications`, `hs_correspondence_mappings`) and `ingestion_runs`.
4. Create session-scoped `TEMP TABLE _stg_<table> (...) ON COMMIT DROP`, stream rows cleanly via `psycopg` 3 `COPY FROM STDIN` (Python `None` → SQL `NULL`), and execute `INSERT INTO <table> ... ON CONFLICT (<key>) DO UPDATE SET ... WHERE <cols> IS DISTINCT FROM EXCLUDED.<cols> RETURNING (xmax = 0) AS was_inserted`.
5. Repeated loads of identical data report `inserted=0`, `updated=0` across all reference, trade, economic, and Gold tables with zero duplicate rows.
