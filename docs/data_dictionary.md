# TradeLens Data Dictionary (Phase 3: Bronze, Silver & Gold)

**Processing Version:** `0.3.0`  
**Authoritative References:** [IMPLEMENTATION_PLAN.md §7](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/IMPLEMENTATION_PLAN.md#L483-L610), [PHASE_3_IMPLEMENTATION_PLAN.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/PHASE_3_IMPLEMENTATION_PLAN.md), [hs_mappings.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/hs_mappings.yaml), [reporters.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/reporters.yaml)

---

## 1. Cross-Layer Semantics

- **Bronze Immutability:** Raw UN Comtrade and World Bank JSON payloads and `.meta.json` sidecars under `data/bronze/` are never modified or deleted. Configured annual inputs (`706` archives: `702` Comtrade + `4` World Bank) are extracted into structured Parquet under `data/bronze/parquet/`; `7` Phase 1 smoke/monthly archives remain isolated and recorded in `_manifest.json`.
- **Missing vs. Zero vs. Undefined:**
  - `NULL` (`None` / `NaN` in Parquet, `SQL NULL` in PostgreSQL) denotes a missing or undefined value. Missing values are **never** coerced to `0`.
  - Genuine `0.0` trade observations carry `value_status='reported'`.
  - Invalid (negative, non-finite, malformed) numeric entries carry `value_status='invalid'` with numeric cell preserved as `NULL`.
  - When an importer-commodity-regime-year has `0` active foreign suppliers (`trade_value_usd > 0`) or `total_import_value_usd <= 0`, `share`, `hhi`, `top1_share`, and `top3_share` are **`NULL`**, never `0`.
- **World Aggregates vs. Bilateral Records:** `partner_type='world_aggregate'` (`partner_code=0`, `W00`) is retained in Silver (`6,568` rows) and used strictly for exporter World totals (`world_exports_usd`), never entering bilateral import sums, dependency shares, or HHI.
- **Special Entities & Foreign Supplier Filtering:** Statistical territory `490` / `S19` (`Other Asia, nes`, `partner_type='special'`) is included in trade value totals per [reporters.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/reporters.yaml) (`include_in_value_totals=true`) and excluded from standard country polygon maps. `region_or_group` (`473, 527, 577, 636, 637`), unallocated `899` (`_X`, `Areas, nes`), and domestic `self_partner` (`reporter_code == partner_code`, `47` rows) are retained in Silver with `dq_flags` and excluded from foreign supplier rankings in Gold.

---

## 2. Bronze Parquet Datasets (`data/bronze/parquet/`)

| Path | Partitioning | Columns | Notes |
|---|---|---|---|
| `data/bronze/parquet/comtrade/` | Hive `(flow, year)` (`18` partitions) | `55` typed columns (`reporterCode`, `partnerCode`, `partner2Code`, `customsCode`, `motCode`, `flowCode`, `flow`, `period`, `year`, `refYear`, `classificationCode`, `cmdCode`, `primaryValue`, `cifvalue`, `fobvalue`, `netWgt`, `grossWgt`, `qty`, `altQty`, `qtyUnitCode`, `qtyUnitAbbr`, `isReported`, `isAggregate`, `legacyEstimationFlag`, `isQtyEstimated`, `isNetWgtEstimated`, `source_request_hash`, `source_request_type`, `source_run_id`, `source_ingestion_timestamp`, `source_checksum`, `source_raw_path`) | Exact `31,812` rows from `702` configured Comtrade JSON files |
| `data/bronze/parquet/world_bank/economic_indicators.parquet` | Unpartitioned | `15` columns (`country_iso3`, `country_id`, `country_name`, `indicator_id`, `indicator_name`, `year`, `value`, `unit`, `obs_status`, `decimal`, provenance columns) | `2,556` rows across `4` indicators × `71` sovereigns × `9` years; `37` real JSON `null` values preserved |

---

## 3. Silver Datasets (`data/silver/`)

### 3.1 `trade_records` (`data/silver/trade_records/`, partitioned by `(flow, year)`)

| Column | Type | Nullable | Description |
|---|---|---|---|
| `observation_id` | `string` (SHA-256) | No | Deterministic SHA-256 of `(reporter_code, partner_code, partner2_code, flow, year, classification, commodity_code, customs_code, mot_code)` |
| `reporter_code`, `reporter_iso3` | `int64`, `string` | No | Normalized reporting UN M49 code and ISO3 code |
| `partner_code`, `partner_iso3` | `int64`, `string` | No | Normalized partner M49 code and trimmed ISO3 code (`_X` trimmed) |
| `partner_type` | `string` | No | `country`, `world_aggregate`, `region_or_group`, or `special` |
| `partner2_code`, `customs_code`, `mot_code` | `int64`, `string`, `int64` | No | Retained Comtrade breakdown keys (`0`, `C00`, `0`) |
| `flow`, `year`, `period_basis` | `string`, `int32`, `string` | No | `import`/`export`, calendar year (`2015–2023`), `calendar` |
| `classification`, `commodity_code` | `string`, `string` | No | Original UN Comtrade HS edition (`H2`–`H6`) and code verbatim |
| `commodity_code_harmonized` | `string` | Yes | Set only inside compatible regimes; `NULL` when `UNMAPPED` or cross-regime incompatible (`8542` `H2` / post-2017 legacy) |
| `hs_regime` | `string` | No | `H2_H6_1TO1`, `H2_H6_4DIGIT_HEADING`, `8542_H2_LEGACY`, `8542_PRE2017_H3_H4`, `8542_POST2017_H5_H6`, or `UNMAPPED` |
| `trade_value_usd`, `net_weight_kg`, `quantity` | `float64` | Yes | Primary trade value (USD), net weight (kg), and physical quantity; never zero-filled when missing |
| `quantity_unit` | `string` | Yes | Physical unit (`kg`, `u`, or `NULL` when `qtyUnitCode == -1`) |
| `value_status` | `string` | No | `reported`, `missing`, or `invalid` |
| `is_mirror_fallback`, `is_reexport_hub` | `bool` | No | Mirror replacement flag (`False`) and transparency flag for `HKG`/`NLD`/`SGP` (`True`) |
| `source_is_aggregate`, `source_is_reported` | `bool` | No | Original Comtrade `isAggregate` and `isReported` flags preserved verbatim |
| `legacy_estimation_flag`, `is_qty_estimated`, `is_net_wgt_estimated` | `int32`, `bool`, `bool` | No | Comtrade estimation metadata (`0`=none, `2`=qty, `4`=wgt, `6`=both) |
| `mirror_ratio`, `mirror_status` | `float64`, `string` | Yes/No | `importer_CIF / exporter_FOB` within compatible regime; `matched`, `discrepancy` (`>25%`), `regime_mismatch`, `not_applicable_aggregate`, or `unavailable_*` |
| `dq_flags` | `list<string>` | No | Non-mutually-exclusive quality flags applied across Rules 1–8 |
| `source_run_id`, `source_request_hash`, `processing_version`, `pipeline_run_id` | `string` | No | Full provenance lineage |

### 3.2 `economic_indicators` (`data/silver/economic_indicators/economic_indicators.parquet`)
Keyed uniquely by `(country_code, indicator_code, year)` across M49-mapped sovereigns (`country_code`, `country_iso3`, `indicator_code`, `indicator_name`, `year`, `value`, `value_status`, provenance).

### 3.3 Silver Quality Reports (`data/silver/quality/`)
Persists `quality_report.json`, `quality_report.parquet` (`10` rows: `9` `silver` + `1` `world_bank`), and `QUALITY_SUMMARY.md` covering Rules 1–9 (`schema_validation`, `identifier_normalization`, `partner_classification`, `deduplication`, `missing_and_invalid_values`, `hs_harmonization`, `mirror_comparison` at `0.25` threshold, `reexport_hub_flagging`, `quality_reporting`) plus World Bank indicator completeness (`rule_wb_1`). Tracks field-level `NULL` missingness (`missing_trade_value_rows`, `missing_net_weight_rows`, `missing_quantity_rows`), overlap (`missing_net_weight_and_quantity_overlap_rows`), distinct missing-field rows (`distinct_comtrade_rows_with_any_missing_field`), explicit zero counts (`zero_trade_value_rows`, `zero_net_weight_rows`, `zero_quantity_rows`), and `world_bank_missing_by_indicator` without any ambiguous aggregate `missing_values` field.

---

## 4. Gold Analytical Datasets (`data/gold/`)

| Dataset | Grain / Unique Key | Partitioning | Key Columns & Missing/Null Semantics |
|---|---|---|---|
| `dependency` | `(importer_code, commodity_code, hs_regime, supplier_code, year)` | `year` | `import_value_usd`, `net_weight_kg`, `share`, `rank` (`Int64`, nullable), `observation_status` (`active`/`zero_reported`/`unavailable`), `is_reexport_hub`; active denominator excludes World/self/region/899/zeros/missing; non-active `zero_reported` (`0.0`) & `unavailable` (`NULL`) keep `share=NULL`, `rank=NULL` |
| `concentration` | `(importer_code, commodity_code, hs_regime, year)` | Unpartitioned | `total_import_value_usd`, `hhi`, `top1_share`, `top3_share`, `supplier_count`, `missing_supplier_count`, `reported_zero_count`; `hhi`/shares strictly `NULL` if `supplier_count == 0` |
| `trends` | `(importer_code, commodity_code, hs_regime, supplier_code, year)` | `year` | `rank` (`Int64`), `yoy_growth`, `share_change`, `rank_change` (`Int64`, `prev_rank - curr_rank`, `NULL` when prior year unavailable/entry/exit), `entry_exit_flag` (`initial`/`continuing`/`entry`/`exit`), trailing 3-year `volatility` (`NULL` when `< 2` growth points); `exit` rows preserve `import_value_usd=NULL` |
| `exporters` | `(importer_code, commodity_code, hs_regime, exporter_code, year)` | `year` | `exporter_type` (`country`/`special`), `world_exports_usd`, `exports_to_importer_usd`, `divertible_base_usd = X_World - X_importer`, `exporter_rank` (`Int64`), `world_export_share`, `cumulative_world_share`, `availability_status`, `is_reexport_hub`, `is_existing_supplier`, `in_top90_pool` (static Phase 1 commodity union), `in_dynamic_top90` (per-year `>=90%` prefix excluding importer), `supplier_label` (`existing_supplier`/`potential_supplier`/`reexport_hub`/`disrupted`/`excluded`); importer itself always excluded; missing/incompatible/negative bases remain `NULL` |
| `simulation_inputs` | `(importer_code, commodity_code, hs_regime, year)` | Unpartitioned | `baseline_total_import_usd`, `active_supplier_count`, `candidate_pool_size`, deterministic `baseline_suppliers_json` and `candidate_pool_json` |
| `backtesting` | `(event_name, window_type, window_name, importer_code, commodity_code, supplier_code, year)` | Unpartitioned | `ukraine_sunflower_oil_2022` baseline (`2019_2021_avg`, `2021_only`, asserted `year <= 2021`) & observation (`2022`, `2023`, `2022_2023_avg`) values, shares, weights, `weight_share` |
