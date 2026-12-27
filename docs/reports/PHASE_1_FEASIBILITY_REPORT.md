# TradeLens Phase 1 Completion Audit & Feasibility Report

**Audit Date:** 2026-12-27  
**Audited Against:** [PROJECT_OVERVIEW.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/PROJECT_OVERVIEW.md) and [IMPLEMENTATION_PLAN.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/IMPLEMENTATION_PLAN.md) (Sections 3, 4, 6, 12)  
**Overall Phase 1 Status:** **READY FOR PHASE 1 SIGN-OFF (ALL DELIVERABLES VERIFIED; DATA CONSTRAINTS DOCUMENTED FOR PHASE 2)**

---

## 1. Executive Summary

Phase 1 empirically validated UN Comtrade data availability, HS classification continuity, reporter concentration, exporter-versus-importer mirror behavior, calendar-year alignment, local PySpark Parquet execution, PostgreSQL connectivity, dependency lock reproducibility, and bounded API ingestion mechanics across all six target commodities (`151211`, `151219`, `3102`, `3105`, `2709`, `8542`) for `2015-2023`.

All reproducibility scripts (`check_reconciliation.py`, `phase1_global_export_coverage.py`, `phase1_4_compatibility_checks.py`), `ruff check .`, `ruff format --check src tests scripts`, the 26-test `pytest` suite, YAML config cross-validation, and the PySpark Parquet check passed after final edits with **0 live API calls** consumed (`100%` Bronze archive reuse).

Both blockers identified in the initial audit have been resolved without modifying global system installations or starting Phase 2:
1. **Stage 1.5 Configuration Deliverables Complete:** Created [commodities.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/commodities.yaml) and [hs_mappings.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/hs_mappings.yaml) alongside [reporters.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/reporters.yaml), preserving original HS codes/classifications, the `3102.70 -> 3102.90` internal heading-level caveat, and strict regime separation for `8542`.
2. **Spark Check Reproducible & Formatted:** Updated [check_spark.py](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/scripts/check_spark.py) (portable `PYSPARK_PYTHON`/`PYSPARK_DRIVER_PYTHON` fallback to `sys.executable`, Java >=24 and Windows `HADOOP_HOME`/`winutils.exe` preflight validation, Ruff-formatted) and added the configurable Windows helper [check_spark.ps1](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/scripts/check_spark.ps1), passing cleanly (`2`, `exit=0`) under Temurin **JDK 21 LTS (`21.0.13.1+2-LTS`)** and `HADOOP_HOME=C:\hadoop\hadoop-3.4.2`.

---

## 2. Environment & Dependency Verification (Phase 1.1)

| Component | Expected / Locked | Verified Observation | Status |
|---|---|---|---|
| Python | `>=3.12,<3.13` (`3.12.3`) | `3.12.3` in `.venv` | **PASS** |
| Dependency Lock | Generated from [pyproject.toml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/pyproject.toml) | [requirements.txt](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/requirements.txt) generated via `pip-compile`; fresh temporary venv `pip install -r requirements.txt` and `pip install -e . --no-deps --no-build-isolation` succeeded (`exit=0`) and imported `tradelens`, `pyspark`, `sqlalchemy`, `psycopg`, `httpx`, `pandera` | **PASS** |
| Installed Core Versions | PySpark `>=4.1.2,<4.2`, SQLAlchemy `>=2.0,<3.0`, Psycopg `>=3.2` | `pyspark 4.1.4`, `sqlalchemy 2.1.10`, `psycopg 3.3.11`, `httpx 0.29.0`, `pandera 0.37.1` | **PASS** |
| PostgreSQL + SQLAlchemy | `tradelens_user` on `tradelens` | Live connection via `load_settings().database_url` succeeded (`PostgreSQL 18.3 on x86_64-windows`, `current_user='tradelens_user'`, `current_database='tradelens'`) when local TCP sockets are permitted | **PASS** |
| PySpark Parquet Check | [check_spark.py](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/scripts/check_spark.py) reads back row count `2` | Passed (`2`, `exit=0`) via `powershell -NoProfile -ExecutionPolicy Bypass -File scripts\check_spark.ps1` using Temurin **JDK 21 LTS (`C:\Program Files\Eclipse Adoptium\jdk-21.0.13.10002-hotspot`)**, `HADOOP_HOME=C:\hadoop\hadoop-3.4.2` (`bin\winutils.exe`), `PYSPARK_PYTHON=.venv\Scripts\python.exe`, `PYSPARK_DRIVER_PYTHON=.venv\Scripts\python.exe`, and `SPARK_LOCAL_IP=127.0.0.1`. Preflight rejects global `jdk-25.0.5.1` (`getSubject` removed in Java 24+) cleanly without modifying system Java installs. | **PASS** |
| Secrets & `.gitignore` | `.env` git-ignored, placeholders in [.env.example](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/.env.example) | 8 required vars in `.env.example`; [.gitignore](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/.gitignore) excludes `.env`, `.venv/`, `data/*` (except `data/snapshots/`), `logs/` | **PASS** |

---

## 3. Reproducibility & Automated Checks Summary

All checks below ran after final file edits on **2026-12-27** without modifying `.venv` or Bronze archives:

| Check | Command | Result | Notes |
|---|---|---|---|
| Spark Acceptance Check | `powershell -NoProfile -ExecutionPolicy Bypass -File scripts\check_spark.ps1` | **PASS (`exit=0`)** | Printed `2`; resolved `JAVA_HOME='C:\Program Files\Eclipse Adoptium\jdk-21.0.13.10002-hotspot'`, `HADOOP_HOME='C:\hadoop\hadoop-3.4.2'`, `PYSPARK_PYTHON='...\python.exe'` |
| YAML Config Validation | Parsed [commodities.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/commodities.yaml) & [hs_mappings.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/hs_mappings.yaml) against [reporters.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/reporters.yaml) & [check_reconciliation.py](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/scripts/check_reconciliation.py) | **PASS (`exit=0`)** | Verified all `6` commodity codes, exporter counts, selection windows, `3102.70->3102.90` caveat, and `8542` `2015-2023` regimes/statuses |
| Reconciliation Audit | `.venv\Scripts\python.exe scripts\check_reconciliation.py` | **PASS (`exit=0`)** | Verified all `6,244` CSV rows, compatibility regimes/statuses, and `54` summary rows |
| Phase 1.3 Coverage | `.venv\Scripts\python.exe scripts\phase1_global_export_coverage.py` | **PASS (`exit=0`)** | `Total datasets=54`, `reused=54`, `live_api_calls=0` |
| Phase 1.4 Compatibility | `.venv\Scripts\python.exe scripts\phase1_4_compatibility_checks.py` | **PASS (`exit=0`)** | Reused `54` Stage 1 + `54` Stage 2 + `2` monthly archives (`live_api_calls=0`), regenerated [PHASE_1_4_COMPATIBILITY_REPORT.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/PHASE_1_4_COMPATIBILITY_REPORT.md) |
| Ruff Lint | `.venv\Scripts\ruff.exe check .` | **PASS (`exit=0`)** | `All checks passed!` |
| Ruff Format Check | `.venv\Scripts\ruff.exe format --check src tests scripts` | **PASS (`exit=0`)** | `15 files already formatted` |
| Unit Test Suite | `.venv\Scripts\python.exe -m pytest -v` | **PASS (`exit=0`)** | `26 passed in 5.93s` (`test_settings.py` + `test_comtrade_client.py` with `respx` mocks) |
| PostgreSQL Connection | SQLAlchemy `SELECT version(), current_user, current_database()` | **PASS (`exit=0`)** | Executed outside restricted socket sandbox (`PostgreSQL 18.3`, `tradelens_user`, `tradelens`) |
| Fresh Venv Lock Install | Temp venv `pip install -r requirements.txt` + `pip install -e . --no-deps --no-build-isolation` | **PASS (`exit=0`)** | Verified clean install + imports (`tradelens`, `pyspark`, `sqlalchemy`, `psycopg`, `httpx`, `pandera`) before deleting temp venv |

---

## 4. Phase 1.1–1.4 Technical Findings Consolidation

### 4.1 Comtrade Client, Bronze Archives & API Limits (Phase 1.2)
- **Implementation:** [settings.py](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/src/tradelens/common/settings.py), [logging.py](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/src/tradelens/common/logging.py), [exceptions.py](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/src/tradelens/common/exceptions.py), [archive.py](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/src/tradelens/ingestion/archive.py), and [comtrade_client.py](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/src/tradelens/ingestion/comtrade_client.py).
- **Verified Controls:** Subscription key is wrapped in `SecretStr` (`require_comtrade_api_key()` verified `32`-char key loaded from `.env`), redacted from logs/exceptions/metadata; rate limiter enforces `>= 1.0s` between requests; `DailyCallTracker` (`data/cache/comtrade_daily_calls.json`) enforces `450`/day safety ceiling (vs `500`/day free-tier cap) with UTC midnight rollover, boolean/corruption guards, and accurate failure counting.
- **Bronze Inventory:** `330` annual files in `data/bronze/comtrade/` (`exports` and `imports`) and `4` monthly files in `data/bronze/comtrade_monthly/` stored atomically with `.json` raw payloads and `.meta.json` request provenance.

### 4.2 Data Availability, Reporter Coverage & Configuration (Phase 1.3 / 1.5)
- Consolidated in [GLOBAL_EXPORT_COVERAGE_2015_2023.csv](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/GLOBAL_EXPORT_COVERAGE_2015_2023.csv) (`6,244` rows across `54` commodity-year datasets), [GLOBAL_EXPORT_COVERAGE_SUMMARY.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/GLOBAL_EXPORT_COVERAGE_SUMMARY.md), [commodities.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/commodities.yaml), and [reporters.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/reporters.yaml).
- **Oil Commodity Coverage (`151211`, `151219`):** Full `2015-2023` global exporter coverage confirmed for both 6-digit codes; fallback to 4-digit `1512` is not activated.
- **Selected Reporter Pool:** `71` unique selected exporters (`72` total entries including importer `IND 699`), constructed from the minimum exporter sets reaching `>= 90%` cumulative export share per commodity-year.
- **Special Entities Marked Explicitly:** `490` / `S19` (`Other Asia, nes`) is preserved with `entity_type: statistical_territory` (not treated as a conventional sovereign country map feature or discarded); `HKG`, `SGP`, and `NLD` carry `is_reexport_hub: true`.
- **Reporting Flags Documented:** `isReported`, `isAggregate`, and `legacyEstimationFlag` are retained verbatim; `isReported=false` or `isAggregate=true` are never treated as automatic exclusions or zero values.

### 4.3 HS Classification Compatibility Decisions
- Consolidated in [HS_CLASSIFICATION_COMPATIBILITY.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/HS_CLASSIFICATION_COMPATIBILITY.md) and encoded in [hs_mappings.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/hs_mappings.yaml).
- **HS `151211`, `151219`, `2709`:** Unchanged 6-digit / 4-digit product scope across `H2-H6` (`2015-2023`).
- **HS `3102` and `3105`:** 4-digit heading continuity preserved across `H2-H6` (`2015-2023`); legacy `H2` reporters in `2015-2018` are compatible at the 4-digit heading level, preserving the internal `3102.70 -> 3102.90` subheading merge caveat (`n:1` internal consolidation in HS 2007).
- **HS `8542`:** **Structural scope break at HS 2017 (`H5`)** introducing multi-component integrated circuits (`MCOs`). In `2017`, `53` of `151` reporters (`16.7114%` of observed export value) remained on `H2/H3/H4`. Three incompatible regimes (`8542_H2_LEGACY`, `8542_PRE2017_H3_H4`, `8542_POST2017_H5_H6`) are kept strictly separate without synthetic mappings, and [reporters.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/reporters.yaml) anchors `8542` candidate exporter selection to `2019-2023` (`H5/H6`, `10` exporters).

### 4.4 Bilateral Mirror Reconciliation, Calendar Basis & Missing Data (Phase 1.4)
- Consolidated in [PHASE_1_4_COMPATIBILITY_REPORT.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/PHASE_1_4_COMPATIBILITY_REPORT.md).
- **Calendar-Year Verification (India `151211`, `2023`):** Monthly Jan–Dec `2023` sum (`$3,384,761,832.59`, `12/12` months) matches India's annual `2023` Comtrade value (`$3,380,287,930.94`) within `0.132353%`, whereas Apr `2023`–Mar `2024` (`$3,179,898,138.50`) diverges by `5.93%`. India's UN Comtrade annual data is confirmed on a **Calendar Year (Jan–Dec)** basis.
- **Exporter-Side Missingness & Non-Zero Treatment:** Missing exporter reports (never imputed as zero) include `RUS` (`2022-2023` across commodities), `BLR` / `DZA` / `LBY` in recent years, and non-reporting Middle East `2709` exporters (`SAU`, `IRQ`, `KWT`, `OMN` appearing `0/9` years on exporter side while captured `9/9` years in India's imports).
- **Regime Mismatches & Anomalies Preserved:** `5` cross-regime bilateral `8542` pairs (`PHL` `2015-2018`, `SGP` `2017`) are flagged rather than merged; CIF/FOB and origin-vs-consignment spreads for hubs (`HKG`, `SGP`, `NLD`) are preserved; India self-partner (`partnerCode=699`) rows appearing in `2023` imports (`151219`, `3102`, `3105`, `8542`) are flagged for Silver cleanup.

### 4.5 API Limits, Pagination Behavior & Phase 2 Call Budget
- **Actual Phase 1 Call Tracker State:** `177/450` daily calls recorded on `2026-12-27` (`0` live calls spent during verification).
- **Verified Pagination Constraint:** Live verification proved `/data/v1/get/C/A/HS` omits `offset`/`maxRecords`/`totalRecords` envelope metadata and ignores `offset`. All Phase 1 annual queries stayed safely below the `500`-record single-page ceiling (`0` truncated responses, `0` count mismatches, `0` duplicate keys).
- **Feasible Phase 2 Ingestion Plan & Call Budget:**  
  For baseline annual ingestion covering `6` target importers (`IND`, `CHN`, `USA`, `DEU`, `JPN`, `BRA`) × `6` commodities × `9` years (`2015-2023`) using one-query-per-commodity-year partitioning (`max_records=500`, `max_pages=1`, verified `< 500` records per slice):
  - Global exporter totals (`W_j`, `partnerCode=0`, `flowCode=X`): `6 × 9 = 54` calls (archived in Bronze from Phase 1.3).
  - Target importer-side partner breakdowns (`M_i`, `reporterCode=<imp>`, `flowCode=M`): `6 × 6 × 9 = 324` calls (`54` for `IND` archived; `270` new calls for `CHN`, `USA`, `DEU`, `JPN`, `BRA`).
  - Exporter-to-importer bilateral flows (`X_{j,i}`, `partnerCode=<imp>`, `flowCode=X`): `6 × 6 × 9 = 324` calls (`54` to `IND` archived; `270` new calls for the other `5` importers).
  - **Total Full Matrix:** `702` annual calls (`540` net new calls after reusing `162` Phase 1 annual Bronze archives), feasible across **2 UTC days** at `<=450` calls/day (`1` req/s).

---

## 5. Explicit Limitations Carried Into Phase 2

1. **Windows Java / Hadoop Runtime Requirement for PySpark:** System global `JAVA_HOME` remains on `jdk-25.0.5.1` (unmodified per project constraints), which fails Hadoop `UserGroupInformation` in `pyspark 4.1.4` (`UnsupportedOperationException: getSubject is not supported`). Phase 2 Spark execution on this machine must use [check_spark.ps1](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/scripts/check_spark.ps1) or process-scoped **JDK 21 LTS (`jdk-21.0.13.10002-hotspot`)** plus `HADOOP_HOME=C:\hadoop\hadoop-3.4.2` (`bin\winutils.exe`).
2. **Single-Page Query Partitioning Mandatory:** Every Phase 2 `/C/A/HS` call must slice below `500` records and treat `count >= 500` as an error requiring finer partitioning.
3. **HS `8542` Multi-Regime Guardrails:** Analytics and shock simulations on `8542` must never pool `8542_H2_LEGACY`, `8542_PRE2017_H3_H4`, and `8542_POST2017_H5_H6`; post-2019 (`H5/H6`) is the uniform baseline.
4. **Unavailable Bilateral Exporter Flows (`RUS`, `SAU`, `IRQ`, `KWT`, `OMN`, etc.):** Missing exporter-side divertible export totals (`W_j^(-i)`) in `2022-2023` or chronic non-reporters must remain `NULL`/flagged `unavailable` and must never be coerced to zero.
5. **Re-Export Hubs & Self-Partner Records:** `HKG`, `SGP`, `NLD` retain origin-vs-consignment bias (`is_reexport_hub=true`), `490/S19` remains a statistical territory (`entity_type=statistical_territory`), and `IND->IND` (`699->699`) rows must be flagged/isolated in Silver.

---

## 6. Phase 1 Completion Gate Audit ([IMPLEMENTATION_PLAN.md §12](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/IMPLEMENTATION_PLAN.md#L1026-L1046))

### 6.1 Original Gate Table

| Requirement | Expected | Audit Status | Observed Evidence & Conditions |
|---|---|---|---|
| Comtrade connectivity and key | Working | **PASS** | `32`-char `COMTRADE_API_KEY` loaded safely via `load_settings()`; `SecretStr` redaction & retry/rate-limit logic verified in 26 tests; `177` prior API calls tracked in Bronze/cache (`0` spent during audit). |
| Sample raw data | Saved locally | **PASS** | `330` annual Bronze files (`data/bronze/comtrade/{exports,imports}`) + `4` monthly Bronze files (`data/bronze/comtrade_monthly/`) with `.meta.json` provenance. |
| Required fields and breakdown filters | Verified and documented | **PASS** | `partnerCode`, `partner2Code=0`, `customsCode=C00`, `motCode=0`, `classificationCode`, `primaryValue`, `isReported`, `isAggregate`, `legacyEstimationFlag` verified and encoded in [hs_mappings.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/hs_mappings.yaml). |
| 90% reporter coverage | Calculated per commodity | **CONDITIONAL PASS** | Calculated & verified across all `54` commodity-years (`check_reconciliation.py` passed `6,244` CSV rows) and codified in [reporters.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/reporters.yaml); conditioned empirically on `8542` anchoring to compatible `2019-2023` `H5/H6` and `3102` retaining its internal `3102.70->3102.90` caveat. |
| Oil HS coverage 2015 to 2023 | Verified (or fallback decided) | **PASS** | `151211` and `151219` both verified `2015-2023`; fallback `1512` explicitly recorded as inactive (`activated: false`) in [commodities.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/commodities.yaml). |
| Exporter vs importer reconciliation | Demonstrated | **CONDITIONAL PASS** | `54` exporter-side + `54` importer-side queries reconciled with Calendar Year verified (`0.132353%` diff); conditioned on documented `RUS`/`BLR`/ME exporter missingness, `5` `8542` regime mismatches, hub CIF/FOB spreads, and `IND` self-partner rows. |
| Total call budget vs API limits | Documented, and a feasible ingestion plan exists | **CONDITIONAL PASS** | `1` req/s and `450`/day ceiling enforced; Phase 2 full matrix (`702` total / `540` net new calls) feasible in 2 UTC days **conditioned on** never relying on `/C/A/HS` `offset` pagination and keeping every slice `< 500` rows. |
| PySpark hello-world | Passing | **PASS** | Passed (`2`, `exit=0`) cleanly via [check_spark.ps1](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/scripts/check_spark.ps1) using Temurin JDK 21 LTS (`jdk-21.0.13.10002-hotspot`), `HADOOP_HOME=C:\hadoop\hadoop-3.4.2`, and `PYSPARK_PYTHON` defaulting cleanly to the active interpreter in [check_spark.py](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/scripts/check_spark.py). |
| PostgreSQL connection | Passing | **PASS** | SQLAlchemy `2.1.10` + `psycopg 3.3.11` connected cleanly to `PostgreSQL 18.3` as `tradelens_user` on `tradelens` (`exit=0`). |
| Dependency lock file | Generated from `pyproject.toml`; installing from it works in a fresh virtual environment | **PASS** | [requirements.txt](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/requirements.txt) compiled from [pyproject.toml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/pyproject.toml); installed cleanly into fresh temporary venv (`exit=0`) and verified core imports. |

### 6.2 Stage 1.5 Deliverables & Code Hygiene

| Deliverable / Check | Expected | Audit Status | Notes |
|---|---|---|---|
| [reporters.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/reporters.yaml) | Generated with `>=90%` pools & caveats | **PASS** | `71` unique selected exporters (`72` total with `IND 699`) |
| [commodities.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/commodities.yaml) | Commodity registry (§12 Deliverable) | **PASS** | All `6` commodities, windows, regimes, fallback `1512` (`activated: false`), optional `1511` |
| [hs_mappings.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/hs_mappings.yaml) | HS compatibility/regime rules (§12 Deliverable) | **PASS** | `H2_H6_1TO1`, `H2_H6_4DIGIT_HEADING` (`3102.70->3102.90`), separate `8542` regimes, official sources, flag semantics |
| [PHASE_1_FEASIBILITY_REPORT.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/PHASE_1_FEASIBILITY_REPORT.md) | Consolidated Phase 1 report | **PASS** | Consolidated final results and gate evaluation |
| Ruff Lint & Format | `ruff check .` & `ruff format --check src tests scripts` | **PASS** | `All checks passed!`, `15 files already formatted` |
| Pytest Unit Suite | `pytest -v` | **PASS** | `26 passed in 5.93s` |

*(Deferred by Phase schedule per [IMPLEMENTATION_PLAN.md §5.2–§6](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/IMPLEMENTATION_PLAN.md): `config/settings.yaml`, `config/ingestion.yaml`, `config/simulation.yaml`, `config/backtesting.yaml`, and full Phase 2 ingestion runner remain out of Phase 1 scope until Phase 2+ approval.)*
