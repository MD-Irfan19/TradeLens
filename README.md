# TradeLens

Global trade dependency analytics, capacity-constrained disruption simulation, and historical backtesting platform.

## Project Documentation

- [PROJECT_OVERVIEW.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/PROJECT_OVERVIEW.md)
- [IMPLEMENTATION_PLAN.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/IMPLEMENTATION_PLAN.md)
- [PHASE_1_FEASIBILITY_REPORT.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/PHASE_1_FEASIBILITY_REPORT.md)
- [PHASE_2_INGESTION_REPORT.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/PHASE_2_INGESTION_REPORT.md)
- [PHASE_3_VERIFICATION_REPORT.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/PHASE_3_VERIFICATION_REPORT.md)
- [PHASE_4_VERIFICATION_REPORT.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/PHASE_4_VERIFICATION_REPORT.md)
- [data_dictionary.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/data_dictionary.md)
- [database_schema.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/database_schema.md)

## Environment Setup

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install --upgrade pip
pip install -r requirements.txt
pip install -e . --no-deps
copy .env.example .env
```

Edit `.env` to set `COMTRADE_API_KEY` and `DATABASE_URL`. Never commit `.env`.

### PySpark Check (Windows)

On Windows with global Java 25 installed, run PySpark checks with JDK 21 LTS and `HADOOP_HOME` (`bin\winutils.exe`) via the helper:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\check_spark.ps1
```

## Phase 2 Ingestion Usage

Authoritative ingestion settings live in [ingestion.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/ingestion.yaml) and reuse [reporters.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/reporters.yaml), [commodities.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/commodities.yaml), and [hs_mappings.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/hs_mappings.yaml).

### 1. Inspect the Request Plan (Dry-Run)

Validates configuration and checks existing Bronze archives and checkpoints without sending HTTP requests or modifying state:

```powershell
.\.venv\Scripts\python.exe scripts\run_ingestion.py --dry-run
.\.venv\Scripts\python.exe scripts\run_ingestion.py --dry-run --json
```

### 2. Run Scoped or Full Ingestion

Execute pending or partial requests safely (resumes from persistent checkpoints, respects the `450`/UTC-day Comtrade ceiling and `1` req/s rate limit):

```powershell
# Single importer / commodity / year scope
.\.venv\Scripts\python.exe scripts\run_ingestion.py --source comtrade --importers IND --commodities 151211 --years 2023

# Bounded execution batch (e.g., cap calls in one invocation)
.\.venv\Scripts\python.exe scripts\run_ingestion.py --max-calls 200

# Retry previously failed requests explicitly
.\.venv\Scripts\python.exe scripts\run_ingestion.py --retry-failed
```

## Phase 3 Pipeline & PostgreSQL Usage

Phase 3 processes the immutable Bronze archives into structured Parquet (`data/bronze/parquet/`, `data/silver/`, `data/gold/`) and loads PostgreSQL idempotently without external API calls. On Windows with global Java 25, set process-scoped `JAVA_HOME` (JDK 21 LTS), `HADOOP_HOME`, and `SPARK_LOCAL_IP=127.0.0.1` for Spark stages.

```powershell
# Dry-run validation (config, Bronze archives, and existing Parquet schemas)
.\.venv\Scripts\python.exe scripts\run_pipeline.py --dry-run --json

# Run full Bronze -> Silver (Rules 1-9) -> Gold (6 datasets) pipeline in local PySpark mode
$env:JAVA_HOME = 'C:\Program Files\Eclipse Adoptium\jdk-21.0.13.10002-hotspot'
$env:HADOOP_HOME = 'C:\hadoop\hadoop-3.4.2'
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:PATH = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:PATH"
.\.venv\Scripts\python.exe scripts\run_pipeline.py --stage full --json

# Run individual stage or quality report regeneration only
.\.venv\Scripts\python.exe scripts\run_pipeline.py --stage quality

# Apply Alembic migrations and bulk-load Silver/Gold datasets idempotently into PostgreSQL
.\.venv\Scripts\python.exe scripts\load_database.py --json
```

## Verification & Quality Checks

```powershell
.\.venv\Scripts\mypy.exe src/tradelens/analytics
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\ruff.exe format --check src tests scripts
.\.venv\Scripts\python.exe -m pytest -v
.\.venv\Scripts\python.exe -m pytest -m spark -v
.\.venv\Scripts\python.exe scripts\check_reconciliation.py
.\.venv\Scripts\python.exe scripts\phase1_global_export_coverage.py
.\.venv\Scripts\python.exe scripts\phase1_4_compatibility_checks.py
```
