# TradeLens

Global trade dependency analytics, capacity-constrained disruption simulation, and historical backtesting platform.

## Project Documentation

- [PROJECT_OVERVIEW.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/PROJECT_OVERVIEW.md)
- [IMPLEMENTATION_PLAN.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/IMPLEMENTATION_PLAN.md)
- [PHASE_1_FEASIBILITY_REPORT.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/PHASE_1_FEASIBILITY_REPORT.md)
- [PHASE_2_INGESTION_REPORT.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/PHASE_2_INGESTION_REPORT.md)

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

## Verification & Quality Checks

```powershell
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\ruff.exe format --check src tests scripts
.\.venv\Scripts\python.exe -m pytest -v
.\.venv\Scripts\python.exe scripts\check_reconciliation.py
.\.venv\Scripts\python.exe scripts\phase1_global_export_coverage.py
.\.venv\Scripts\python.exe scripts\phase1_4_compatibility_checks.py
```
