# TradeLens: Technology Stack and Implementation Plan

**Global Trade Dependency Analytics and Supply Disruption Simulation Platform**

Course: Advanced Data Engineering
Document version: 1.2
Based on: TradeLens Project Overview v1.1 (scope frozen)
Purpose: the single engineering reference for building TradeLens from an empty repository to a tested, demonstrable system.

**Revision history**

- **v1.2:** (1) Supplier shares and HHI are undefined (`NULL`), not zero, when the active supplier set is empty or total imports are zero; HHI bounds apply only when at least one active supplier exists (Sections 7.6, 8.2, 9.1, 9.6, 10.4, Phase 4, checklist). (2) Git workflow simplified to a single `main` branch with a commit at each phase completion; all feature and phase branches removed (Sections 1.1, 14 and every phase footer).
- **v1.1:** (1) Backtest comparisons that cannot be computed (zero reallocation, no observed replacement, zero post-disruption total, insufficient support) now return `not_evaluable` with a reason and are never scored as zero (Sections 8.1, 9.5, 9.8, 10.1, 11.3, Phase 6, risks, checklist). (2) `pyproject.toml` is the sole authoritative dependency source, and `requirements.txt` is a generated lock file with a defined update workflow (Sections 1.1, 3, 4.2, 4.6, 5, Phase 1, 13, 14, 17).
- **v1.0:** Initial plan.

---

## Table of Contents

1. Purpose, status and decisions of record
2. System architecture
3. Technology stack
4. Development environment and runbook
5. Repository structure
6. Configuration
7. Data architecture
8. Database design
9. Analytical and simulation specification
10. API specification
11. Frontend specification
12. Implementation plan (Phases 1 to 8)
13. Testing strategy
14. Git and GitHub workflow
15. Risk register
16. Completion checklist
17. Appendix

---

## 1. Purpose, status and decisions of record

This document translates the frozen v1.1 scope into an actionable engineering plan. It does not change the project's purpose, commodities, model or validation design. It fixes the technology choices, the structure of the code, the data and database layouts, the algorithms, the API contract, and the order of work.

### 1.1 Decisions of record

These decisions override or refine anything written earlier.

| Topic | Decision |
|---|---|
| Completion target | The whole project is completed regardless of how many days it takes. Effort sizes in this document are indicative guidance, never deadlines. Progress is controlled by phase gates (acceptance criteria), not dates. |
| Frontend and backend | Run separately, in separate terminals. There is no single start command. The API serves JSON only and the frontend is served by its own static server. CORS is configured explicitly. |
| Connectivity | The application assumes internet access. Plotly.js and MapLibre GL JS load from a CDN and map data may use online tiles. There is no offline mode. The application still never calls Comtrade during use: all analytical data is precomputed. |
| Mapping | MapLibre GL JS is retained. |
| Docker, orchestration | Not used. Prefect or Airflow are introduced only if scheduling genuinely becomes necessary. |
| PySpark | Retained as an architecture and learning choice, run in local mode. Documentation must not claim the current data volume requires distributed processing. |
| Database timing | The PostgreSQL schema and loading are built in Phase 3, not Phase 7, so that analytics and simulation read from a real database. |
| Repository growth | Folders and modules are created when their phase starts, not scaffolded up front. |
| Early vertical slice | After the simulation phase, a minimal `/simulate` endpoint and one bare HTML page are built to test the API contract early (Phase 5B). |
| Environment risk | PySpark (Java, Python version pairing, Windows quirks) is verified with a hello-world job in Phase 1. |
| Test tooling | Hypothesis for property-based tests and Playwright for frontend smoke tests are added to the stack. |
| Specification gaps | Closed in Section 9: the zero-weight fallback, the exact support of the backtest metrics, and which baselines apply to which evaluation view. |
| Undefined comparisons | A backtest comparison with no valid predicted or observed vector is `not_evaluable` (with a reason), never zero. It is excluded from aggregates and reported with the count of evaluable cells (Section 9.8). |
| Git workflow | A single `main` branch. No feature, phase or release branches. A commit marks the completion of each phase, made only after that phase's gate passes (Section 14). |
| Dependency management | `pyproject.toml` is the single authoritative source of dependencies. `requirements.txt` is a pinned lock file generated from it with pip-tools and never edited by hand (Section 4.6). |

### 1.2 Carried over from Project Overview v1.1

- Importer focus on India; commodities HS 151211 and 151219 (sunflower or safflower oil), 3102, 3105, 2709 and 8542 (optional 1511).
- Years 2015 to 2023; 4-digit HS by default, 6-digit where needed.
- Reporter rule: India, selected importers, plus exporters needed to reach at least 90% of observed global exports per commodity.
- "Potentially divertible export value" replaces "capacity" in all explanations. It is a scenario proxy, not spare production.
- Backtest on Ukraine, India, HS 151211 and 151219: Experiment A (scenario replay) and Experiment B (out-of-sample), with three naive baselines and no post-event leakage.
- Three beta values (5%, 10%, 25%) and three weighting strategies.

### 1.3 Engineering principles

1. Data correctness before processing speed.
2. Reproducibility everywhere: every dataset and simulation is traceable to its inputs and configuration.
3. Separation of responsibilities: ingestion, quality, pipeline, analytics, simulation, API and frontend are independent.
4. Test before integration: each phase passes its own tests and acceptance criteria.
5. No unnecessary scope expansion.

---

## 2. System architecture

```
External sources:   UN Comtrade API        World Bank API
                           |                     |
                  Python ingestion (httpx, cache, retry, checkpoints)
                                   |
 BRONZE   raw JSON + request metadata + raw Parquet + ingestion logs
                                   |
                     validation / cleaning (Pandas, PySpark)
                                   |
 SILVER   deduplicated, validated, harmonized HS, flagged, DQ results
                                   |
                     aggregation / metrics (PySpark)
                                   |
 GOLD     dependency, concentration, trends, exporter rankings,
          simulation inputs, backtest datasets        (Parquet)
                                   |
                    PostgreSQL  (structured, query-ready)
                                   |
 Python analytical engine: analytics, supplier discovery, simulation, backtesting
                                   |
 FastAPI  (terminal 1, port 8000)     --- JSON over HTTP --->
                                                              |
 Static frontend server (terminal 2, port 5500)  <-- browser: HTML, CSS, JavaScript
```

**Fundamental flow:** external APIs, then data engineering, then analytical models, then API, then frontend. The frontend never reads PostgreSQL or external trade APIs directly.

### 2.1 Module dependency rules

| Rule | Reason |
|---|---|
| `simulation/` is pure computation: functions over plain data structures (dataclasses, NumPy arrays, DataFrames). It imports no FastAPI, no SQLAlchemy, no HTTP client. | Independent testing and determinism |
| `api/services/` is the only place that loads data from the database and calls `simulation/` and `analytics/`. | Keeps the API thin |
| `backtesting/` may call `simulation/` and `analytics/` but never `api/`. | Reproducible experiments from scripts |
| `ingestion/` only talks to external sources and writes Bronze. | Clear provenance |
| `frontend/` contains no modelling logic; water-filling is never reimplemented in JavaScript. | Single source of truth |
| `common/` depends on nothing else in the project. | No import cycles |

---

## 3. Technology stack

Version guidance: use current stable releases. Declare direct dependencies with compatible version ranges in `pyproject.toml`, then generate a lock file with **exact pinned versions** (`requirements.txt`) after the Phase 1 environment checks (Section 4.6). PySpark in particular has a compatibility matrix between its version, Python and the installed JDK, so check the release notes of the version you choose instead of assuming.

### 3.1 Backend and data engineering

| Layer | Technology | Responsibility | Notes |
|---|---|---|---|
| Language | Python 3.12 (confirm against the chosen PySpark version) | All backend, pipeline and simulation code | Use one virtual environment (`.venv`) |
| Package layout | `pyproject.toml` with a `src/` layout, installed editable (`pip install -e . --no-deps`) | Importable `tradelens` package and the **authoritative source of all dependencies** | `requirements.txt` is generated from it, not maintained separately |
| HTTP client | httpx | Comtrade and World Bank ingestion; also FastAPI test client | One client only |
| Retry | Tenacity | Exponential backoff for transient failures | Never retry permanent client errors (4xx other than 429) |
| Comtrade access | Custom httpx client, or the official `comtradeapicall` package | Decide in Phase 1 and record the decision | Evaluate both against pagination, rate limits and metadata needs |
| Data manipulation | Pandas | Inspection, validation, smaller transformations | |
| Columnar I/O | PyArrow | Parquet read/write | |
| Numerics | NumPy | Simulation and metrics | |
| Batch processing | PySpark (local mode) + a supported JDK | Multi-reporter Silver and Gold transformations, large deduplication, aggregations, partitioned Parquet | Requires Java and `JAVA_HOME`; see Section 4 |
| Config | PyYAML, python-dotenv, pydantic-settings | YAML pipeline config, `.env` secrets, typed settings | |
| Validation | Pydantic v2 | API schemas, config validation | |
| DataFrame validation | Pandera | Schema and value checks on Bronze, Silver and Gold | |
| Database | PostgreSQL 16 or later | Structured analytical storage | Installed locally |
| DB access | SQLAlchemy 2.x + psycopg 3 | Connections, models, bulk loading | |
| Migrations | Alembic | Versioned schema changes | |
| API framework | FastAPI | REST endpoints, validation, OpenAPI docs | |
| API server | Uvicorn | Runs FastAPI (with reload in development) | |
| Reference optimisation | SciPy | Independent quadratic-programming reference for water-filling | |
| Logging | Python `logging` with a small config in `common/logging.py` | Structured logs to `logs/` | |

### 3.2 Frontend

| Layer | Technology | Notes |
|---|---|---|
| Markup, style, behaviour | HTML5, CSS3, JavaScript (ES2020+ modules) | No framework and no build step; ES modules need to be served over HTTP, not opened from `file://` |
| Charts | Plotly.js from a CDN, **pinned to an exact version** | Bar, line, heatmap, Sankey, choropleth fallback |
| Maps | MapLibre GL JS from a CDN, **pinned to an exact version** | Country polygons from a local GeoJSON file (Natural Earth, public domain); an online basemap is optional |
| Basemap tiles | Choose a provider that needs no key, or use none | Verify the provider's terms and attribution in Phase 7; a polygon-only map needs no tiles at all |
| Fonts and icons | One web font and one icon set at most | Keep the visual system small |
| Local static server | Python's built-in `http.server`, or the VS Code Live Server extension | Run from the `frontend/` directory |
| Frontend E2E | Playwright (via `pytest-playwright`) | A small number of smoke tests |

CDN note: pin exact versions in every `<script>` tag and, where the CDN provides them, add Subresource Integrity hashes. This prevents the app from changing under you.

### 3.3 Quality, testing and tooling

| Area | Tool | Use |
|---|---|---|
| Test runner | Pytest + pytest-cov | Unit, integration, coverage |
| Property tests | Hypothesis | Invariants of water-filling, shares, HHI |
| API tests | FastAPI `TestClient` (httpx) | Schema and error handling |
| Mocking | `respx` or `pytest-httpx` | Mock external API responses; the normal suite never needs the real Comtrade API |
| Lint and format | Ruff | One tool for both |
| Optional typing | mypy on `simulation/`, `analytics/` | Worth it for the numerical core |
| Pre-commit (optional) | pre-commit with Ruff | Keeps commits clean |
| Notebooks | Jupyter | Exploration only; no production logic lives in notebooks |
| Database GUI (optional) | pgAdmin or DBeaver | Inspecting tables |
| Version control | Git + GitHub | Single `main` branch workflow in Section 14 |
| Dependency locking | pip-tools (`pip-compile`, `pip-sync`) | Generates the pinned `requirements.txt` from `pyproject.toml` |
| Task runner | Python scripts in `scripts/` are the source of truth; a Makefile (or `just`) is optional convenience | Windows does not ship with `make` |

### 3.4 Deliberately not used

Docker, Kubernetes, Kafka, NiFi, Airflow, Prefect (until needed), a JavaScript framework, a build bundler, an ORM-heavy domain layer, microservices.

---

## 4. Development environment and runbook

### 4.1 Prerequisites

1. Python 3.12 (or the version your chosen PySpark supports), Git, VS Code.
2. A JDK supported by your PySpark version, with `JAVA_HOME` set. On Windows, also check whether Spark needs `winutils` or Hadoop home settings for local file operations.
3. PostgreSQL 16 or later, with a `tradelens` database and a dedicated user.
4. A UN Comtrade API key (register on the UN Comtrade portal and record the free-tier limits you actually receive).
5. A GitHub account and repository.

### 4.2 First-time setup

```bash
git clone <your-repo-url> TradeLens && cd TradeLens
python -m venv .venv

# activate
#   Windows PowerShell:  .venv\Scripts\Activate.ps1
#   macOS / Linux:       source .venv/bin/activate

pip install --upgrade pip
pip install -r requirements.txt        # exact pinned versions (generated lock file)
pip install -e . --no-deps             # the project itself; its dependencies come from the lock file
cp .env.example .env                   # then edit values (Windows: copy .env.example .env)
```

### 4.3 PySpark hello-world (Phase 1 gate)

Create `scripts/check_spark.py` and run it before any pipeline work:

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .master("local[*]")
         .appName("tradelens-check")
         .getOrCreate())

df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "v"])
df.write.mode("overwrite").parquet("data/cache/_spark_check")
print(spark.read.parquet("data/cache/_spark_check").count())  # expect 2
spark.stop()
```

It must successfully write and read Parquet. If it fails, fix Java, `JAVA_HOME`, versions or Windows settings now, not in Phase 3.

### 4.4 Runbook: separate terminals

| Terminal | Purpose | Command |
|---|---|---|
| (service) | PostgreSQL | Running as a local service |
| **A: backend** | FastAPI | `uvicorn tradelens.api.main:app --reload --host 127.0.0.1 --port 8000` |
| **B: frontend** | Static server | `cd frontend && python -m http.server 5500` |
| **C: work** | Pipelines, scripts, tests | `python scripts/run_pipeline.py`, `pytest`, etc. |

Then open `http://127.0.0.1:5500` in the browser. Interactive API documentation is at `http://127.0.0.1:8000/docs`.

**CORS:** the API must allow the frontend origins (`http://127.0.0.1:5500` and `http://localhost:5500`). Keep the allowed origins in settings so they are not hard-coded. **API base URL:** the frontend reads it from `frontend/js/config.js` (default `http://127.0.0.1:8000`), so it is changed in one place.

### 4.5 `.env.example`

```
COMTRADE_API_KEY=your_api_key_here

DATABASE_URL=postgresql+psycopg://tradelens_user:password@localhost:5432/tradelens

DATA_ROOT=data
LOG_DIR=logs

APP_ENV=development
API_HOST=127.0.0.1
API_PORT=8000
CORS_ORIGINS=http://127.0.0.1:5500,http://localhost:5500
```

Commit `.env.example`, never `.env`.

### 4.6 Dependency management

**One source of truth.** `pyproject.toml` declares every direct dependency. `requirements.txt` is a **generated lock file** (exact versions of direct and transitive dependencies). The two are never maintained independently, so they cannot drift apart.

Illustrative `pyproject.toml` (the lower bounds are placeholders; set them after the Phase 1 checks, and check the Python and Java versions your PySpark release supports):

```toml
[build-system]
requires = ["setuptools>=68"]
build-backend = "setuptools.build_meta"

[project]
name = "tradelens"
version = "0.1.0"
requires-python = ">=3.12"      # adjust to what your PySpark version supports
dependencies = [
  "httpx", "tenacity", "pandas", "pyarrow", "numpy", "pyspark",
  "pyyaml", "python-dotenv", "pydantic>=2", "pydantic-settings", "pandera",
  "sqlalchemy>=2", "psycopg[binary]>=3", "alembic",
  "fastapi", "uvicorn", "scipy",
]

[project.optional-dependencies]
dev = [
  "pytest", "pytest-cov", "hypothesis", "respx", "pytest-playwright",
  "ruff", "mypy", "pre-commit", "jupyter", "pip-tools",
]

[tool.setuptools.packages.find]
where = ["src"]
```

**Workflow**

| Task | Steps |
|---|---|
| Add or change a dependency | Edit `pyproject.toml`, regenerate the lock file, install from it, commit both files together |
| Regenerate the lock file | `pip-compile --extra dev --output-file requirements.txt pyproject.toml` |
| Install exactly the locked set | `pip-sync requirements.txt`, then `pip install -e . --no-deps` (`pip-sync` removes anything not in the lock file, including the editable install, so reinstall it) |
| Upgrade versions deliberately | `pip-compile --upgrade --extra dev --output-file requirements.txt pyproject.toml`, run the full test suite, then commit |
| Fresh machine or virtual environment | `pip install -r requirements.txt` then `pip install -e . --no-deps` |

**Rules**

- Never edit `requirements.txt` by hand.
- Never `pip install` a package without adding it to `pyproject.toml` and regenerating the lock file.
- Generate the lock file on the platform you develop on. Lock files can contain platform-specific entries, so regenerate it if you move between operating systems.
- The JDK and PostgreSQL are system requirements and are documented in the README, not in the lock file.
- A CI or pre-commit check regenerates the lock file and fails if `requirements.txt` changes (Section 13).

---

## 5. Repository structure

### 5.1 Final target structure

```
TradeLens/
├── config/                  # YAML configuration (Section 6)
├── data/                    # Git-ignored except data/snapshots/README
│   ├── bronze/              # raw API responses and raw Parquet
│   ├── silver/              # cleaned, harmonized
│   ├── gold/                # analytical outputs
│   ├── cache/
│   └── snapshots/           # small documented demo snapshot
├── src/tradelens/
│   ├── common/              # constants, exceptions, logging, utils
│   ├── ingestion/           # clients, cache, pagination, retry, checkpoint, runner
│   ├── quality/             # validation and harmonization rules, quality report
│   ├── pipeline/            # bronze, silver, gold, partitioning, runner
│   ├── database/            # connection, models, repositories, queries, migrations (Alembic)
│   ├── analytics/           # dependency, concentration, trends, supplier_discovery
│   ├── simulation/          # capacity, weighting, water_filling, disruption, scenarios, results
│   ├── backtesting/         # baseline, scenario_replay, out_of_sample, baselines, metrics, evaluation
│   └── api/                 # main, dependencies, schemas, routers, services
├── frontend/
│   ├── index.html
│   ├── pages/               # overview, dependency, trends, simulator, backtesting
│   ├── css/                 # base, layout, components, pages
│   ├── js/                  # config.js, app.js, api/, components/, charts/, map/, pages/, utils/
│   └── assets/              # geojson, icons, images
├── tests/                   # mirrors src/tradelens, plus integration/ and e2e/
├── scripts/                 # check_api_access, check_spark, run_ingestion, run_pipeline,
│                            # load_database, run_backtest, make_demo_snapshot
├── notebooks/               # exploration only
├── docs/                    # architecture, data_dictionary, database_schema, api_reference,
│   └── reports/             # methodology, testing_strategy, limitations, phase reports
├── pyproject.toml          # authoritative dependency and package configuration
├── requirements.txt        # generated lock file (pip-compile); never edited by hand
├── .env.example
├── .gitignore
├── Makefile                 # optional
└── README.md
```

### 5.2 When each part is created

| Created in | Folders and files |
|---|---|
| Phase 1 | Repository root files, `config/`, `scripts/` (check scripts), `docs/reports/`, `notebooks/`, `common/`, a minimal `ingestion/` client |
| Phase 2 | Full `ingestion/`, `tests/ingestion/` |
| Phase 3 | `quality/`, `pipeline/`, `database/` (including Alembic), `data/silver`, `data/gold` |
| Phase 4 | `analytics/` |
| Phase 5 | `simulation/` |
| Phase 5B | `api/` (minimal), `frontend/` (one bare page) |
| Phase 6 | `backtesting/` |
| Phase 7 | Full `api/`, full `frontend/`, `tests/e2e/` |
| Phase 8 | Final `docs/`, `data/snapshots/`, backup scripts |

### 5.3 `.gitignore` essentials

```
.venv/
.env
data/*
!data/snapshots/
!data/README.md
logs/
__pycache__/
*.pyc
.pytest_cache/
.ruff_cache/
.ipynb_checkpoints/
*.dump
*.sql.gz
spark-warehouse/
metastore_db/
```

---

## 6. Configuration

Configuration lives in `config/` as YAML, validated by Pydantic at load time. Secrets stay in `.env`.

| File | Contents |
|---|---|
| `settings.yaml` | Paths, logging level, Spark settings (shuffle partitions, driver memory) |
| `commodities.yaml` | HS codes, descriptions, level (4 or 6 digit), fallback codes, flags |
| `reporters.yaml` | Importers, selected exporters, coverage threshold, per-commodity reporter lists written by Phase 1 |
| `hs_mappings.yaml` | Classification versions per year, correspondence rules, affected codes |
| `ingestion.yaml` | Years, flows, request limits, throttling, retry policy |
| `simulation.yaml` | Beta values, weighting strategies, alpha, prior epsilon, hub list, default exclusions |
| `backtesting.yaml` | Event definition, baseline years, severity grid, metrics, baselines |

Example `config/commodities.yaml`:

```yaml
commodities:
  - code: "151211"
    level: 6
    description: "Sunflower-seed or safflower oil, crude"
    role: backtest_primary
  - code: "151219"
    level: 6
    description: "Sunflower-seed or safflower oil, other"
    role: backtest_primary
  - code: "3102"
    level: 4
    description: "Mineral or chemical fertilizers, nitrogenous"
  - code: "3105"
    level: 4
    description: "Mineral or chemical fertilizers, mixed"
  - code: "2709"
    level: 4
    description: "Petroleum oils, crude"
    flags: [hard_case_divertible_export]
  - code: "8542"
    level: 4
    description: "Electronic integrated circuits"
    flags: [reexport_hubs, partner_coding_issues]
fallbacks:
  edible_oil_heading: "1512"   # used only if 6-digit coverage is unusable; results then described as the broader heading
optional: ["1511"]
```

Example `config/backtesting.yaml` (frozen before any comparison run):

```yaml
event:
  name: ukraine_sunflower_oil_2022
  importer: IND
  disrupted_supplier: UKR
  commodities: ["151211", "151219"]
baseline:
  years: [2019, 2020, 2021]      # average; variant below
  variants: [{name: "2021_only", years: [2021]}]
observation:
  years: [2022, 2023]
severity_grid: [0.25, 0.50, 0.75, 1.00]      # Experiment B
scenario_replay:
  severity: null                 # set from an external documented source BEFORE evaluation
  severity_source: null          # citation recorded here
beta_values: [0.05, 0.10, 0.25]
weighting_strategies: [global_export, historical_import, hybrid]
hybrid_alpha: 0.5
metrics: [l1, l1_norm, spearman, kendall, topk_overlap]
topk: [3, 5]
measures: [value, quantity]
```

Each backtest run stores a hash of the loaded configuration and the Git commit in its results, so every number in the report is traceable.

---

## 7. Data architecture

### 7.1 Layers

| Layer | Input | Processing | Output | Format |
|---|---|---|---|---|
| Bronze | External API | Capture exactly as received; add metadata | Raw JSON, raw Parquet snapshots, request metadata | JSON, Parquet |
| Silver | Bronze | Validate, deduplicate, separate aggregates, harmonize HS, flag | Clean observations and quality results | Partitioned Parquet |
| Gold | Silver | Aggregate and compute metrics | Analytical datasets | Partitioned Parquet |
| PostgreSQL | Gold and selected Silver | Bulk load | Query-ready tables | Relational |

### 7.2 Bronze: layout, request identity, metadata

```
data/bronze/comtrade/
    imports/year=2021/<request_hash>.json
    imports/year=2021/<request_hash>.meta.json
    exports/year=2021/...
data/bronze/world_bank/indicators/...
```

**Request identity:** SHA-256 of the canonical (sorted, normalized) query parameters: reporter, partner, commodity code, classification, year, flow and any other filter parameter. The same parameters always map to the same file, which makes ingestion idempotent and resumable.

**Metadata sidecar fields:** request parameters, request URL (without the API key), HTTP status, record count, response checksum, ingestion timestamp, ingestion run id, client version, status (`complete`, `empty`, `failed`, `partial`), and retry count.

**Rules:**

- A request is skipped if its `.meta.json` says `complete` or `empty` and the response file's checksum matches.
- Writes are atomic: write to a temporary file, then rename.
- Permanent failures are recorded, not retried endlessly.
- "Empty" (the API says there is no data) is distinct from "failed" and distinct from zero trade.
- Raw responses are never modified.

### 7.3 Comtrade-specific points to verify in Phase 1

The Comtrade API can return breakdown rows (for example by mode of transport, customs procedure, or secondary partner) in addition to total-level rows. Summing across breakdowns double counts. In Phase 1:

- Inspect which breakdown fields exist in the responses and record the filter values that select total-level rows.
- Record how the World aggregate partner and special partner codes appear.
- Check the trade flow codes returned, and decide how re-import and re-export flows are treated (excluded or kept separately, never silently merged).
- Record which HS classification version each reporter-year came back in (as reported versus a fixed version) and whether the request can pin one.
- Record unit and quantity conventions and when quantity is missing.
- Record the partner identifiers returned for Taiwan and similar special cases, since coding can differ.

All of these decisions go into `docs/reports/PHASE_1_FEASIBILITY_REPORT.md` and into `hs_mappings.yaml`.

### 7.4 Silver schema

| Column | Type | Meaning |
|---|---|---|
| `observation_id` | string | Deterministic hash of the observation key |
| `reporter_code`, `reporter_iso3` | int, string | Reporter identifiers |
| `partner_code`, `partner_iso3` | int, string | Partner identifiers |
| `partner_type` | enum | `country`, `world_aggregate`, `region_or_group`, `special` |
| `flow` | enum | `import`, `export` (re-flows separate or excluded by rule) |
| `year` | int | Reporting year |
| `period_basis` | string | Calendar or fiscal basis if relevant |
| `classification` | string | HS version of the row |
| `commodity_code` | string | HS code as reported |
| `commodity_code_harmonized` | string | Code after harmonization mapping |
| `trade_value_usd` | decimal | Primary value |
| `net_weight_kg` | decimal | Where available |
| `quantity`, `quantity_unit` | decimal, string | Where available |
| `value_status` | enum | `reported`, `missing`, `invalid` |
| `is_mirror_fallback` | bool | True if derived from the other side's report |
| `is_reexport_hub` | bool | Partner or reporter flagged as hub |
| `dq_flags` | array | Rule flags raised for this row |
| `source_run_id`, `source_request_hash` | string | Provenance |
| `processing_version` | string | Pipeline version |

**Observation key:** reporter, partner, flow, year, classification, commodity code, plus any retained breakdown dimension. Rows are duplicates only if the whole key matches. Identical values with different keys are legitimate and must not be dropped.

### 7.5 Silver rules (applied in this order)

1. **Schema validation:** required columns and types (Pandera).
2. **Identifier normalization:** reporter and partner codes to a single reference table; unknown codes flagged.
3. **Partner classification:** World aggregate, groups and special partners separated from countries. **World rows never enter bilateral sums.**
4. **Deduplication:** by observation key, keeping provenance of which duplicates were dropped.
5. **Missing and invalid values:** preserved with `value_status`; never converted to zero.
6. **HS harmonization:** version-aware mapping; unmapped or ambiguous codes flagged, not guessed.
7. **Mirror comparison:** compare exporter and importer reports for the same flow; compute ratio and flag large discrepancies.
8. **Hub flagging:** mark known re-export hubs (for example Hong Kong, Singapore, the Netherlands) for transparency.
9. **Quality report:** counts per rule, written to `data/silver/quality/` and the database.

### 7.6 Gold datasets

| Dataset | Grain | Key measures |
|---|---|---|
| `dependency` | importer, commodity, supplier, year | import value, share, rank |
| `concentration` | importer, commodity, year | HHI, top-1 share, top-3 share, supplier count (shares and HHI are `NULL` when undefined, see Section 9.1) |
| `trends` | importer, commodity, supplier, year | YoY growth, share change, entry or exit flag, volatility |
| `exporters` | commodity, exporter, year | world exports, exports to importer, divertible base W⁻ⁱ, availability status, hub flag |
| `simulation_inputs` | importer, commodity, year | baseline supplier table plus candidate pool |
| `backtesting` | event, baseline or observation window, supplier | baseline and observed values and shares |

### 7.7 Partitioning and idempotency

- Partition Parquet by `flow` and `year` initially. Do not partition by every dimension; excessive small partitions hurt performance.
- Spark jobs overwrite partitions deterministically (dynamic partition overwrite), so reruns replace rather than accumulate.
- Every output carries provenance: source runs, query parameters, reporting year, classification, processing version, configuration hash.
- The same inputs and configuration must produce equivalent outputs (verified in tests by comparing sorted outputs).

---

## 8. Database design

### 8.1 Tables

| Group | Table | Key columns and notes |
|---|---|---|
| Reference | `countries` | `country_code` (M49, primary key), `iso3`, `name`, `is_aggregate`, `is_reexport_hub` |
| Reference | `commodities` | `commodity_code`, `level`, `description` |
| Reference | `hs_classifications` | `classification` (version), `year_from`, `year_to`; mapping table for correspondences |
| Trade | `trade_records` | Observation key columns, `trade_value_usd`, `net_weight_kg`, `value_status`, provenance columns. **Unique constraint on the observation key.** |
| Economic | `economic_indicators` | `country_code`, `indicator`, `year`, `value` |
| Analytics | `supplier_metrics` | importer, commodity, year, supplier, value, share, rank; plus concentration measures |
| Analytics | `global_exporter_metrics` | commodity, exporter, year, world exports, exports to importer, divertible base, availability status, hub flag |
| Simulation | `disruption_scenarios` | Scenario id, all input parameters, configuration hash, created timestamp, name |
| Simulation | `scenario_allocations` | Scenario id, supplier, capacity, weight, allocation |
| Simulation | `scenario_results` | Scenario id, baseline value, affected value, reallocated, unmet, baseline and new HHI, ranges for sensitivity |
| Operations | `ingestion_runs` | Run id, configuration, counts, status, timestamps |
| Operations | `data_quality_results` | Run id, rule, layer, counts, severity |
| Validation | `backtest_results` | Experiment, configuration hash, commit, severity, beta, strategy, baseline name, evaluation view (V1 or V2), measure (value or quantity), metrics, `eval_status` (`evaluable` or `not_evaluable`) and `not_evaluable_reason`. Metric columns are `NULL` when not evaluable, never 0. |

### 8.2 Design rules

- Use stable numeric country codes as identifiers, never country names.
- Preserve HS classification versions on every trade row.
- Keep trade flow explicit.
- Use `NUMERIC` for money and quantity.
- **Unavailable is not zero:** use `NULL` plus a `value_status` or availability column; never a default of 0.
- **Undefined is not zero:** share and HHI columns are nullable. `NULL` means undefined (no active suppliers or zero total imports), never 0.
- Foreign keys and check constraints (shares between 0 and 1, severity between 0 and 1).
- Indexes on the dimensions the API filters by: importer, commodity, year, supplier.
- Scenario rows store everything needed to reproduce the run.
- The database holds structured observations and analytical outputs, not every raw JSON response.

### 8.3 Loading strategy

1. Run Alembic migrations (reference tables first).
2. Load countries and commodities.
3. Bulk load Silver trade records through a staging table (psycopg `COPY`), then insert into `trade_records` with `ON CONFLICT` on the observation key so reruns do not duplicate.
4. Load economic indicators.
5. Load Gold metrics (replace by partition: delete and insert for the affected importer, commodity and year, inside a transaction).
6. Load quality results.

### 8.4 Relationships

```mermaid
erDiagram
    COUNTRIES ||--o{ TRADE_RECORDS : "reporter"
    COUNTRIES ||--o{ TRADE_RECORDS : "partner"
    COMMODITIES ||--o{ TRADE_RECORDS : "classifies"
    HS_CLASSIFICATIONS ||--o{ COMMODITIES : "defines"
    COUNTRIES ||--o{ ECONOMIC_INDICATORS : "has"
    COUNTRIES ||--o{ SUPPLIER_METRICS : "measures"
    COMMODITIES ||--o{ SUPPLIER_METRICS : "measures"
    COMMODITIES ||--o{ GLOBAL_EXPORTER_METRICS : "ranks"
    DISRUPTION_SCENARIOS ||--o{ SCENARIO_ALLOCATIONS : "contains"
    DISRUPTION_SCENARIOS ||--|| SCENARIO_RESULTS : "produces"
    INGESTION_RUNS ||--o{ DATA_QUALITY_RESULTS : "generates"
    INGESTION_RUNS ||--o{ TRADE_RECORDS : "sources"
    BACKTEST_RESULTS }o--|| COMMODITIES : "evaluates"
```

---

## 9. Analytical and simulation specification

### 9.1 Dependency and concentration

$$D_{s,c,t} = \frac{I_{s,c,t}}{\sum_j I_{j,c,t}}, \qquad HHI = 10{,}000 \sum_s D_s^2$$

- Supplier sets exclude World aggregate and special rows.
- Compute top-1 and top-3 shares, supplier counts, year-over-year growth, share changes, entry and exit, volatility, and ranking changes.
- Importer value comes from the importer's own report. Exporter-side data is used for discovery and divertible export value.
- Every metric is verified against hand-calculated sample cases.
- **Empty supplier set (closed gap):** an *active supplier* is a supplier with a valid, non-missing import value greater than zero for the importer, commodity and year. If the active supplier set is empty, or total imports are zero, supplier shares and HHI are **undefined (`NULL`)**, not zero. The HHI bounds, $10{,}000/n \le HHI \le 10{,}000$ for $n$ active suppliers, apply only when at least one active supplier exists. Suppliers whose values are missing are not active; they are reported as unavailable, never as zero imports.

### 9.2 Supplier discovery

For each commodity and year:

1. Rank exporters by reported world exports (exporter-side).
2. Label each as **existing supplier**, **potential supplier**, **disrupted**, **excluded** or **re-export hub**.
3. Exclude the importer itself.
4. Candidate pool: exporters needed to cover at least 90% of observed world exports, minus the disrupted supplier and user exclusions.

### 9.3 Divertible export value

$$W_j^{(-i)} = X_{j,\text{World}} - X_{j,i}, \qquad C_j = \beta_j \, W_j^{(-i)}$$

Rules:

- Both observations must share reporter, year, classification version and flow, and come from the baseline period only.
- If either is missing or incompatible, $C_j$ is **unavailable** (flagged), not zero. Unavailable suppliers are shown in the output but cannot receive allocation.
- Mirror-data fallback only when explicitly flagged.
- If $W_j^{(-i)} < 0$ (inconsistent reports), flag as invalid and treat as unavailable.
- Hubs are excluded or capped by configuration.
- Naming in all outputs: "potentially divertible export value".

### 9.4 Weighting strategies

Let $E$ be the set of eligible suppliers: capacity available and greater than zero.

1. **Global export share:** $w_j \propto W_j^{(-i)}$.
2. **Historical importer share:** $w_j \propto h_j + \varepsilon$, where $h_j$ is the supplier's share in the importer's baseline imports and $\varepsilon$ is a small documented prior (configured, for example 0.001) so new suppliers are not given zero weight.
3. **Hybrid:** $w_j = \alpha\, w_j^{\text{hist}} + (1-\alpha)\, w_j^{\text{global}}$, using normalized component weights.

Weights are normalized over $E$ to sum to 1.

**Zero-weight fallback (closed gap):** if, after normalization, all eligible suppliers have zero weight (a degenerate case), fall back to equal weights over $E$ and record `weight_fallback=true` in the results. If $E$ is empty, nothing is reallocated and the whole affected value is unmet.

### 9.5 Disruption and water-filling

$$L = I_s \times r, \qquad A^* = \min\Big(L, \sum_{j\in E} C_j\Big), \qquad U = L - A^*$$

**Water-filling:** find $\lambda$ such that $\sum_{j\in E} \min(C_j,\ \lambda w_j) = A^*$, then $x_j = \min(C_j, \lambda w_j)$.

Sorting-based algorithm:

```
Input: A_star, capacities C[j], weights w[j] (>0) for j in E
1. If A_star == 0: return all zeros.
2. Compute ratio_j = C[j] / w[j]; sort suppliers by ratio ascending.
3. remaining = A_star; weight_left = sum(w)
4. For j in sorted order:
     lam = remaining / weight_left
     if ratio_j <= lam:            # supplier j is capped
         x[j] = C[j]
         remaining -= C[j]
         weight_left -= w[j]
     else:
         # all later suppliers are uncapped
         for k from j onward: x[k] = lam * w[k]
         break
5. Return x
```

The result is deterministic. Ties are broken by supplier code so repeated runs are identical. A bisection implementation on $\lambda$ is written as a second, independent implementation for cross-checking.

**Independent reference (SciPy):** the water-filling solution is the solution of

$$\min_x \sum_{j\in E} \frac{x_j^2}{w_j} \quad \text{s.t.}\ \sum_j x_j = A^*,\ \ 0 \le x_j \le C_j.$$

Solve this with SciPy (for example SLSQP or `trust-constr` with bounds and an equality constraint) and compare to the algorithm within a defined numerical tolerance (for example $10^{-6}$ relative).

**Invariants (always tested):**

$$0 \le x_j \le C_j, \qquad \sum_j x_j = A^*, \qquad U = L - A^*, \qquad x_j = 0\ \text{for } j \notin E$$

**Edge cases that must have tests:**

| Case | Expected behaviour |
|---|---|
| Severity 0 | $L = 0$; no allocation; shares unchanged; V1 predicted replacement shares undefined (Section 9.8) |
| Severity 100% | $L = I_s$ |
| Zero capacity everywhere | $A^* = 0$, $U = L$; V1 predicted replacement shares undefined (Section 9.8) |
| Insufficient capacity | All suppliers capped; $U > 0$ |
| Excess capacity | Allocation proportional to weights; $U = 0$ |
| Missing (unavailable) capacity | Supplier excluded from $E$ and reported as unavailable |
| Negative inputs | Rejected with a clear error |
| All weights zero | Equal-weight fallback, flag set |
| Single eligible supplier | Receives $A^*$ |
| Identical inputs, repeated | Identical outputs |

### 9.6 Post-disruption analysis

Let $I_k$ be baseline imports from supplier $k$, $T$ total baseline imports, and $s$ the disrupted supplier.

- Post-disruption volumes: $I'_s = I_s(1 - r)$; for alternatives $I'_k = I_k + x_k$ (with $x_k = 0$ for non-recipients).
- Post-disruption total: $T' = T - L + A^* = T - U$.
- Post-disruption shares: $p'_k = I'_k / T'$.
- $HHI' = 10{,}000 \sum_k (p'_k)^2$.
- Report: baseline value, affected value, reallocated value, unmet value, new shares and HHI, supplier-level allocation.
- Where $T' = 0$ (everything lost and nothing reallocated), shares and HHI are undefined (`NULL`, see Section 9.1), not zero.

### 9.7 Sensitivity analysis

Run the full grid: beta in {5%, 10%, 25%} by strategies {global, historical, hybrid}. Report ranges (minimum and maximum) of reallocated value, unmet value and $HHI'$, with the individual grid cells available. The interface shows ranges first and lets the user inspect a single configuration.

### 9.8 Backtesting specification

**Windows:** baseline = average of 2019 to 2021 (variant: 2021 only); observation = 2022 and 2023, evaluated per year and as an average.

**Leakage guard:** capacity, weights, beta and alpha are computed from years at or before the baseline end. The code asserts this (`assert source_year <= baseline_end`) and a test confirms an attempted post-baseline read fails.

**Experiment A: scenario replay.** Severity comes from an external documented source, recorded with its citation in `backtesting.yaml` before any comparison run.

**Experiment B: out-of-sample evaluation.** Severity grid {25%, 50%, 75%, 100%} fixed in advance, crossed with beta values and strategies. Reported in full; the best setting is never selected afterwards.

**Two evaluation views (closed gap):**

| View | Predicted vector | Observed vector |
|---|---|---|
| **V1: Replacement shares** | $\hat q_j = x_j / A^*$ over alternative suppliers | $q_j = \max(0,\ I^{obs}_j - I^{base}_j) / \sum_k \max(0,\ I^{obs}_k - I^{base}_k)$ for $j \ne s$ |
| **V2: Post-event supplier mix** | Model post-disruption shares $p'_k$ (Section 9.6) | Observed supplier shares in the observation window |

V1 does not depend on severity. V2 does.

**Support of the vectors:** the union of suppliers appearing in either the predicted or observed vector. A supplier missing from one side has share 0 on that side (this is a legitimate zero in the comparison, not missing data). Suppliers with unavailable capacity are listed as a note and not predicted.

**Metrics:**

- $L1 = \sum_j |\hat p_j - p_j|$ and normalized $L1_{norm} = \tfrac{1}{2}\sum_j |\hat p_j - p_j|$ (range 0 to 1).
- Spearman and Kendall rank correlation over the union support, with ties handled explicitly.
- Top-k overlap for k in {3, 5}.
- Each metric reported for **trade value** and for **trade quantity (kg)**.
- Caveat to state in the report: rank correlations on few suppliers are noisy; report the number of suppliers $n$ next to every correlation.

**Undefined comparisons (closed gap).** A comparison that has no valid predicted or observed vector is **`not_evaluable`**, with a reason code. It is never scored as zero, because a zero would reward the model (as a perfect match) or penalize it (as no error difference) for something that was never measured.

| Case | Affects | Result and reason code |
|---|---|---|
| $A^* = 0$ (severity 0, no eligible suppliers, or zero divertible export value) | V1 model vector $\hat q$ (division by zero) | Model V1 `not_evaluable`: `no_predicted_reallocation` |
| No alternative supplier has a positive observed import increase (denominator of $q_j$ is 0) | V1 observed vector $q$ | **Every** V1 comparison for that window (model and baselines) `not_evaluable`: `no_observed_replacement` |
| $T' = 0$ after the disruption | V2 model vector | Model V2 `not_evaluable`: `post_disruption_total_zero` |
| Observed total imports are zero or unavailable in the observation window | V2 observed vector | V2 `not_evaluable`: `no_observed_imports` |
| Fewer than 2 suppliers in the union support, or a constant vector | Spearman and Kendall only | Those metrics `not_evaluable`: `insufficient_support`; L1 and top-k are still computed |
| Required observed data missing or flagged unavailable | Any | `not_evaluable`: `missing_observation` |

Rules for handling them:

- Store `eval_status` and `not_evaluable_reason` with the result; leave the metric columns `NULL`.
- Never impute zero, the maximum error or any other value, and never count a `not_evaluable` cell as a win or a loss.
- Model-versus-baseline comparisons use **paired** cells only: a cell counts when both the model and the baseline are evaluable.
- Every aggregate (mean, range, win count) is computed over evaluable cells only and is reported with the count (for example, "evaluable in 9 of 12 grid cells").
- If the observed vector is `not_evaluable`, report the window as not evaluable and do not display scores for the model or the baselines.
- If only the model is `not_evaluable` (for example $A^* = 0$ in a grid cell), still report the baselines, state that the model produced no reallocation in that cell, and make no claim that the model beat them.
- The 2022 window, the 2023 window and their average are assessed separately, so one window can be evaluable while another is not.
- The report lists every `not_evaluable` cell with its reason.

**Baselines and where they apply:**

| Baseline | Definition | V1 | V2 |
|---|---|---|---|
| 1. Existing supplier shares | Distribute the loss proportionally to existing suppliers' baseline shares (excluding the disrupted one) | Yes | Yes |
| 2. Global export shares, no caps | Distribute proportionally to $W_j^{(-i)}$ without capacity limits | Yes | Yes |
| 3. No change | Supplier mix stays at baseline shares | Not defined (no replacement) | Yes |

**Reporting:** each metric for the model and for every applicable baseline, across the severity grid, beta values and strategies, with the confounds listed in the overview (prices, demand, substitution into other oils, re-exports, annual granularity).

---

## 10. API specification

The API is thin: validate input, load precomputed data (through `api/services/`), call the simulation or analytics modules, return JSON.

### 10.1 Endpoints

| Method | Path | Purpose |
|---|---|---|
| GET | `/health` | Liveness and database connectivity |
| GET | `/meta` | Importers, commodities, years, suppliers, strategies, beta defaults |
| GET | `/overview` | Global overview data for a commodity and year |
| GET | `/dependency` | Supplier shares, top-1, top-3, HHI for importer, commodity, year |
| GET | `/trends` | Time series: imports, shares, HHI, entry or exit, rankings |
| GET | `/suppliers/alternatives` | Candidate pool with divertible export values for a scenario setup |
| POST | `/simulate` | Run a scenario (does not save) |
| GET | `/scenarios` | List saved scenarios |
| POST | `/scenarios` | Save a scenario with its result |
| GET | `/scenarios/{id}` | Retrieve one saved scenario |
| DELETE | `/scenarios/{id}` | Delete a saved scenario |
| GET | `/backtest` | Backtesting results (filterable by experiment, measure, strategy, beta); every result includes `eval_status` and `not_evaluable_reason`, and metrics are `null` when not evaluable |

OpenAPI documentation is generated at `/docs`. Pydantic models define every request and response.

### 10.2 `/simulate` request

```json
{
  "importer": "IND",
  "commodity": "8542",
  "baseline_year": 2022,
  "disrupted_supplier": "CHN",
  "severity": 0.30,
  "beta": 0.10,
  "weighting": "global_export",
  "hybrid_alpha": 0.5,
  "exclusions": ["RUS"],
  "include_hubs": false
}
```

Validation: severity in [0, 1]; beta in (0, 1]; baseline year within available years; supplier present among the importer's baseline suppliers; known strategy; alpha only meaningful for `hybrid`.

### 10.3 `/simulate` response (shape)

```json
{
  "inputs": { "...echo of validated inputs..." },
  "baseline": {
    "total_import_value": 0,
    "disrupted_supplier_value": 0,
    "disrupted_supplier_share": 0,
    "hhi": 0,
    "suppliers": [{"code": "CHN", "value": 0, "share": 0}]
  },
  "disruption": {
    "affected_value": 0,
    "reallocated_value": 0,
    "unmet_value": 0,
    "weight_fallback": false
  },
  "alternatives": [
    {
      "code": "KOR",
      "type": "potential",
      "world_exports": 0,
      "exports_to_importer": 0,
      "divertible_base": 0,
      "capacity": 0,
      "weight": 0,
      "allocation": 0,
      "capped": false,
      "status": "available",
      "is_hub": false
    }
  ],
  "unavailable_suppliers": [{"code": "TWN", "reason": "missing_exporter_report"}],
  "post_disruption": {
    "total_import_value": 0,
    "hhi": 0,
    "suppliers": [{"code": "CHN", "value": 0, "share": 0}]
  },
  "sensitivity": {
    "grid": [{"beta": 0.05, "weighting": "global_export", "reallocated": 0, "unmet": 0, "hhi": 0}],
    "ranges": {"reallocated": [0, 0], "unmet": [0, 0], "hhi": [0, 0]}
  },
  "notes": ["Divertible export value is a scenario proxy, not verified spare production."],
  "meta": {"config_hash": "...", "data_version": "...", "engine_version": "..."}
}
```

(The numbers are placeholders; real values come from the engine.)

### 10.4 Errors and cross-cutting rules

- Consistent error body: `{"error": {"code": "...", "message": "...", "details": {...}}}`, with 422 for validation, 404 for unknown resources, 409 for conflicts, 500 for unexpected failures (logged, with no stack traces to clients).
- CORS from configured origins only.
- Undefined metrics (empty supplier set, zero total imports) are returned as `null`, never 0, and the frontend shows them as "Not available" with a reason.
- Responses include `meta.data_version` so the frontend can show which dataset generated a result.
- Read endpoints are deterministic and safe to cache briefly.
- Saving a scenario stores the validated inputs, the full result and the configuration hash.

---

## 11. Frontend specification

### 11.1 Structure

```
frontend/
├── index.html                  # shell, navigation, script includes
├── pages/                      # one HTML file per screen (or sections of one page)
├── css/
│   ├── base.css                # variables (colors, spacing, type), reset
│   ├── layout.css              # grid, sidebar, header
│   ├── components.css          # cards, buttons, sliders, tables, tooltips
│   └── pages/
├── js/
│   ├── config.js               # API_BASE_URL and constants
│   ├── app.js                  # router and bootstrap
│   ├── api/client.js           # fetch wrapper: base URL, errors, timeouts
│   ├── components/             # filters, kpi cards, loaders, empty and error states
│   ├── charts/                 # Plotly chart builders
│   ├── map/                    # MapLibre setup and layers
│   ├── pages/                  # per-screen controllers
│   └── utils/                  # formatting, state, debounce
└── assets/                     # country GeoJSON, icons
```

### 11.2 Principles

- **No modelling logic** in JavaScript; the slider sends a request to `/simulate` (debounced) and renders the response.
- **Plain ES modules and a small state object** per page; no framework.
- **Every view has four states:** loading, error (with retry), empty (no data for this selection) and ready.
- **Design system:** CSS variables for color, spacing and type; one accent color; consistent card, chart and table styles; light and optional dark theme.
- **Responsive layout** for laptop and projector sizes; accessible color contrast; labels on all controls; keyboard-usable sliders and selects.
- **Always show the caveat** near simulation results: potentially divertible export value is a scenario proxy.
- **Show data provenance** (`data_version`, baseline year) in a footer or info panel.

### 11.3 Screens

| Screen | Content |
|---|---|
| 1. Global overview | KPIs; top importers and exporters; supplier rankings; MapLibre choropleth by export or import value; flow view |
| 2. Dependency analysis | Importer, commodity and year selectors; supplier share chart; top-1 and top-3 dependency; HHI with interpretation band; ranking table |
| 3. Historical trends | Import value trend; stacked supplier shares over time; YoY change; entry and exit markers; HHI trend |
| 4. Disruption simulator (centerpiece) | Inputs: importer, commodity, baseline year, supplier, severity slider, beta slider, strategy, hybrid alpha, exclusions. Outputs: KPI cards, allocation bar chart with capped markers, before/after share chart, HHI comparison, Sankey or map of redirected flow, sensitivity range panel, unavailable-supplier list, caveat banner, preset buttons, save, compare and reset |
| 5. Backtesting | Case description; baseline and observation windows; predicted vs observed replacement shares; metrics table by experiment, view, measure (cells that cannot be evaluated show "Not evaluable" and the reason, never 0); evaluable-cell counts next to every aggregate; model vs three baselines; sensitivity grid; confounds and limitations panel |

### 11.4 Map details

- Country polygons from a bundled Natural Earth GeoJSON, joined to data by ISO3 code (maintain a code mapping between Comtrade numeric codes and ISO3 in the database).
- Choropleth fill by value; hover tooltips; click to select a country.
- Redirected-flow lines drawn between supplier and importer centroids with width proportional to allocation.
- A basemap tile layer is optional; the polygon layer alone must give a readable map.

### 11.5 Frontend testing

- A short manual checklist for visual and interaction checks (all selectors, extremes of sliders, empty and error states).
- Playwright smoke tests: each page loads, the simulator returns a result for a preset, saving and comparing scenarios works, and an API failure shows the error state.

---

## 12. Implementation plan

Effort sizes: **S** (a few days), **M** (about a week), **L** (about two weeks), **XL** (more than two weeks). They are guidance, not deadlines. A phase is finished when its **gate** passes.

### Phase 1: Research and feasibility (size M)

**Objective:** prove the required data can be retrieved and reconciled before building anything large, and prove the environment works.

**Stage 1.1: Repository and environment**
- Create the GitHub repository, virtual environment, `pyproject.toml` (the authoritative dependency list), `.gitignore`, `.env.example`, minimal `config/`. Generate the pinned `requirements.txt` with pip-compile after the Spark check passes (Section 4.6); never edit it by hand.
- Install PostgreSQL; create the database and user; verify a SQLAlchemy connection.
- Register for the Comtrade key; record the real limits.
- Run `check_spark.py` (Section 4.3) successfully.
- Decide: custom httpx client or the official package.

**Stage 1.2: Comtrade feasibility**
- India's imports of 151211 and 151219 for 2015 to 2023.
- India's imports of 3102, 3105, 2709, 8542.
- Global exports (reporter-side, partner World) for each commodity and year.
- Bilateral exporter-to-India exports for the same commodity and years.
- Record fields, units, classification versions, breakdown fields and filters (Section 7.3), pagination, record limits and call counts.
- Start with the primary historical case (India, 151211 and 151219, Ukraine) before the rest.

**Stage 1.3: Reporter coverage**
For every commodity: retrieve world exports, rank exporters, compute cumulative shares, select reporters up to 90%, record them in `reporters.yaml`, and count the total calls required against the real API limits. Do not assume the earlier estimate of reporters is sufficient.

**Stage 1.4: Compatibility checks**
- Exporter-side World totals and bilateral exports to India for matching year, commodity and classification.
- India's importer-side records, and the calendar versus fiscal-year basis.
- Ukraine and Russia reporting after 2022.
- A reconciliation example: India's imports from Ukraine as reported by India vs Ukraine's exports to India as reported by Ukraine.

**Stage 1.5: Feasibility report**
Write `docs/reports/PHASE_1_FEASIBILITY_REPORT.md` with: query examples, sample raw responses (saved under `data/bronze` or `docs/reports/samples`), available fields, reporter coverage tables, classification availability, a missing-data report, the reconciliation example, the final HS codes for the oil case, and the call budget.

**Deliverables:** working environment, Spark check, saved sample data, feasibility report, updated `commodities.yaml`, `reporters.yaml`, `hs_mappings.yaml`.

**Gate:** all items in the table below.

| Requirement | Expected |
|---|---|
| Comtrade connectivity and key | Working |
| Sample raw data | Saved locally |
| Required fields and breakdown filters | Verified and documented |
| 90% reporter coverage | Calculated per commodity |
| Oil HS coverage 2015 to 2023 | Verified (or fallback decided) |
| Exporter vs importer reconciliation | Demonstrated |
| Total call budget vs API limits | Documented, and a feasible ingestion plan exists |
| PySpark hello-world | Passing |
| PostgreSQL connection | Passing |
| Dependency lock file | Generated from `pyproject.toml`; installing from it works in a fresh virtual environment |

**Completion commit and tag:** after the gate passes, commit to `main` and tag it `v0.1-phase1` (Section 14.1).

### Phase 2: Global data ingestion (size L)

**Objective:** a reliable, resumable, idempotent acquisition system.

**Stage 2.1: Clients.** `comtrade_client.py`, `world_bank_client.py`: build requests, authenticate, validate parameters, parse responses, map HTTP errors to typed exceptions, record request metadata.

**Stage 2.2: Pagination, throttling, retry.** Handle record limits and pagination; throttle to stay under limits; exponential backoff via Tenacity on timeouts, 429 and 5xx; do not retry invalid requests (other 4xx); persistent checkpoints.

**Stage 2.3: Identity, cache, idempotency.** Request hash (Section 7.2); skip completed requests; atomic file writes; status values.

**Stage 2.4: Bronze storage.** Raw responses unchanged plus sidecar metadata; raw Parquet snapshots written by the Bronze step in Phase 3.

**Stage 2.5: Runner.** `runner.py` and `scripts/run_ingestion.py`: read `ingestion.yaml` and the reporter lists, compute missing requests, execute, update checkpoints, write an ingestion run summary (counts of completed, skipped, empty, failed).

**Tests (all with mocked HTTP):** pagination, retry and backoff behaviour, permanent-failure handling, rate-limit handling, cache hit, resume after interruption, identical request identity for equivalent parameter orderings, no duplicates on rerun.

**Gate:** rerunning the same ingestion configuration makes no repeated completed requests and creates no duplicate observations; an interrupted run resumes; the full configured request set has been retrieved or each gap is documented (empty vs failed).

**Completion commit and tag:** after the gate passes, commit to `main` and tag it `v0.2-phase2` (Section 14.1).

### Phase 3: Data engineering pipeline and database (size XL)

**Objective:** turn raw observations into reliable analytical datasets and load them into PostgreSQL.

**Stage 3.1: Bronze processing.** Read raw JSON, extract fields, preserve source metadata and references, write structured Parquet. No analytical assumptions.

**Stage 3.2: Quality rules.** Implement the Silver rules in order (Section 7.5), one module per rule under `quality/`, each independently tested.

**Stage 3.3: PySpark processing.** Pandas for inspection and targeted validation; PySpark for multi-reporter deduplication, grouping and aggregation, supplier ranking, historical summaries and partitioned Parquet output. Document explicitly the difference between architectural scalability and actual distributed performance.

**Stage 3.4: Gold transformations.** The six datasets of Section 7.6, precomputed.

**Stage 3.5: Quality reporting.** Counts of raw, valid, duplicate, invalid, missing, aggregate, harmonization failures, mirror discrepancies; saved to `data/silver/quality/` and the database.

**Stage 3.6: Database schema and loading.** Alembic migrations for every table in Section 8; repositories; bulk loading via staging and upsert; constraints and indexes; loader script `scripts/load_database.py`.

**Stage 3.7: Provenance and reproducibility.** Provenance columns throughout; deterministic outputs; pipeline run summary.

**Tests:** each quality rule with crafted inputs (duplicates, aggregates, missing values, unmapped HS codes, mirror discrepancies); World rows excluded from bilateral sums; missing is not zero; Silver and Gold schemas (Pandera); rerun produces equivalent outputs; database load is idempotent; constraint violations are rejected. Spark-dependent tests are marked `@pytest.mark.spark` and run separately because Spark start-up is slow; the transformation logic is also tested on small fixtures.

**Gate:** identical inputs and configuration give equivalent outputs; no duplicate accumulation across reruns (files and database); quality report complete; database contains all Gold datasets and reference tables.

**Completion commit and tag:** after the gate passes, commit to `main` and tag it `v0.3-phase3` (Section 14.1).

### Phase 4: Trade dependency analytics (size M)

**Objective:** turn clean observations into supplier intelligence.

**Stage 4.1:** dependency and shares. **Stage 4.2:** HHI by importer, commodity, year, and historical concentration trends; shares and HHI are `NULL` when the active supplier set is empty or total imports are zero (Section 9.1). **Stage 4.3:** growth, share change, entry and exit, volatility, ranking changes. **Stage 4.4:** supplier discovery and labels (Section 9.2), importer excluded from its own pool. **Stage 4.5:** write results to Gold and PostgreSQL; query functions in `database/queries.py`.

**Tests:** hand-verifiable sample cases (a three-supplier example where shares and HHI are computed by hand); shares sum to approximately 100%; supplier labels correct; hubs flagged; Hypothesis properties for $n \ge 1$ active suppliers (shares in [0, 1], HHI between 10,000/n and 10,000); an empty supplier set and zero total imports return `NULL` shares and HHI, never 0, and the database load stores them as `NULL`.

**Gate:** every metric matches independent manual checks; analytics read from the database and reproduce Gold values.

**Completion commit and tag:** after the gate passes, commit to `main` and tag it `v0.4-phase4` (Section 14.1).

### Phase 5: Disruption simulation engine (size L)

**Objective:** a tested, deterministic simulation core.

**Stages:** 5.1 exposure (Section 9.5); 5.2 divertible export value with compatibility and unavailable handling (9.3); 5.3 weighting strategies with the zero-weight fallback (9.4); 5.4 water-filling, sorting-based, with a bisection cross-check; 5.5 post-disruption analysis (9.6); 5.6 sensitivity grid (9.7); 5.7 mathematical verification against the SciPy reference and all edge cases (9.5); 5.8 scenario persistence through `scenarios.py` and the repository layer.

**Tests:** invariants via Hypothesis (random capacities and weights satisfy $0 \le x_j \le C_j$ and $\sum_j x_j = A^*$); every edge case in the table; equality with the SciPy reference within tolerance; bisection equals sorting implementation; determinism (hash of outputs identical across runs); no import of FastAPI or SQLAlchemy in `simulation/` (a test checks imports).

**Gate:** all invariants hold; reference tests pass; sensitivity ranges produced; scenarios persist and reload identically.

**Completion commit and tag:** after the gate passes, commit to `main` and tag it `v0.5-phase5` (Section 14.1).

### Phase 5B: Thin vertical slice (size S)

**Objective:** test the API contract and give a demonstrable fallback early.

- Minimal `api/main.py` with `/health`, `/meta` and `/simulate`; CORS for the frontend origin.
- One bare `frontend/simulator.html` (or `index.html`): selectors, two sliders, a results table and one Plotly bar chart, calling the API through `js/api/client.js`.
- Run in two terminals as in Section 4.4.

**Gate:** from the browser, a user can configure a scenario and see the model's allocation. The `/simulate` schema is frozen or adjusted now, before the full UI depends on it.

**Completion commit and tag:** after the gate passes, commit to `main` and tag it `v0.5b` (Section 14.1).

### Phase 6: Historical backtesting and validation (size L)

**Objective:** measure honestly how well the model's reallocation resembles reality.

**Stages:**
- 6.1 Baseline datasets from baseline-period data only (2019 to 2021 average, and 2021-only variant); leakage assertions.
- 6.2 Experiment A: freeze the documented severity and its source in `backtesting.yaml`, then run and compare.
- 6.3 Experiment B: run the full grid (severity, beta, strategy); no parameter selection on outcomes.
- 6.4 Implement the three naive baselines (Section 9.8) and apply each only to the views where it is defined.
- 6.5 Metrics (L1, normalized L1, Spearman, Kendall, top-k overlap), separately for value and quantity, with the number of suppliers reported and explicit `not_evaluable` handling for undefined comparisons (Section 9.8).
- 6.6 Store results in `backtest_results` with configuration hash and commit; produce `docs/reports/PHASE_6_BACKTEST_REPORT.md` (configuration, baselines, severity assumptions, predicted vs observed shares, baseline comparisons, metrics, sensitivity, confounds, limitations).

**Tests:** leakage test (reading capacity from a post-baseline year raises an error); metric functions on hand-computed examples (identical vectors give 0, disjoint vectors give the maximum); reproducibility of the whole run from configuration; baselines produce valid share vectors; every undefined case ($A^* = 0$, no positive observed increase, $T' = 0$, fewer than 2 suppliers) returns a status and reason instead of a number, never 0; paired aggregation excludes non-evaluable cells and reports the evaluable count; `eval_status` and `not_evaluable_reason` are stored and `NULL` metrics are never coerced to 0 on the way to the API.

**Gate:** no post-event leakage, all experiments reproducible, every comparison reported against the defined baselines, every non-evaluable cell listed with its reason, and the report written including unfavorable findings if there are any.

**Completion commit and tag:** after the gate passes, commit to `main` and tag it `v0.6-phase6` (Section 14.1).

### Phase 7: FastAPI and interactive frontend (size XL)

**Objective:** expose the full analytical engine and build the five-screen application.

**Stage 7.1: Full API.** All endpoints of Section 10, Pydantic schemas, services layer, error model, scenario CRUD, `/backtest`, and `docs/api_reference.md`.

**Stage 7.2: Frontend foundation.** Navigation shell, layout, design tokens, API client with error handling, shared filters, loading, error and empty states, responsive CSS.

**Stage 7.3: Screen 4, the simulator (build first).** Inputs, outputs, presets, save, compare, reset, sensitivity ranges, caveat banner; debounced API calls; flow visualization (Sankey and map lines).

**Stage 7.4: Screen 2, dependency analysis.** **Stage 7.5: Screen 3, trends.** **Stage 7.6: Screen 1, overview with the MapLibre choropleth.** **Stage 7.7: Screen 5, backtesting.**

**Stage 7.8: Polish.** Transitions and animations used to clarify (for example allocation bars growing from the baseline), accessibility pass, consistent number formatting, loading skeletons, favicon and titles.

**Tests:** API tests for every endpoint (valid, invalid, edge); schema conformance; CORS; Playwright smoke tests; manual interaction checklist; screenshot review at laptop and projector sizes.

**Gate:** five functional screens; scenarios save and compare; the API reference matches the implementation; smoke tests pass; no modelling logic in the frontend.

**Completion commit and tag:** after the gate passes, commit to `main` and tag it `v0.7-phase7` (Section 14.1).

### Phase 8: Integration, reproducibility and final evaluation (size L)

**Stage 8.1: End-to-end verification.** From raw API snapshots through Bronze, Silver, Gold, PostgreSQL, analytics, simulation, API and frontend, on a clean checkout and clean database.

**Stage 8.2: Reproducibility.** Repeated ingestion, pipeline reruns, deterministic simulations and backtests, stable API outputs; the same Gold outputs from the same Bronze data.

**Stage 8.3: Demo preparation.** A database dump and small documented data snapshot kept outside Git history (or in `data/snapshots/` if small and licence-compliant); preset scenarios; cached backtest results; a rehearsed runbook of the three terminals; a plan for demo-day connectivity (test on the venue network; keep a hotspot ready, since CDN libraries and map tiles need internet).

**Stage 8.4: Documentation.** README, architecture diagram, data dictionary, database schema, API reference, methodology (math and assumptions), testing report, limitations, final evaluation report.

**Stage 8.5: Final demonstration.** Rehearse the 7 to 10 minute plan from the overview and prepare answers for expected questions: why PySpark at this volume, how capacity is defined and why it is a proxy, how leakage was prevented, what the baselines show, what the model cannot do.

**Gate:** documented startup procedure that works from a clean setup, full application running, verified outputs, and a rehearsed demonstration.

**Completion commit and tag:** after the gate passes, commit to `main` and tag it `v1.0` (Section 14.1).

### 12.1 Phase dependencies

| Phase | Requires |
|---|---|
| 2 | Phase 1 reporter lists and call budget |
| 3 | Phase 2 Bronze data |
| 4 | Phase 3 Gold datasets and database |
| 5 | Phase 4 supplier discovery and baseline tables |
| 5B | Phase 5 engine |
| 6 | Phases 4 and 5 (and historical data from Phase 3) |
| 7 | Phases 5B and 6 outputs |
| 8 | All previous phases |

### 12.2 Work order and priorities

Because every part of the project will be completed, the order matters more than cuts. Priorities are: (1) data correctness and the pipeline; (2) the simulation engine and its verification; (3) the backtest; (4) the simulator screen; (5) remaining screens; (6) polish. If a phase turns out larger than expected, extend it rather than skip its tests. The World Bank integration is the least critical dependency, so if it turns out awkward it can be completed last, since the core simulation does not depend on it.

---

## 13. Testing strategy

| Phase | Test category | What is verified |
|---|---|---|
| 1 | Feasibility | Fields, coverage, compatibility, reconciliation |
| 2 | Ingestion | Pagination, retry, caching, checkpoints, idempotency |
| 3 | Data quality | Duplicates, aggregates, missing values, HS mapping, mirror checks |
| 3 | Pipeline and database | Reproducibility, schema, idempotent loads, constraints |
| 4 | Analytics | Shares, HHI, trends against hand-computed cases |
| 5 | Mathematical | Capacity limits, conservation, determinism |
| 5 | Reference | Water-filling vs SciPy and vs bisection |
| 6 | Backtesting | No leakage, metric correctness, baselines, reproducibility |
| 5B, 7 | API | Validation, schemas, errors, CORS |
| 7 | Frontend | Smoke tests and manual checklist |
| 8 | Integration | Whole system on a clean setup |

**Conventions**

- Unit tests per function; integration tests across modules; Hypothesis for invariants.
- Mock all external HTTP. **The normal test suite never needs live Comtrade or internet.**
- Fixed small sample datasets in `tests/fixtures/`.
- Pytest markers: `slow`, `spark`, `integration`, `e2e`. The default quick run excludes `spark` and `e2e`.
- Coverage is reported with pytest-cov; aim for high coverage on `simulation/`, `analytics/`, `quality/` and `backtesting/` (these hold the logic that must be correct) and do not chase coverage numbers elsewhere.
- Optional GitHub Actions workflow running Ruff and the quick test suite on every push, and checking that `requirements.txt` is in sync with `pyproject.toml` (regenerate the lock file and fail on any difference).

---

## 14. Git and GitHub workflow

### 14.1 Single-branch workflow

- The repository has **one branch: `main`**. There are no feature, phase or release branches.
- Work directly on `main`. Small commits while you work are fine and recommended, but the required milestone is the **phase-completion commit**, made only after the phase's gate (acceptance criteria) has fully passed. Its message follows the pattern `chore(phase-N): complete <phase name>`.
- Keep `main` runnable: before any commit, run Ruff and the quick test suite; before a phase-completion commit, also run the phase's own tests, including the Spark tests where relevant.
- Tag each phase-completion commit as a bookmark (`v0.1-phase1` through `v0.7-phase7`, then `v1.0` after Phase 8). A tag is just a label on a commit, not a branch, and it gives you a verified point to return to.
- Push `main` to GitHub after every phase-completion commit, and regularly in between as a backup.
- Without branches, undo mistakes with `git revert` (a specific commit) or `git restore` (uncommitted changes), and compare against the last phase tag with `git diff <tag>`. Use `git stash` to set aside work in progress.

| Phase | Completion commit message (example) | Tag |
|---|---|---|
| 1 | `chore(phase-1): complete feasibility and environment setup` | `v0.1-phase1` |
| 2 | `chore(phase-2): complete ingestion system` | `v0.2-phase2` |
| 3 | `chore(phase-3): complete data pipeline and database` | `v0.3-phase3` |
| 4 | `chore(phase-4): complete trade analytics` | `v0.4-phase4` |
| 5 | `chore(phase-5): complete simulation engine` | `v0.5-phase5` |
| 5B | `chore(phase-5b): complete vertical slice` | `v0.5b` |
| 6 | `chore(phase-6): complete backtesting and report` | `v0.6-phase6` |
| 7 | `chore(phase-7): complete API and frontend` | `v0.7-phase7` |
| 8 | `chore(phase-8): complete integration and documentation` | `v1.0` |

### 14.2 Commit messages

| Work | Example |
|---|---|
| Setup | `chore: initialize TradeLens repository` |
| Ingestion | `feat(ingestion): implement Comtrade client with caching` |
| Quality | `feat(quality): implement duplicate and aggregate rules` |
| Pipeline | `feat(pipeline): implement silver and gold layers` |
| Database | `feat(database): add schema migrations and bulk loader` |
| Analytics | `feat(analytics): implement supplier dependency metrics` |
| Simulation | `feat(simulation): implement water-filling allocation` |
| Backtesting | `feat(backtesting): implement scenario replay and metrics` |
| API | `feat(api): add simulate and scenarios endpoints` |
| Frontend | `feat(frontend): implement disruption simulator screen` |
| Tests | `test(simulation): add scipy reference comparison` |
| Docs | `docs: add phase 1 feasibility report` |
| Phase completion | `chore(phase-3): complete data pipeline and database` |

### 14.3 Repository hygiene

Include: README with setup and two-terminal runbook, `pyproject.toml` plus the generated, pinned `requirements.txt`, `.env.example`, configuration samples, architecture diagram, documentation, tests, a small documented demo snapshot.
Exclude: API keys, `.env`, large raw datasets, virtual environments, database dumps, logs, caches.

Before committing any data snapshot to a public repository, check the UN Comtrade terms of use for redistribution; otherwise keep the repository private or provide a script that regenerates the snapshot.

---

## 15. Risk register

| Risk | Impact | Mitigation |
|---|---|---|
| Comtrade limits or coverage gaps | Missing observations, long ingestion | Phase 1 call budget; caching and resume; fallback commodities decided in Phase 1 |
| Reporter count from the 90% rule is large | Many API calls | Compute it in Phase 1; cap per commodity if needed and document the effect |
| Double counting from breakdown rows | Wrong totals | Phase 1 filter discovery (Section 7.3); tests that totals match published aggregates for a sample |
| HS revisions break series | Wrong supplier comparisons | Keep classification on every row; documented mappings; 4-digit headings where possible |
| Heading 1512 mixes oils | Mislabelled results | 6-digit 151211 and 151219; otherwise describe as the broader heading |
| Ukraine or Russia reporting gaps after 2022 | Weak observation data | Use importer-side (India) data for the observation period; flag mirror fallback |
| India calendar vs fiscal basis | Misaligned years | Confirm in Phase 1 and encode in `period_basis` |
| PySpark setup (Java, versions, Windows) | Blocked Phase 3 | Hello-world check in Phase 1; pinned versions |
| Divertible export value is assumption-driven | Overstated precision | Beta ranges, labelled as a proxy everywhere, empirical beta in v2 |
| Single backtest event has limited power | Weak validation claims | Baselines, value and quantity views, optional second event, honest reporting |
| Custom frontend takes longer than expected | Delay | Build simulator first; keep other screens structurally simple; polish last |
| Demo-day connectivity (CDN and tiles) | Blank charts or map | Test on the venue network; keep a mobile hotspot; this is an accepted trade-off, not an offline mode |
| Version drift in CDN libraries | Broken UI | Pin exact versions and use SRI hashes |
| Leakage into the backtest | Invalid claims | Assertions in code; leakage tests; configuration frozen before evaluation |
| Undefined comparisons scored as zero | Misleading evaluation, unfair credit or penalty | `not_evaluable` status with reason, paired aggregation, evaluable counts reported (Section 9.8) |
| Drift between `pyproject.toml` and `requirements.txt` | Irreproducible environment | `pyproject.toml` is authoritative; the lock file is generated; a CI or pre-commit sync check (Section 4.6) |
| Scope creep | Never finishing | Scope changes only through an explicit decision recorded in the project overview |

---

## 16. Completion checklist

**Data acquisition**
- [ ] Comtrade integration (client, pagination, retry, cache, checkpoints)
- [ ] World Bank integration
- [ ] Raw JSON and metadata stored with request identity

**Data engineering**
- [ ] Bronze, Silver and Gold layers
- [ ] All Silver quality rules implemented and tested
- [ ] HS harmonization with documented mappings
- [ ] PySpark transformations (local mode) documented honestly
- [ ] Partitioned Parquet datasets; quality reports

**Database**
- [ ] Alembic migrations and schema
- [ ] Reference, trade, analytics, simulation, operations and validation tables loaded
- [ ] Idempotent bulk loading

**Analytics**
- [ ] Dependency, HHI (`NULL` when undefined), trends
- [ ] Supplier discovery with labels and hub flags

**Simulation**
- [ ] Divertible export value with unavailable handling
- [ ] Three weighting strategies with the zero-weight fallback
- [ ] Water-filling (sorting and bisection)
- [ ] Post-disruption analysis and sensitivity ranges
- [ ] SciPy reference verification and edge-case tests

**Validation**
- [ ] Baseline datasets and leakage guards
- [ ] Experiment A and Experiment B
- [ ] Three naive baselines applied to the correct views
- [ ] `not_evaluable` handling for undefined comparisons, with reasons stored and reported
- [ ] Metrics for value and quantity; backtest report

**Application**
- [ ] FastAPI with all endpoints and an API reference
- [ ] Overview screen (with MapLibre map)
- [ ] Dependency screen
- [ ] Trends screen
- [ ] Disruption simulator (presets, save, compare, reset)
- [ ] Backtesting screen

**Finalization**
- [ ] Automated tests and Playwright smoke tests
- [ ] Dependencies managed from `pyproject.toml` with a generated lock file and a sync check
- [ ] End-to-end verification on a clean setup
- [ ] Documentation set (README, data dictionary, schema, API, methodology, testing, limitations, final report)
- [ ] Demo snapshot, presets and rehearsed runbook
- [ ] Final demonstration

---

## 17. Appendix

### 17.1 Command cheat sheet

```bash
# environment
python -m venv .venv
pip install -r requirements.txt && pip install -e . --no-deps

# dependencies: edit pyproject.toml, then regenerate the lock file
pip-compile --extra dev --output-file requirements.txt pyproject.toml
pip-sync requirements.txt && pip install -e . --no-deps

# quality
ruff check . && ruff format .

# tests
pytest                              # quick suite
pytest -m spark                     # Spark tests
pytest -m "integration"             # integration
pytest --cov=src/tradelens

# data
python scripts/check_api_access.py
python scripts/check_spark.py
python scripts/run_ingestion.py
python scripts/run_pipeline.py
python scripts/load_database.py
python scripts/run_backtest.py

# database migrations
alembic upgrade head

# run the application (two separate terminals)
uvicorn tradelens.api.main:app --reload --host 127.0.0.1 --port 8000
cd frontend && python -m http.server 5500
```

### 17.2 Illustrative Comtrade request shape

The exact endpoint, parameters and field names must be confirmed against the current UN Comtrade documentation in Phase 1. Illustratively, an annual goods query takes the form:

```
GET https://comtradeapi.un.org/data/v1/get/C/A/HS
    ?reporterCode=<M49 code>
    &partnerCode=<M49 code, 0 for World>
    &period=2021
    &cmdCode=151211
    &flowCode=M          # M = imports, X = exports
Header: Ocp-Apim-Subscription-Key: <your key>
```

Country codes are numeric M49-style codes in Comtrade; build the reference table from the official reporter and partner lists, not from memory.

### 17.3 HS codes in scope

| Code | Description | Role |
|---|---|---|
| 151211 | Sunflower-seed or safflower oil, crude | Primary backtest |
| 151219 | Sunflower-seed or safflower oil, other | Primary backtest |
| 3102 | Nitrogenous fertilizers | Dependency and simulation |
| 3105 | Mixed fertilizers | Dependency and simulation |
| 2709 | Crude petroleum | Hard case for the divertible-export proxy |
| 8542 | Electronic integrated circuits | Data quality showcase (hubs, partner coding) |
| 1511 (optional) | Palm oil | Substitution discussion |
| 1512 (fallback) | Edible oil heading | Only if 6-digit coverage is unusable |

### 17.4 Documentation set to maintain

`README.md`, `docs/architecture.md`, `docs/data_dictionary.md`, `docs/database_schema.md`, `docs/api_reference.md`, `docs/methodology.md`, `docs/testing_strategy.md`, `docs/limitations.md`, `docs/reports/PHASE_1_FEASIBILITY_REPORT.md`, `docs/reports/PHASE_6_BACKTEST_REPORT.md`, and a final evaluation report.

### 17.5 First actions

1. Create the repository, environment and database (Stage 1.1).
2. Run the Spark hello-world and fix any environment problem immediately.
3. Pull India's HS 151211 and 151219 imports for 2015 to 2023 and save the raw responses.
4. Pull the exporter-side data needed for the Ukraine-to-India reconciliation.
5. Write the feasibility report and freeze the Phase 1 decisions.

Do not build the full ingestion pipeline until the Phase 1 gate has passed.