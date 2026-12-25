# TradeLens: Project Overview

**A Global Trade Dependency Analytics and Supply Disruption Simulation Platform**

Course: Advanced Data Engineering
Document type: Project overview and frozen scope (v1.1)
Status: Scope frozen. Phase 1 (API feasibility spike) is next.

**Revision history**

- **v1.1:** (1) Sunflower/safflower oil analysis moved to 6-digit HS 151211 and 151219, since heading 1512 also covers other oils. (2) "Capacity" is now described as potentially divertible export value, with explicit data-compatibility and "unavailable" rules. (3) Backtesting split into scenario replay and out-of-sample evaluation so severity is not derived from the outcome period. (4) Reporter selection changed to a data-driven 90% export-coverage rule. (5) PySpark justification tightened. (6) Additional Phase 1 checks and acceptance criteria added.
- **v1.0:** Initial frozen scope.

---

## Table of Contents

1. Introduction
2. Why this project exists
3. Problem statement
4. Research gaps
5. Research questions
6. Objectives
7. Frozen scope and key decisions
8. Data sources
9. System architecture
10. Core modules
11. Analytical and mathematical models
12. Divertible export value (capacity) derivation method
13. Historical backtesting design
14. Database design
15. Technology stack
16. Application design (API and frontend)
17. Testing and evaluation
18. Limitations
19. Risks and mitigations
20. Deliverables
21. Development phases
22. Demonstration plan
23. Decision log
24. Glossary

---

## 1. Introduction

International trade connects countries through a dense network of import and export relationships. For many commodities, a country sources a large share of its imports from a handful of suppliers. When one of those suppliers is disrupted by war, sanctions, export bans, natural disasters or economic shocks, the importing country may face shortages, price pressure and industrial slowdowns.

Detailed public trade records exist, notably through the United Nations Comtrade database, but turning those records into usable insight is hard. The data is spread across reporting countries, commodity classifications and years. It contains duplicates, aggregate rows, classification revisions, missing values and reporting inconsistencies. Even after cleaning, totals alone do not reveal who depends on whom, or what could happen if a key supplier were removed.

**TradeLens** is an API-driven data engineering and analytics platform that addresses this gap. It:

- ingests multi-country trade data from UN Comtrade and economic indicators from the World Bank,
- processes it through a layered Bronze, Silver and Gold pipeline,
- measures supplier dependency and concentration,
- discovers alternative suppliers from global export activity,
- simulates supply disruptions using a deterministic, capacity-constrained allocation model (water-filling), and
- evaluates that model against a documented historical disruption.

The results are presented through an interactive, custom-built web application that lets a user configure a hypothetical disruption and see the outcome immediately.

**One-line description:** An API-driven data engineering and analytics platform that analyzes global commodity trade dependencies, identifies alternative suppliers, and simulates the potential impact of international supply disruptions using capacity-constrained allocation and historical trade validation.

---

## 2. Why this project exists

### 2.1 Real-world motivation

Recent events have shown how fragile concentrated supply can be. Examples include the 2022 disruption of Black Sea sunflower oil and fertilizer exports, semiconductor shortages, and energy supply shocks. Governments, procurement teams and researchers need to know quickly which imports are most exposed and where substitute supply could realistically come from.

### 2.2 Academic motivation

The project is for an Advanced Data Engineering course. It is designed to demonstrate, in one coherent system:

- reliable, resumable and idempotent API ingestion,
- a layered (medallion) data architecture,
- data quality engineering on messy international data,
- batch processing with PySpark,
- relational storage and analytical querying with PostgreSQL,
- separation of analytics logic from the presentation layer, and
- rigorous testing and validation.

### 2.3 Intellectual motivation

Most trade tools stop at describing the past. TradeLens goes further by posing a scenario question ("what if supplier X is disrupted?") and then checking its own answers against what actually happened. That validation step is what turns a dashboard into an analytical study.

---

## 3. Problem statement

Countries depend on foreign suppliers for commodities ranging from electronics and energy to fertilizers and edible oils. Over-reliance on a small number of suppliers creates vulnerability. Existing trade datasets describe these relationships in great detail, but identifying the vulnerabilities requires more than reading import and export totals.

The specific challenges are:

1. **Fragmented trade information.** Data is spread across reporters, partners, commodities, years and classification versions.
2. **Hidden supplier concentration.** Aggregate imports can look diversified while individual commodities depend heavily on one or two suppliers.
3. **Limited alternative supplier visibility.** An importer may have no historical trade with countries that are nonetheless major global exporters of a commodity.
4. **Uncertain alternative supply availability.** Historical exports do not directly reveal how much extra supply a country could provide during a disruption.
5. **No scenario-based analysis.** Standard statistics do not estimate how affected imports could be redistributed among alternatives.
6. **Data quality problems.** Duplicate records, World aggregate rows, classification revisions, missing data, re-exports and mirror-data discrepancies can distort any analysis built on the raw data.
7. **No validation of scenario models.** Scenario tools are rarely tested against real historical disruptions, so their credibility is unknown.

**Problem in one sentence:** There is no reproducible, validated way to take raw multi-country trade data and answer "how exposed is this importer to this supplier, and where could the lost supply plausibly come from?"

---

## 4. Research gaps

The following gaps motivate the design. They are stated as gaps in typical practice and tooling rather than as claims about any specific paper, and they should be checked against the literature during the report-writing stage.

1. **Descriptive tools without scenario modelling.** Many trade dashboards show shares, rankings and trends but do not let a user simulate a supplier loss.
2. **Capacity is usually assumed, not estimated.** Where alternative sourcing is modelled, available capacity is often treated informally or as equal to total world exports. Using an exporter's sales to destinations other than the importer, scaled by an explicit diversion factor, is a more defensible proxy, provided it is described honestly as potentially divertible export value rather than spare production capacity.
3. **Potential suppliers are overlooked.** Analyses often consider only an importer's existing partners and ignore large global exporters with no prior bilateral relationship.
4. **Scenario outputs are rarely backtested.** Simulated reallocation is seldom compared with observed subsequent trade, and when it is, naive baselines are often missing, so a "good" result cannot be interpreted.
5. **Look-ahead bias.** Capacity and weights are sometimes estimated using data from after the event being studied. Strict baseline-only estimation is needed for an honest test.
6. **Data engineering is treated as a side issue.** Trade analytics often hides the cleaning decisions (aggregates, duplicates, HS revisions, missing values, re-export hubs) that materially change results. Making these decisions explicit, tested and reproducible is itself a contribution.
7. **Single-point estimates hide uncertainty.** Because capacity depends on assumptions, results should be shown as ranges over the assumption (sensitivity), not as one number.

**TradeLens' positioning:** it combines global trade data engineering, supplier dependency analytics, constrained disruption simulation and historical validation in one reproducible system.

---

## 5. Research questions

**RQ1 (Dependency).** How concentrated are India's imports, by supplier, for the selected commodities, and how has that concentration changed from 2015 to 2023?

**RQ2 (Discovery).** Which global exporters not currently among an importer's main suppliers are the largest potential alternatives for each commodity, once the importer's own purchases are excluded from their exports?

**RQ3 (Simulation).** When a major supplier is disrupted at a given severity, how much of the affected import value can be reallocated under capacity constraints, how much remains unmet, and how does supplier concentration (HHI) change?

**RQ4 (Sensitivity).** How sensitive are reallocation and unmet-import estimates to the diversion factor beta and to the choice of allocation weighting strategy?

**RQ5 (Validation).** Using only baseline-period information, (a) which alternative suppliers does the model predict will fill the gap left by Ukraine in India's sunflower and safflower oil imports, and how closely do those predicted shares match the observed 2022 to 2023 replacement shares; and (b) across a predefined range of severity levels, does the capacity-constrained model outperform simple baselines, without severity being derived from the outcome period?

**RQ6 (Data engineering).** Can the pipeline ingest, clean and harmonize multi-reporter trade data reproducibly (idempotent reruns, no double counting of aggregates, no silent zero-filling of missing data), and what share of records is affected by each data quality rule?

---

## 6. Objectives

1. Collect international trade records across multiple reporting countries, commodities and years.
2. Integrate trade data with relevant World Bank indicators (supplementary).
3. Build a reliable, reproducible, multi-stage data engineering pipeline.
4. Handle duplicate records, aggregate observations, classification differences and missing data.
5. Store processed data in structured, queryable formats (Parquet and PostgreSQL).
6. Identify major global exporters for each selected commodity.
7. Calculate import dependency and supplier concentration by importer and commodity.
8. Analyze historical growth and changes in supplier relationships.
9. Estimate the potentially divertible export value of alternative suppliers from global export activity and explicit diversion assumptions.
10. Simulate supplier disruptions using deterministic, capacity-constrained allocation.
11. Compare baseline and post-disruption trade structures.
12. Evaluate simulation results against observed historical trade changes, including against naive baselines.
13. Present everything through an interactive, custom web application suitable for a live demonstration.

---

## 7. Frozen scope and key decisions

| Parameter | Decision |
|---|---|
| Primary demonstration importer | India |
| Additional importers | About 5 major trading economies (for example China, USA, Germany, Japan, Brazil) |
| Exporter reporters | Additional exporters needed to cover at least 90% of observed global exports of each selected commodity (needed for divertible export estimation) |
| Total reporters | Determined by the coverage rule; an estimate of roughly 25 to 40, not a fixed total, to be confirmed against API limits in Phase 1 |
| Years | 2015 to 2023 (subject to API coverage; confirmed in Phase 1) |
| Classification level | HS 4-digit headings for the main analysis; 6-digit codes where needed (HS 151211 and 151219 for sunflower/safflower oil). Classification versions are preserved and mappings documented, since 4-digit headings reduce but do not eliminate HS revision issues |
| Commodities | HS 151211 and 151219 (sunflower or safflower oil), 3102 (nitrogenous fertilizers), 3105 (mixed fertilizers), 2709 (crude petroleum), 8542 (integrated circuits). Optional: 1511 (palm oil). Fallback for the oil case: heading 1512, described as the broader edible-oil heading |
| Trade directions | Imports and exports |
| Main analytical unit | Importer x commodity x supplier x year |
| Main simulation | Disruption of one supplier for one commodity |
| Processing | Batch (Python, Pandas, PySpark) |
| Divertible-export factor beta | Uniform beta in v1 with sensitivity bands (5%, 10%, 25%); empirical per-supplier beta in v2 |
| Weighting strategies | Global export share, historical importer share, hybrid |
| Backtest event | Russia-Ukraine 2022, India's sunflower and safflower oil imports (HS 151211 and 151219) |
| Backtest design | Two experiments: scenario replay with independently documented severity, and out-of-sample evaluation with predefined severity levels and an allocation-share test (see Section 13) |
| Backtest baselines | Three naive baselines (see Section 13) |
| Frontend | Custom HTML, CSS and JavaScript (replaces Streamlit) |
| Docker | Dropped for now |
| PySpark | Retained as a learning and architecture choice, expected to matter if volume grows |
| Orchestration | None initially; Prefect or Airflow only if scheduling becomes necessary |

**Reporter selection rule:** include India, the selected major importers, and the additional exporter reporters required to cover at least 90% of observed global exports for each selected commodity. The reporter count follows from this rule and may exceed the estimate above, so it is checked against API limits in Phase 1.

**Scope rule:** the scope must not expand just to collect more records. Commodity codes and years are confirmed after the Phase 1 coverage check, and fallback commodities are chosen in advance in case coverage is poor.

**Why these commodities**

| HS | Commodity | Role in the project |
|---|---|---|
| 151211 / 151219 | Sunflower or safflower oil | Backtest case with dominant Ukraine/Russia supply (heading 1512 also covers cottonseed oil, so 6-digit codes are used) |
| 3102 | Nitrogenous fertilizers | Concentrated supply, geopolitical exposure |
| 3105 | Mixed fertilizers | Same, plus a second fertilizer stream |
| 2709 | Crude petroleum | Large and strategic; a deliberately hard case for the capacity proxy (a limitations demonstration) |
| 8542 | Integrated circuits | Re-export hubs and partner coding issues make it a data quality showcase |
| 1511 (optional) | Palm oil | Natural substitute for 1512, used to discuss cross-commodity substitution limits |

Cereals and pharmaceuticals were dropped from the initial scope because India imports little wheat and is a net exporter of pharmaceuticals, so neither yields an interesting dependency story.

---

## 8. Data sources

### 8.1 UN Comtrade (primary)

Provides reporter and partner countries, commodity codes and classifications, import and export flows, annual or monthly periods, trade value and, where available, quantity. This is the source of all observations used by the dependency and disruption models.

### 8.2 World Bank indicators (supplementary)

GDP, GDP per capita, population, trade as a percentage of GDP and similar indicators give economic context. The core simulation must still run if an indicator is missing. If time becomes tight, this integration is the first item to cut.

### 8.3 Acquisition principles

- Build a cached, resumable ingestion system.
- Preserve original API responses and record query metadata.
- Do not assume unrestricted API access or that every country, year and commodity will be available.
- Never depend on live API calls during the demo.
- Confirm in Phase 1 whether Ukraine and Russia report consistently to Comtrade after 2022, and rely on importer-side (India) data for the observation period where needed.
- Confirm whether India's records are on a calendar-year or fiscal-year basis, and align years accordingly.

---

## 9. System architecture

TradeLens uses a layered batch-processing architecture.

```
External sources:  UN Comtrade API        World Bank API
                          |                     |
                    Python ingestion (cache, retry, checkpoint)
                                |
BRONZE   Raw JSON responses, request metadata, raw Parquet snapshots, ingestion logs
                                |
                    Validation and cleaning (Pandas, PySpark)
                                |
SILVER   Deduplicated, validated, harmonized HS, normalized periods/units, DQ results
                                |
                    PySpark transformations and aggregations
                                |
GOLD     Import dependency, supplier concentration, exporter rankings,
         trends, simulation inputs, backtest datasets
                                |
              PostgreSQL (structured storage and queries)
                                |
              Analytics and simulation engine (Python modules)
                                |
              FastAPI service (proposed)  -->  JSON
                                |
              HTML / CSS / JavaScript frontend
```

### Design principles

- Raw data always remains available for reprocessing.
- Transformations are reproducible.
- Re-running an ingestion job never creates duplicate observations (idempotency).
- Every dataset has a clear classification and reporting period.
- Data quality checks run before analytical outputs are published.
- Simulation logic is separate from the application layer, so it can be tested independently.
- The application reads only precomputed data, never live Comtrade responses.

---

## 10. Core modules

### Module 1: Global trade data ingestion

Retrieves bilateral and global exporter observations for the selected reporters, partners, commodities and years. Handles pagination and record limits, caches responses, retries on failure, resumes from checkpoints, and records timestamps, query parameters and provenance. Output: raw JSON and Parquet with ingestion metadata.

### Module 2: Data quality and harmonization

Validates required fields and types, identifies missing and invalid observations, removes duplicates, separates World aggregate rows from bilateral rows, classifies country and special partner codes, harmonizes HS versions through correspondence mappings, flags possible mirror-data discrepancies, and records re-export and reporting limitations.

**Hard rule:** World aggregate rows are never added to their constituent bilateral rows. Missing values are never silently treated as zero.

### Module 3: Layered data engineering pipeline

Implements Bronze, Silver and Gold layers with Parquet storage and partitioning, PySpark transformations, batch aggregation, incremental ingestion, idempotent reruns, automated quality tests and PostgreSQL loading.

### Module 4: Trade dependency analytics

Computes total imports by commodity, import share by supplier, largest-supplier and top-three dependency, HHI, historical supplier rankings and changes over time. Output: a supplier dependency profile per importer and commodity.

### Module 5: Global supplier discovery

Retrieves global exporter observations, ranks exporters, excludes the disrupted supplier, estimates potentially divertible export value (the capacity cap) and computes allocation weights. Distinguishes **historical suppliers** (already supplying the importer) from **potential suppliers** (identified via global export activity). Output: a ranked list of alternative suppliers with their estimated divertible export value.

### Module 6: Disruption simulation engine

Takes the importer, commodity, baseline year, disrupted supplier, severity, diversion assumptions and weighting strategy, then calculates affected imports, identifies alternatives, estimates divertible export value, runs water-filling, computes reallocated and unmet imports, and recalculates supplier shares and HHI. Output: a baseline-versus-simulation comparison.

### Module 7: Historical backtesting and validation

Establishes a pre-disruption baseline, runs the simulation using only baseline information, retrieves subsequent actual trade, compares predicted with observed changes and computes error and ranking metrics. Output: a validation report.

### Module 8: Interactive trade intelligence application

A custom web application with five screens (Section 16).

---

## 11. Analytical and mathematical models

| Model | Purpose |
|---|---|
| Import dependency | Quantify supplier dependence |
| HHI concentration | Measure supplier concentration |
| Historical trend analysis | Measure import and supplier growth and volatility |
| Divertible export value | Estimate the cap on what each alternative supplier could redirect |
| Disruption exposure | Calculate affected import value |
| Water-filling allocation | Allocate affected imports under capacity limits |
| Post-disruption analysis | Measure remaining imports and new concentration |
| Historical backtesting | Compare simulated and observed changes |

**Import dependency (share of supplier s):**

$$D_{s,c,t} = \frac{I_{s,c,t}}{\sum_j I_{j,c,t}}$$

**Supplier concentration:**

$$HHI = 10{,}000 \sum_s D_s^2$$

**Affected imports (severity r in [0, 1]):**

$$L = I_s \times r$$

**Potentially divertible export value of supplier j (used as its capacity cap in the allocation):**

$$C_j = \beta_j \, W_{j,c,t}^{(-i)}$$

where $W_{j,c,t}^{(-i)}$ is supplier j's reported exports of commodity c in year t to all destinations other than importer i.

**Maximum feasible reallocation:**

$$A^* = \min\left(L, \sum_j C_j\right)$$

**Water-filling allocation** with weights $w_j$:

$$x_j = \min(C_j, \lambda w_j), \quad \text{with } \lambda \text{ chosen so that } \sum_j x_j = A^*$$

**Unmet imports:**

$$U = L - A^*$$

**Post-disruption concentration:**

$$HHI' = 10{,}000 \sum_j (p'_j)^2$$

where $p'_j$ are supplier shares after removing the lost volume and adding the reallocated volumes $x_j$.

**Implementation note.** Water-filling is a bounded proportional allocation. Because the total allocated is monotonic in $\lambda$, $\lambda$ can be found exactly by sorting suppliers by $C_j / w_j$ and filling progressively, or by bisection. The result is deterministic. It is verified against a quadratic-programming reference.

---

## 12. Divertible export value (capacity) derivation method

This is the most assumption-heavy part of the model, so it is specified explicitly. Throughout the project the quantity $C_j$ is called **potentially divertible export value**, not additional production capacity. Redirecting exports that currently go to other buyers does not create new supply, and it could reduce supply to those buyers.

### 12.1 Exporter-side base

$$W_{j}^{(-i)} = X_{j,\text{World}} - X_{j,i}$$

computed from exporter j's own reported data for the baseline year only. Compatibility rules:

- Both observations must come from the same reporter, year, commodity classification version and trade flow (exports).
- World aggregate records stay separate from bilateral records at all times.
- If either observation is unavailable or inconsistent, the divertible export value for that supplier is flagged as **unavailable**. It is never calculated silently and never treated as zero.
- Mirror data (importers' reports of imports from j) may be used as a fallback only when explicitly flagged as such.

### 12.2 Candidate pool

- The exporters needed to cover at least 90% of observed global exports of the commodity (the same rule that drives reporter selection, Section 7).
- Excluding the disrupted supplier.
- Excluding a user-configurable exclusion list (for example sanctioned or otherwise unavailable countries).
- Flagging known re-export hubs (such as Hong Kong, Singapore and the Netherlands). By default they are excluded or capped, since their exports may not represent additional production.

### 12.3 Diversion factor beta

- **v1:** a single uniform beta as a scenario parameter, with a sensitivity band at 5%, 10% and 25%. Results are reported as ranges. These values are fixed in advance and are not tuned on any evaluation period.
- **v2:** an empirical beta per supplier, calibrated from pre-baseline years only (for example, a high percentile of that supplier's historical year-over-year export growth, bounded to a sensible range).

### 12.4 Allocation weights

Three user-selectable strategies:

1. **Global export share:** weight proportional to $W_j^{(-i)}$.
2. **Historical importer share:** weight proportional to supplier j's share in the importer's own past imports (with a small prior for new suppliers).
3. **Hybrid:** $w_j = \alpha \cdot w_j^{\text{hist}} + (1-\alpha) \cdot w_j^{\text{global}}$.

### 12.5 Position on uncertainty

Potentially divertible export value is a scenario-based proxy, not verified spare capacity. The interface and report always present it that way, and results are shown across the beta band rather than as a single number.

---

## 13. Historical backtesting design

### 13.1 Primary case

**Russia-Ukraine 2022, India's imports of sunflower and safflower oil (HS 151211 and 151219).** Ukraine was the dominant supplier, and the shock is widely documented. The 4-digit heading 1512 also includes cottonseed oil, which is why the 6-digit codes are used. If 6-digit coverage proves unusable in Phase 1, the experiment falls back to heading 1512 and is described as covering the broader edible-oil heading, not sunflower oil alone.

| Item | Setting |
|---|---|
| Baseline | Average of 2019 to 2021 (with a 2021-only variant) |
| Observation | Actual 2022 and 2023 trade |
| Capacity and weights | Derived from baseline-period data only |
| Configuration | All experiment settings (severity levels, beta values, weighting strategies, metrics) recorded in a configuration file before any comparison with observed outcomes is run |

### 13.2 Two separate experiments

Deriving severity from the observed fall in Ukraine's share would use the outcome period as an input, so the result would not be an independent prediction. The evaluation is therefore split into two experiments with different severity inputs.

| Experiment | Severity input | Purpose |
|---|---|---|
| A. Scenario replay | An independently documented disruption assumption, taken from external documentation of the disruption and not computed from India's post-event trade data. The value and its source are recorded before comparison. | Reconstruct a historical scenario |
| B. Out-of-sample evaluation | Predefined severity levels (for example 25%, 50%, 75% and 100%), fixed in advance, without using subsequent trade outcomes | Evaluate model behaviour |

Experiment B also includes an **allocation-share test**: it asks only "who fills the gap?" by comparing the predicted allocation shares across alternative suppliers with the observed shares of the replacement volume (the increases in each supplier's imports from baseline to observation, normalized). Because it compares shares rather than magnitudes, it does not depend on the severity level.

Rules that apply to both experiments:

- Capacity, beta, alpha and weights are never set or adjusted using post-event data.
- Results are reported for every severity level, beta value and weighting strategy. The best-fitting setting is never selected afterwards and presented as a prediction.
- The backtest tests resemblance to observed trade, not causality.

### 13.3 Metrics

- L1 distance between predicted and observed share changes across alternative suppliers (and a normalized version).
- Rank agreement on top-k alternative suppliers (Spearman or Kendall, plus top-k overlap).
- Results reported separately for trade value and trade quantity (kg).
- Results reported across the beta sensitivity band and the severity grid.

### 13.4 Baselines the model must be compared against

1. Reallocate proportionally to the importer's existing supplier shares.
2. Global export shares with no capacity caps.
3. No change in the supplier mix.

A good error number is only meaningful relative to these baselines.

### 13.5 Known confounds to discuss

Price spikes, demand changes, substitution into other oils (such as palm oil), re-exports, and the fact that annual data cannot capture within-year dynamics. A specific example: Ukrainian exports fell sharply in spring 2022 and then partly recovered, so a single annual severity figure is a rough summary. This is another reason the allocation-share test, which does not depend on severity, is included.

### 13.6 Optional stretch case

India's crude oil imports from Iran after the 2019 end of US sanctions waivers (HS 2709). It is a clean supplier-specific shock but is confounded by COVID in 2020 data, and crude oil is a hard case for the divertible-export proxy.

---

## 14. Database design

PostgreSQL stores structured observations, reference data, analytical outputs and scenario records.

| Table | Purpose |
|---|---|
| `countries` | Country codes and names |
| `commodities` | Commodity codes and descriptions |
| `hs_classifications` | Classification versions and mappings |
| `trade_records` | Cleaned trade observations |
| `economic_indicators` | World Bank country indicators |
| `supplier_metrics` | Dependency and concentration metrics |
| `global_exporter_metrics` | Global supplier rankings and export values |
| `disruption_scenarios` | User-defined simulation parameters |
| `scenario_allocations` | Supplier-level allocation results |
| `scenario_results` | Aggregate simulation outputs |
| `ingestion_runs` | Pipeline execution and provenance metadata |
| `data_quality_results` | Validation and reconciliation outcomes |
| `backtest_results` | Historical simulation evaluation |

**Storage strategy**

- JSON preserves original API responses.
- Parquet stores raw snapshots and processed analytical datasets.
- PostgreSQL stores normalized relational data and query-ready outputs.

This keeps PostgreSQL from becoming a dumping ground for raw responses. A small cached Parquet snapshot also serves as a fallback so the application can still run for a demo if the database is unavailable.

---

## 15. Technology stack

| Layer | Technology | Role |
|---|---|---|
| Language | Python | Ingestion, pipeline coordination, simulation logic |
| Data handling | Pandas | Validation and smaller transformations |
| Batch processing | PySpark | Multi-reporter transformations and aggregations (architected for scale, run in local mode at current volume) |
| Storage | PostgreSQL, Parquet, JSON | Relational storage, analytical snapshots, raw responses |
| API layer (proposed) | FastAPI | Serves analytics and simulation results as JSON |
| Frontend | HTML, CSS, JavaScript | Custom interactive interface |
| Charts and maps (proposed) | Plotly.js or ECharts; MapLibre or ECharts maps | Interactive charts, Sankey and flow views |
| Orchestration | None initially | Prefect or Airflow only if needed later |

**Reproducibility without Docker:** a pinned `requirements.txt`, a Makefile or run script, locally installed PostgreSQL and a README with exact startup steps. Docker Compose can be reintroduced later without changing the design.

**On PySpark:** Pandas handles initial validation and smaller transformations, while PySpark implements the reusable multi-reporter batch layer in local mode. The current dataset does not require distributed processing, and the documentation must not claim that it does. At the current scope (a few dozen reporters, five commodities, nine years) the data is small enough for Pandas or DuckDB. PySpark is retained deliberately as a learning and architecture choice, and so the pipeline is ready if the scope grows to more reporters, 6-digit HS codes or monthly data.

---

## 16. Application design (API and frontend)

### 16.1 Why a custom frontend

A custom HTML, CSS and JavaScript interface gives full control over layout, animation and interactivity, including live-updating sliders and animated flow visualizations that are hard to achieve in a script-rerun framework.

### 16.2 What this requires

A browser cannot query PostgreSQL or run the Python simulation directly, so a thin backend API sits between them. The water-filling engine stays a plain Python module that the API calls, which keeps it independently testable.

Proposed endpoints:

- `GET /meta` (importers, commodities, years, suppliers)
- `GET /overview`
- `GET /dependency?importer=&commodity=&year=`
- `GET /trends?importer=&commodity=`
- `POST /simulate`
- `GET /backtest`
- `GET /scenarios` and `POST /scenarios`

### 16.3 Screens

| Screen | Question answered |
|---|---|
| 1. Global overview | Who trades what, and how much? |
| 2. Dependency analysis | Which suppliers does a country depend on? |
| 3. Historical analysis | How have those relationships changed? |
| 4. Disruption simulator | What happens if a supplier is disrupted? |
| 5. Backtesting | How closely did the simulated response resemble observed changes? |

### 16.4 Disruption simulator (centerpiece)

**Inputs:** importer, commodity, baseline year, disrupted supplier, severity slider, beta slider, weighting strategy, optional exclusion list.

**Outputs:** baseline import value, disrupted supplier's share, affected import value, alternative suppliers with estimated divertible export value, allocation per supplier, unmet imports, baseline and simulated HHI, a redirected-flow visualization, and a saved-scenario list for side-by-side comparison. Preset scenario buttons (for example, "India loses China in ICs at 50%") ensure the demo never stalls.

### 16.5 Demo robustness rules

- The application reads only precomputed Gold and PostgreSQL data.
- One command starts the API and serves the frontend.
- A cached snapshot is available as a fallback.
- Live ingestion is shown only on a small, pre-tested example.

### 16.6 Build order

Pipeline, analytics, simulation, API, then interface. Within the interface, finish the simulator first and keep the other four screens simpler.

---

## 17. Testing and evaluation

| Dimension | Evaluation |
|---|---|
| Data engineering | Ingestion reliability, resumability, idempotency, data quality |
| Analytical correctness | Dependency, HHI, growth and aggregation verification |
| Simulation correctness | Capacity limits, conservation, determinism |
| Historical validity | Allocation error and supplier ranking agreement versus baselines |

**Essential simulation invariants**

$$0 \le x_j \le C_j, \qquad \sum_j x_j = A^*, \qquad U = L - A^*$$

**Additional tests**

- Supplier shares sum to approximately 100%.
- World aggregate rows are excluded from bilateral sums.
- Repeated pipeline runs create no duplicates.
- Missing data is not silently interpreted as zero.
- The water-filling result matches the quadratic optimization reference.
- Identical inputs produce identical scenario results.
- Baseline capacity and weights use no data from after the baseline period.
- Divertible export value is flagged as unavailable (not computed, not zero) when the exporter's World and bilateral observations are missing or incompatible.
- Severity levels in the out-of-sample experiment are fixed in configuration and are not derived from outcome-period trade data.
- API responses conform to the documented schema.

---

## 18. Limitations

TradeLens explicitly acknowledges that it:

- assumes fixed commodity demand during the simulated disruption,
- does not model price changes or market equilibrium,
- does not model substitution between commodities,
- does not account for shipping routes, freight costs or delays,
- does not observe actual spare production or export capacity,
- treats redirected exports as potentially divertible, although diverting existing exports from other destinations could reduce supply to those destinations and is not additional production,
- treats historical trade patterns as evidence, not guarantees of future behavior,
- may be affected by re-exports and trading hubs,
- depends on the completeness and consistency of international reporting, and
- uses annual data that cannot capture every short-term disruption.

The capacity model is the most important caveat: estimated divertible exports are a scenario-based proxy, not verified available supply.

---

## 19. Risks and mitigations

| Risk | Mitigation |
|---|---|
| Comtrade API limits or coverage gaps | Real feasibility spike in Phase 1; caching and resumable ingestion; fallback commodities decided in advance |
| Scope too large for the time available | Cut order: World Bank integration, then extra dashboard screens, before touching backtesting |
| Capacity proxy is assumption-driven | Sensitivity bands, ranges instead of point estimates, empirical beta in v2 |
| Backtest has limited statistical power (one event) | Naive baselines, value and quantity views, optional second case, honest discussion of limits |
| Custom frontend consumes time | Build the simulator screen first; keep other screens simple; polish last |
| Demo failure | Precomputed data, cached snapshot fallback, preset scenarios, single start command |
| Spark questioned as unnecessary | Defend as an architectural and learning choice; show how the pipeline scales |
| HS revision breaks series | Use 4-digit headings where possible and 6-digit codes only where needed; preserve classification versions; document correspondence handling; flag affected codes |
| Heading 1512 mixes several oils | Use 6-digit 151211 and 151219; verify availability across years; otherwise describe results as the broader heading |
| Post-2022 reporting gaps for Ukraine or Russia | Use importer-side (India) data for the observation period; flag mirror-data use |
| Year basis mismatch (calendar vs fiscal) | Confirm India's reporting basis in Phase 1 and align periods |
| Reporter count exceeds API limits | Apply the 90% coverage rule with a per-commodity cap decided after Phase 1 coverage report |

---

## 20. Deliverables

1. A working multi-country trade data ingestion pipeline.
2. A documented Bronze, Silver and Gold architecture.
3. Cleaned and harmonized Parquet datasets.
4. A PostgreSQL database with analytical tables.
5. PySpark-based trade processing and aggregation.
6. A supplier dependency and concentration engine.
7. A global alternative-supplier discovery module.
8. A tested water-filling simulation engine with a quadratic-programming reference check.
9. A historical backtesting experiment and evaluation report.
10. A backend API (proposed: FastAPI) with a short API reference.
11. An interactive HTML, CSS and JavaScript application with five screens, including a user-configurable disruption simulator and saved scenarios.
12. Technical documentation: architecture diagram, data dictionary, testing report and README with run instructions.
13. A reproducible demonstration setup (without Docker initially).

---

## 21. Development phases

1. **Phase 1: Research and feasibility.** A spike, not the full pipeline. It must answer: Can Comtrade provide India's HS 151211 and 151219 imports? Can global exporter totals and bilateral exports be retrieved for the same commodity and years? Are reporter and partner records consistently available? Can a comparable historical dataset be built for the backtest? Can enough data be retrieved within API limits? Acceptance criteria before Phase 2:
   - a successful API query for the selected baseline data;
   - sample raw responses saved locally;
   - a verified list of available fields and classification metadata;
   - a working exporter-versus-importer reconciliation example;
   - a preliminary dataset coverage report (including India's year basis and Ukraine/Russia reporting after 2022);
   - a final decision on the exact sunflower/safflower oil HS codes.
2. **Phase 2: Global data ingestion.** API clients, caching, retries, checkpoints, raw JSON and metadata storage.
3. **Phase 3: Data engineering pipeline.** Bronze, Silver and Gold layers, validation and harmonization, Parquet partitioning, Pandas and PySpark, PostgreSQL loading.
4. **Phase 4: Trade analytics.** Dependency, HHI, growth and volatility, exporter rankings, validation of results.
5. **Phase 5: Disruption simulation.** Capacity estimation, water-filling, scenario persistence, quadratic-programming validation, HHI comparison, sensitivity analysis.
6. **Phase 6: Historical backtesting.** Baseline data, simulation, comparison with actual data and naive baselines, metrics, documentation of discrepancies.
7. **Phase 7: API and interactive application.** Endpoints, the five screens (simulator first), configurable scenarios, comparisons.
8. **Phase 8: Integration and final evaluation.** End-to-end tests, reproducibility check, documentation, demonstration preparation.

---

## 22. Demonstration plan

A 7 to 10 minute live demonstration:

| Time | Demonstration |
|---|---|
| 0 to 1 min | Explain the trade dependency problem |
| 1 to 2 min | Show API ingestion and raw data |
| 2 to 3 min | Show cleaning, quality checks and the processing layers |
| 3 to 4 min | Show supplier dependency and HHI |
| 4 to 6 min | Run a live disruption scenario (let the professor choose) |
| 6 to 7 min | Explain water-filling allocation and the unmet-import estimate |
| 7 to 9 min | Show backtesting against baselines |
| 9 to 10 min | Discuss limitations and conclusions |

The strongest moment is letting the faculty member pick a commodity and supplier, set the severity, and watch the model respond.

---

## 23. Decision log

| Decision | Outcome | Reason |
|---|---|---|
| Years | 2015 to 2023 | Multiple baseline years before 2022, plus observation years after |
| Reporters | India, selected importers, plus exporters needed to reach at least 90% of observed global exports per commodity | Divertible export estimation needs exporter-side data; a data-driven rule beats a fixed count |
| Classification | HS 4-digit; 6-digit for sunflower/safflower oil | Heading 1512 also covers other oils; HS revisions still need documented mappings |
| Commodities | 151211/151219, 3102, 3105, 2709, 8542 (1511 optional) | Concentrated supply, a clean backtest case, and instructive data quality challenges |
| Divertible export value | Exports to destinations other than the importer, times beta; flagged unavailable if inputs are incompatible | More defensible than total world exports; named to avoid implying new production |
| Beta | Uniform with sensitivity (v1), empirical per supplier (v2) | Keeps v1 tractable and v2 data-driven |
| Backtest | Ukraine sunflower/safflower oil 2022; scenario replay plus out-of-sample evaluation, with three naive baselines | Avoids deriving severity from the outcome period; baselines make the metric interpretable |
| PySpark | Keep, as a learning and architecture choice | Aligns with the course and prepares for growth |
| Docker | Dropped for now | Reduces setup overhead; can return later |
| Frontend | Custom HTML, CSS and JavaScript instead of Streamlit | Better design control, dynamic charts and animation |
| Data access at demo | Precomputed only | Reliability |

---

## 24. Glossary

- **HS (Harmonized System):** international commodity classification. Headings are 4-digit, subheadings are 6-digit.
- **Reporter:** the country submitting trade data to Comtrade.
- **Partner:** the counterparty country in a reported trade flow.
- **Mirror data:** the same trade flow as reported by the other country (an importer's imports from X versus X's exports to the importer).
- **HHI (Herfindahl-Hirschman Index):** a concentration measure, the sum of squared shares times 10,000. Higher means more concentrated.
- **Bronze, Silver, Gold:** raw, cleaned and analytics-ready data layers.
- **Idempotency:** re-running a job produces the same result without duplicates.
- **Water-filling:** an allocation method that distributes a total across capacity-limited recipients in proportion to weights, redistributing excess when a recipient hits its cap.
- **Look-ahead bias:** using information from after the event being predicted.
- **Re-export:** goods imported and then exported again without substantial transformation, which can distort apparent supplier roles.
- **Unmet imports:** affected import value that cannot be reallocated within estimated capacity.
- **Potentially divertible export value:** an exporter's reported exports to destinations other than the importer, scaled by beta. It is used as a capacity cap in the simulation and is not verified spare production.
- **Scenario replay:** a backtest run using an independently documented disruption assumption.
- **Out-of-sample evaluation:** a backtest run using predefined severity levels, without using subsequent trade outcomes.