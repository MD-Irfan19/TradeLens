# TradeLens --- Phase 1 Feasibility & Acceptance Report

**Project:** TradeLens --- Global Trade Dependency Analytics and Supply
Disruption Simulation Platform\
**Phase:** 1 --- Feasibility and Data Assessment\
**Assessment date:** 24 December 2026\
**Status:** **Feasibility achieved; proceed to Phase 2 with documented
data-quality caveats**\
**Environment:** Windows / PowerShell, local development

------------------------------------------------------------------------

## 1. Executive summary

Phase 1 established that the selected data source, commodity scope,
preliminary global-exporter coverage target, and local development
environment are feasible for the TradeLens project.

The six required commodity groups were queried through the UN Comtrade
API. India import records were available for all six commodities for
every year from 2015 through 2023 (9/9 annual observations per
commodity). For the 2023 global-export scan, the minimum number of
leading reporters needed to reach 90% of observed exports was identified
for every commodity.

The local environment was also verified: - Python 3.12.3 - Java 25.0.5.1
LTS - PySpark 4.1.1, successfully executed in local mode - PostgreSQL
18.3, service running, accepting connections, authenticating, and
executing SQL - `tradelens` database successfully created

**Decision:** Phase 1 feasibility is achieved. Proceed to Phase 2, while
treating exporter coverage as preliminary until HS classifications and
reporter-level data quality are harmonized. The current capacity proxy
must continue to be described as *potentially divertible export value*,
not verified spare production capacity.

This report records observed test results and the limitations identified
during manual feasibility checks. It is not a substitute for archiving
the raw API responses and request metadata during the ingestion phase.

------------------------------------------------------------------------

## 2. Scope assessed

The Phase 1 assessment covered these selected HS commodity codes:

  -----------------------------------------------------------------------
  HS code                             Commodity
  ----------------------------------- -----------------------------------
  151211                              Sunflower-seed or safflower oil,
                                      crude

  151219                              Sunflower-seed or safflower oil,
                                      other than crude

  3102                                Nitrogenous fertilizers

  3105                                Mineral or chemical fertilizers
                                      containing two or three fertilizing
                                      elements (mixed fertilizers)

  2709                                Petroleum oils and oils obtained
                                      from bituminous minerals, crude

  8542                                Electronic integrated circuits
  -----------------------------------------------------------------------

The primary importer used for the feasibility checks was India. Ukraine
was used as a sample exporter for destination-level and
potential-diversion checks.

The historical availability window assessed was 2015--2023. The 2023
global-export scan was used to estimate the minimum set of leading
exporters required to cover at least 90% of observed global exports.

------------------------------------------------------------------------

## 3. UN Comtrade API feasibility

### 3.1 Endpoint and query behaviour

The successful endpoint pattern was:

`https://comtradeapi.un.org/data/v1/get/C/A/HS`

Relevant query dimensions used during testing included: -
`reporterCode`: reporter country (for example, India `699`, Ukraine
`804`) - `partnerCode=0`: World - `partner2Code=0` - `flowCode=M` for
imports and `flowCode=X` for exports - `cmdCode`: selected HS code -
`period`: reference year - `customsCode=C00` and `motCode=0` for the
global exporter scan - `maxRecords` and `includeDesc`

The API key was supplied through a local environment variable and
request header. The key is intentionally not recorded in this report.

**Observed API behaviour and implementation implications:** 1. The `/HS`
endpoint returned records with a `classificationCode` field. An attempt
to use an explicit `/H6` endpoint path returned HTTP 500 for a query
that worked through `/HS`. Continue using `/HS` and inspect the returned
classification metadata; do not assume a fixed classification from the
endpoint path. 2. `reporterCode=all` returned HTTP 400. Omitting
`reporterCode` returned records across reporters and was successful for
the global-export scan. 3. Adding `customsCode=C00` and `motCode=0` to
the global scan produced one record per reporter in the tested queries,
avoiding duplicate rows from those dimensions. 4. Some requests
initially failed but succeeded when retried individually with a delay.
Transient HTTP failures must not be interpreted as evidence that data is
unavailable. Ingestion should use bounded retries, backoff, request
logging, and explicit failure states. 5. `primaryValue` was returned in
USD in the tested responses. India metadata showed INR as the national
currency and a conversion factor of `0.01210639`; the returned
`primaryValue` was already converted. **Do not multiply `primaryValue`
by the conversion factor again.** 6. Metadata showed different valuation
bases: imports were CIF and exports were FOB. Import/export values are
therefore not expected to reconcile exactly as mirror statistics.

### 3.2 Metadata and provenance

The tested India 2023 metadata included: - Currency: INR - Import and
export conversion factors: `0.01210639` - Classification: H6 - Import
valuation: CIF - Export valuation: FOB - Trade system: General - Import
partner attribution: Origin - Export partner attribution: Last Known
Destination - Publication date: 2024-05-30

The tested Ukraine 2023 metadata included: - Currency: USD - Import and
export conversion factors: `1` - Classification: H6 - Import valuation:
CIF - Export valuation: FOB - Publication date: 2024-03-01

The implementation must preserve the returned classification,
`isReported`, `isAggregate`, estimation flags, valuation metadata, and
other relevant provenance fields. Do not reduce observations to only
country, year, HS code, and value.

### 3.3 Reporting and aggregation caveats

The following behaviours were observed: - India World import records and
India partner breakdowns were often marked `isReported=false` and
`isAggregate=true`. - Ukraine destination-level records were sometimes
reported and non-aggregate, but in other commodity queries they were
also marked `isReported=false` and `isAggregate=true`. - `isReported`
and `isAggregate` are separate fields and must remain separate. - A row
with `isReported=false` must not automatically be discarded or treated
as a fully estimated value without considering the other
estimation/provenance flags. - World aggregate rows must not be added to
their bilateral partner/destination rows. They are totals, not
additional trade flows. - A partner row whose partner is India appeared
in some India import breakdowns. Preserve it in raw/clean data and
investigate its meaning; do not automatically treat it as a foreign
supplier or silently delete it. - `Other Asia, nes` appeared in the
integrated-circuits exporter results. Preserve it in value totals, but
treat it as a statistical territory/category rather than an ordinary
country for geographic mapping.

------------------------------------------------------------------------

## 4. Historical India import availability

A World-partner import observation was obtained for every year from 2015
through 2023 for all six selected commodities.

  ---------------------------------------------------------------------------
  HS code                   2015--2023    2023 India imports Classification
                          observations                 (USD) sequence
                                                             observed
  --------------- -------------------- --------------------- ----------------
  151211                           9/9     3,380,287,930.941 H4 → H5 → H6

  151219                           9/9         4,411,703.587 H4 → H5 → H6

  3102                             9/9     3,860,472,099.309 H4 → H5 → H6

  3105                             9/9     5,208,359,514.516 H4 → H5 → H6

  2709                             9/9   140,386,299,645.495 H4 → H5 → H6

  8542                             9/9    19,215,450,431.299 H4 → H5 → H6
  ---------------------------------------------------------------------------

All values in the table are the API-returned `primaryValue` values in
USD.

### 4.1 Historical data limitations

1.  **HS classification changes:** Historical records span H4, H5, and
    H6. A code label cannot be assumed to represent an identical product
    definition across all years. Build and document a
    concordance/harmonization process before comparing the full time
    series.
2.  **Reporting flags vary:** Early observations (2015--2016) were often
    reported, non-aggregate H4 records, while later observations were
    often marked not reported and aggregate. Preserve this distinction
    and assess it during data-quality analysis.
3.  **HS 151219 volatility:** India imports show a substantial increase
    in 2020--2021 followed by a sharp decline in 2022--2023. This
    requires validation and interpretation; do not assume it represents
    a genuine market shift until classification, reporting, and
    partner-level data are checked.
4.  The observed World total and partner breakdowns reconciled to within
    small rounding differences in the tested queries. Preserve precision
    and use a documented tolerance rather than forcing equality by
    altering source values.

------------------------------------------------------------------------

## 5. Preliminary global exporter coverage

For each selected HS code, the 2023 export query returned reporter-level
exports to World. Reporters were sorted by `primaryValue` descending,
and the smallest leading set whose cumulative value reached at least 90%
of the observed global total was identified.

  ---------------------------------------------------------------------------------------------
  HS code   Commodity                    Observed global    Reporters      Minimum   Cumulative
                                           exports (USD)     returned      leading     coverage
                                                                         exporters 
  --------- --------------------- ---------------------- ------------ ------------ ------------
  151211    Crude                       9,208,076,892.19           84           10       90.96%
            sunflower/safflower                                                    
            oil                                                                    

  151219    Other                       5,724,320,668.14          106           20       90.24%
            sunflower/safflower                                                    
            oil                                                                    

  3102      Nitrogenous                27,391,601,387.74          123           28       90.19%
            fertilizers                                                            

  3105      Mixed fertilizers          25,785,668,165.90          126           23       90.07%

  2709      Crude petroleum         1,170,039,185,989.88          102           16       90.05%

  8542      Integrated circuits       951,813,386,889.56          148            9       90.59%
  ---------------------------------------------------------------------------------------------

The preliminary coverage threshold was reached for all six commodities.

### 5.1 Leading exporters observed

The leading reporters included:

-   **151211:** Ukraine, Argentina, Bulgaria, Netherlands, Hungary,
    Türkiye, Romania, Kazakhstan, France, Poland.
-   **151219:** Türkiye, Ukraine, France, Hungary, Spain, Netherlands,
    Djibouti, Belgium, Germany, Bulgaria, Argentina, USA, Malaysia,
    Serbia, Czechia, and others through the 20th reporter.
-   **3102:** China, Egypt, Qatar, Saudi Arabia, Iran, Netherlands, USA,
    Oman, Nigeria, Germany, and others through the 28th reporter.
-   **3105:** China, Morocco, Saudi Arabia, USA, Israel, Belgium, Spain,
    Netherlands, Poland, Germany, Italy, Tunisia, Lithuania, Republic of
    Korea, Viet Nam, and others through the 23rd reporter.
-   **2709:** Saudi Arabia, UAE, USA, Canada, Iraq, Nigeria, Norway,
    Kuwait, Brazil, Kazakhstan, Iran, Angola, Mexico, Oman, UK,
    Netherlands.
-   **8542:** China, Hong Kong SAR, Other Asia, nes, Singapore, Republic
    of Korea, Malaysia, USA, Japan, Philippines.

### 5.2 Why this result is preliminary

The 90% result is a feasibility finding, not yet a final harmonized
global market-share estimate: - Reporter records use different HS
classifications (including H2, H3, H4, H5, and H6 in the observed
set). - HS nomenclature and code definitions must be harmonized before
summing reporters as if they were perfectly comparable. - Reporter
coverage, estimation status, and aggregate/reporting flags vary. -
Statistical territories and special categories (for example,
`Other Asia, nes`) require explicit treatment. - The sum of observed
reporter exports is an observed-data denominator, not necessarily a
complete or perfectly comparable measure of world trade.

**Phase 2 implication:** retain the observed 90% exporter lists as
initial candidate coverage sets, but recompute coverage after
classification harmonization and data-quality checks. Do not hard-code
these lists as final.

------------------------------------------------------------------------

## 6. Supplier and diversion-proxy feasibility

India supplier breakdowns were available for all six commodities in
2023. Partner totals reconciled to the World total within small rounding
differences in the tested queries.

Ukraine destination breakdowns were also tested to determine whether a
simple historical export-based capacity proxy could be computed for the
selected products.

The proposed proxy is:

`B_j = Ukraine exports to World - Ukraine exports to India`

`C_j = beta * B_j`, with beta tested at 5%, 10%, and 25%.

This measures a share of exports historically sent to destinations other
than India. It is **not** a measurement of unused production capacity,
immediately available inventory, or guaranteed ability to redirect
exports.

  ------------------------------------------------------------------------
  HS code          Ukraine exports      Exports excluding Proxy
                   to India                   India (USD) feasibility
                   observed?                              
  ---------------- ---------------- --------------------- ----------------
  151211           Yes                   4,026,737,175.75 Computable

  151219           Yes                     642,614,224.89 Computable

  3102             No destination                     --- Unavailable; do
                   row observed                           not assume zero

  3105             Yes                       2,459,138.10 Computable

  2709             No destination                     --- Unavailable; do
                   row observed                           not assume zero

  8542             Yes                      21,972,576.78 Computable
  ------------------------------------------------------------------------

### 6.1 Computed Ukraine proxy sensitivity

  HS code     5% proxy (USD)   10% proxy (USD)    25% proxy (USD)
  --------- ---------------- ----------------- ------------------
  151211      201,336,858.79    402,673,717.58   1,006,684,293.94
  151219       32,130,711.24     64,261,422.49     160,653,556.22
  3105            122,956.91        245,913.81         614,784.53
  8542          1,098,628.84      2,197,257.68       5,493,144.20

For HS 3102 and HS 2709, India was absent from the returned Ukraine
destination breakdown. The bilateral value is therefore **unavailable in
this test**, not zero. Do not compute `B_j` or `C_j` by substituting
zero. The pipeline must represent this as missing/unavailable with a
reason.

### 6.2 Additional supplier-data observations

-   India supplier breakdowns included a partner entry labelled India
    for some commodities. Preserve and investigate rather than
    automatically treating it as a foreign supplier.
-   For HS 8542, `Other Asia, nes` is a statistical category and should
    not be treated as a conventional country in map visualizations.
-   The Ukraine destination-level rows varied in reporting and
    aggregation flags. These flags must be retained when calculating and
    presenting the proxy.
-   The proxy is only a scenario parameter. Sensitivity analysis and
    explicit limitations are required in later simulation results.

------------------------------------------------------------------------

## 7. Local development environment verification

The environment was checked on Windows using PowerShell.

  --------------------------------------------------------------------------
  Component               Verified version/state     Result
  ----------------------- -------------------------- -----------------------
  Python                  3.12.3                     Passed

  Java                    25.0.5.1 LTS               Passed

  PySpark                 4.1.1                      Passed

  Spark master            `local[*]`                 Passed

  Spark smoke test        `spark.range(5).count()`   Passed
                          returned `5`               

  PostgreSQL server       18.3                       Passed

  PostgreSQL Windows      `postgresql-x64-18`,       Passed
  service                 Running                    

  PostgreSQL readiness    `localhost:5432` accepting Passed
                          connections                

  PostgreSQL              `postgres` login succeeded Passed
  authentication                                     

  SQL execution           `SELECT version()`         Passed
                          succeeded                  

  Project database        `tradelens` created        Passed
                          successfully               

  `psql` PATH             PostgreSQL 18 `bin`        Passed
                          directory added to user    
                          PATH; `psql --version`     
                          worked in a new PowerShell 
                          window                     
  --------------------------------------------------------------------------

### 7.1 Spark and Windows warnings

The successful Spark smoke test displayed: - `winutils.exe` not found /
`HADOOP_HOME` unset - Native Hadoop library unavailable - incubator
vector module warning - Spark default log-level notice

Despite these warnings, Spark 4.1.1 started in `local[*]` mode and
successfully evaluated `spark.range(5).count()` as `5`. These warnings
did not block the tested local-mode workload. Reassess only if a later
operation requires Windows Hadoop functionality.

A process-termination message and a subsequent PowerShell parser error
involving `exit()` appeared after Spark had printed the successful test
result. The Spark operation itself completed. If this message recurs in
later commands, investigate the launcher/terminal environment
separately; it is not evidence that the Spark count failed.

### 7.2 Outstanding Python package warning

`python -m pip show pyspark` displayed:

`WARNING: Ignoring invalid distribution ~lotly (...)`

PySpark installation and execution succeeded, but the malformed `~lotly`
distribution warning remains unresolved. Inspect the Python
environment/package metadata before attempting cleanup. Do not delete
package directories blindly.

------------------------------------------------------------------------

## 8. Risks and required controls going into Phase 2

  -----------------------------------------------------------------------
  Risk                                Required control
  ----------------------------------- -----------------------------------
  HS classification changes across    Maintain classification metadata
  years/reporters                     and implement documented HS
                                      concordance/harmonization.

  Not-reported / aggregate            Preserve flags and estimation
  observations                        metadata; define quality rules
                                      transparently rather than
                                      blanket-filtering.

  World totals mixed with bilateral   Keep aggregate and bilateral
  rows                                records distinct; never sum World
                                      together with its components.

  Missing bilateral                   Represent as unavailable/missing
  supplier/destination records        with a reason; never silently
                                      convert to zero.

  Import CIF vs export FOB            Do not expect exact mirror
                                      equality; document valuation basis
                                      in comparisons.

  Statistical territories /           Preserve trade values but
  non-country categories              distinguish them from
                                      sovereign-country entities in
                                      geographic analysis.

  Potential-diversion proxy mistaken  Label as a scenario proxy; test
  for spare capacity                  beta sensitivity; do not claim
                                      measured spare capacity.

  Transient API errors                Use retries/backoff, request logs,
                                      response snapshots, and explicit
                                      failed-request tracking.

  Reproducibility of manual           Archive raw responses, request
  feasibility observations            parameters (excluding secrets),
                                      retrieval timestamps, and metadata
                                      in the ingestion process.

  Local environment warnings          Track the `~lotly` warning; only
                                      address Windows Hadoop warnings if
                                      an actual workload requires it.
  -----------------------------------------------------------------------

------------------------------------------------------------------------

## 9. Phase 1 acceptance decision

### Acceptance summary

  -----------------------------------------------------------------------
  Acceptance area                     Finding
  ----------------------------------- -----------------------------------
  Selected UN Comtrade queries are    Achieved
  accessible                          

  India historical imports exist for  Achieved: 9/9 annual observations
  all six products, 2015--2023        per product

  India supplier breakdowns are       Achieved
  available for the tested 2023       
  queries                             

  Preliminary global exporter         Achieved; harmonization still
  coverage reaches 90% for each       required
  product                             

  Destination-level data supports     Partially achieved; computable for
  testing the proposed proxy          four of six Ukraine/product tests

  Python/PySpark local environment    Achieved
  works                               

  PostgreSQL service, authentication, Achieved
  SQL, and project database work      

  Data-quality limitations are        Achieved at feasibility level;
  identified and can be represented   implementation belongs to later
  explicitly                          phases
  -----------------------------------------------------------------------

### Decision

**PHASE 1: FEASIBILITY ACHIEVED --- PROCEED TO PHASE 2 WITH CAVEATS.**

This is a conditional go-ahead for the next planned phase, not a claim
that the data is already fully harmonized or production-ready.

Before using the results in final analytics: 1. Harmonize HS
classifications across years and reporters. 2. Preserve and assess
reporting, aggregation, and estimation flags. 3. Keep unavailable
bilateral values distinct from zero. 4. Recompute global exporter
coverage on harmonized, quality-checked data. 5. Treat the export-based
capacity measure as a sensitivity-tested potential-diversion proxy, not
spare capacity. 6. Archive raw API responses and request metadata as
part of the ingestion workflow.

------------------------------------------------------------------------

## 10. Reproducibility notes

The following local checks were run successfully.

### Python and package versions

``` powershell
python --version
java -version
python -m pip show pyspark
```

### Spark local-mode smoke test

``` powershell
python -c "from pyspark.sql import SparkSession; spark = SparkSession.builder.master('local[*]').appName('TradeLensCheck').getOrCreate(); print('Spark version:', spark.version); print('Master:', spark.sparkContext.master); print('Test result:', spark.range(5).count()); spark.stop()"
```

Expected observed result: - Spark version: `4.1.1` - Master:
`local[*]` - Test result: `5`

### PostgreSQL checks

``` powershell
psql --version
pg_isready -h localhost -p 5432
psql -U postgres -h localhost -p 5432 -d postgres -c "SELECT version();"
psql -U postgres -h localhost -p 5432 -d postgres -c "CREATE DATABASE tradelens;"
```

Observed results: - `psql (PostgreSQL) 18.3` -
`localhost:5432 - accepting connections` - `SELECT version()` returned
PostgreSQL 18.3 - `CREATE DATABASE` succeeded

**Security note:** Never commit the UN Comtrade API key or database
password. Keep credentials in local environment variables or an
appropriately ignored secrets file.

------------------------------------------------------------------------

## 11. Evidence completeness note

This report was compiled from the manual API query outputs and local
terminal results recorded during the Phase 1 assessment. The exact raw
JSON response bodies and all request/response headers were not attached
to this report. Phase 2 ingestion should create an auditable raw-data
archive with request parameters, retrieval timestamps, response
metadata, and content hashes. Do not treat this report alone as a
raw-data archive.
