# HS Classification Compatibility Assessment (Phase 1)

**Project:** TradeLens  
**Scope:** Investigation of unresolved HS classification mismatches identified during Phase 1.3 across `3102`, `3105`, and `8542` (2015–2023), reconciled with [GLOBAL_EXPORT_COVERAGE_SUMMARY.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/GLOBAL_EXPORT_COVERAGE_SUMMARY.md) and [GLOBAL_EXPORT_COVERAGE_2015_2023.csv](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/GLOBAL_EXPORT_COVERAGE_2015_2023.csv), plus confirmation of `151211`, `151219`, and `2709`.  
**Status:** Research & recommendation only (no mappings implemented in code or `reporters.yaml` yet; CSV and Bronze archives unmodified).

---

## 1. Official Sources

1. **United Nations Statistics Division (UNSD) — Classifications on Economic Statistics (HS Editions & Conversion/Correlation Tables):**  
   [https://unstats.un.org/unsd/classifications/Econ](https://unstats.un.org/unsd/classifications/Econ)
2. **World Customs Organization (WCO) — HS Nomenclature Correlation Tables (HS 2017–2022 and earlier editions):**  
   [http://www.wcoomd.org/en/topics/nomenclature/instrument-and-tools/hs-nomenclature-2022-edition/correlation-tables-hs-2017-2022.aspx](http://www.wcoomd.org/en/topics/nomenclature/instrument-and-tools/hs-nomenclature-2022-edition/correlation-tables-hs-2017-2022.aspx)  
   [https://www.wcoomd.org](https://www.wcoomd.org)
3. **World Bank / UNSD — World Integrated Trade Solution (WITS) Product Concordances (HS 2002 / 2007 / 2012 / 2017 / 2022):**  
   [https://wits.worldbank.org/](https://wits.worldbank.org/)

*(Note: Official WCO Table I/II correlation matrices use `1:1` for unchanged scope, `n:1` for consolidations, `1:n` for splits, and `ex` prefixes where only part of an origin heading transferred into a destination heading.)*

---

## 2. Classification Differences by Commodity and Year

For context, `151211` (crude sunflower/safflower oil), `151219` (other sunflower/safflower oil), and `2709` (crude petroleum) have `1:1` international scope continuity across HS 2002 (`H2`), HS 2007 (`H3`), HS 2012 (`H4`), HS 2017 (`H5`), and HS 2022 (`H6`). The remaining three commodities behave as follows:

### 2.1 HS 3102 (Mineral or Chemical Fertilizers, Nitrogenous) & HS 3105 (Mixed / Other Fertilizers)

- **WCO Revision Behavior (`H2` -> `H3` -> `H4` -> `H5` -> `H6`):**
  - **At the 4-digit heading level (`3102`, `3105`):** Both headings maintained **closed heading-level continuity (`1:1` at 4-digit scope)** across HS 2002 through HS 2022. No 6-digit subheading entered or left heading `3102` or heading `3105` from/to other headings in 2007, 2012, 2017, or 2022.
  - **Internal 6-digit change (`n:1` inside `3102`):** In HS 2007 (`H3`), subheading `3102.70` (*Calcium cyanamide*) was deleted due to low trade volume and merged internally into `3102.90` (*Other*). Because TradeLens queries `3102` at the **4-digit heading level**, that consolidation is completely internal to `3102`.
  - **Minor legal note refinements:** Periodic Chapter 31 Note clarifications (e.g., Note 2 / Note 4 boundaries between straight nitrogenous forms under `3102` and mixed/tableted retail forms $\le 10\text{ kg}$ under `3105`) refine edge-case classification without restructuring the headings.
- **Unresolved `H2` Reporters in Collected Data (2015–2018 only; 2019–2023 have 0 `H2` rows):**
  - **`3102`:**
    - `2015` (2 reporters): Philippines (`PHL`, `$813,549`), Barbados (`BRB`, `$83,987`) — `$897,536` (`0.0038%`)
    - `2016` (3 reporters): Libya (`LBY`, `$42,058,762`), Philippines (`PHL`, `$136,000`), Barbados (`BRB`, `$507`) — `$42,195,269` (`0.2253%`)
    - `2017` (3 reporters): Libya (`LBY`, `$42,058,762`), Timor-Leste (`TLS`, `$29,529`), Barbados (`BRB`, `$479`) — `$42,088,770` (`0.2303%`)
    - `2018` (1 reporter): Libya (`LBY`, `$68,656,773`) — `$68,656,773` (`0.3380%`)
  - **`3105`:**
    - `2015` (2 reporters): Barbados (`BRB`, `$503,461`), Philippines (`PHL`, `$13,321`) — `$516,782` (`0.0025%`)
    - `2016` (2 reporters): Philippines (`PHL`, `$2,597,360`), Barbados (`BRB`, `$248,135`) — `$2,845,495` (`0.0167%`)
    - `2017` (1 reporter): Barbados (`BRB`, `$90,435`) — `$90,435` (`0.0005%`)
    - `2018` (2 reporters): Libya (`LBY`, `$970,882`), Barbados (`BRB`, `$2,994`) — `$973,876` (`0.0046%`)

### 2.2 HS 8542 (Electronic Integrated Circuits)

Unlike `3102` and `3105`, heading `8542` underwent **two major cross-heading structural breaks** across HS 2002–2022, creating **three incompatible classification regimes**:

1. **Regime A — `H2` (HS 2002):**
   - **Relationship to `H3+`:** **`m:n` (many-to-many) with cross-heading exits.**
   - Under HS 2002, ICs were classified by architecture (`8542.21` monolithic digital, `8542.29` other monolithic, `8542.60` hybrid, `8542.70` electronic micro-assemblies, `8542.90` parts). In HS 2007 (`H3`), `8542.21/29/60` were reorganized into functional subheadings (`8542.31/32/33/39`), **`8542.70` (micro-assemblies) left heading `8542`** (moving to `8543.90`/`8548.90`), and **`8542.90` split partially (`1:n`)** into smart-card storage media (`ex 8523.52`).
2. **Regime B — `H3` (HS 2007) and `H4` (HS 2012):**
   - **Relationship between `H3` and `H4`:** **`1:1` (unchanged scope).** Both use the identical functional subheadings `8542.31/32/33/39/90` without the 2017 MCO expansion.
3. **Regime C — `H5` (HS 2017) and `H6` (HS 2022):**
   - **Relationship from `H4` to `H5`:** **`n:1` with `ex`-code inflows (major scope expansion).** Chapter 85 Note 9(b)(iv) in HS 2017 expanded `8542` to absorb **Multi-Component Integrated Circuits (MCOs)** previously classified under parts/apparatus headings across Chapters 84, 85, and 90 (`ex 8422`, `ex 8431`, `ex 8443`, `ex 8504`, `ex 8517`, `ex 8529`, `ex 8535–8537`, `ex 8543`, `ex 9025`, `ex 9031`, `ex 9032`, etc.). Because those origin headings also contain non-MCO goods, there is **no defensible `1:1` or heading-level `n:1` conversion from `H4` to `H5`** using `cmdCode=8542` observations alone.
   - **Relationship between `H5` and `H6`:** **`1:1` (unchanged scope at 4-digit/6-digit `8542` level).**
- **Empirical Evidence of the 2017 Break in Collected Data:**
  - In `2017`, `98` reporters (`$515.08B`, `83.29%`) reported in `H5`, while **`53` reporters (`$103.35B`, `16.71%`)** remained on legacy editions: **`44` in `H4` (`$103.35B`, `16.71%`)**, `7` in `H3` (`$189.0K`), and `2` in `H2` (`$37.6K`).
  - Major semiconductor exporters reporting `H4` in 2017 included **Singapore (`SGP`, `#4` globally, `$79.99B`, `12.93%`)**, **Philippines (`PHL`, `#10`, `$13.98B`, `2.26%`)**, **Viet Nam (`VNM`, `#13`, `$6.77B`, `1.10%`)**, and **Mexico (`MEX`, `$2.18B`, `0.35%`)**.
  - Philippines (`PHL`) visibly illustrates the cross-regime discontinuity: `$14.35B` (`H2`, 2015) and `$14.79B` (`H2`, 2016) -> `$13.98B` (`H4`, 2017) and `$13.71B` (`H4`, 2018) -> **`$21.89B` (`H5`, 2019, +59.6% upon adopting HS 2017)**.

---

## 3. Proposed Mappings (Where Defensible)

| Commodity | Proposed Harmonization | Relationship | Defensible? | Notes |
|---|---|---|---|---|
| `3102` | Map `H2, H3, H4, H5, H6` -> 4-digit `3102` | `1:1` at 4-digit heading (`3102.70 -> 3102.90` internal `n:1`) | **Yes** | Document internal `3102.70` deletion and Chapter 31 Note boundaries |
| `3105` | Map `H2, H3, H4, H5, H6` -> 4-digit `3105` | `1:1` at 4-digit heading | **Yes** | Document Chapter 31 Note boundaries |
| `8542` (`H3 <-> H4`) | Map `H3, H4` -> `8542_PRE2017` | `1:1` within pre-2017 regime | **Yes (within regime)** | Allows `H3` + `H4` alignment in 2015–2016 |
| `8542` (`H5 <-> H6`) | Map `H5, H6` -> `8542_POST2017` | `1:1` within post-2017 regime | **Yes (within regime)** | Allows `H5` + `H6` alignment in 2017–2023 |
| `8542` (`H2 -> H3+` or `H4 -> H5+`) | **Do not map** | `m:n` exits (`H2`); `n:1` `ex`-code MCO inflows (`H4->H5`) | **No** | Retain as separate/incompatible regime; never silently merge |

---

## 4. Quantified Coverage Impact (Including vs. Excluding Unresolved Reporters)

All figures below come directly from [GLOBAL_EXPORT_COVERAGE_2015_2023.csv](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/GLOBAL_EXPORT_COVERAGE_2015_2023.csv) and agree 100% with [GLOBAL_EXPORT_COVERAGE_SUMMARY.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/GLOBAL_EXPORT_COVERAGE_SUMMARY.md) (CSV fields `hs_regime`, `hs_status`, `hs_compatible_included`, and within-regime rankings are fully synchronized across both reports):

### 4.1 HS 3102 & HS 3105 (`H2` Inclusion vs. Exclusion, 2015–2018)

| HS | Year | All-Edition Value (USD, `n`) | Excluding `H2` (USD, `n`) | `H2` Value (Share) | `k90` (All vs. Excl. `H2`) | Top-90% Reporter Set Change |
|---|---|---:|---:|---:|---|---|
| `3102` | `2015` | `$23,460,148,230` (`126`) | `$23,459,250,694` (`124`) | `$897,536` (`0.0038%`) | `26` vs. `26` | None |
| `3102` | `2016` | `$18,724,908,717` (`123`) | `$18,682,713,448` (`120`) | `$42,195,269` (`0.2253%`) | `27` vs. `27` | None |
| `3102` | `2017` | `$18,279,338,435` (`129`) | `$18,237,249,665` (`126`) | `$42,088,770` (`0.2303%`) | `31` vs. `31` | None |
| `3102` | `2018` | `$20,314,425,345` (`126`) | `$20,245,768,572` (`125`) | `$68,656,773` (`0.3380%`) | `30` vs. `29` | Marginal 30th exporter (`CHL`) added when `LBY` included |
| `3105` | `2015` | `$20,592,305,419` (`120`) | `$20,591,788,637` (`118`) | `$516,782` (`0.0025%`) | `20` vs. `20` | None |
| `3105` | `2016` | `$17,036,915,434` (`128`) | `$17,034,069,939` (`126`) | `$2,845,495` (`0.0167%`) | `22` vs. `22` | None |
| `3105` | `2017` | `$18,105,112,934` (`129`) | `$18,105,022,499` (`128`) | `$90,435` (`0.0005%`) | `23` vs. `23` | None |
| `3105` | `2018` | `$21,235,999,148` (`123`) | `$21,235,025,272` (`121`) | `$973,876` (`0.0046%`) | `22` vs. `22` | None |

### 4.2 HS 8542 (Unmapped Mixing vs. Strict Within-Regime Subset, 2015–2023)

*(Pre-2017 `H3+H4` and post-2017 `H5+H6` regimes are kept strictly separate. In 2015–2016, grouping `1:1`-compatible `H3` [`$1,266,632` in 2015; `$410,255` in 2016] with `H4` leaves only `H2` incompatible [`PHL` + 1–2 small reporters, `2.84%`]. `2019–2023` `H5`/`H6` is the primary period for candidate exporter selection; `2015–2018` are retained as separate historical observations.)*

| Year | Active Regime | Unharmonized All-Edition Value (`n`, `k90`) | Regime-Compatible Value (`n`, `k90`, Cov.) | Incompatible Value (Share) | Top-90% Reporter Set Impact if Excluded |
|---|---|---:|---:|---:|---|
| `2015` | `H3+H4` (pre-2017) | `$504.71B` (`141`, `k90=10`) | `$490.35B` (`139`, `k90=9`, `91.47%`) | `$14.35B` (`2.8437%`, `H2`) | Drops `PHL` (`#8` overall) |
| `2016` | `H3+H4` (pre-2017) | `$521.79B` (`151`, `k90=10`) | `$507.00B` (`148`, `k90=9`, `90.84%`) | `$14.79B` (`2.8350%`, `H2`) | Drops `PHL` (`#9` overall) |
| **`2017`** | **`H5` (`split_regime_transition_2017`)** | **`$618.43B` (`151`, `k90=10`)** | **`$515.08B` (`98`, `k90=8`, `91.56%`)** | **`$103.35B` (`16.7114%`, `H2/H3/H4`)** | **Drops `SGP` (`#4`, `12.93%`) and `PHL` (`#10`, `2.26%`)** |
| `2018` | `H5` (post-2017) | `$704.18B` (`145`, `k90=9`) | `$688.33B` (`118`, `k90=9`, `92.09%`) | `$15.85B` (`2.2509%`, `H2/H3/H4`) | None (top 9 all in `H5`; `PHL` is `#10` in `H4`) |
| `2019` | `H5` (primary) | `$704.61B` (`148`, `k90=10`) | `$702.37B` (`128`, `k90=10`, `91.47%`) | `$2.24B` (`0.3176%`, `H3/H4`) | None |
| `2020` | `H5` (primary) | `$787.69B` (`145`, `k90=9`) | `$784.92B` (`134`, `k90=9`, `90.35%`) | `$2.77B` (`0.3522%`, `H4`) | None |
| `2021` | `H5+H6` (primary) | `$1,007.41B` (`153`, `k90=9`) | `$1,007.40B` (`140`, `k90=9`, `90.68%`) | `$14.90M` (`0.0015%`, `H3/H4`) | None |
| `2022` | `H5+H6` (primary) | `$1,076.98B` (`150`, `k90=9`) | `$1,076.98B` (`140`, `k90=9`, `90.96%`) | `$0.25M` (`0.0000%`, `H3/H4`) | None |
| `2023` | `H5+H6` (primary) | `$951.81B` (`148`, `k90=9`) | `$951.81B` (`141`, `k90=9`, `90.59%`) | `$1.23M` (`0.0001%`, `H3/H4`) | None |

---

## 5. Recommended Treatment for Each Unresolved Combination

1. **`3102` (2015–2018 `H2`) & `3105` (2015–2018 `H2`):**
   - **Accept 4-digit heading-level harmonization across `H2–H6`** (`hs_regime = H2_H6_4DIGIT_HEADING`, `hs_status = compatible_4digit_H2_H6`), explicitly logging the internal `3102.70 -> 3102.90` consolidation. Retain `classificationCode` on every row.
2. **`8542` (`2015–2016` `H3` vs. `H4`):**
   - Group `H3` and `H4` together as `8542_PRE2017_H3_H4` (`1:1` compatible; `hs_status = pre2017_H3_H4 (H2 excluded)`). Retain `PHL` / `BRB` / `LBY` `H2` rows as **incompatible** (`hs_regime = 8542_H2_LEGACY`, excluded from harmonized `8542_PRE2017_H3_H4` aggregates and flagged rather than silently discarded).
3. **`8542` (`2017` `H4`/`H3`/`H2` vs. `H5`):**
   - **Do not force-harmonize.** Retain the `53` non-`H5` reporters (`16.71%`, led by `SGP`, `PHL`, `VNM`, `MEX`) in Bronze/Silver with `hs_regime = 8542_PRE2017_H3_H4` / `8542_H2_LEGACY` and flag `2017` (`hs_status = split_regime_transition_2017`) as a **split-regime transition year** where neither `H5`-only (`83.29%`) nor unmapped pooling represents a clean, single-standard global total.
4. **`8542` (`2018–2023` `H2`/`H3`/`H4` vs. `H5`/`H6`):**
   - Harmonize `H5` and `H6` (`hs_regime = 8542_POST2017_H5_H6`). Retain residual `H2`/`H3`/`H4` rows (`2.25%` in 2018, `0.32%–0.35%` in 2019–2020, `<0.002%` in 2021–2023) as incompatible (`8542_H2_LEGACY` / `8542_PRE2017_H3_H4`) rather than forcing a false `1:1` mapping—documenting that `PHL` (`2018`) and `MEX` (`2018–2020`) transition into `H5` in `2019` and `2021` respectively.
5. **Cross-year time-series rule for `8542`:**
   - Keep pre-2017 (`8542_PRE2017_H3_H4`) and post-2017 (`8542_POST2017_H5_H6`) regimes strictly separate. Retain `2015–2018` as separate historical observations rather than directly comparable values against `2019–2023` (`H5/H6`), and always surface the HS 2017 MCO scope break in analytics.
6. **Reporting, aggregation, and estimation flags (`isReported`, `isAggregate`, `legacyEstimationFlag`):**
   - Preserve all original observations regardless of flag value; never infer that `isReported=False` means invalid or that `isAggregate=True` means discard:
     - `isReported=False` indicates the row is not a direct raw submission at that exact granular cell (observed on 100% of 2017–2023 World-partner `C00`/`motCode=0` rows).
     - `isAggregate=True` indicates an aggregated summary cell (World-partner rows `partnerCode=0` stay separated from bilateral partner rows in Silver/Gold, not discarded).
     - `legacyEstimationFlag` (official UN Comtrade bitmask/integer estimation code for physical volumes: `0` = No estimation, `2` = Quantity estimated, `4` = Net weight estimated, `6` = Both quantity and net weight estimated) applies to quantity/weight fields, not monetary `primaryValue`, and is retained alongside UN Comtrade v1's granular booleans (`isQtyEstimated`, `isNetWgtEstimated`).

---

## 6. Go / No-Go Recommendation for `reporters.yaml`

| Commodity | Decision | Basis for `reporters.yaml` Reporter Selection |
|---|---|---|
| `151211`, `151219`, `2709` | **GO** | Full `1:1` HS continuity (`H2–H6`) across `2015–2023`. |
| `3102`, `3105` | **GO** | Valid `1:1` 4-digit heading continuity (`H2–H6`), preserving the `3102.70 -> 3102.90` subheading-level caveat. |
| `8542` | **CONDITIONAL GO** | **GO** to finalize `reporters.yaml` using **`2019–2023` (`H5/H6`)** as the primary exporter-selection period (`99.65%–99.9999%` of global value in `H5/H6`, capturing `HKG`, `S19` [Other Asia, nes], `KOR`, `SGP`, `CHN`, `USA`, `MYS`, `JPN`, `DEU`, `PHL`, and `VNM`). **NO-GO** on pooling pre-2017 (`H2/H3/H4`) and post-2017 (`H5/H6`) observations; retain `2015–2018` as separate historical observations. |
