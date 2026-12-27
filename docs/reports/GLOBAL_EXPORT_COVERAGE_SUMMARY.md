# Global Export Coverage Summary (2015-2023)

Phase 1.3 bounded global exporter coverage assessment across six TradeLens commodities, reconciled with [HS_CLASSIFICATION_COMPATIBILITY.md](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/HS_CLASSIFICATION_COMPATIBILITY.md).

## Collection & Verification Totals

- **Commodity-year combinations:** 54 / 54
- **Live API calls made in this run:** 0
- **Archived Bronze responses reused:** 54
- **Missing/failed queries:** 0
- **Responses hitting 500-record ceiling:** 0
- **Count mismatches or duplicate reporter codes:** 0
- **CSV synchronization:** All `6,244` rows and derived compatibility fields in [GLOBAL_EXPORT_COVERAGE_2015_2023.csv](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/docs/reports/GLOBAL_EXPORT_COVERAGE_2015_2023.csv) match the rules and metrics in this report.

## Harmonization & Regime Rules Applied

Reporters submit data in their active HS revision (`H2`..`H6`). Incompatible revisions are never combined silently:

- **`151211`** (`H2, H3, H4, H5, H6`): 1:1 WCO scope continuity across H2-H6 (crude sunflower/safflower oil).
- **`151219`** (`H2, H3, H4, H5, H6`): 1:1 WCO scope continuity across H2-H6 (other sunflower/safflower oil).
- **`3102`** (`H2, H3, H4, H5, H6`): Closed 1:1 continuity at the 4-digit heading level across H2-H6. Subheading caveat: 3102.70 (Calcium cyanamide) was deleted in HS 2007 and merged internally (n:1) into 3102.90 (Other); Chapter 31 Notes refine boundaries with 3105 without moving trade outside heading 3102.
- **`3105`** (`H2, H3, H4, H5, H6`): Closed 1:1 continuity at the 4-digit heading level across H2-H6 (with Chapter 31 Note boundary refinements).
- **`2709`** (`H2, H3, H4, H5, H6`): 1:1 WCO 4-digit heading continuity across H2-H6 (crude petroleum).
- **`8542`** (separate regimes): Separate pre-2017 and post-2017 regimes: H2 (m:n cross-heading break), H3+H4 (pre-2017 MCO-excluded regime, 1:1 compatible), and H5+H6 (post-2017 MCO-expanded regime via HS 2017 Note 9(b)(iv), 1:1 compatible). Primary exporter-selection period is 2019-2023 (H5/H6); 2015-2018 (including the 2017 transition year) are retained as separate historical observations.

## Reporting, Aggregation & Estimation Flags

All original observations are preserved without silent filtering:

- **`isReported` (`True` / `False`):** Indicates whether UN Comtrade marks the cell as directly submitted at that exact granular level. Across 2017-2023, 100% of World-partner (`partnerCode=0`), total-customs (`customsCode=C00`), all-mode (`motCode=0`) rows carry `isReported=False`. **`isReported=False` does not mean a value is invalid, missing, or unverified.**
- **`isAggregate` (`True` / `False`):** Indicates whether the returned observation is an aggregated summary row across lower-level breakdowns rather than a raw leaf record. **`isAggregate=True` does not mean the observation should be discarded.** (World-partner aggregates `partnerCode=0` remain separated from bilateral partner rows `partnerCode!=0` to prevent double counting.)
- **`legacyEstimationFlag` (official UN Comtrade estimation code):** Bitmask/integer flag indicating whether physical volume attributes (quantity and/or net weight) were statistically estimated by UNSD/international agencies rather than directly reported by national customs (`0` = No estimation, `2` = Quantity estimated, `4` = Net weight estimated, `6` = Both quantity and net weight estimated). In UN Comtrade v1, monetary `primaryValue` is unaffected and granular booleans (`isQtyEstimated`, `isNetWgtEstimated`) are preserved alongside `legacyEstimationFlag`.

## Commodity-Year Coverage Table

| HS | Year | Source | Total Reporters | Compatible Reporters | Incompatible Reporters | Compatible Global Exports (USD) | Min Exporters (>=90% Compat.) | Achieved Coverage | HS Status | Classifications |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---|
| 151211 | 2015 | reused | 77 | 77 | 0 | $5,270,627,111.61 | 8 | 92.20% | compatible_1to1 | `{"H3": 3, "H4": 74}` |
| 151211 | 2016 | reused | 81 | 81 | 0 | $6,326,599,816.52 | 7 | 91.83% | compatible_1to1 | `{"H3": 1, "H4": 80}` |
| 151211 | 2017 | reused | 83 | 83 | 0 | $7,331,276,071.86 | 7 | 90.83% | compatible_1to1 | `{"H3": 1, "H4": 17, "H5": 65}` |
| 151211 | 2018 | reused | 79 | 79 | 0 | $6,938,983,183.49 | 8 | 92.05% | compatible_1to1 | `{"H4": 7, "H5": 72}` |
| 151211 | 2019 | reused | 84 | 84 | 0 | $7,649,329,852.82 | 8 | 90.73% | compatible_1to1 | `{"H4": 6, "H5": 78}` |
| 151211 | 2020 | reused | 83 | 83 | 0 | $8,849,469,135.59 | 8 | 91.17% | compatible_1to1 | `{"H4": 4, "H5": 79}` |
| 151211 | 2021 | reused | 78 | 78 | 0 | $11,037,467,581.31 | 7 | 90.13% | compatible_1to1 | `{"H3": 1, "H4": 1, "H5": 75, "H6": 1}` |
| 151211 | 2022 | reused | 91 | 91 | 0 | $11,551,192,280.91 | 10 | 90.95% | compatible_1to1 | `{"H2": 1, "H3": 1, "H4": 1, "H5": 12, "H6": 76}` |
| 151211 | 2023 | reused | 84 | 84 | 0 | $9,208,076,892.19 | 10 | 90.96% | compatible_1to1 | `{"H3": 1, "H4": 3, "H5": 4, "H6": 76}` |
| 151219 | 2015 | reused | 112 | 112 | 0 | $3,144,486,513.30 | 20 | 90.67% | compatible_1to1 | `{"H3": 3, "H4": 109}` |
| 151219 | 2016 | reused | 108 | 108 | 0 | $3,335,230,773.91 | 19 | 90.18% | compatible_1to1 | `{"H2": 1, "H3": 2, "H4": 105}` |
| 151219 | 2017 | reused | 111 | 111 | 0 | $3,558,498,221.22 | 19 | 90.88% | compatible_1to1 | `{"H3": 1, "H4": 27, "H5": 83}` |
| 151219 | 2018 | reused | 117 | 117 | 0 | $3,486,273,001.59 | 21 | 90.78% | compatible_1to1 | `{"H3": 1, "H4": 18, "H5": 98}` |
| 151219 | 2019 | reused | 117 | 117 | 0 | $3,643,833,392.37 | 21 | 90.59% | compatible_1to1 | `{"H4": 12, "H5": 105}` |
| 151219 | 2020 | reused | 105 | 105 | 0 | $4,402,796,696.59 | 20 | 90.25% | compatible_1to1 | `{"H4": 5, "H5": 100}` |
| 151219 | 2021 | reused | 112 | 112 | 0 | $5,648,386,441.90 | 23 | 90.91% | compatible_1to1 | `{"H3": 2, "H4": 5, "H5": 104, "H6": 1}` |
| 151219 | 2022 | reused | 110 | 110 | 0 | $7,005,691,766.41 | 23 | 90.52% | compatible_1to1 | `{"H2": 1, "H3": 2, "H4": 1, "H5": 20, "H6": 86}` |
| 151219 | 2023 | reused | 106 | 106 | 0 | $5,724,320,668.14 | 20 | 90.24% | compatible_1to1 | `{"H2": 1, "H3": 1, "H4": 2, "H5": 5, "H6": 97}` |
| 3102 | 2015 | reused | 126 | 126 | 0 | $23,460,148,229.91 | 26 | 90.18% | compatible_4digit_H2_H6 | `{"H2": 2, "H3": 7, "H4": 117}` |
| 3102 | 2016 | reused | 123 | 123 | 0 | $18,724,908,717.19 | 27 | 90.22% | compatible_4digit_H2_H6 | `{"H2": 3, "H3": 5, "H4": 115}` |
| 3102 | 2017 | reused | 129 | 129 | 0 | $18,279,338,435.39 | 31 | 90.03% | compatible_4digit_H2_H6 | `{"H2": 3, "H3": 4, "H4": 36, "H5": 86}` |
| 3102 | 2018 | reused | 126 | 126 | 0 | $20,314,425,345.40 | 30 | 90.53% | compatible_4digit_H2_H6 | `{"H2": 1, "H3": 1, "H4": 19, "H5": 105}` |
| 3102 | 2019 | reused | 121 | 121 | 0 | $20,990,091,889.74 | 28 | 90.39% | compatible_4digit_H2_H6 | `{"H3": 2, "H4": 9, "H5": 110}` |
| 3102 | 2020 | reused | 124 | 124 | 0 | $20,176,937,713.34 | 27 | 90.07% | compatible_4digit_H2_H6 | `{"H4": 10, "H5": 114}` |
| 3102 | 2021 | reused | 122 | 122 | 0 | $33,974,307,054.22 | 26 | 90.53% | compatible_4digit_H2_H6 | `{"H3": 1, "H4": 5, "H5": 115, "H6": 1}` |
| 3102 | 2022 | reused | 128 | 128 | 0 | $46,873,773,327.00 | 28 | 90.51% | compatible_4digit_H2_H6 | `{"H3": 2, "H4": 3, "H5": 28, "H6": 95}` |
| 3102 | 2023 | reused | 123 | 123 | 0 | $27,391,601,387.74 | 28 | 90.19% | compatible_4digit_H2_H6 | `{"H3": 1, "H4": 3, "H5": 6, "H6": 113}` |
| 3105 | 2015 | reused | 120 | 120 | 0 | $20,592,305,418.58 | 20 | 90.30% | compatible_4digit_H2_H6 | `{"H2": 2, "H3": 5, "H4": 113}` |
| 3105 | 2016 | reused | 128 | 128 | 0 | $17,036,915,433.81 | 22 | 90.40% | compatible_4digit_H2_H6 | `{"H2": 2, "H3": 4, "H4": 122}` |
| 3105 | 2017 | reused | 129 | 129 | 0 | $18,105,112,934.29 | 23 | 90.52% | compatible_4digit_H2_H6 | `{"H2": 1, "H3": 2, "H4": 40, "H5": 86}` |
| 3105 | 2018 | reused | 123 | 123 | 0 | $21,235,999,148.01 | 22 | 90.24% | compatible_4digit_H2_H6 | `{"H2": 2, "H3": 1, "H4": 17, "H5": 103}` |
| 3105 | 2019 | reused | 124 | 124 | 0 | $20,067,579,409.78 | 23 | 90.57% | compatible_4digit_H2_H6 | `{"H3": 1, "H4": 9, "H5": 114}` |
| 3105 | 2020 | reused | 127 | 127 | 0 | $19,429,083,986.41 | 24 | 90.44% | compatible_4digit_H2_H6 | `{"H3": 2, "H4": 7, "H5": 118}` |
| 3105 | 2021 | reused | 125 | 125 | 0 | $30,801,544,580.67 | 20 | 90.15% | compatible_4digit_H2_H6 | `{"H3": 3, "H4": 6, "H5": 115, "H6": 1}` |
| 3105 | 2022 | reused | 125 | 125 | 0 | $34,035,856,069.75 | 20 | 90.36% | compatible_4digit_H2_H6 | `{"H3": 2, "H4": 3, "H5": 25, "H6": 95}` |
| 3105 | 2023 | reused | 126 | 126 | 0 | $25,785,668,165.90 | 23 | 90.07% | compatible_4digit_H2_H6 | `{"H3": 2, "H4": 1, "H5": 8, "H6": 115}` |
| 2709 | 2015 | reused | 108 | 108 | 0 | $694,439,043,564.39 | 19 | 90.59% | compatible_1to1 | `{"H2": 3, "H3": 5, "H4": 100}` |
| 2709 | 2016 | reused | 107 | 107 | 0 | $609,034,884,051.14 | 19 | 90.79% | compatible_1to1 | `{"H2": 4, "H3": 3, "H4": 100}` |
| 2709 | 2017 | reused | 107 | 107 | 0 | $595,088,809,060.55 | 19 | 90.91% | compatible_1to1 | `{"H2": 2, "H3": 2, "H4": 33, "H5": 70}` |
| 2709 | 2018 | reused | 99 | 99 | 0 | $1,002,187,906,724.26 | 17 | 90.56% | compatible_1to1 | `{"H2": 2, "H3": 1, "H4": 14, "H5": 82}` |
| 2709 | 2019 | reused | 103 | 103 | 0 | $957,527,387,153.39 | 16 | 90.01% | compatible_1to1 | `{"H2": 1, "H3": 1, "H4": 12, "H5": 89}` |
| 2709 | 2020 | reused | 98 | 98 | 0 | $628,113,018,474.78 | 15 | 90.59% | compatible_1to1 | `{"H3": 1, "H4": 7, "H5": 90}` |
| 2709 | 2021 | reused | 99 | 99 | 0 | $984,856,151,885.10 | 16 | 90.24% | compatible_1to1 | `{"H2": 1, "H3": 1, "H4": 5, "H5": 92}` |
| 2709 | 2022 | reused | 102 | 102 | 0 | $1,353,154,008,566.88 | 17 | 91.36% | compatible_1to1 | `{"H2": 1, "H3": 1, "H4": 2, "H5": 25, "H6": 73}` |
| 2709 | 2023 | reused | 102 | 102 | 0 | $1,170,039,185,989.88 | 16 | 90.05% | compatible_1to1 | `{"H2": 1, "H3": 1, "H4": 3, "H5": 10, "H6": 87}` |
| 8542 | 2015 | reused | 141 | 139 | 2 | $490,353,541,833.60 | 9 | 91.47% | pre2017_H3_H4 (H2 excluded) | `{"H2": 2, "H3": 8, "H4": 131}` |
| 8542 | 2016 | reused | 151 | 148 | 3 | $506,998,936,562.17 | 9 | 90.84% | pre2017_H3_H4 (H2 excluded) | `{"H2": 3, "H3": 8, "H4": 140}` |
| 8542 | 2017 | reused | 151 | 98 | 53 | $515,082,685,514.39 | 8 | 91.56% | split_regime_transition_2017 | `{"H2": 2, "H3": 7, "H4": 44, "H5": 98}` |
| 8542 | 2018 | reused | 145 | 118 | 27 | $688,334,225,588.23 | 9 | 92.09% | post2017_H5_H6 (minor legacy) | `{"H2": 2, "H3": 3, "H4": 22, "H5": 118}` |
| 8542 | 2019 | reused | 148 | 128 | 20 | $702,374,201,871.01 | 10 | 91.47% | post2017_H5_H6 (primary) | `{"H3": 3, "H4": 17, "H5": 128}` |
| 8542 | 2020 | reused | 145 | 134 | 11 | $784,918,503,290.18 | 9 | 90.35% | post2017_H5_H6 (primary) | `{"H4": 11, "H5": 134}` |
| 8542 | 2021 | reused | 153 | 140 | 13 | $1,007,399,649,980.11 | 9 | 90.68% | post2017_H5_H6 (primary) | `{"H3": 5, "H4": 8, "H5": 139, "H6": 1}` |
| 8542 | 2022 | reused | 150 | 140 | 10 | $1,076,983,436,433.36 | 9 | 90.96% | post2017_H5_H6 (primary) | `{"H3": 5, "H4": 5, "H5": 34, "H6": 106}` |
| 8542 | 2023 | reused | 148 | 141 | 7 | $951,812,152,398.58 | 9 | 90.59% | post2017_H5_H6 (primary) | `{"H3": 1, "H4": 6, "H5": 14, "H6": 127}` |

## Years Where Clean 90% Coverage Could Not Be Established Across All Reporters

- 8542 2015 (`pre2017_H3_H4 (H2 excluded)`): 2/141 reporters (2.8437% of raw value) use non-regime editions ['H2'].
- 8542 2016 (`pre2017_H3_H4 (H2 excluded)`): 3/151 reporters (2.8350% of raw value) use non-regime editions ['H2'].
- 8542 2017 (`split_regime_transition_2017`): 53/151 reporters (16.7114% of raw value) use non-regime editions ['H2', 'H3', 'H4'].
- 8542 2018 (`post2017_H5_H6 (minor legacy)`): 27/145 reporters (2.2509% of raw value) use non-regime editions ['H2', 'H3', 'H4'].
- 8542 2019 (`post2017_H5_H6 (primary)`): 20/148 reporters (0.3176% of raw value) use non-regime editions ['H3', 'H4'].
- 8542 2020 (`post2017_H5_H6 (primary)`): 11/145 reporters (0.3522% of raw value) use non-regime editions ['H4'].
- 8542 2021 (`post2017_H5_H6 (primary)`): 13/153 reporters (0.0015% of raw value) use non-regime editions ['H3', 'H4'].
- 8542 2022 (`post2017_H5_H6 (primary)`): 10/150 reporters (0.0000% of raw value) use non-regime editions ['H3', 'H4'].
- 8542 2023 (`post2017_H5_H6 (primary)`): 7/148 reporters (0.0001% of raw value) use non-regime editions ['H3', 'H4'].

## Reporting & Aggregation Flag Summary

- `151211` 2015: `isReported`={"False": 39, "True": 38}, `isAggregate`={"False": 38, "True": 39}, `legacyEstimationFlag`={"0": 73, "6": 4}
- `151211` 2016: `isReported`={"False": 53, "True": 28}, `isAggregate`={"False": 28, "True": 53}, `legacyEstimationFlag`={"0": 71, "6": 10}
- `151211` 2017: `isReported`={"False": 83}, `isAggregate`={"True": 83}, `legacyEstimationFlag`={"0": 78, "6": 5}
- `151211` 2018: `isReported`={"False": 79}, `isAggregate`={"True": 79}, `legacyEstimationFlag`={"0": 65, "6": 14}
- `151211` 2019: `isReported`={"False": 84}, `isAggregate`={"True": 84}, `legacyEstimationFlag`={"0": 68, "6": 16}
- `151211` 2020: `isReported`={"False": 83}, `isAggregate`={"True": 83}, `legacyEstimationFlag`={"0": 64, "6": 19}
- `151211` 2021: `isReported`={"False": 78}, `isAggregate`={"True": 78}, `legacyEstimationFlag`={"0": 66, "6": 12}
- `151211` 2022: `isReported`={"False": 91}, `isAggregate`={"True": 91}, `legacyEstimationFlag`={"0": 75, "2": 1, "6": 15}
- `151211` 2023: `isReported`={"False": 84}, `isAggregate`={"True": 84}, `legacyEstimationFlag`={"0": 66, "4": 1, "6": 17}
- `151219` 2015: `isReported`={"False": 57, "True": 55}, `isAggregate`={"False": 55, "True": 57}, `legacyEstimationFlag`={"0": 103, "6": 9}
- `151219` 2016: `isReported`={"False": 65, "True": 43}, `isAggregate`={"False": 43, "True": 65}, `legacyEstimationFlag`={"0": 93, "6": 15}
- `151219` 2017: `isReported`={"False": 111}, `isAggregate`={"True": 111}, `legacyEstimationFlag`={"0": 98, "6": 13}
- `151219` 2018: `isReported`={"False": 117}, `isAggregate`={"True": 117}, `legacyEstimationFlag`={"0": 102, "6": 15}
- `151219` 2019: `isReported`={"False": 117}, `isAggregate`={"True": 117}, `legacyEstimationFlag`={"0": 98, "6": 19}
- `151219` 2020: `isReported`={"False": 105}, `isAggregate`={"True": 105}, `legacyEstimationFlag`={"0": 84, "6": 21}
- `151219` 2021: `isReported`={"False": 112}, `isAggregate`={"True": 112}, `legacyEstimationFlag`={"0": 90, "6": 22}
- `151219` 2022: `isReported`={"False": 110}, `isAggregate`={"True": 110}, `legacyEstimationFlag`={"0": 93, "2": 1, "6": 16}
- `151219` 2023: `isReported`={"False": 106}, `isAggregate`={"True": 106}, `legacyEstimationFlag`={"0": 87, "2": 1, "6": 18}
- `3102` 2015: `isReported`={"False": 65, "True": 61}, `isAggregate`={"False": 61, "True": 65}, `legacyEstimationFlag`={"0": 105, "6": 21}
- `3102` 2016: `isReported`={"False": 72, "True": 51}, `isAggregate`={"False": 51, "True": 72}, `legacyEstimationFlag`={"0": 101, "6": 22}
- `3102` 2017: `isReported`={"False": 129}, `isAggregate`={"True": 129}, `legacyEstimationFlag`={"0": 107, "6": 22}
- `3102` 2018: `isReported`={"False": 126}, `isAggregate`={"True": 126}, `legacyEstimationFlag`={"0": 97, "6": 29}
- `3102` 2019: `isReported`={"False": 121}, `isAggregate`={"True": 121}, `legacyEstimationFlag`={"0": 81, "6": 40}
- `3102` 2020: `isReported`={"False": 124}, `isAggregate`={"True": 124}, `legacyEstimationFlag`={"0": 90, "6": 34}
- `3102` 2021: `isReported`={"False": 122}, `isAggregate`={"True": 122}, `legacyEstimationFlag`={"0": 94, "6": 28}
- `3102` 2022: `isReported`={"False": 128}, `isAggregate`={"True": 128}, `legacyEstimationFlag`={"0": 103, "6": 25}
- `3102` 2023: `isReported`={"False": 123}, `isAggregate`={"True": 123}, `legacyEstimationFlag`={"0": 88, "6": 35}
- `3105` 2015: `isReported`={"False": 62, "True": 58}, `isAggregate`={"False": 58, "True": 62}, `legacyEstimationFlag`={"0": 97, "6": 23}
- `3105` 2016: `isReported`={"False": 75, "True": 53}, `isAggregate`={"False": 53, "True": 75}, `legacyEstimationFlag`={"0": 99, "6": 29}
- `3105` 2017: `isReported`={"False": 129}, `isAggregate`={"True": 129}, `legacyEstimationFlag`={"0": 110, "6": 19}
- `3105` 2018: `isReported`={"False": 123}, `isAggregate`={"True": 123}, `legacyEstimationFlag`={"0": 93, "6": 30}
- `3105` 2019: `isReported`={"False": 124}, `isAggregate`={"True": 124}, `legacyEstimationFlag`={"0": 84, "6": 40}
- `3105` 2020: `isReported`={"False": 127}, `isAggregate`={"True": 127}, `legacyEstimationFlag`={"0": 90, "6": 37}
- `3105` 2021: `isReported`={"False": 125}, `isAggregate`={"True": 125}, `legacyEstimationFlag`={"0": 92, "6": 33}
- `3105` 2022: `isReported`={"False": 125}, `isAggregate`={"True": 125}, `legacyEstimationFlag`={"0": 87, "6": 38}
- `3105` 2023: `isReported`={"False": 126}, `isAggregate`={"True": 126}, `legacyEstimationFlag`={"0": 92, "4": 1, "6": 33}
- `2709` 2015: `isReported`={"False": 56, "True": 52}, `isAggregate`={"False": 52, "True": 56}, `legacyEstimationFlag`={"0": 94, "6": 14}
- `2709` 2016: `isReported`={"False": 61, "True": 46}, `isAggregate`={"False": 46, "True": 61}, `legacyEstimationFlag`={"0": 93, "6": 14}
- `2709` 2017: `isReported`={"False": 107}, `isAggregate`={"True": 107}, `legacyEstimationFlag`={"0": 91, "6": 16}
- `2709` 2018: `isReported`={"False": 99}, `isAggregate`={"True": 99}, `legacyEstimationFlag`={"0": 74, "6": 25}
- `2709` 2019: `isReported`={"False": 103}, `isAggregate`={"True": 103}, `legacyEstimationFlag`={"0": 76, "6": 27}
- `2709` 2020: `isReported`={"False": 98}, `isAggregate`={"True": 98}, `legacyEstimationFlag`={"0": 74, "6": 24}
- `2709` 2021: `isReported`={"False": 99}, `isAggregate`={"True": 99}, `legacyEstimationFlag`={"0": 81, "4": 1, "6": 17}
- `2709` 2022: `isReported`={"False": 102}, `isAggregate`={"True": 102}, `legacyEstimationFlag`={"0": 88, "6": 14}
- `2709` 2023: `isReported`={"False": 102}, `isAggregate`={"True": 102}, `legacyEstimationFlag`={"0": 86, "4": 1, "6": 15}
- `8542` 2015: `isReported`={"False": 70, "True": 71}, `isAggregate`={"False": 71, "True": 70}, `legacyEstimationFlag`={"0": 97, "2": 9, "4": 27, "6": 8}
- `8542` 2016: `isReported`={"False": 91, "True": 60}, `isAggregate`={"False": 60, "True": 91}, `legacyEstimationFlag`={"0": 105, "2": 8, "4": 26, "6": 12}
- `8542` 2017: `isReported`={"False": 151}, `isAggregate`={"True": 151}, `legacyEstimationFlag`={"0": 109, "2": 10, "4": 15, "6": 17}
- `8542` 2018: `isReported`={"False": 145}, `isAggregate`={"True": 145}, `legacyEstimationFlag`={"0": 97, "2": 16, "4": 8, "6": 24}
- `8542` 2019: `isReported`={"False": 148}, `isAggregate`={"True": 148}, `legacyEstimationFlag`={"0": 58, "2": 24, "4": 24, "6": 42}
- `8542` 2020: `isReported`={"False": 145}, `isAggregate`={"True": 145}, `legacyEstimationFlag`={"0": 60, "2": 26, "4": 30, "6": 29}
- `8542` 2021: `isReported`={"False": 153}, `isAggregate`={"True": 153}, `legacyEstimationFlag`={"0": 74, "2": 19, "4": 44, "6": 16}
- `8542` 2022: `isReported`={"False": 150}, `isAggregate`={"True": 150}, `legacyEstimationFlag`={"0": 90, "2": 7, "4": 47, "6": 6}
- `8542` 2023: `isReported`={"False": 148}, `isAggregate`={"True": 148}, `legacyEstimationFlag`={"0": 101, "2": 6, "4": 35, "6": 6}
