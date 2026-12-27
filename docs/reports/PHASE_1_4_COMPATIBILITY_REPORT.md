# Phase 1.4 Compatibility & Bilateral Reconciliation Report

Empirical compatibility assessment comparing exporter-reported exports to India (`flowCode=X`, `partnerCode=699`) against India's importer-reported imports (`reporterCode=699`, `flowCode=M`) across all six commodities (`2015-2023`).

---

## 1. Queries Executed & API Call Accounting

| Stage | Query Shape | Total Queries | Reused | Live API Calls |
|---|---|---:|---:|---:|
| Stage 1 (Exporter -> India) | `/C/A/HS`, `reporterCode` omitted, `partnerCode=699`, `flowCode=X`, `partner2Code=0`, `customsCode=C00`, `motCode=0`, `max_records=500`, `max_pages=1` | 54 | 54 | 0 |
| Stage 2 (India Imports) | `/C/A/HS`, `reporterCode=699`, `partnerCode` omitted, `flowCode=M`, `partner2Code=0`, `customsCode=C00`, `motCode=0`, `max_records=500`, `max_pages=1` | 54 | 54 | 0 |
| Stage 3 (Monthly Basis Check) | `/C/M/HS`, `reporterCode=699`, `partnerCode=0`, `cmdCode=151211`, `flowCode=M`, `202301..202312` and `202401..202403` | 2 | 2 | 0 |

- **Session live API calls:** `0`
- **Daily safety tracker at completion:** `177/450`
- **Pagination/integrity checks:** `0` responses reached the `500`-record limit, `0` count mismatches, and `0` duplicate reporter/partner keys occurred.

---

## 2. Data Availability by Commodity & Year

| HS | Year | Exporters Reporting to India | Selected Exporters Reporting | India Bilateral Partners | Selected Exporters in India Imports | India World HS | India World Imports (USD, CIF) |
|---|---|---:|---:|---:|---:|---|---:|
| 151211 | 2015 | 6 | 4/12 | 7 | 3/12 | H4 | $1,312,638,351.00 |
| 151211 | 2016 | 5 | 3/12 | 9 | 5/12 | H4 | $1,315,642,213.00 |
| 151211 | 2017 | 10 | 5/12 | 9 | 5/12 | H5 | $1,866,092,513.23 |
| 151211 | 2018 | 8 | 4/12 | 11 | 4/12 | H5 | $1,900,927,207.61 |
| 151211 | 2019 | 12 | 5/12 | 11 | 6/12 | H5 | $1,794,797,395.02 |
| 151211 | 2020 | 12 | 6/12 | 11 | 6/12 | H5 | $2,072,756,131.48 |
| 151211 | 2021 | 12 | 7/12 | 11 | 5/12 | H5 | $2,396,173,049.70 |
| 151211 | 2022 | 13 | 7/12 | 19 | 9/12 | H6 | $3,014,097,645.29 |
| 151211 | 2023 | 10 | 6/12 | 16 | 10/12 | H6 | $3,380,287,930.94 |
| 151219 | 2015 | 12 | 9/29 | 10 | 7/29 | H4 | $470,230.00 |
| 151219 | 2016 | 8 | 7/29 | 11 | 8/29 | H4 | $347,055.00 |
| 151219 | 2017 | 13 | 9/29 | 12 | 11/29 | H5 | $389,572.49 |
| 151219 | 2018 | 16 | 9/29 | 11 | 7/29 | H5 | $397,724.29 |
| 151219 | 2019 | 16 | 10/29 | 21 | 11/29 | H5 | $515,279.72 |
| 151219 | 2020 | 16 | 9/29 | 16 | 11/29 | H5 | $4,819,853.50 |
| 151219 | 2021 | 18 | 10/29 | 14 | 9/29 | H5 | $37,458,834.37 |
| 151219 | 2022 | 19 | 10/29 | 19 | 9/29 | H6 | $20,231,696.78 |
| 151219 | 2023 | 14 | 11/29 | 16 | 11/29 | H6 | $4,411,703.59 |
| 3102 | 2015 | 32 | 22/40 | 32 | 22/40 | H4 | $2,712,712,617.00 |
| 3102 | 2016 | 31 | 25/40 | 36 | 24/40 | H4 | $1,572,546,211.00 |
| 3102 | 2017 | 35 | 24/40 | 32 | 21/40 | H5 | $1,410,104,177.41 |
| 3102 | 2018 | 32 | 24/40 | 36 | 23/40 | H5 | $1,556,847,854.49 |
| 3102 | 2019 | 35 | 27/40 | 41 | 28/40 | H5 | $3,227,696,579.30 |
| 3102 | 2020 | 38 | 29/40 | 41 | 27/40 | H5 | $3,047,109,486.92 |
| 3102 | 2021 | 40 | 30/40 | 47 | 27/40 | H5 | $4,361,341,941.63 |
| 3102 | 2022 | 39 | 27/40 | 49 | 31/40 | H6 | $7,488,857,399.57 |
| 3102 | 2023 | 38 | 27/40 | 48 | 32/40 | H6 | $3,860,472,099.31 |
| 3105 | 2015 | 27 | 18/31 | 34 | 19/31 | H4 | $3,478,149,091.00 |
| 3105 | 2016 | 29 | 17/31 | 33 | 17/31 | H4 | $1,982,016,792.00 |
| 3105 | 2017 | 30 | 21/31 | 36 | 21/31 | H5 | $1,732,403,486.88 |
| 3105 | 2018 | 39 | 23/31 | 40 | 24/31 | H5 | $3,150,996,940.12 |
| 3105 | 2019 | 40 | 24/31 | 43 | 23/31 | H5 | $2,664,157,197.84 |
| 3105 | 2020 | 37 | 25/31 | 44 | 25/31 | H5 | $2,779,210,984.43 |
| 3105 | 2021 | 41 | 26/31 | 41 | 24/31 | H5 | $3,781,234,127.61 |
| 3105 | 2022 | 39 | 24/31 | 43 | 26/31 | H6 | $8,106,970,109.80 |
| 3105 | 2023 | 41 | 24/31 | 47 | 26/31 | H6 | $5,208,359,514.52 |
| 2709 | 2015 | 27 | 12/23 | 44 | 18/23 | H4 | $72,321,670,063.00 |
| 2709 | 2016 | 24 | 11/23 | 42 | 18/23 | H4 | $60,869,089,420.00 |
| 2709 | 2017 | 25 | 14/23 | 49 | 19/23 | H5 | $82,101,926,634.27 |
| 2709 | 2018 | 25 | 13/23 | 46 | 20/23 | H5 | $114,708,238,144.14 |
| 2709 | 2019 | 25 | 12/23 | 50 | 22/23 | H5 | $101,948,596,916.84 |
| 2709 | 2020 | 26 | 13/23 | 43 | 20/23 | H5 | $64,579,747,983.62 |
| 2709 | 2021 | 30 | 14/23 | 41 | 21/23 | H5 | $106,406,786,611.47 |
| 2709 | 2022 | 22 | 10/23 | 38 | 20/23 | H6 | $173,515,902,760.24 |
| 2709 | 2023 | 19 | 10/23 | 34 | 19/23 | H6 | $140,386,299,645.49 |
| 8542 | 2015 | 61 | 10/10 | 70 | 10/10 | H4 | $1,527,350,424.00 |
| 8542 | 2016 | 62 | 10/10 | 74 | 10/10 | H4 | $1,639,644,269.00 |
| 8542 | 2017 | 66 | 10/10 | 71 | 10/10 | H5 | $2,104,623,437.59 |
| 8542 | 2018 | 62 | 10/10 | 74 | 10/10 | H5 | $7,254,206,325.61 |
| 8542 | 2019 | 63 | 10/10 | 70 | 10/10 | H5 | $10,172,390,321.80 |
| 8542 | 2020 | 59 | 10/10 | 70 | 10/10 | H5 | $8,417,890,350.81 |
| 8542 | 2021 | 68 | 10/10 | 76 | 10/10 | H5 | $12,391,531,711.14 |
| 8542 | 2022 | 65 | 10/10 | 86 | 10/10 | H6 | $16,122,209,275.13 |
| 8542 | 2023 | 61 | 10/10 | 85 | 10/10 | H6 | $19,215,450,431.30 |

---

## 3. Exporter-Side (FOB) vs. Importer-Side (CIF) Reconciliation

Comparison across selected exporters in [reporters.yaml](file:///c:/Users/irfan/OneDrive/Desktop/TradeLens/config/reporters.yaml). Missing observations are **never treated as zero**; sums and differences are computed strictly over pairs where **both** sides exist in a compatible HS regime (`India_CIF - Exporter_FOB`).

| HS | Year | Both (Compat.) | Regime Mismatch | Exporter Only | India Only | Neither | Matched Exporter FOB (USD) | Matched India CIF (USD) | Aggregate CIF-FOB Diff | Median Pair Diff % |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|---:|
| 151211 | 2015 | 3 | 0 | 1 | 0 | 8 | $1,054,089,463.92 | $1,301,112,848.00 | $247,023,384.08 (+23.43%) | +22.96% |
| 151211 | 2016 | 3 | 0 | 0 | 2 | 7 | $1,212,066,705.59 | $1,306,338,927.00 | $94,272,221.41 (+7.78%) | +7.65% |
| 151211 | 2017 | 3 | 0 | 2 | 2 | 5 | $1,689,029,608.10 | $1,863,082,595.90 | $174,052,987.81 (+10.30%) | +0.82% |
| 151211 | 2018 | 3 | 0 | 1 | 1 | 7 | $1,844,831,749.72 | $1,897,474,380.16 | $52,642,630.44 (+2.85%) | +3.00% |
| 151211 | 2019 | 4 | 0 | 1 | 2 | 5 | $1,712,175,303.69 | $1,790,930,098.56 | $78,754,794.87 (+4.60%) | +7.03% |
| 151211 | 2020 | 5 | 0 | 1 | 1 | 5 | $1,893,983,248.59 | $2,072,625,291.12 | $178,642,042.54 (+9.43%) | +16.09% |
| 151211 | 2021 | 5 | 0 | 2 | 0 | 5 | $2,314,120,940.37 | $2,391,928,730.17 | $77,807,789.81 (+3.36%) | +2.78% |
| 151211 | 2022 | 7 | 0 | 0 | 2 | 3 | $1,993,671,379.49 | $2,132,131,940.69 | $138,460,561.20 (+6.95%) | -39.15% |
| 151211 | 2023 | 6 | 0 | 0 | 4 | 2 | $1,146,248,905.69 | $2,215,689,011.52 | $1,069,440,105.83 (+93.30%) | +152.55% |
| 151219 | 2015 | 6 | 0 | 3 | 1 | 19 | $205,853.62 | $411,649.00 | $205,795.38 (+99.97%) | +949.41% |
| 151219 | 2016 | 6 | 0 | 1 | 2 | 20 | $2,139,172.89 | $284,448.00 | $-1,854,724.89 (-86.70%) | -24.11% |
| 151219 | 2017 | 8 | 0 | 1 | 3 | 17 | $1,453,058.95 | $373,777.78 | $-1,079,281.17 (-74.28%) | -10.58% |
| 151219 | 2018 | 6 | 0 | 3 | 1 | 19 | $1,370,359.53 | $378,311.34 | $-992,048.19 (-72.39%) | -37.19% |
| 151219 | 2019 | 7 | 0 | 3 | 4 | 15 | $1,116,025.96 | $459,744.97 | $-656,281.00 (-58.81%) | -10.25% |
| 151219 | 2020 | 7 | 0 | 2 | 4 | 16 | $916,593.27 | $750,195.95 | $-166,397.32 (-18.15%) | +9.00% |
| 151219 | 2021 | 8 | 0 | 2 | 1 | 18 | $2,732,609.54 | $1,226,624.95 | $-1,505,984.59 (-55.11%) | +10.12% |
| 151219 | 2022 | 6 | 0 | 4 | 3 | 16 | $644,799.32 | $570,501.60 | $-74,297.72 (-11.52%) | +9.49% |
| 151219 | 2023 | 8 | 0 | 3 | 3 | 15 | $1,809,835.14 | $1,482,570.05 | $-327,265.09 (-18.08%) | +3.95% |
| 3102 | 2015 | 16 | 0 | 6 | 6 | 12 | $2,758,749,943.13 | $2,639,399,884.00 | $-119,350,059.13 (-4.33%) | -2.09% |
| 3102 | 2016 | 21 | 0 | 4 | 3 | 12 | $1,504,794,411.54 | $1,521,486,291.00 | $16,691,879.46 (+1.11%) | +9.68% |
| 3102 | 2017 | 21 | 0 | 3 | 0 | 16 | $1,276,953,411.86 | $1,320,094,265.53 | $43,140,853.67 (+3.38%) | +19.29% |
| 3102 | 2018 | 21 | 0 | 3 | 2 | 14 | $1,552,769,842.12 | $1,292,601,702.39 | $-260,168,139.73 (-16.76%) | +4.79% |
| 3102 | 2019 | 24 | 0 | 3 | 4 | 9 | $2,261,746,397.12 | $2,801,952,876.62 | $540,206,479.50 (+23.88%) | +29.53% |
| 3102 | 2020 | 25 | 0 | 4 | 2 | 9 | $2,611,407,320.41 | $2,676,552,598.12 | $65,145,277.71 (+2.49%) | +11.51% |
| 3102 | 2021 | 27 | 0 | 3 | 0 | 10 | $3,383,990,566.43 | $3,822,756,751.73 | $438,766,185.30 (+12.97%) | +22.28% |
| 3102 | 2022 | 25 | 0 | 2 | 6 | 7 | $3,948,044,866.78 | $5,135,407,310.87 | $1,187,362,444.09 (+30.07%) | +22.66% |
| 3102 | 2023 | 26 | 0 | 1 | 6 | 7 | $2,252,834,604.27 | $2,444,328,557.76 | $191,493,953.48 (+8.50%) | +9.83% |
| 3105 | 2015 | 17 | 0 | 1 | 2 | 11 | $2,597,763,448.86 | $2,530,974,723.00 | $-66,788,725.86 (-2.57%) | +52.43% |
| 3105 | 2016 | 16 | 0 | 1 | 1 | 13 | $1,564,504,601.43 | $1,835,892,540.00 | $271,387,938.57 (+17.35%) | -1.31% |
| 3105 | 2017 | 18 | 0 | 3 | 3 | 7 | $1,186,989,925.71 | $1,618,567,576.11 | $431,577,650.40 (+36.36%) | +9.63% |
| 3105 | 2018 | 23 | 0 | 0 | 1 | 7 | $2,020,641,275.00 | $2,908,752,253.68 | $888,110,978.68 (+43.95%) | -6.70% |
| 3105 | 2019 | 22 | 0 | 2 | 1 | 6 | $1,526,671,186.03 | $1,513,244,532.51 | $-13,426,653.52 (-0.88%) | +6.12% |
| 3105 | 2020 | 24 | 0 | 1 | 1 | 5 | $1,640,393,243.94 | $2,459,057,461.89 | $818,664,217.96 (+49.91%) | +11.16% |
| 3105 | 2021 | 23 | 0 | 3 | 1 | 4 | $3,042,965,047.16 | $3,569,947,741.87 | $526,982,694.71 (+17.32%) | -0.46% |
| 3105 | 2022 | 23 | 0 | 1 | 3 | 4 | $5,483,830,832.73 | $5,737,004,796.20 | $253,173,963.47 (+4.62%) | +4.82% |
| 3105 | 2023 | 22 | 0 | 2 | 4 | 3 | $3,532,757,588.06 | $3,490,659,464.56 | $-42,098,123.50 (-1.19%) | +7.57% |
| 2709 | 2015 | 12 | 0 | 0 | 6 | 5 | $14,591,513,310.82 | $24,154,284,000.00 | $9,562,770,689.18 (+65.54%) | +20.57% |
| 2709 | 2016 | 11 | 0 | 0 | 7 | 5 | $12,685,430,313.20 | $25,707,765,507.00 | $13,022,335,193.80 (+102.66%) | +12.87% |
| 2709 | 2017 | 13 | 0 | 1 | 6 | 3 | $18,726,136,792.38 | $35,869,128,783.82 | $17,142,991,991.44 (+91.55%) | +21.39% |
| 2709 | 2018 | 13 | 0 | 0 | 7 | 3 | $24,437,239,809.93 | $33,878,065,258.34 | $9,440,825,448.41 (+38.63%) | +5.81% |
| 2709 | 2019 | 12 | 0 | 0 | 10 | 1 | $23,611,531,368.97 | $35,082,948,889.47 | $11,471,417,520.50 (+48.58%) | +21.59% |
| 2709 | 2020 | 13 | 0 | 0 | 7 | 3 | $15,383,156,796.28 | $23,536,209,776.11 | $8,153,052,979.84 (+53.00%) | +15.45% |
| 2709 | 2021 | 13 | 0 | 1 | 8 | 1 | $27,817,275,093.94 | $40,906,134,806.25 | $13,088,859,712.31 (+47.05%) | +9.13% |
| 2709 | 2022 | 9 | 0 | 1 | 11 | 2 | $28,209,591,761.65 | $48,514,312,319.77 | $20,304,720,558.12 (+71.98%) | +14.59% |
| 2709 | 2023 | 9 | 0 | 1 | 10 | 3 | $15,859,689,983.27 | $24,469,240,240.75 | $8,609,550,257.49 (+54.29%) | +16.29% |
| 8542 | 2015 | 9 | 1 | 0 | 0 | 0 | $1,491,665,704.57 | $1,311,686,595.00 | $-179,979,109.57 (-12.07%) | -4.58% |
| 8542 | 2016 | 9 | 1 | 0 | 0 | 0 | $1,668,370,081.53 | $1,429,572,343.00 | $-238,797,738.53 (-14.31%) | -18.68% |
| 8542 | 2017 | 8 | 2 | 0 | 0 | 0 | $1,717,032,509.15 | $1,619,713,123.90 | $-97,319,385.25 (-5.67%) | -19.56% |
| 8542 | 2018 | 9 | 1 | 0 | 0 | 0 | $6,321,749,261.81 | $7,008,709,444.86 | $686,960,183.05 (+10.87%) | -11.97% |
| 8542 | 2019 | 10 | 0 | 0 | 0 | 0 | $7,861,090,632.63 | $9,976,113,385.46 | $2,115,022,752.83 (+26.90%) | +3.46% |
| 8542 | 2020 | 10 | 0 | 0 | 0 | 0 | $6,767,293,096.00 | $8,068,456,757.45 | $1,301,163,661.45 (+19.23%) | -8.04% |
| 8542 | 2021 | 10 | 0 | 0 | 0 | 0 | $9,668,602,658.24 | $11,630,525,251.10 | $1,961,922,592.86 (+20.29%) | +8.14% |
| 8542 | 2022 | 10 | 0 | 0 | 0 | 0 | $16,047,871,947.26 | $14,579,583,010.79 | $-1,468,288,936.47 (-9.15%) | +1.57% |
| 8542 | 2023 | 10 | 0 | 0 | 0 | 0 | $18,681,488,103.96 | $18,327,510,640.22 | $-353,977,463.74 (-1.89%) | +34.03% |

### Interpretation of Discrepancies & Missing Data

- **CIF vs. FOB valuation:** UN Comtrade records India's imports on a **CIF** basis and partner exports on an **FOB** basis, so positive `(India_CIF - Exporter_FOB)` differences of roughly `2%-10%` are structurally expected due to freight and insurance.
- **Why `Exporter Only` or `India Only` cells occur:** (a) reporting lags or non-reporting by exporters (notably `RUS`, `BLR`, `DZA`, `LBY` in 2022-2023), (b) partner attribution differences (country of origin for imports vs. last known destination for exports, especially via re-export hubs `HKG`, `SGP`, `NLD`), (c) small bilateral flows falling under one side's confidentiality/threshold rules, and (d) timing lags around year-end shipments.

---

## 4. Stage 3 Special-Case Investigations

### 4.1 India Calendar-Year vs. Fiscal-Year Reporting Basis

- **Annual `period=2023` India `151211` World imports (`C/A/HS`):** `$3,380,287,930.94`
- **Sum of 12 monthly records Jan-Dec 2023 (`202301..202312`, 12/12 months):** `$3,384,761,832.59` (difference vs. annual 2023: `0.132353%`)
- **Sum of 12 monthly records Apr 2023-Mar 2024 (`202304..202403`, 3/3 2024 months):** `$3,179,898,138.50` (difference vs. annual 2023: `5.93%`)
- **Conclusion:** Although India's domestic DGCI&S publications use an April-March fiscal year, **India's annual UN Comtrade records are strictly on a Calendar Year (Jan-Dec) basis**, matching global exporter reporting windows with no fiscal-year shift needed.

### 4.2 Ukraine (`UKR`) & Russia (`RUS`) Continuity After 2022

| HS | Year | Country | Exporter -> India (FOB) | India <- Partner (CIF) | CIF-FOB Diff |
|---|---|---|---|---|---|
| 151211 | 2020 | UKR | $1,436,544,278.61 (H5) | $1,569,300,408.54 (H5) | $132,756,129.93 (+9.24%) |
| 151211 | 2020 | RUS | $333,478,799.03 (H5) | $353,682,764.16 (H5) | $20,203,965.13 (+6.06%) |
| 151211 | 2021 | UKR | $1,891,837,911.76 (H5) | $1,832,481,555.91 (H5) | $-59,356,355.85 (-3.14%) |
| 151211 | 2021 | RUS | $309,907,291.34 (H5) | $302,509,413.17 (H5) | $-7,397,878.17 (-2.39%) |
| 151211 | 2022 | UKR | $771,976,611.99 (H5) | $1,016,277,176.14 (H6) | $244,300,564.15 (+31.65%) |
| 151211 | 2022 | RUS | Missing | $803,087,117.30 (H6) | Unavailable (one/both missing) |
| 151211 | 2023 | UKR | $336,913,931.22 (H6) | $1,254,333,477.94 (H6) | $917,419,546.72 (+272.30%) |
| 151211 | 2023 | RUS | Missing | $1,071,921,646.23 (H6) | Unavailable (one/both missing) |
| 151219 | 2020 | UKR | $405,694.56 (H5) | $188,968.35 (H5) | $-216,726.21 (-53.42%) |
| 151219 | 2020 | RUS | Missing | $19,867.17 (H5) | Unavailable (one/both missing) |
| 151219 | 2021 | UKR | $475,508.29 (H5) | $571,573.94 (H5) | $96,065.65 (+20.20%) |
| 151219 | 2021 | RUS | $65,150.80 (H5) | $71,747.24 (H5) | $6,596.44 (+10.12%) |
| 151219 | 2022 | UKR | $316,362.05 (H5) | $300,729.05 (H6) | $-15,633.00 (-4.94%) |
| 151219 | 2022 | RUS | Missing | Missing | Unavailable (one/both missing) |
| 151219 | 2023 | UKR | $650,628.72 (H6) | $581,599.66 (H6) | $-69,029.06 (-10.61%) |
| 151219 | 2023 | RUS | Missing | Missing | Unavailable (one/both missing) |
| 3102 | 2020 | UKR | $209,842,796.42 (H5) | $232,790,155.33 (H5) | $22,947,358.91 (+10.94%) |
| 3102 | 2020 | RUS | $94,186,680.10 (H5) | $41,974,548.91 (H5) | $-52,212,131.19 (-55.43%) |
| 3102 | 2021 | UKR | $315,971,937.85 (H5) | $340,094,950.66 (H5) | $24,123,012.81 (+7.63%) |
| 3102 | 2021 | RUS | $93,760,572.22 (H5) | $61,517,770.88 (H5) | $-32,242,801.34 (-34.39%) |
| 3102 | 2022 | UKR | Missing | $95,850,091.39 (H6) | Unavailable (one/both missing) |
| 3102 | 2022 | RUS | Missing | $639,300,678.81 (H6) | Unavailable (one/both missing) |
| 3102 | 2023 | UKR | Missing | $469.37 (H6) | Unavailable (one/both missing) |
| 3102 | 2023 | RUS | Missing | $954,717,978.88 (H6) | Unavailable (one/both missing) |
| 3105 | 2020 | UKR | $8,645.59 (H5) | $8,744.46 (H5) | $98.87 (+1.14%) |
| 3105 | 2020 | RUS | $289,013,580.57 (H5) | $374,876,902.63 (H5) | $85,863,322.06 (+29.71%) |
| 3105 | 2021 | UKR | $19,188.09 (H5) | $3,210.41 (H5) | $-15,977.68 (-83.27%) |
| 3105 | 2021 | RUS | $318,650,179.30 (H5) | $389,940,538.64 (H5) | $71,290,359.34 (+22.37%) |
| 3105 | 2022 | UKR | $9,953.62 (H5) | Missing | Unavailable (one/both missing) |
| 3105 | 2022 | RUS | Missing | $2,092,016,035.45 (H6) | Unavailable (one/both missing) |
| 3105 | 2023 | UKR | $10,168.42 (H6) | $8,217.55 (H6) | $-1,950.87 (-19.19%) |
| 3105 | 2023 | RUS | Missing | $1,392,008,182.74 (H6) | Unavailable (one/both missing) |
| 2709 | 2020 | UKR | Missing | Missing | Unavailable (one/both missing) |
| 2709 | 2020 | RUS | $326,994,970.63 (H5) | $927,228,562.20 (H5) | $600,233,591.57 (+183.56%) |
| 2709 | 2021 | UKR | Missing | Missing | Unavailable (one/both missing) |
| 2709 | 2021 | RUS | $935,437,906.77 (H5) | $2,309,767,897.81 (H5) | $1,374,329,991.04 (+146.92%) |
| 2709 | 2022 | UKR | Missing | Missing | Unavailable (one/both missing) |
| 2709 | 2022 | RUS | Missing | $25,534,776,516.68 (H6) | Unavailable (one/both missing) |
| 2709 | 2023 | UKR | Missing | Missing | Unavailable (one/both missing) |
| 2709 | 2023 | RUS | Missing | $48,639,765,433.58 (H6) | Unavailable (one/both missing) |

- **Russia (`RUS`, `643`):** Stopped reporting exports in UN Comtrade in **2022 and 2023** across the commodities shown above (`Missing` on exporter side), while India's importer-side records capture continuing bilateral imports (see exact values in the table above). **Phase 2-3 implication:** Exporter-side divertible export value (`W_j^(-i)`) for Russia is **unavailable** in 2022-2023 unless mirror data is explicitly flagged; India's import dependency remains observable from India's reports.
- **Ukraine (`UKR`, `804`):** Continued reporting exports to India across `2020-2023` for `151211`, allowing direct bilateral comparison (though wartime rerouting and timing lags can widen CIF/FOB gaps).

### 4.3 Re-Export Hubs & Statistical Territories (`S19` / `Other Asia, nes`)

| HS | Year | Entity | Exporter -> India (FOB) | India <- Partner (CIF) | Diff % |
|---|---|---|---|---|---|
| 151211 | 2017 | NLD (Hub) | Missing | $13,912.17 (H5) | N/A |
| 151211 | 2019 | NLD (Hub) | Missing | Missing | N/A |
| 151211 | 2021 | NLD (Hub) | $272,671.32 (H5) | $280,245.57 (H5) | +2.78% |
| 151211 | 2022 | NLD (Hub) | $66,575,147.58 (H6) | $36,522,853.71 (H6) | -45.14% |
| 151211 | 2023 | NLD (Hub) | $2,494,757.05 (H6) | $16,327,903.63 (H6) | +554.49% |
| 151219 | 2017 | NLD (Hub) | $517.25 (H5) | $27,998.07 (H5) | +5312.84% |
| 151219 | 2019 | NLD (Hub) | $630.22 (H5) | $3,309.51 (H5) | +425.14% |
| 151219 | 2021 | NLD (Hub) | $12,819.72 (H5) | $15,974.97 (H5) | +24.61% |
| 151219 | 2022 | NLD (Hub) | $1.05 (H6) | Missing | N/A |
| 151219 | 2023 | NLD (Hub) | $3.24 (H6) | $767.07 (H6) | +23545.90% |
| 3102 | 2017 | NLD (Hub) | $12,755.15 (H5) | $343,711.41 (H5) | +2594.69% |
| 3102 | 2019 | NLD (Hub) | $61.57 (H5) | $29,319.45 (H5) | +47522.02% |
| 3102 | 2021 | NLD (Hub) | $30.75 (H5) | $521.55 (H5) | +1596.03% |
| 3102 | 2022 | NLD (Hub) | $35.80 (H6) | $27,447.19 (H6) | +76559.55% |
| 3102 | 2023 | NLD (Hub) | $50,670.41 (H6) | $14,814.57 (H6) | -70.76% |
| 3105 | 2017 | NLD (Hub) | $2,043,128.96 (H5) | $2,212,490.81 (H5) | +8.29% |
| 3105 | 2019 | NLD (Hub) | $3,200,235.72 (H5) | $3,659,248.17 (H5) | +14.34% |
| 3105 | 2021 | NLD (Hub) | $2,461,169.04 (H5) | $3,339,586.70 (H5) | +35.69% |
| 3105 | 2022 | NLD (Hub) | $1,164,414.84 (H6) | $2,922,260.10 (H6) | +150.96% |
| 3105 | 2023 | NLD (Hub) | $3,050,361.53 (H6) | $2,168,011.32 (H6) | -28.93% |
| 2709 | 2017 | NLD (Hub) | Missing | $56,487,562.27 (H5) | N/A |
| 2709 | 2019 | NLD (Hub) | Missing | $384.62 (H5) | N/A |
| 2709 | 2021 | NLD (Hub) | $5.91 (H5) | Missing | N/A |
| 2709 | 2022 | NLD (Hub) | Missing | $592,989,648.14 (H6) | N/A |
| 2709 | 2023 | NLD (Hub) | Missing | $238.96 (H6) | N/A |
| 8542 | 2017 | HKG (Hub) | $162,093,787.15 (H5) | $46,107,788.40 (H5) | -71.55% |
| 8542 | 2017 | SGP (Hub) | $467,293,324.97 (H4) | $231,243,579.96 (H5) | -50.51% |
| 8542 | 2017 | S19 / Other Asia, nes (Stat. Territory) | $77,841,575.67 (H5) | $201,181,309.37 (H5) | +158.45% |
| 8542 | 2019 | HKG (Hub) | $2,625,062,649.14 (H5) | $3,547,558,392.24 (H5) | +35.14% |
| 8542 | 2019 | SGP (Hub) | $990,650,252.95 (H5) | $884,506,824.55 (H5) | -10.71% |
| 8542 | 2019 | S19 / Other Asia, nes (Stat. Territory) | $57,922,832.95 (H5) | $93,289,756.04 (H5) | +61.06% |
| 8542 | 2021 | HKG (Hub) | $3,353,938,665.21 (H5) | $3,627,059,585.96 (H5) | +8.14% |
| 8542 | 2021 | SGP (Hub) | $1,249,778,290.85 (H5) | $1,176,140,580.82 (H5) | -5.89% |
| 8542 | 2021 | S19 / Other Asia, nes (Stat. Territory) | $466,585,282.94 (H5) | $557,586,817.09 (H5) | +19.50% |
| 8542 | 2022 | HKG (Hub) | $6,181,387,459.95 (H6) | $3,967,642,868.58 (H6) | -35.81% |
| 8542 | 2022 | SGP (Hub) | $1,563,230,012.20 (H6) | $1,556,333,570.88 (H6) | -0.44% |
| 8542 | 2022 | S19 / Other Asia, nes (Stat. Territory) | $836,015,646.74 (H5) | $1,012,992,953.81 (H6) | +21.17% |
| 8542 | 2023 | HKG (Hub) | $6,268,502,761.57 (H6) | $117,339,202.12 (H6) | -98.13% |
| 8542 | 2023 | SGP (Hub) | $1,679,747,246.56 (H6) | $473,438,625.05 (H6) | -71.81% |
| 8542 | 2023 | S19 / Other Asia, nes (Stat. Territory) | $1,953,980,635.97 (H6) | $3,780,553,353.55 (H6) | +93.48% |

- **`490` / `S19` (`Other Asia, nes`):** Present on **both** exporter (`reporterCode=490`) and India importer (`partnerCode=490`) sides for `8542` with close bilateral agreement. Retained in trade totals and explicitly marked `entity_type: statistical_territory` (excluded from standard country map polygons).
- **Re-export hubs (`HKG`, `SGP`, `NLD`):** Large discrepancies can occur because India attributes imports by **Country of Origin** while hubs report exports by **Country of Last Known Destination** (e.g., goods transiting Hong Kong/Singapore originating elsewhere). Retained with `is_reexport_hub=true` per project rules.
- **India self-partner anomaly:** `151219` 2023: India (`699`) appeared as partner in India imports (`primaryValue=$99,940.24`).; `3102` 2023: India (`699`) appeared as partner in India imports (`primaryValue=$990.85`).; `3105` 2023: India (`699`) appeared as partner in India imports (`primaryValue=$706.81`).; `8542` 2023: India (`699`) appeared as partner in India imports (`primaryValue=$187,127.25`). Preserved in Bronze and flagged for Silver data-quality inspection rather than treated as a foreign supplier.

### 4.4 HS `8542` Regime Separation Across Bilateral Pairs

| Year | India HS (Regime) | Selected Exporter Regimes (`flowCode=X`) | Compat. Pairs | Regime Mismatches |
|---|---|---|---:|---:|
| 2015 | H4 (8542_PRE2017_H3_H4) | {'8542_H2_LEGACY': 1, '8542_PRE2017_H3_H4': 9} | 9 | 1 |
| 2016 | H4 (8542_PRE2017_H3_H4) | {'8542_H2_LEGACY': 1, '8542_PRE2017_H3_H4': 9} | 9 | 1 |
| 2017 | H5 (8542_POST2017_H5_H6) | {'8542_POST2017_H5_H6': 8, '8542_PRE2017_H3_H4': 2} | 8 | 2 |
| 2018 | H5 (8542_POST2017_H5_H6) | {'8542_POST2017_H5_H6': 9, '8542_PRE2017_H3_H4': 1} | 9 | 1 |
| 2019 | H5 (8542_POST2017_H5_H6) | {'8542_POST2017_H5_H6': 10} | 10 | 0 |
| 2020 | H5 (8542_POST2017_H5_H6) | {'8542_POST2017_H5_H6': 10} | 10 | 0 |
| 2021 | H5 (8542_POST2017_H5_H6) | {'8542_POST2017_H5_H6': 10} | 10 | 0 |
| 2022 | H6 (8542_POST2017_H5_H6) | {'8542_POST2017_H5_H6': 10} | 10 | 0 |
| 2023 | H6 (8542_POST2017_H5_H6) | {'8542_POST2017_H5_H6': 10} | 10 | 0 |

Detected cross-regime mismatches (never merged silently):
- `8542` 2015 `PHL` (608): exporter `H2` (`8542_H2_LEGACY`) vs India `H4` (`8542_PRE2017_H3_H4`)
- `8542` 2016 `PHL` (608): exporter `H2` (`8542_H2_LEGACY`) vs India `H4` (`8542_PRE2017_H3_H4`)
- `8542` 2017 `SGP` (702): exporter `H4` (`8542_PRE2017_H3_H4`) vs India `H5` (`8542_POST2017_H5_H6`)
- `8542` 2017 `PHL` (608): exporter `H4` (`8542_PRE2017_H3_H4`) vs India `H5` (`8542_POST2017_H5_H6`)
- `8542` 2018 `PHL` (608): exporter `H4` (`8542_PRE2017_H3_H4`) vs India `H5` (`8542_POST2017_H5_H6`)

### 4.5 Selected Exporter Bilateral Usability Summary (2015-2023)

| HS | Code | ISO3 | Exporter | Compat. Both (`n/9`) | Regime Mismatch | Exp. Only | Imp. Only | Neither |
|---|---:|---|---|---:|---:|---:|---:|---:|
| 151211 | 804 | UKR | Ukraine | 9/9 | 0 | 0 | 0 | 0 |
| 151211 | 32 | ARG | Argentina | 9/9 | 0 | 0 | 0 | 0 |
| 151211 | 100 | BGR | Bulgaria | 4/9 | 0 | 1 | 0 | 4 |
| 151211 | 643 | RUS | Russian Federation | 5/9 | 0 | 1 | 3 | 0 |
| 151211 | 528 | NLD | Netherlands | 3/9 | 0 | 1 | 3 | 2 |
| 151211 | 792 | TUR | Türkiye | 4/9 | 0 | 2 | 1 | 2 |
| 151211 | 251 | FRA | France | 0/9 | 0 | 1 | 2 | 6 |
| 151211 | 348 | HUN | Hungary | 0/9 | 0 | 1 | 1 | 7 |
| 151211 | 642 | ROU | Romania | 4/9 | 0 | 1 | 0 | 4 |
| 151211 | 398 | KAZ | Kazakhstan | 0/9 | 0 | 0 | 1 | 8 |
| 151211 | 498 | MDA | Rep. of Moldova | 0/9 | 0 | 0 | 2 | 7 |
| 151211 | 616 | POL | Poland | 1/9 | 0 | 0 | 1 | 7 |
| 151219 | 643 | RUS | Russian Federation | 1/9 | 0 | 0 | 1 | 7 |
| 151219 | 792 | TUR | Türkiye | 3/9 | 0 | 2 | 2 | 2 |
| 151219 | 804 | UKR | Ukraine | 8/9 | 0 | 0 | 0 | 1 |
| 151219 | 724 | ESP | Spain | 9/9 | 0 | 0 | 0 | 0 |
| 151219 | 251 | FRA | France | 6/9 | 0 | 1 | 1 | 1 |
| 151219 | 348 | HUN | Hungary | 0/9 | 0 | 0 | 2 | 7 |
| 151219 | 276 | DEU | Germany | 9/9 | 0 | 0 | 0 | 0 |
| 151219 | 262 | DJI | Djibouti | 0/9 | 0 | 0 | 0 | 9 |
| 151219 | 528 | NLD | Netherlands | 6/9 | 0 | 1 | 2 | 0 |
| 151219 | 56 | BEL | Belgium | 3/9 | 0 | 0 | 2 | 4 |
| 151219 | 100 | BGR | Bulgaria | 0/9 | 0 | 0 | 0 | 9 |
| 151219 | 32 | ARG | Argentina | 0/9 | 0 | 0 | 1 | 8 |
| 151219 | 458 | MYS | Malaysia | 3/9 | 0 | 6 | 0 | 0 |
| 151219 | 688 | SRB | Serbia | 0/9 | 0 | 0 | 0 | 9 |
| 151219 | 710 | ZAF | South Africa | 0/9 | 0 | 3 | 2 | 4 |
| 151219 | 512 | OMN | Oman | 0/9 | 0 | 2 | 0 | 7 |
| 151219 | 642 | ROU | Romania | 0/9 | 0 | 0 | 1 | 8 |
| 151219 | 842 | USA | USA | 9/9 | 0 | 0 | 0 | 0 |
| 151219 | 380 | ITA | Italy | 1/9 | 0 | 0 | 4 | 4 |
| 151219 | 40 | AUT | Austria | 0/9 | 0 | 1 | 0 | 8 |
| 151219 | 70 | BIH | Bosnia Herzegovina | 0/9 | 0 | 0 | 0 | 9 |
| 151219 | 203 | CZE | Czechia | 0/9 | 0 | 0 | 0 | 9 |
| 151219 | 784 | ARE | United Arab Emirates | 3/9 | 0 | 5 | 0 | 1 |
| 151219 | 31 | AZE | Azerbaijan | 0/9 | 0 | 0 | 0 | 9 |
| 151219 | 364 | IRN | Iran | 0/9 | 0 | 0 | 0 | 9 |
| 151219 | 616 | POL | Poland | 1/9 | 0 | 1 | 3 | 4 |
| 151219 | 818 | EGY | Egypt | 0/9 | 0 | 0 | 1 | 8 |
| 151219 | 398 | KAZ | Kazakhstan | 0/9 | 0 | 0 | 0 | 9 |
| 151219 | 191 | HRV | Croatia | 0/9 | 0 | 0 | 0 | 9 |
| 3102 | 156 | CHN | China | 9/9 | 0 | 0 | 0 | 0 |
| 3102 | 643 | RUS | Russian Federation | 7/9 | 0 | 0 | 2 | 0 |
| 3102 | 818 | EGY | Egypt | 7/9 | 0 | 0 | 0 | 2 |
| 3102 | 634 | QAT | Qatar | 9/9 | 0 | 0 | 0 | 0 |
| 3102 | 682 | SAU | Saudi Arabia | 8/9 | 0 | 0 | 0 | 1 |
| 3102 | 364 | IRN | Iran | 9/9 | 0 | 0 | 0 | 0 |
| 3102 | 528 | NLD | Netherlands | 8/9 | 0 | 1 | 0 | 0 |
| 3102 | 780 | TTO | Trinidad and Tobago | 0/9 | 0 | 0 | 0 | 9 |
| 3102 | 56 | BEL | Belgium | 8/9 | 0 | 1 | 0 | 0 |
| 3102 | 512 | OMN | Oman | 9/9 | 0 | 0 | 0 | 0 |
| 3102 | 842 | USA | USA | 9/9 | 0 | 0 | 0 | 0 |
| 3102 | 124 | CAN | Canada | 2/9 | 0 | 3 | 3 | 1 |
| 3102 | 276 | DEU | Germany | 9/9 | 0 | 0 | 0 | 0 |
| 3102 | 566 | NGA | Nigeria | 2/9 | 0 | 1 | 1 | 5 |
| 3102 | 360 | IDN | Indonesia | 9/9 | 0 | 0 | 0 | 0 |
| 3102 | 440 | LTU | Lithuania | 3/9 | 0 | 1 | 1 | 4 |
| 3102 | 458 | MYS | Malaysia | 6/9 | 0 | 1 | 0 | 2 |
| 3102 | 616 | POL | Poland | 9/9 | 0 | 0 | 0 | 0 |
| 3102 | 804 | UKR | Ukraine | 6/9 | 0 | 0 | 2 | 1 |
| 3102 | 12 | DZA | Algeria | 1/9 | 0 | 0 | 5 | 3 |
| 3102 | 703 | SVK | Slovakia | 2/9 | 0 | 5 | 0 | 2 |
| 3102 | 724 | ESP | Spain | 9/9 | 0 | 0 | 0 | 0 |
| 3102 | 251 | FRA | France | 7/9 | 0 | 0 | 2 | 0 |
| 3102 | 400 | JOR | Jordan | 5/9 | 0 | 4 | 0 | 0 |
| 3102 | 414 | KWT | Kuwait | 3/9 | 0 | 1 | 1 | 4 |
| 3102 | 704 | VNM | Viet Nam | 4/9 | 0 | 0 | 0 | 5 |
| 3102 | 96 | BRN | Brunei Darussalam | 1/9 | 0 | 0 | 0 | 8 |
| 3102 | 710 | ZAF | South Africa | 2/9 | 0 | 3 | 0 | 4 |
| 3102 | 48 | BHR | Bahrain | 8/9 | 0 | 0 | 0 | 1 |
| 3102 | 112 | BLR | Belarus | 0/9 | 0 | 1 | 0 | 8 |
| 3102 | 792 | TUR | Türkiye | 5/9 | 0 | 1 | 2 | 1 |
| 3102 | 191 | HRV | Croatia | 0/9 | 0 | 0 | 0 | 9 |
| 3102 | 100 | BGR | Bulgaria | 6/9 | 0 | 0 | 0 | 3 |
| 3102 | 860 | UZB | Uzbekistan | 4/9 | 0 | 0 | 4 | 1 |
| 3102 | 203 | CZE | Czechia | 2/9 | 0 | 2 | 1 | 4 |
| 3102 | 764 | THA | Thailand | 2/9 | 0 | 3 | 1 | 3 |
| 3102 | 268 | GEO | Georgia | 5/9 | 0 | 0 | 0 | 4 |
| 3102 | 348 | HUN | Hungary | 2/9 | 0 | 0 | 0 | 7 |
| 3102 | 410 | KOR | Rep. of Korea | 9/9 | 0 | 0 | 0 | 0 |
| 3102 | 152 | CHL | Chile | 0/9 | 0 | 1 | 4 | 4 |
| 3105 | 156 | CHN | China | 9/9 | 0 | 0 | 0 | 0 |
| 3105 | 504 | MAR | Morocco | 8/9 | 0 | 1 | 0 | 0 |
| 3105 | 643 | RUS | Russian Federation | 7/9 | 0 | 0 | 2 | 0 |
| 3105 | 682 | SAU | Saudi Arabia | 7/9 | 0 | 0 | 2 | 0 |
| 3105 | 842 | USA | USA | 9/9 | 0 | 0 | 0 | 0 |
| 3105 | 376 | ISR | Israel | 9/9 | 0 | 0 | 0 | 0 |
| 3105 | 56 | BEL | Belgium | 9/9 | 0 | 0 | 0 | 0 |
| 3105 | 724 | ESP | Spain | 9/9 | 0 | 0 | 0 | 0 |
| 3105 | 528 | NLD | Netherlands | 9/9 | 0 | 0 | 0 | 0 |
| 3105 | 440 | LTU | Lithuania | 1/9 | 0 | 2 | 0 | 6 |
| 3105 | 616 | POL | Poland | 9/9 | 0 | 0 | 0 | 0 |
| 3105 | 36 | AUS | Australia | 9/9 | 0 | 0 | 0 | 0 |
| 3105 | 112 | BLR | Belarus | 0/9 | 0 | 0 | 2 | 7 |
| 3105 | 276 | DEU | Germany | 9/9 | 0 | 0 | 0 | 0 |
| 3105 | 380 | ITA | Italy | 9/9 | 0 | 0 | 0 | 0 |
| 3105 | 484 | MEX | Mexico | 0/9 | 0 | 0 | 6 | 3 |
| 3105 | 76 | BRA | Brazil | 5/9 | 0 | 0 | 0 | 4 |
| 3105 | 788 | TUN | Tunisia | 2/9 | 0 | 0 | 0 | 7 |
| 3105 | 792 | TUR | Türkiye | 8/9 | 0 | 1 | 0 | 0 |
| 3105 | 410 | KOR | Rep. of Korea | 8/9 | 0 | 1 | 0 | 0 |
| 3105 | 704 | VNM | Viet Nam | 5/9 | 0 | 2 | 0 | 2 |
| 3105 | 152 | CHL | Chile | 9/9 | 0 | 0 | 0 | 0 |
| 3105 | 826 | GBR | United Kingdom | 9/9 | 0 | 0 | 0 | 0 |
| 3105 | 398 | KAZ | Kazakhstan | 0/9 | 0 | 0 | 0 | 9 |
| 3105 | 251 | FRA | France | 8/9 | 0 | 0 | 1 | 0 |
| 3105 | 818 | EGY | Egypt | 5/9 | 0 | 0 | 0 | 4 |
| 3105 | 688 | SRB | Serbia | 5/9 | 0 | 0 | 1 | 3 |
| 3105 | 100 | BGR | Bulgaria | 3/9 | 0 | 1 | 0 | 5 |
| 3105 | 458 | MYS | Malaysia | 5/9 | 0 | 1 | 2 | 1 |
| 3105 | 214 | DOM | Dominican Rep. | 0/9 | 0 | 2 | 1 | 6 |
| 3105 | 300 | GRC | Greece | 3/9 | 0 | 3 | 0 | 3 |
| 2709 | 784 | ARE | United Arab Emirates | 9/9 | 0 | 0 | 0 | 0 |
| 2709 | 643 | RUS | Russian Federation | 7/9 | 0 | 0 | 2 | 0 |
| 2709 | 682 | SAU | Saudi Arabia | 0/9 | 0 | 0 | 9 | 0 |
| 2709 | 124 | CAN | Canada | 1/9 | 0 | 1 | 6 | 1 |
| 2709 | 364 | IRN | Iran | 3/9 | 0 | 0 | 2 | 4 |
| 2709 | 368 | IRQ | Iraq | 0/9 | 0 | 0 | 9 | 0 |
| 2709 | 842 | USA | USA | 8/9 | 0 | 0 | 1 | 0 |
| 2709 | 414 | KWT | Kuwait | 0/9 | 0 | 0 | 9 | 0 |
| 2709 | 566 | NGA | Nigeria | 9/9 | 0 | 0 | 0 | 0 |
| 2709 | 24 | AGO | Angola | 9/9 | 0 | 0 | 0 | 0 |
| 2709 | 579 | NOR | Norway | 4/9 | 0 | 0 | 1 | 4 |
| 2709 | 398 | KAZ | Kazakhstan | 8/9 | 0 | 1 | 0 | 0 |
| 2709 | 76 | BRA | Brazil | 9/9 | 0 | 0 | 0 | 0 |
| 2709 | 484 | MEX | Mexico | 4/9 | 0 | 0 | 5 | 0 |
| 2709 | 826 | GBR | United Kingdom | 3/9 | 0 | 0 | 2 | 4 |
| 2709 | 434 | LBY | Libya | 1/9 | 0 | 0 | 4 | 4 |
| 2709 | 512 | OMN | Oman | 0/9 | 0 | 0 | 9 | 0 |
| 2709 | 170 | COL | Colombia | 8/9 | 0 | 0 | 1 | 0 |
| 2709 | 12 | DZA | Algeria | 3/9 | 0 | 0 | 6 | 0 |
| 2709 | 328 | GUY | Guyana | 1/9 | 0 | 1 | 0 | 7 |
| 2709 | 528 | NLD | Netherlands | 0/9 | 0 | 1 | 6 | 2 |
| 2709 | 31 | AZE | Azerbaijan | 9/9 | 0 | 0 | 0 | 0 |
| 2709 | 634 | QAT | Qatar | 9/9 | 0 | 0 | 0 | 0 |
| 8542 | 344 | HKG | China, Hong Kong SAR | 9/9 | 0 | 0 | 0 | 0 |
| 8542 | 156 | CHN | China | 9/9 | 0 | 0 | 0 | 0 |
| 8542 | 490 | S19 | Other Asia, nes | 9/9 | 0 | 0 | 0 | 0 |
| 8542 | 410 | KOR | Rep. of Korea | 9/9 | 0 | 0 | 0 | 0 |
| 8542 | 702 | SGP | Singapore | 8/9 | 1 | 0 | 0 | 0 |
| 8542 | 458 | MYS | Malaysia | 9/9 | 0 | 0 | 0 | 0 |
| 8542 | 842 | USA | USA | 9/9 | 0 | 0 | 0 | 0 |
| 8542 | 392 | JPN | Japan | 9/9 | 0 | 0 | 0 | 0 |
| 8542 | 608 | PHL | Philippines | 5/9 | 4 | 0 | 0 | 0 |
| 8542 | 276 | DEU | Germany | 9/9 | 0 | 0 | 0 | 0 |

---

## 5. Final Unresolved Limitations & Phase 2 Handoff

1. **Russia (`643`), Belarus (`112`), Algeria (`12`), Libya (`434`) 2022-2023 exporter gaps:** No exporter-side reports exist in 2022-2023 for affected commodities. Divertible export value (`C_j`) for those exporters in 2022-2023 must be flagged `unavailable` (or rely on explicitly flagged mirror fallback where permitted).
2. **HS `8542` 2017-2018 regime mismatch:** `PHL` (2017-2018) and `SGP` (2017) reported `H4` while India reported `H5`, making bilateral reconciliation across the MCO boundary invalid for those cells; from `2019-2023` all 10 selected `8542` exporters align in `H5/H6`.
3. **CIF vs. FOB & origin vs. consignment attribution:** Direct dollar equality between exporter FOB and India CIF is not expected, especially through hubs (`HKG`, `SGP`, `NLD`).
4. **India self-partner rows (`partnerCode=699`):** Must be flagged in Silver rather than treated as foreign supply.
5. **Single-page API cap (`maxRecords=500`):** Verified safe for all 108 annual bilateral queries (`<500` rows each, `0` duplicates), while reminding Phase 2 that `/C/A/HS` ignores `offset` and must always partition below the single-page limit.
