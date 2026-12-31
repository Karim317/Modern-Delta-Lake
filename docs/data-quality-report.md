# Data Quality Investigation Report

## 1. Overview

This report documents the data-quality checks and investigation performed on the January 2025 NYC Yellow Taxi dataset as part of the Modern Delta Lakehouse project.

The pipeline uses a Bronze, Silver, and Gold medallion architecture.

## 2. Bronze Layer Profiling

The Bronze layer contains the original source records with ingestion metadata.

| Metric | Records |
|---|---:|
| Total records | 3,475,226 |
| Null vendor IDs | 0 |
| Null pickup timestamps | 0 |
| Null dropoff timestamps | 0 |
| Null distances | 0 |
| Null fares | 0 |
| Null total amounts | 0 |
| Invalid trip times | 2,051 |
| Negative distances | 0 |
| Zero distances | 90,893 |
| Negative fares | 144,118 |
| Negative total amounts | 63,037 |

*Note: These anomaly counts can overlap. They must not be added together to calculate unique rejected records.*

## 3. Silver Layer Validation

The Silver transformation separates records into clean and excluded Delta tables.

| Metric | Records |
|---|---:|
| Bronze records | 3,475,226 |
| Clean Silver records | 3,253,106 |
| Excluded records | 222,120 |
| Reconciliation difference | 0 |

All Bronze records are accounted for between the clean and excluded Silver datasets.

## 4. Zero-Fare Investigation

An investigation identified 592 records with a fare amount of zero in the Silver dataset.

| Metric | Result |
|---|---:|
| Total Silver trips | 3,253,106 |
| Zero-fare trips | 592 |
| Positive-fare trips | 3,252,514 |
| Revenue from zero-fare trips | $1,333.10 |

The zero-fare records were also examined by payment type. Some records had positive total amounts despite having zero fares.

### Decision

Zero-fare records were retained in Silver rather than automatically excluded.

The investigation showed that zero fare does not necessarily mean the entire trip has zero revenue. Automatically removing these records could discard valid recorded amounts.

These records are documented as a data-quality exception for further business investigation.

## 5. January Date Boundary

The Silver dataset contains 22 valid records outside the January reporting period:

- December 31, 2024: 21 records.
- February 1, 2025: 1 record.

These records remain in Silver to preserve valid source data.

The Gold transformation restricts January reporting to:

- Start: January 1, 2025, inclusive.
- End: February 1, 2025, exclusive.

This ensures that January reporting contains exactly 31 calendar days.

## 6. Gold Layer Validation

The Gold layer contains four analytical datasets.

| Dataset | Expected Records | Actual Records |
|---|---:|---:|
| Daily metrics | 31 | 31 |
| Hourly demand | 24 | 24 |
| Payment analysis | 5 | 5 |
| Pickup location metrics | 259 | 259 |

### Business Metric Reconciliation

| Metric | Result |
|---|---:|
| Total trips | 3,253,084 |
| Total revenue | $88,103,011.80 |

The total trips and revenue reconcile across the daily, payment, and pickup-location aggregations.

### Additional Validation

- Daily metrics cover all 31 days of January.
- Hourly demand covers all 24 hours.
- All 5 payment categories are represented.
- All 259 pickup locations match the NYC Taxi Zone lookup.
- Gold aggregations reconcile to the same January trip and revenue totals.

**Result: 5 out of 5 major Gold validation checks passed.**

## 7. Conclusion

The data-quality investigation confirmed that:

1. Bronze ingestion preserved the complete source dataset.
2. Silver clean and excluded records reconcile exactly to Bronze.
3. Zero-fare records were investigated and retained rather than indiscriminately discarded.
4. Gold reporting correctly restricts the analysis to January 2025.
5. Gold aggregations reconcile across all major analytical dimensions.

The resulting lakehouse provides validated, documented analytical datasets for downstream SQL analysis and dashboard reporting.