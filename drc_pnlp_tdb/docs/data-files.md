# Data files

The big files of a run, per year. Configuration files in `data/metadata/` (CSV, for example
`data_elements_for_routine_extract.csv`) are small and stay as they are. Paths are relative to the workspace folder
`pnlp-tdb-pipeline/`.

## Inputs from the `snis-extracts` dataset

Downloaded by `pipeline.py` when `load_ds_data` is true, all parquet:

| File | Content |
|---|---|
| `data/snis_extracts/snis_data_YYYYMM.parquet` | One month of all SNIS data elements (all text columns) |
| `data/snis_pyramid/snis_pyramid.parquet` | Org unit pyramid |
| `data/snis_population/snis_population_YYYY.parquet` | Population |

## Raw extracts: written by `pipeline.py`, read by `01_prep_DHIS_extracts_v2`

| File | Rows (Jan–Apr 2026 test) | Parquet | Same data as CSV |
|---|---|---|---|
| `data/raw/routine/YEAR/Qn/analytics.parquet` | Q1: 7.4 M | Q1: 64 MB | Q1: 2.36 GB |
| `data/raw/all-cause-mortality/YEAR/analytics.parquet` | 13 K | 0.4 MB | 3.4 MB |
| `data/raw/reporting-rates/YEAR/analytics.parquet` | 0.9 M | 11 MB | 266 MB |

- **Format.** Parquet since 2026-12. Before, `pipeline.py` wrote `analytics.csv` in the same folders. The CSV files
  of earlier quarters and years are kept as historic data and are no longer updated.
- **Which file 01 reads.** `analytics.parquet` if it exists, otherwise `analytics.csv` (`find_extract`). Rerunning a
  year that only has CSV files writes parquet files next to them, and 01 uses the parquet from then on.
- **Reporting rates up to 2022** come from separate files,
  `data/raw/reporting-rates/malaria_data_reporting_rates_{2018-2019|YEAR}.csv`, not produced by this pipeline.
- **Columns.**
  - Routine: `dx, co, ou, pe, value, ou_name, parent_level_{1..4}_{id,name}, dx_name, co_name`.
  - Mortality: the same without `co` and `co_name`.
  - Reporting rates: `ds, ou, pe, value, metric, parent_level_{1..5}_{id,name}, ou_name`.

### Types

In the parquet files every column is text, `pe` and `value` included, because the SNIS extracts are text. When
`pipeline.py` sums the 2025 COC changes, it writes the sums back as text such as `"12.0"`.

`read_extract` in 01 converts on load, to give the same types `pd.read_csv` used to infer from the CSV files:

| Column | Converted to | Rule |
|---|---|---|
| `pe` | int64 | — |
| `value` | number | `pd.to_numeric(errors="coerce")`: int64 if every value is a whole number written without decimals, float64 otherwise. `"None"` and empty become NaN; any other non-numeric text also becomes NaN, with a `WARNING` line in the notebook output. |

In practice routine and mortality `value` come out as float64, because of the `"12.0"` values and the missing ones,
and reporting rates as int64 (then cast to float64 before writing, see below).

## Interim files: written by `01_prep_DHIS_extracts_v2`

Feather (Arrow IPC, lz4), in `data/interim/`. 01 writes them in batches of rows instead of with one `to_feather` call
(same file contents, less memory).

| File | Content | Read by |
|---|---|---|
| `PNLP_indicators_YEAR.feather` | Routine rows of the indicator data elements | 02, 03a, `indicators_nd_agg_proportion_update_fosa` |
| `PNLP_logistics_YEAR.feather` | Routine rows of the logistics data elements | 02, 03b, `logistics_nd_agg_rupture_update_fosa`, `logistics_nd_table_produits_traceurs_update_fosa` |
| `all_cause_mortality_YEAR.feather` | Mortality rows | 02, 03a, `indicators_nd_agg_proportion_update_fosa` |
| `PNLP_DHIS_reporting_rates_YEAR.feather` | Reporting rates rows | 03a, `indicators_nd_agg_proportion_update_fosa` |

- **Columns (indicators, logistics).** Upper case: `DE_UID, COC_UID, OU_UID, PERIOD, VALUE, DE_NAME, COC_NAME,
  LEVEL_{1..5}_UID, LEVEL_{1..5}_NAME, YEAR, OU_NAME`.
- **Types.**
  - `PERIOD` is int64; `YEAR` is text (`"2026"`).
  - `VALUE` is float64 in all four files.
  - Reporting rates: float64 from 2023 on, cast explicitly in 01. It was int64 before 2026-12. The values are whole
    numbers (counts 0–1, rates 0–100), kept exactly. A missing or non-numeric value stays missing instead of stopping
    the run. See [decisions.md](decisions.md).
- **Missing values.** The readers skip them: R `sum(x, na.rm = TRUE)`, `aggreger_reporting` sets NA to 0, polars
  `.sum()` skips nulls.

## Processed files

Written by the R notebooks before their database upload, one file per year:

- `data/processed_extra_indicators/PNLP_dash_indicators_YEAR.feather` (03a);
- `data/processed/PNLP_dash_logistics_YEAR.feather` (03b);
- `data/processed/PNLP_dash_availability_YEAR.feather` (03c).

The database tables hold every year, and each run replaces only its year there. The original 03c was the exception:
it read the `PNLP_dash_availability_*.feather` files of all years and rewrote the whole `availability` table, so
these files were also the source of the past years in the table. 03c v2 uploads its own year only.

Notebook 02 writes the availability files in `data/interim/availability/` (levels 3, 4 and 5); 03c reads level 4
and the FOSA Superset notebook level 5.
