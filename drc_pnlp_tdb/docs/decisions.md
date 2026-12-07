# Decisions

Dated log, newest first. Each entry says what was decided, why, and what was checked.

## 2026-12-07 — Memory and file format changes in the extract preparation

Context: the weekly runs failed for several weeks because the container ran out of memory. The 2026-12-07 run
stopped without an error message in `01_prep_DHIS_extracts`. Constraint: change how the data is handled in memory,
never the calculations or the outputs.

### `01_prep_DHIS_extracts_v2` replaces v1 in LAUNCHER

v2 is a copy of v1 with these changes:

- each quarter is split into indicators and logistics as soon as it is read, instead of concatenating the whole year
  first;
- the CSV index column is skipped while reading instead of dropped afterwards;
- `YEAR` is computed once per distinct period instead of once per row;
- renames that would copy the data are avoided (`copy=False`; see the note below);
- the index is rebuilt as a `RangeIndex` instead of `reset_index`;
- the big feathers are written in batches of rows instead of with one `to_feather` call;
- each dataframe is deleted as soon as it is no longer needed.

Checked: on the same inputs, v1 and v2 give the same four feathers (pandas `assert_frame_equal` exact, Arrow schema
and metadata, and read back in R). v1 stays in the repository for comparison and rollback.

Note: `rename(..., copy=False)` is deprecated in pandas 3, which never copies there. Remove `copy=False` after a pandas
upgrade.

### Raw extracts written as parquet from 2026-12

`pipeline.py` writes `analytics.parquet` instead of `analytics.csv` for routine, mortality and reporting rates. The big
files are 24 to 38 times smaller (Q1: 2.36 GB as CSV, 64 MB as parquet; reporting rates: 266 MB, 11 MB).

- The `to_csv` lines stay in `pipeline.py`, commented out, as a reminder and for rollback.
- Existing CSV files are kept as historic data. v2 reads the parquet file if there is one, otherwise the CSV.
- Configuration files in `data/metadata/` stay CSV: they are small and edited by hand.
- The interim feathers stay feather: the R notebooks and the Superset notebooks read them.

### Types converted on load, in 01

Parquet keeps the types the data had when written, and the SNIS extracts are all text. v2 converts `pe` to int64 and
`value` with `pd.to_numeric(errors="coerce")`, which gives the same types `read_csv` inferred before (float64 for
routine and mortality, int64 for reporting rates).

Why on load and not in `pipeline.py`: the expected types are set in one place, next to the code that uses them, and
they are the same whichever format the extract has.

Checked: v2 on parquet and v2 on CSV give the same four feathers.

### Reporting rates `VALUE` kept int64, explicitly, from 2023

The readers of the reporting rates feather (03a and `indicators_nd_agg_proportion_update_fosa`) have always received
`VALUE` as int64. From 2023 on (the parquet-era years), v2 casts it to int64 and stops with an error if a value is
missing or has decimals.

Why: an int64 column cannot hold missing values, and a plain cast would silently drop decimals. Failing makes a
change in the source data visible instead of changing what the readers receive. The legacy files (2022 and before)
are left as they are.

### pyarrow memory given back after reading parquet

`pd.read_parquet` first builds an Arrow copy of the whole file: 2.6 GB for the Q1 test file. pyarrow keeps that
memory after freeing it, so the steps that follow started 2.5 GB higher than with CSV. On the full test, v2 peaked at
5.72 GB on parquet against 3.69 GB on CSV.

Decision: call `pa.default_memory_pool().release_unused()` right after the read. This is a one-line change, and it
brought the peak down to 3.99 GB.

Considered, not adopted for now: also reading the text columns as dictionaries (`read_dictionary=...`, then back to
text columns), which lowers the peak to 3.05 GB with identical outputs. Keep it in mind if 01 needs more room.

### Documentation

`drc_pnlp_tdb/docs/` created. The repository's agent instructions moved from `AGENTS.md` to the root `CLAUDE.md`,
which links here.
