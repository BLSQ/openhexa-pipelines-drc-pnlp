# Decisions

Dated log, newest first. Each entry says what was decided, why, and what was checked.

## 2026-12-08 — `02_PNLP_exhaustivity_v2` replaces 02 in LAUNCHER

Same goal and constraint as the 01 changes below: less memory, same outputs. Only the notebook's own code changed;
the `blsq_dqapp` package, which does most of the availability computation, is used as it is. A bug fix that changes
the counts came on top of it (next section).

- **Load only what is used.**
  - 02 used to read the indicators and logistics feathers with all their columns, concatenate them, then filter the
    data elements.
  - v2 reads only `DE_UID, COC_UID, OU_UID, PERIOD, VALUE`, the columns the analysis uses, and filters each file
    before concatenating. The older version of the same cell already read only these columns (`usecols=input_cols`).
- **No detour through text.** `VALUE.astype(str).astype(float)` became `VALUE.astype(float)`. The column is already
  numeric, so the values are the same, without creating one text value per row.
- **Free dataframes after their last use.** These are deleted once no longer needed: the raw data, the mortality
  data, the expected-availability table, the dqapp object, and the intermediate availability tables.

Checked (before the count fix): on the 01 outputs of the Jan–Apr 2026 test, with dqapp installed locally, the
original and v2 write the same 3 availability feathers (pandas exact, Arrow schema and metadata). The peak went from 7.03 to 3.55 GB and the run
from 81 to 39 s. The original notebook stays in the repository for comparison and rollback.

### Fix: availability counts repeated once per data element

Unlike the memory changes, this one changes the outputs: the counts are corrected.

**The bug.** It was already in the original 02.

- Cell 23 reads the indicator names from `pnlp_indicators_avail_dict.csv`, which has one row per data element (78
  rows for 33 indicators).
- Cell 24 merges the availability with it on `ID_N`. Each indicator × month × facility row was therefore repeated
  once per data element of its indicator: 5 times for Cas_Suspects_Teste, 1 time for single-element indicators.

**Effect.**

- Level 5 had 6.1 M rows where 2.6 M are distinct (Jan–Apr 2026 test).
- The counts `TOTAL FOSA`, `AVB_LEAST_TYPE` and `AVB_ABSOLUTE` were multiplied by the indicator's element count at
  every level, and in the DB tables `availability`, `availability_agg` and `availability_agg_fosa`. For example, an
  aire with 1 facility showed `TOTAL FOSA = 5`.
- The percentages (available ÷ total) were right, because both sides were multiplied by the same factor within each
  indicator.

**Fix.** `ind_metadata_dict.drop_duplicates()` in cell 23, so there is one row per indicator.

Checked on the test data:

- level 5 has 2.6 M rows, one per indicator × month × facility (file size 110 → 62 MB);
- levels 4 and 3 keep the same rows, with counts divided by the element count;
- the level-4 percentages are identical before and after.

**Consequences.**

- Past years keep the inflated counts until they are rerun. Until then, counts compared across years show a false
  drop. See [operations.md](operations.md#correcting-the-availability-counts-of-past-years).
- Any dashboard chart that shows numbers of facilities, rather than percentages, will show lower values.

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
- renames that would copy the data are avoided (see the note below);
- the index is rebuilt as a `RangeIndex` instead of `reset_index`;
- the big feathers are written in batches of rows instead of with one `to_feather` call;
- each dataframe is deleted as soon as it is no longer needed.

Checked: on the same inputs, v1 and v2 give the same four feathers (pandas `assert_frame_equal` exact, Arrow schema
and metadata, and read back in R). Since the float64 decision below, the reporting rates `VALUE` differs in type
(same values). v1 stays in the repository for comparison and rollback.

Note: the renames first used `rename(..., copy=False)`, because pandas 2 copies the data by default. OpenHEXA runs
pandas 3, which never copies there and warns that `copy` is deprecated (an error from pandas 4), so `copy=False` was
removed on 2026-12-10. The outputs do not change. Running v2 on pandas 2 would copy the data again at each rename.

Fix (2026-12-10): the first OpenHEXA run of v2 (pandas 3, pyarrow 26) stopped while writing the indicators feather
with `TypeError: Cannot convert pyarrow.lib.ChunkedArray to pyarrow.lib.Array`. With pandas 3, text columns are Arrow
data, in several chunks after the `pd.concat` of the quarters, and the batch writer converted each slice of rows to a
`RecordBatch`, which only accepts single-chunk columns. It now converts each slice to a `Table` (`write_table`).
The offline checks above did not hit it, most likely because they ran on pandas 2, where text columns are Python
objects. Checked on
pandas 3 with the Q1 2026 indicators split in two parts and joined: same schema (with pandas metadata) and data as
`to_feather()`, read back identical in pandas and R.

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
routine and mortality, int64 for reporting rates, which are then cast to float64: see below).

Why on load and not in `pipeline.py`: the expected types are set in one place, next to the code that uses them, and
they are the same whichever format the extract has.

Checked: v2 on parquet and v2 on CSV give the same four feathers.

### Reporting rates `VALUE` written as float64, from 2023

Until now the reporting rates feather had `VALUE` as int64: `read_csv` inferred it because every value was a whole
number. From 2023 on, v2 casts it to float64 explicitly.

Why:

- An int64 column cannot hold a missing value. A single missing or non-numeric value would therefore either stop
  the whole weekly run (a cast to int64 fails) or silently change the type.
- Float64 keeps the whole numbers exactly, keeps decimals if they ever appear, and leaves a bad value missing
  without stopping the run. The type is then the same every week, whatever the data.
- The readers do not need integers:
  - 03a's `aggreger_reporting` sets NA to 0, then sums and computes rates;
  - the polars helpers of `indicators_nd_agg_proportion_update_fosa` cast to `Float64` before computing.

  The indicators in the database are unchanged.

The legacy files (2022 and before) are left as they are.

Rejected:

- casting to int64 with checks that stop the run on a missing or decimal value: one bad record would block the
  dashboard update;
- a plain `astype("int64")`: it stops on a missing value and silently truncates decimals;
- the nullable `Int64`: it keeps int64 but still stops on decimals.

Checked: on the 2026 test data, the reporting rates feather has the same values as with int64, and the other three
feathers are identical.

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
