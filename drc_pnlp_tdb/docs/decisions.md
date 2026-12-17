# Decisions

Dated log, newest first. Each entry says what was decided, why, and what was checked.

## 2026-12-14 — FOSA notebooks on polars 2.1.0; pyarrow and polars pinned

The OpenHEXA image moved to polars 2.1.0. The run stopped in `availability_agg_update_fosa` with
`read_ipc() got an unexpected keyword argument 'memory_map'`: polars 2 removed the argument.

- **`memory_map=False` removed** from the 6 `pl.read_ipc` calls of the 4 FOSA notebooks. It had no effect on these
  files: they are lz4-compressed, which polars cannot memory-map, so it always reads them normally. Passing
  `memory_map=True` in polars 1 only printed a warning about it, which is most likely why `False` was there. Checked
  with polars 1.43 and 2.1: same data, same peak memory, no warning without the argument.
- **Versions pinned** in `LAUNCHER_v2`'s first cell: `pyarrow==26.0.1 polars==2.1.0`, the versions of the image.
  Before, pyarrow was upgraded to the latest release on every run, and polars was whatever the image had.

Checked under polars 2.1.0 (January 2026, against the original R, as in the 2026-12-11 entry below): the indicator
comparison is identical to the one run on polars 1.43; the rupture notebook matches R in every aire; the stock
notebook's facility-level output is identical to polars 1.43's. Summed to level 4, Mois_stock differs from the 1.43
sums by up to 3e-14 (decimal sums added in another order); the values pushed to the database are identical.
Not checked offline: `availability_agg_update_fosa`, because its level-5 availability file was not available locally.

## 2026-12-11 — FOSA Superset helpers checked against the R notebooks

The FOSA notebooks of `superset_scripts/` redo the R calculations of 03a and 03b at facility level (level 5), in
Python with polars (`indicator_helper_functions.py`, `logistics_helper_functions.py`). They were compared with the
original R code (`scripts/`) on January 2026: the Python facility rows summed to level 4, against the R output, for
each indicator, month and aire de santé.

**Indicators.** Two bugs, present since the Python version was written; everything else matched.

- **Mortalite_Prop had no denominator.** `format_time_period_mensuel` sets `COC_NAME` to null for the mortality data
  (`IND`), as R does with `NA`, then joins on columns that include it. A polars join does not match null keys by
  default, so every all-cause death value became null and the rate was always empty. Fix: `nulls_equal=True` on that
  join. The other data types have no null keys, so nothing else changes.
- **MILD_CPS had too high a denominator.** R keeps only the `0 et 11 mois` age groups (Avancé, Fixe, Mobile) of
  `pak21wvkWJC` and `6 et 11 mois` of `QafSfDEL1Ku`; the Python kept every age group. Fix: the same filter in
  `calculer_indicateur_lvl5`.
- **MILD_CPS had no denominator before 2026.** `pak21wvkWJC` replaces `cTLKwfG8pSv` as the denominator from 2025
  (COMACEP-105). But `01_prep_DHIS_extracts_v2` no longer extracted `cTLKwfG8pSv`, the year switch in 03a was
  `>= 2026`, and the `MILD_CPS` filter dropped `cTLKwfG8pSv`. Fix, in v2 and FOSA only (not `scripts/`):
  `01_prep_DHIS_extracts_v2` keeps `cTLKwfG8pSv` again, and 03a v2 and the FOSA notebook pass both data elements,
  with no year switch. The `MILD_CPS` block of `calculer_indicateur` and `calculer_indicateur_lvl5` keeps the
  `0 et 11 mois` groups and chooses one data element per FOSA, month and age group:
  - only `pak21wvkWJC` reported: `pak21wvkWJC` is used;
  - only `cTLKwfG8pSv` reported: `cTLKwfG8pSv` is used (years before 2025, and a few FOSAs in January 2025);
  - both reported: `pak21wvkWJC` is used and `cTLKwfG8pSv` is ignored, so the two are never summed.

  "Reported" means a non-missing value, 0 included. `format_time_period` (R) and `format_time_period_mensuel`
  (Python) fill every FOSA × age group × month × data element with a missing value where nothing was reported, so
  a FOSA that reported only `cTLKwfG8pSv` also has an empty `pak21wvkWJC` row. Without this rule the empty row won
  and the `cTLKwfG8pSv` value was lost.

  To do this, `cTLKwfG8pSv` rows are renamed to `pak21wvkWJC` inside the function, which gives a single denominator
  column. The caller's data is not changed.

Checked after the fixes: every proportion and reporting rate indicator has the same numerator and denominator as R
in every aire (for example Mortalite_Prop 2,806 / 26,365, MILD_CPS 256,658 / 363,582). The count indicators have the
same numerators; their constant denominator is 1 per facility in Python and 1 per aire in R, by design.

**Logistics.** Given the same input, the Python functions give the same results as R. The rupture notebook did not:

- R formats one table with 5 COCs (stock, MSD, stock-out days, quantity consumed, CMM). `format_time_period` builds
  a facility × product × COC grid from it, and `pct_sans_rupture` counts a facility with no stock-out-days value as
  "no rupture".
- `logistics_nd_agg_rupture_update_fosa` kept only the stock-out-days COC, so the facilities that reported stock but
  no stock-out days were not in its grid: 15,622 facilities in January against 21,445 in R.

Decision: the rupture notebook uses the same 5 COCs as R, so the FOSA and aire figures agree (checked: identical in
every aire). This also takes over R's rule that a facility without a stock-out-days value counts as without
rupture (5,823 of 21,445 facilities in January). Whether that rule is right is a question for the PNLP; if it
changes, it changes in R and Python together. The stock notebook (`logistics_nd_table_produits_traceurs_update_fosa`)
already matched R and is unchanged.

## 2026-12-11 — `03c_exhaustivity_processing_v2` uploads the target year only

The original 03c read the `PNLP_dash_availability_*.feather` files of every year since 2018 at each run, bound them
into one table, and rewrote the whole `availability` table. Its memory peak held several copies of all years, and
grew every year.

Why the full rebuild was not needed:

- the only reader of the table, `availability_agg_update`, reads one year (`WHERE "Annee" = YEAR`);
  `availability_agg_update_fosa` reads the level-5 files, not the table;
- a run processes one year: the other years' files do not change, so rewriting them rewrote the same rows.

v2:

- deletes the year's rows and appends the year in chunks of 500,000 rows, in one transaction, so a failed write
  leaves the year as it was;
- applies the two `ID_NAME` encoding fixes (`Ã©` → `é`, `dâ€™insecticide` → `d'Insecticide`) to the year it uploads,
  after writing the year file, as before. The current data has no broken names: the fixes date from older extracts;
- computes the month label and the year once per distinct period;
- connects to the database only when `UPLOAD` is true;
- has no commented-out code and no unused branches of `format_time_period` left.

What changes: a year whose file is regenerated by hand is no longer picked up by the next run of another year;
rerun the pipeline for that year instead, as for 03a and 03b.

Checked on January 2026 (303,430 rows), with fake database functions that record the SQL and the written tables:
the year file is byte-identical to the original's; the rows written for 2026 are identical to the original's full
rebuild filtered to 2026 (values, order, types, names); other years are not touched. The calls to Postgres
themselves (transaction, append) were not tested offline.

## 2026-12-11 — Notebooks in `scripts_v2/`, originals in `scripts/`

The reworked notebooks are named `*_v2` and live in `scripts_v2/`, with `LAUNCHER_v2.ipynb` and the R helpers
`helpers_indicators_v2.R` and `helpers_logistics_v2.R`. `pipeline.py` runs `scripts_v2/LAUNCHER_v2.ipynb`. The
original notebooks are back in `scripts/` as they were on `main`, with `LAUNCHER.ipynb` running them, to compare
results or roll back (see [operations.md](operations.md#running-the-original-notebooks-scripts)). The workspace has
the same folders. Before, the notebooks were at the root of the workspace folder.

## 2026-12-10 — 03a and 03b v2: less memory, same outputs

Same constraint as for 01 and 02: change how the data is held in memory, never the results. Memory was not measured
offline; it is measured in OpenHEXA.

**03a v2** (indicators):

- The monthly table is built without the FOSA hierarchy (`format_time_period(..., ajouter_niveaux = FALSE)`).
  `calculer_indicateur` and `sommer_indicateur` add it (`ajouter_hierarchie`) after filtering their data elements,
  instead of carrying 10 hierarchy columns on every row of the whole table. The hierarchy is built once from
  `organisation_units.csv` and kept (`charger_hierarchie_fosas`).
- The annual indicators (incidence, mortality rate) are computed first; the annual tables and the raw data are freed
  before the monthly table is built, so the two are never in memory together.
- The database table name is in a `db_table_target` variable.

**03b v2** (logistics):

- `calculer_indicateur` and `pct_sans_rupture` no longer copy the monthly table when it is already a data.table (7
  calls, one full copy each).
- `format_time_period` no longer copies its input; it frees its intermediate tables after the merges, computes the
  month label and year once per distinct period, and keeps its output columns by dropping the others in place
  instead of building a new table.
- The notebook frees the raw data, the monthly table, the 7 indicator tables and the final table as soon as they are
  no longer used.
- The database table name is in a `db_table_target` variable.
- Not done for now: keeping only the 5 COCs while reading the feather (the file has 20.3 M rows for 2026, 10.1 M
  after the filter). To consider if 03b still runs out of memory.

Checked on the Q1 2026 inputs: 03a v2 writes the same output as the original (753,714 rows × 14 columns, byte
identical); 03b v2 too, after each change (1,667,820 rows × 15 columns).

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
