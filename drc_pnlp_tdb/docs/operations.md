# Operations

## Parameters

| Parameter | Default | Meaning |
|---|---|---|
| `get_year` (Year) | 2026 | Year to extract and process |
| `get_run_notebooks` (Process data) | false | Run LAUNCHER and the notebook chain after the extraction, which updates the dashboard tables. With false, only the raw extracts are written. |
| `load_ds_data` (Load DS data) | true | Download the SNIS files from the `snis-extracts` dataset first. With false, the files already in `data/` are used. |

The pipeline timeout is 4 hours. It is scheduled weekly (cron `0 3 * * 1`, Monday 03:00); the parameters of the
scheduled run are set in OpenHEXA, not in the code.

It is meant to run shortly after the DRC DSNIS workspace's `dhis2-snis-extract` pipeline has published new monthly
files to the `snis-extracts` dataset.

## Rerunning a year

Run the pipeline with `get_year` set to the year and `get_run_notebooks` true.

- The pipeline extracts the year's quarters up to the last complete month (all 4 for a past year), and the notebooks
  replace that year's rows in the database tables, `availability` included (since 2026-12; the original 03c rebuilt
  `availability` from the processed files of all years).
- For a year whose raw extracts are CSV (before 2026-12), the run writes parquet files next to them, and 01 uses the
  parquet files from then on.
- The SNIS monthly files of that year must be in the `snis-extracts` dataset.

### Correcting the availability counts of past years

Since 2026-12, 02 v2 no longer repeats the availability rows once per data element (see
[decisions.md](decisions.md)). Years processed before keep inflated counts in `availability`, `availability_agg` and
`availability_agg_fosa`; the percentages were already right.

To correct a past year, rerunning the pipeline for that year is enough. A lighter alternative, if the year's 01
outputs (`data/interim/PNLP_*_YEAR.feather`, `all_cause_mortality_YEAR.feather`) are still in the workspace, is to
run these notebooks with the year as parameter, with no DHIS2 extraction and no 01:

1. `02_PNLP_exhaustivity_v2`;
2. `03c_exhaustivity_processing_v2` (it replaces the year in `availability`);
3. `superset_scripts/availability_agg_update` and `availability_agg_update_fosa`.

If a run fails, open `papermill-outputs/` in the workspace:

- `LAUNCHER_OUTPUT_<timestamp>.ipynb` shows which notebook failed;
- `OUTPUT_<notebook>_<year>.ipynb` shows the failing cell.

A run that stops with no error message is usually the container running out of memory.

## Deploying changes

The code lives in two places that must be updated together:

| What | How |
|---|---|
| [pipeline.py](../pipeline.py), [utils.py](../utils.py) | Push a new pipeline version to OpenHEXA |
| Notebooks and R helpers in [scripts_v2/](../workspace/pnlp-tdb-pipeline/scripts_v2/) (run by the pipeline) and [scripts/](../workspace/pnlp-tdb-pipeline/scripts/) (originals) | Upload to `pnlp-tdb-pipeline/scripts_v2/` and `pnlp-tdb-pipeline/scripts/`: the workspace has the same folders as the repository |
| [superset_scripts/](../workspace/pnlp-tdb-pipeline/superset_scripts/) | Upload to `pnlp-tdb-pipeline/superset_scripts/` |

`workspace.yaml` holds credentials. It is gitignored: never commit or share it.

### The parquet switch (2026-12)

`01_prep_DHIS_extracts` (v1) only reads `analytics.csv`. Once `pipeline.py` writes parquet, v1 would silently keep
reading the old CSV files and publish stale numbers. So:

1. Upload `01_prep_DHIS_extracts_v2.ipynb` and `LAUNCHER.ipynb` (pointing to v2) **before or together with** the new
   `pipeline.py`. v2 reads CSV too, so it works with either pipeline version.
2. Then push the new `pipeline.py`.

**Rollback:** see [Running the original notebooks](#running-the-original-notebooks-scripts).

### 02 v2 (2026-12)

Upload `02_PNLP_exhaustivity_v2.ipynb` with the LAUNCHER that points to it. 02 v2 reads the same files as 02, so it
does not depend on the parquet switch.

Its outputs are the same as 02's except for the availability counts, which are corrected (no more repeats per data
element). Before deploying, check whether any Superset chart shows availability counts (`total_fosa`, `avb_*`)
rather than percentages, and warn its users that the numbers will drop. Then correct the past years (see above).

To roll back, see [Running the original notebooks](#running-the-original-notebooks-scripts).

## Running the original notebooks (`scripts/`)

Since 2026-12 the pipeline runs [scripts_v2/LAUNCHER_v2.ipynb](../workspace/pnlp-tdb-pipeline/scripts_v2/LAUNCHER_v2.ipynb),
which runs the reworked notebooks of `scripts_v2/`. The original notebooks stay in `scripts/`, with their own
[LAUNCHER.ipynb](../workspace/pnlp-tdb-pipeline/scripts/LAUNCHER.ipynb), to compare results or to roll back.

To run them, change two things in [pipeline.py](../pipeline.py) and push it as a new pipeline version:

1. **The launcher**, in `pnlp_extract_process`:

   ```python
   intput_nb = "LAUNCHER.ipynb"
   ...
   in_nb=pipeline_path / "scripts" / intput_nb,
   ```

2. **The raw extracts back to CSV**, in `retrieve_routine_data`, `retrieve_acm_data` and `retrieve_reporting_data`:
   restore the `df.to_csv(...)` line (commented out next to the parquet write) and comment out `df.to_parquet(...)`:

   ```python
   df.to_csv(output_dir / "analytics.csv")
   # df.to_parquet(output_dir / "analytics.parquet", index=False)
   ```

   The original `01_prep_DHIS_extracts` only reads `analytics.csv`. Without this step it does not fail: it reads the
   CSV files of the last CSV run and publishes stale numbers.

Then run the year with Process data true, so the CSV files are written again before 01 reads them.

What to expect:

- **Same tables.** The originals write the same database tables as the v2 notebooks (`indicators_ND`,
  `logistics_ND`, `availability`): a run replaces the year written by v2. The original 03c rebuilds `availability`
  from the processed files of all years.
- **Shared Superset notebooks.** Both launchers run the notebooks of `superset_scripts/`: changes there apply to both.
- **Memory.** The originals have the memory problems the v2 notebooks fix (see [Memory](#memory)): a full-year run may
  run out of memory, mostly in 01, 03a and 03b.

To go back to v2, undo the two changes. Nothing else needs cleaning: 01 v2 reads `analytics.parquet` when it exists
and `analytics.csv` otherwise, and the pipeline writes the year's parquet files again before 01 runs.

## Memory

The weekly runs failed for several weeks because the container ran out of memory. The 2026-12-07 run stopped
without an error message in `01_prep_DHIS_extracts`. The container's memory limit is not known yet.

Peak memory of notebook 01, measured offline on Jan–Apr 2026 data (the Q1 file at real size, 7.4 M rows):

| Inputs | v1 on CSV | v2 on CSV | v2 on parquet |
|---|---|---|---|
| Q2 + mortality + reporting rates | 2.45 GB | — | 1.76 GB |
| Q1 + Q2 + mortality + reporting rates | not measured | 3.69 GB | 3.99 GB |

The parquet figures for the smaller test predate the pyarrow memory release in `read_extract` (see
[decisions.md](decisions.md)). Scaled to a full year, an earlier estimate gave about 27 GB for v1 and 14 GB for v2.

On the same test, the extraction step of `pipeline.py` reached 6–7 GB. That process stays alive while the notebooks
run (see [architecture.md](architecture.md#processes-and-memory)).

Peak memory of notebook 02, measured offline on the 01 outputs of the same test (indicators and logistics, 9.1 M
rows):

| | 02 (original) | 02 v2 |
|---|---|---|
| Peak | 7.03 GB, while loading the feathers (cell 7) | 3.55 GB, inside dqapp's `availability_generation` (cell 15) |
| Duration | 81 s | 39 s |

The peak grows with the number of months; a full year should be roughly 2.5–3 times these figures.

01 and 02 have been reworked for memory, then 03a, 03b and 03c (v2 notebooks in `scripts_v2/`, 2026-12). The
Superset notebooks have not been reworked for memory.

**Testing 02 offline.** dqapp must be installed. Its package does not declare `shapely` and `geopandas`, which it
imports, so install them too.

**Measuring.** `psutil.Process()` in LAUNCHER only sees the LAUNCHER kernel, not the notebook kernels it starts, and
`psutil.virtual_memory()` reports the host machine, not the container. The container's own figures are in the cgroup
files:

- `/sys/fs/cgroup/memory.current`: memory in use now;
- `memory.peak`: highest use since the container started;
- `memory.max`: the limit.

These are cgroup v2 names; v1 uses other file names.

## Known issues

- **Two home folders in the notebooks.** 00a and 00b use `/home/jovyan/workspace/...`; the other notebooks use
  `/home/hexa/workspace/...`.
- **A second `parameters` tag in the original LAUNCHER** (`scripts/`). The cell that runs
  `logistics_nd_table_produits_traceurs_update` is also tagged `parameters`. Papermill injects the parameters after the
  first tagged cell only, so it has no effect, but it is misleading. Removed in `LAUNCHER_v2` (2026-12-11).
- **Unpinned pyarrow in the original LAUNCHER** (`scripts/`). Its first cell installs the latest pyarrow on every run
  (`--upgrade`, no version), so a new release can change a run without any code change. `LAUNCHER_v2` pins pyarrow
  26.0.1 and polars 2.1.0 (2026-12-14); change the pins on purpose, and rerun a year to check, when upgrading.
- **Polars 2 and the original LAUNCHER.** The polars of the OpenHEXA image moved to 2.1.0 (2026-12), which removed the
  `memory_map` argument of `pl.read_ipc`; the FOSA notebooks no longer pass it. The original LAUNCHER does not pin
  polars, so a run from `scripts/` uses whatever version the image has.
- **Misleading messages.** The "written to S3" messages in 01 date from an older setup: the files are written to the
  workspace.
- **Slack.** The Slack notification cells at the end of LAUNCHER are empty.

### Backlog

- **Dataset metadata for availability is frozen in 2021.** `02_PNLP_exhaustivity_v2` gets what each FOSA should
  report from `DRC_dataElementsStructure`, `DRC_dataSetsStructure_dataElements` and
  `DRC_dataSetsStructure_organisationUnits` (all `_2021-03-23.csv`), which no step updates. Datasets, data elements
  and assignments added since 2021 are missing: for example `pak21wvkWJC`, the `MILD_CPS` denominator from 2025
  (dataset B- Services Secondaires-Edition 2025, `E4BX1ea2iDJ`), is expected from no FOSA, so `MILD_CPS`
  availability is wrong. The files were patched by hand as a stopgap. Fix: refresh them from DHIS2, as
  `00a_update_org_unit_metadata_v2` does for org units, with one copy per year.
  - [ ] A `scripts_v2/` step, run by `LAUNCHER_v2` before 02, pulls the year's dataset, data element and FOSA
        assignment metadata from DHIS2, and saves one copy per year with the current columns.
  - [ ] `02_PNLP_exhaustivity_v2` uses the copy for the year it processes.
  - [ ] In 2025, `pak21wvkWJC` is expected at the `E4BX1ea2iDJ` FOSAs and `MILD_CPS` availability is correct.
  - [ ] Availability for years before 2025 does not change.
  - [ ] The hand-patched rows are no longer needed.
