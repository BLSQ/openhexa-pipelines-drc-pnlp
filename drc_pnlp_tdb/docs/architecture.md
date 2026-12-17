# Architecture

A run has two stages that run in the same OpenHEXA container:

1. **Extraction** ([pipeline.py](../pipeline.py)): builds the raw extracts of one year from the SNIS monthly files.
2. **Processing** (only if the parameter `get_run_notebooks` is true): `pipeline.py` runs
   [scripts_v2/LAUNCHER_v2.ipynb](../workspace/pnlp-tdb-pipeline/scripts_v2/LAUNCHER_v2.ipynb) with papermill, and the
   launcher runs each processing notebook in turn, also with papermill, passing the year.

All paths below are relative to the workspace folder `pnlp-tdb-pipeline/`
(`/home/hexa/workspace/pnlp-tdb-pipeline/` in the container).

```mermaid
flowchart TD
    DS[("dataset snis-extracts<br/>(DRC DSNIS workspace)")] --> PY["pipeline.py<br/>extraction"]
    DHIS[("DHIS2 drc-snis")] -->|org units| PY
    PY --> RAW["data/raw/<br/>routine/YEAR/Qn, all-cause-mortality/YEAR,<br/>reporting-rates/YEAR"]
    PY -->|get_run_notebooks| L["scripts_v2/LAUNCHER_v2.ipynb"]
    L --> N00["00a / 00b v2<br/>org units, population"]
    L --> N01["01_prep_DHIS_extracts_v2"]
    RAW --> N01
    N01 --> INT["data/interim/*.feather"]
    INT --> N02["02_PNLP_exhaustivity_v2"]
    N02 --> AV["data/interim/availability/*.feather"]
    INT --> N03a["03a v2 indicators (R)"]
    INT --> N03b["03b v2 logistics (R)"]
    AV --> N03c["03c v2 exhaustivity (R)"]
    N03a --> T1[("indicators_ND")]
    N03b --> T2[("logistics_ND")]
    N03c --> T3[("availability")]
    T1 & T2 & T3 --> SUP["superset_scripts<br/>aggregations"]
    INT & AV --> FOSA["superset_scripts<br/>*_fosa"]
    SUP --> AGG[("*_agg_* tables")]
    FOSA --> AGGF[("*_fosa tables")]
```

## 1. Extraction: `pipeline.py`

`pnlp_extract_process(get_year, get_run_notebooks, load_ds_data)`:

1. Connects to DHIS2 (`drc-snis` connection) and gets the org unit pyramid; keeps level 5 (health facilities, "FOSA").
2. If `load_ds_data`, downloads from the `snis-extracts` dataset into `data/`:
   - `snis_pyramid/snis_pyramid.parquet`;
   - `snis_population/snis_population_*.parquet`;
   - `snis_extracts/snis_data_YYYYMM.parquet`: one file per month, all SNIS data elements.
3. **Routine data**, one file per quarter. `get_quarters_until_now(year)`: every quarter of the year up to the last
   complete month (all 4 for a past year). For each quarter it:
   - keeps the data elements listed in `data/metadata/data_elements_for_routine_extract.csv`;
   - maps the COCs changed in 2025 (`map_rountine_coc_2025`), or filters out the new COCs for years before 2025;
   - adds the data element, COC and org unit names;
   - writes `data/raw/routine/YEAR/Qn/analytics.parquet`.
4. **All-cause mortality** (data element `fvlFcxuGRng`), all months of the year →
   `data/raw/all-cause-mortality/YEAR/analytics.parquet`.
5. **Reporting rates** of the 3 malaria datasets (dataset ids mapped to the pre-2025 ids) →
   `data/raw/reporting-rates/YEAR/analytics.parquet`.

Every run rewrites all quarters of the selected year, not only the last one. Until 2026-12 these files were
`analytics.csv`; see [data-files.md](data-files.md) and [decisions.md](decisions.md).

## 2. Processing: the notebook chain

The notebooks are in two folders, the same in the repository (`workspace/pnlp-tdb-pipeline/`) and in the workspace:

- `scripts_v2/`: the notebooks the pipeline runs, with [LAUNCHER_v2.ipynb](../workspace/pnlp-tdb-pipeline/scripts_v2/LAUNCHER_v2.ipynb).
  They are reworked copies of the originals, named `*_v2`: less memory, same results (see [decisions.md](decisions.md)).
- `scripts/`: the original notebooks, with their own [LAUNCHER.ipynb](../workspace/pnlp-tdb-pipeline/scripts/LAUNCHER.ipynb),
  kept to compare results or roll back (see
  [operations.md](operations.md#running-the-original-notebooks-scripts)).

Both launchers run the same Superset notebooks, in `superset_scripts/`. Each notebook writes its executed copy to
`papermill-outputs/OUTPUT_<notebook>_<year>.ipynb`: that is the first place to look when a step fails.

The notebooks run by `LAUNCHER_v2`, in order:

| # | Notebook | Language | Reads | Writes |
|---|---|---|---|---|
| 1 | `00a_update_org_unit_metadata_v2` | Python | DHIS2 org unit groups, `snis_pyramid.parquet` | `data/metadata/organisation_units*.csv`, `organisation_unit_groups*.csv` (downloaded again only for the current year; for a past year the saved year file is reused) |
| 2 | `00b_update_tdb_population_v2` | Python | `snis_population_YEAR.parquet`, earlier `data/raw/population/analytics_*.csv` | `data/raw/population/analytics.csv`, `analytics_YEAR.csv` |
| 3 | `01_prep_DHIS_extracts_v2` | Python | the raw extracts of step 1 | `data/interim/PNLP_indicators_YEAR.feather`, `PNLP_logistics_YEAR`, `all_cause_mortality_YEAR`, `PNLP_DHIS_reporting_rates_YEAR` |
| 4 | `02_PNLP_exhaustivity_v2` | Python (uses the `blsq_dqapp` package, installed from GitHub by its first cell) | interim indicators, logistics, mortality; `data/metadata/DRC_*_2021-03-23.csv`, `pnlp_indicators_avail_dict.csv` | `data/interim/availability/indicators_availability_level_{3,4,5}_month_newformat_YEAR.feather` |
| 5 | `03a_indicator_computation_extra_indicators_v2` | R | interim indicators, mortality, reporting rates; population | `data/processed_extra_indicators/PNLP_dash_indicators_YEAR.feather`; DB `indicators_ND` (rows of the year replaced) |
| 6 | `03b_logistics_computation_v2` | R | interim logistics | `data/processed/PNLP_dash_logistics_YEAR.feather`; DB `logistics_ND` (rows of the year replaced) |
| 7 | `03c_exhaustivity_processing_v2` | R | `interim/availability/` level 4 | `data/processed/PNLP_dash_availability_YEAR.feather`; DB `availability` (rows of the year replaced; the original 03c rebuilt the whole table from all years' files) |
| 8 | `superset_scripts/*_update` | Python | DB `availability`, `indicators_ND`, `logistics_ND` | DB `availability_agg`, `indicators_ND_agg_nom_thematique`, `indicators_ND_agg_proportion`, `logistics_ND_agg_mois_stock`, `logistics_ND_agg_rupture`, `logistics_ND_agg_stock_disp`, `logistics_ND_table_produits_traceurs` |
| 9 | `superset_scripts/*_fosa` | Python (polars) | interim feathers, `interim/availability/` level 5, `organisation_unit_groups.csv` | DB `availability_agg_fosa`, `indicators_ND_agg_proportion_fosa`, `logistics_ND_agg_rupture_fosa`, `logistics_ND_table_produits_traceurs_fosa` |

Notes:

- The R notebooks use the helpers of their own folder: 03a v2 and 03b v2 use
  [helpers_indicators_v2.R](../workspace/pnlp-tdb-pipeline/scripts_v2/helpers_indicators_v2.R) and
  [helpers_logistics_v2.R](../workspace/pnlp-tdb-pipeline/scripts_v2/helpers_logistics_v2.R); the originals use
  `scripts/helpers_indicators.R` and `scripts/helpers_logistics.R`.
- The FOSA Superset notebooks redo the R calculations at facility level (level 5) in Python (polars), with
  `superset_scripts/indicator_helper_functions.py` and `logistics_helper_functions.py`. Summed to the aire de santé
  (level 4), they give the same numerators and denominators as the R notebooks, except the constant denominator of
  the count indicators (1 per facility instead of 1 per aire). Checked on January 2026, see [decisions.md](decisions.md).
- The Superset notebooks work one year at a time: most write to a `<table>_tmp` table first, then replace the year's
  rows in the target table; `logistics_nd_agg_mois_stock_update` deletes the year's rows from the target directly.
- `superset_scripts/views_superset.ipynb` (database views `vw_*`) is not part of the run; it is run by hand.
- The DB connection comes from the workspace (`workspace.database_url` in Python, `WORKSPACE_DATABASE_*` environment
  variables in R).

## Processes and memory

Everything runs in one container, so memory adds up:

- the `pipeline.py` process, which most likely keeps the memory it used for extraction (Python rarely gives it
  back to the system) while the notebooks run;
- the LAUNCHER kernel;
- the kernel of the notebook currently running (papermill starts a new kernel per notebook and stops it at the end).

See [operations.md](operations.md#memory) for figures and how to measure them.
