# drc_pnlp_tdb — PNLP dashboard pipeline

OpenHEXA pipeline `drc-pnlp-tdb` (workspace `drc-pnlp-ccd423`). It feeds the PNLP malaria dashboard (Superset,
formerly Tableau):

1. It takes the monthly SNIS extracts produced by the DRC DSNIS workspace (pipeline `dhis2-snis-extract`, shared
   through the `snis-extracts` dataset).
2. It keeps the malaria data elements and writes the raw extracts for one year.
3. It runs a chain of notebooks (Python and R) that compute the indicators and push them to the workspace database
   tables read by the dashboard.

## Documents

| Document | Content |
|---|---|
| [architecture.md](docs/architecture.md) | How a run works: the extraction step, the notebook chain, where each step reads and writes |
| [data-files.md](docs/data-files.md) | The big data files: who writes them, who reads them, format and column types |
| [operations.md](docs/operations.md) | Parameters, schedule, rerunning a year, deploying changes, memory, known issues |
| [decisions.md](docs/decisions.md) | Dated log of design decisions (formats, types, memory changes) and why they were made |

## Where the code is

| Code | Repository | OpenHEXA workspace |
|---|---|---|
| Pipeline entry point | [pipeline.py](pipeline.py), [utils.py](utils.py) | pushed as the `drc-pnlp-tdb` pipeline |
| Processing notebooks, R helpers | [workspace/pnlp-tdb-pipeline/scripts/](workspace/pnlp-tdb-pipeline/scripts/) | `pnlp-tdb-pipeline/` (folder root, no `scripts/`) |
| Superset aggregation notebooks | [workspace/pnlp-tdb-pipeline/superset_scripts/](workspace/pnlp-tdb-pipeline/superset_scripts/) | `pnlp-tdb-pipeline/superset_scripts/` |

Only the code is versioned: the data folders under `workspace/` and `workspace.yaml` (credentials) are gitignored.
