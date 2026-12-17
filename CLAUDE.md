# CLAUDE.md — openhexa-pipelines-drc-pnlp

This repository is a multi-pipeline Python monorepo for OpenHexa workflows.

## Primary References

- Project overview: [README.md](README.md)
- Lint/format rules: [pyproject.toml](pyproject.toml)
- `drc_pnlp_tdb` (PNLP dashboard pipeline): architecture, data files and operations in
  [drc_pnlp_tdb/README.md](drc_pnlp_tdb/README.md) (details in `drc_pnlp_tdb/docs/`)

## Repository Shape

- Each pipeline lives in its own top-level folder (for example `dhis2_snis_sentinel_pnlp_sync_v2/`, `era5_precipitation_aggregate/`).
- Most pipelines expose an OpenHexa entrypoint in `pipeline.py` using `@pipeline` and `@parameter` from `openhexa.sdk`.
- Most pipelines have their own dependencies in a local `requirements.txt`.
- Many pipelines use pipeline-local config files such as `extract_config.json`, `push_config.json`, `workspace.yaml`, or `config_*.json`.

## Working Rules

- Keep edits scoped to the target pipeline directory unless the task explicitly requires cross-pipeline refactors.
- Preserve the existing OpenHexa execution pattern (`@pipeline`, task functions, `current_run.log_*`).
- Prefer matching existing path style in the touched file:
  - some modules use `Path(...)`
  - others use `os.path`
- Keep configuration keys and JSON structure stable when changing mappings or settings.

## Validation Commands

Run only what is relevant to touched files.

1. Install dependencies for the pipeline you edited:
   - `python -m pip install -r <pipeline_dir>/requirements.txt`
2. Run lint checks from repo root (if `ruff` is available):
   - `ruff check .`
3. Optionally format with project settings:
   - `ruff format .`

Notes:
- No dedicated test suite or CI workflow files are currently present in this repository.
- Avoid introducing repo-wide tooling changes unless requested.

## High-Value Conventions and Pitfalls

- Prefer active `*_v2` pipelines when both legacy and v2 variants exist.
- Avoid editing obvious artifacts unless explicitly requested:
  - `pipeline - Copy.py`
  - `*.Zone.Identifier`
  - transient/generated content inside `workspace/` subfolders
- Deprecated folders exist (for example names containing `(DEPRECATED)`); do not place new logic there.
- Some pipelines rely on runtime files like `config/last_update.json`; preserve timestamp formats and fallback behavior.

## Typical Edit Targets

- Pipeline logic: `<pipeline_dir>/pipeline.py`
- Helper functions: `<pipeline_dir>/utils.py`
- Pipeline configuration: `<pipeline_dir>/*.json`, `<pipeline_dir>/workspace.yaml`

## When More Context Is Needed

Before major edits, quickly inspect neighboring files in the same pipeline folder for local patterns (naming, logging style, dataframe libraries, DHIS2 helper usage). Keep changes minimal and consistent with that local style.

## Code Style

- Line length: 120 characters (ruff enforced)
- Python 3.12+
- Ruff rules enabled: pyflakes, pycodestyle, isort, pydocstyle, pyupgrade, flake8-annotations, bugbear, and others (see `pyproject.toml`)
- **Docstrings:** Google-style. Every function/method docstring follows a standard structure — a brief one-line description, an `Args:` section briefly describing each parameter, and a `Returns:` section if the function returns a value.
