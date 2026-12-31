# CLAUDE.md

Guidance for Claude Code when working in this repository. It overrides any global
preference that conflicts with it (in particular: **everything in this repo is written in
English**, including commit messages and PR descriptions).

## Project overview

gondola-lakehouse is a lakehouse of Argentine supermarket prices (SEPA / Precios
Claros), built to measure shelf inflation against the official CPI. Phase 1 ingests the
daily SEPA zips into a bronze layer (Parquet, all columns as strings) with an SQLite
metadata table (`ingestion_runs`). The design is recorded in ADR 0001. Phase 2 builds
silver and gold with dbt on DuckDB under `transform/` (ADR 0002). Both run every day in Azure:
Data Factory (`adf/`) copies the files into the lake and starts a container (`gondola.cloud`).
Production data is only in the lake; do not ingest or keep it on a local machine.

```
src/gondola/
├── ingest/
│   ├── ckan.py        # Resource discovery through the CKAN package_show API
│   ├── download.py    # Streaming download with validation and retries
│   ├── convert.py     # Footer stripping + DuckDB COPY to Parquet
│   ├── storage.py     # _tmp/ staging and atomic rename into bronze
│   ├── metadata.py    # ingestion_runs table in SQLite
│   ├── pipeline.py    # Orchestration of a run: one outcome per day
│   └── __main__.py    # CLI: python -m gondola.ingest
├── cloud/             # Daily run over the lake in Azure (python -m gondola.cloud)
└── publish/           # Export of the dashboard tables and upload to a GitHub release
dashboard/             # Public Streamlit app; reads the files of the dashboard-data release
adf/                   # Data Factory resources; Studio publishes them from main
infra/                 # Terraform for every Azure resource
databricks/            # Bundle with the same bronze, silver and gold on Databricks, on a few days
tests/                 # pytest, no network access
transform/             # dbt project (dbt-duckdb); run dbt from this folder
├── models/staging/    # Typed views over bronze and ingestion_runs
├── models/intermediate/  # int_sepa__prices_classified and other microbatches per day
├── models/silver/     # fct_daily_prices (view of valid rows) and dimensions
├── models/gold/       # Monthly price index vs the official CPI, and a daily index
├── models/audit/      # Rows rejected from silver and checks on the source
├── seeds/             # Units, regions, index basket, INDEC and DEIE CPI
└── tests/             # Generic and singular data tests
```

## Commands

Dependencies are managed with `uv`. Run everything through `uv run` (or inside `.venv`).

```bash
uv sync                          # Install runtime + dev dependencies
uv run ruff format <files>       # Format only the files you touched
uv run ruff check --fix <files>  # Lint only the files you touched
uv run pytest                    # Full test suite with coverage (fails under 90 %)
uv run pytest tests/test_download.py::test_name   # Single test
cd transform && uv run dbt build # Build dbt models and run data tests (reads ../data)
```

The daily run publishes the dashboard; `uv run python -m gondola.publish` does it from a local build. Its
dependencies are the `dashboard` group: after changing it, regenerate the file the deployed
app installs with `uv export --only-group dashboard --no-hashes --no-annotate -o dashboard/requirements.txt`.

dbt models over the price history must work one day at a time (microbatch or a date
filter): a query over the whole history (~14 M rows per day) runs out of memory.

Infrastructure changes go through `infra/`: `terraform fmt`, `terraform validate` and a reviewed
`terraform plan` before `apply`. Never edit a resource by hand.

The Databricks bundle is deployed from `databricks/` with `databricks bundle deploy -t dev` and run with
`databricks bundle run medallion_job`. Its SQL repeats the rules of dbt: change both, and the last task
of the job fails if their gold tables differ. The copy reads the secret `gondola/lake_sas`, a read-only
SAS for `bronze/` that expires within a day.

### Pre-commit checklist

Always format first, then test, so the test run is final:

1. `uv run ruff format <modified files>`
2. `uv run ruff check --fix <modified files>`
3. `uv run pytest`

## Code conventions

### Language

- Code, identifiers, comments, docstrings, log messages, exception messages, test names,
  commit messages and PR descriptions: **English only**.
- Design documents under `docs/` (ADRs, study plan) may stay in Spanish; they live on a
  separate local branch and are not part of the code.

### Naming

- Modules, functions and variables: `snake_case`, named after what they do
  (`download`, `list_daily_resources`), not after the implementation.
- Classes and exceptions: `PascalCase`; exceptions end in `Error` (`DownloadError`).
- Constants: `UPPER_SNAKE_CASE` at module level, with units in the name when relevant
  (`BASE_DELAY_SECONDS`, `CHUNK_BYTES`).
- Private helpers start with `_`. Each module exposes a small public surface.

### Docstrings

Google style for every module, class and function, **including private helpers**.

```python
def _validate(path: Path, expected_size: int) -> None:
    """Check that a downloaded file is complete and is a readable zip.

    Args:
        path: File to validate.
        expected_size: Size in bytes reported by the source.

    Raises:
        _RetryableError: If the size differs or the archive is corrupt.
    """
```

### Type hints

Required on every signature (parameters and return type). Start every module with
`from __future__ import annotations`; put imports needed only for typing under
`if TYPE_CHECKING:`.

### Comments

- Explain *why*, not *what*. Reference the ADR section when code implements a decision
  from it (`# ADR 0001 §4`).
- When choosing between two viable approaches, leave a trade-off comment:

```python
# Trade-off: testzip() reads the whole archive again (~300 MB) to verify every CRC.
# It costs a few seconds per day, but catches a corrupt zip whose size happens to match.
```

### Errors and logging

- Each module defines its own exception type for failures callers must handle.
  Never swallow exceptions; never use bare `except:`.
- Use `logging.getLogger(__name__)`; no `print` outside the CLI. Log retries and
  skipped work at `WARNING`, normal progress at `INFO`.

### Testability

- Inject external dependencies (`httpx.Client`, `sleep`, clocks) as keyword arguments
  with production defaults, so tests run without network or real waits.
- Processing functions take paths and never make requests.

## Testing

- pytest, plain test functions named `test_<behaviour>` in English.
- No network: use `httpx.MockTransport`. Every test writes under `tmp_path`.
- Fixtures are small synthetic zips built with `zipfile`.
- Minimum coverage: 90 % (enforced by `pytest-cov`).

## Git workflow

- **Every change reaches `main` through a pull request** with the CI green. Work on a
  short-lived branch (`feat/<topic>`, `fix/<topic>`, `chore/<topic>`, `docs/<topic>`), run
  the pre-commit checklist, push it and open the PR. Merge with rebase, to keep the atomic
  commits and a linear history.
- CI (`.github/workflows/ci.yml`) is one job that must stay short: lint, pytest and
  `dbt build` on two synthetic days (`tests/synthetic_lake.py`). A new bronze column that
  dbt reads has to be added there too.
- `docs/plan-de-estudio` and `referencia/ingesta` are local-only branches: never push or
  merge them.
- **Atomic commits**: each commit is self-contained and leaves the project working.
  Keep dependencies, docs, feature code and tests in separate commits.
- **Conventional Commits**, in English, imperative mood, subject ≤ 72 characters:

```
feat(ingest): add streaming downloader with retries

- Stream the zip to a .part file next to the destination
- Validate size against package_show and zip integrity before renaming
- Retry transient failures (5xx, 408, 429, network errors) with exponential backoff
- Fail fast on other 4xx responses
```

  Types: `feat`, `fix`, `test`, `refactor`, `docs`, `chore`, `ci`. Scope is the module
  or area (`ingest`, `deps`, `repo`).
- No `Co-Authored-By` lines and no AI-generated disclaimers in commits.
