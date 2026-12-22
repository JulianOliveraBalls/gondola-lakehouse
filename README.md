# gondola-lakehouse

Local lakehouse of Argentine supermarket prices, built on open data to answer one question:

> **Does supermarket shelf inflation, in Mendoza and nationwide, match the official CPI (INDEC)?**

The source is **SEPA** (Precios Claros): every large retailer in Argentina must publish the price of every product
in every branch, every day. That is about 14 million rows per day, and the portal only keeps the last 7 days online,
so history exists only if the pipeline ingests every day.

> **Status:** phase 1 (ingestion to bronze) runs daily on real data. Phase 2 (silver and gold with dbt) is in
> progress: the silver price fact is built. See the [roadmap](#roadmap).

## Architecture

Medallion architecture on DuckDB and Parquet, all local:

```mermaid
flowchart LR
    portal["SEPA portal (CKAN)<br/>one zip per day<br/>kept for 7 days"]
    subgraph ingest["Phase 1 · python -m gondola.ingest"]
        bronze[("bronze<br/>Parquet, all strings<br/>date= / version=")]
        meta[("ingestion_runs<br/>SQLite")]
    end
    subgraph dbt["Phase 2 · dbt on DuckDB (transform/)"]
        stg["staging<br/>typed views"]
        silver[("silver<br/>fct_daily_prices")]
        audit[("audit<br/>rejected rows")]
        gold[("gold<br/>price index vs CPI")]
    end
    portal --> bronze
    portal -.-> meta
    bronze --> stg
    meta -- "current version per day" --> stg
    stg --> silver & audit
    silver --> gold
```

| Layer | What it holds | How it is built |
|---|---|---|
| **Bronze** | The SEPA files as published, every column a string, one folder per day and version | Download, validate, convert to Parquet in `_tmp/`, publish with an atomic rename. One row per run and day in `ingestion_runs` |
| **Staging** | Views: typed columns, current version of each day, products with an EAN only | dbt views; no data is copied |
| **Silver** | `fct_daily_prices`: one price per product (EAN) × store × day, deduplicated and validated. Keys and prices only; descriptive attributes go to dimensions | A dbt microbatch table reads bronze once per day (delete + insert per day) and classifies each row; the fact is a view over its valid rows. The last 7 days are rebuilt on every run to pick up late or republished files |
| **Audit** | `rejected_daily_prices`: rows kept out of silver, with the reason (conflicting prices, price ≤ 0 or null) | A view over the same daily table; a test warns with a summary per day, retailer and reason |
| **Gold** | Monthly price index (Jevons) by region and category, compared with the INDEC and DEIE Mendoza CPI | Planned |

Key decisions, recorded in ADRs before any code:

- **The day is the unit of work.** Ingestion succeeds or fails per day, and silver rebuilds per day, so reruns are
  idempotent and a late day never overwrites later ones.
- **The current version comes from metadata, not from the newest folder.** Silver reads the version of the latest
  successful run in `ingestion_runs`.
- **A retailer's bad data does not stop the day.** Invalid rows go to `audit` with a warning. A duplicated key in
  silver is a bug in our own logic and fails the build.
- **The index uses the reference price** (per litre, kilo or unit), so a smaller package at the same price shows as
  inflation (shrinkflation).

Detailed diagrams of phase 1: [ingestion flow](docs/diagrams/bronze-ingestion-flow.mermaid) ·
[bronze data model](docs/diagrams/bronze-data-model.mermaid).

## Tech stack

| Area | Tools |
|---|---|
| Language | Python 3.11+, SQL |
| Ingestion | httpx (streaming download, retries), CKAN API |
| Storage and processing | DuckDB, Parquet partitioned by `date` and `version`, SQLite for pipeline metadata |
| Transformation and quality | dbt (dbt-duckdb): microbatch models, data tests |
| Tooling | uv, pytest, ruff |

## Getting started

Requires Python 3.11+, [uv](https://docs.astral.sh/uv/) and about 130 MB of disk per ingested day.

```bash
git clone https://github.com/JulianOliveraBalls/gondola-lakehouse.git
cd gondola-lakehouse
uv sync

# 1. Ingest every day the portal publishes (run it daily, after ~16:20 ART)
uv run python -m gondola.ingest --all-available

# 2. Build silver and run the data tests (from transform/)
cd transform
uv run dbt build
```

### Ingestion CLI

```bash
uv run python -m gondola.ingest --date 2026-12-20 --date 2026-12-21   # specific days
uv run python -m gondola.ingest --all-available --data-dir /path/to/data --log-level DEBUG
```

It prints one outcome per day: `success`, `up_to_date` (nothing new), `skipped` (republished with identical
content), `not_published`, `busy` (another run holds the day) or `failed` (nothing published; the next run retries).
Exit code `0` if no day failed, `1` if any failed, `2` if the portal could not be queried.

### dbt

```bash
uv run dbt build                                    # every model and test
uv run dbt build -s +fct_daily_prices               # silver prices and their upstream
uv run dbt run -s fct_daily_prices --event-time-start 2026-12-18 --event-time-end 2026-12-19   # rebuild one day
```

dbt reads `../data` by default; set `GONDOLA_DATA_DIR` to use another lakehouse root. The warehouse is
`data/gondola.duckdb`.

## Project structure

```
src/gondola/ingest/    # Phase 1: CKAN discovery, download, convert, storage, metadata, pipeline, CLI
tests/                 # pytest for the ingestion, no network access
transform/             # Phase 2: dbt project
├── models/staging/    # Typed views over bronze and ingestion_runs
├── models/intermediate/  # Daily microbatch table: deduplication and rejection reasons
├── models/silver/     # fct_daily_prices (view of valid rows)
├── models/audit/      # rejected_daily_prices
└── tests/             # Generic and singular data tests
docs/diagrams/         # Mermaid sources
data/                  # Local lakehouse (git-ignored): bronze/, metadata/, gondola.duckdb
```

## Testing

```bash
uv run pytest                     # Python suite; fails under 90 % coverage
uv run ruff format <files>        # Format and lint the files you touched
uv run ruff check --fix <files>
cd transform && uv run dbt build  # Data tests run with the models
```

Python tests never touch the network (`httpx.MockTransport`) and build small synthetic zips under `tmp_path`.
dbt tests only check the last 8 days, the ones a run can rewrite.

## Roadmap

- [x] **Phase 1 · Ingestion to bronze:** daily SEPA ingestion, idempotent and partitioned, with pipeline metadata.
- [ ] **Phase 2 · Silver and gold:** dbt on DuckDB. Done: staging and the silver price fact with daily microbatches
  and quality tests. Next: store and product dimensions with SCD2 snapshots, category seed, monthly price index vs
  the CPI, CI with GitHub Actions, dashboard. Later, the same project on Snowflake.
- [ ] **Phase 3 · Databricks:** the pipeline on Spark over Delta Lake.
- [ ] **Phase 4 · Azure:** ADLS Gen2 and Azure Data Factory for the daily schedule.

## Contributing

- Short-lived branches: `feat/<topic>`, `fix/<topic>`, `chore/<topic>`, `docs/<topic>`.
- [Conventional Commits](https://www.conventionalcommits.org/) in English, imperative mood, subject up to 72
  characters; one self-contained change per commit.
- Before committing: `ruff format`, `ruff check --fix`, `uv run pytest` and, for dbt changes, `dbt build`.
