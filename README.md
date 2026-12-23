# gondola-lakehouse

Local lakehouse of Argentine supermarket prices, built on open data to answer one question:

> **Does supermarket shelf inflation, in Mendoza and nationwide, match the official CPI (INDEC)?**

The source is **SEPA** (Precios Claros): every large retailer in Argentina must publish the price of every product
in every branch, every day. That is about 14 million rows per day, and the portal only keeps the last 7 days online,
so history exists only if the pipeline ingests every day.

> **Status:** phase 1 (ingestion to bronze) runs daily on real data. Phase 2 (silver and gold with dbt) is in
> progress: silver and gold, the price index, are built and tested in CI; the dashboard is next. See the [roadmap](#roadmap).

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
        int["intermediate<br/>daily microbatches"]
        seeds["seeds<br/>units, regions, basket, CPI"]
        silver[("silver<br/>fct_daily_prices<br/>dim_products · dim_stores · dim_retailers")]
        audit[("audit<br/>rejected rows, source checks")]
        gold[("gold<br/>price index vs CPI")]
    end
    portal --> bronze
    portal -.-> meta
    bronze --> stg
    meta -- "current version per day" --> stg
    stg --> int
    seeds --> int & gold
    int --> silver & audit
    silver --> gold
```

| Layer | What it holds | How it is built |
|---|---|---|
| **Bronze** | The SEPA files as published, every column a string, one folder per day and version | Download, validate, convert to Parquet in `_tmp/`, publish with an atomic rename. One row per run and day in `ingestion_runs` |
| **Staging** | Views: typed columns, current version of each day, products with an EAN only | dbt views; no data is copied |
| **Seeds** | Small reference tables kept in the repo: unit conversions, INDEC region of each province, the products of the index basket and the official CPI (INDEC by region, DEIE for Mendoza) | CSV files loaded by dbt |
| **Silver** | `fct_daily_prices`: one price per product (EAN) × store × day, deduplicated and validated, keys and prices only. `dim_products` and `dim_stores` keep the history of the package size and the location (SCD2); `dim_retailers` has one row per banner | A dbt microbatch table reads bronze once per day (delete + insert per day) and classifies each row; the fact is a view over its valid rows. The last 7 days are rebuilt on every run to pick up late or republished files |
| **Audit** | `rejected_daily_prices`: rows kept out of silver, with the reason (conflicting prices, price ≤ 0 or null, placeholder prices). `discarded_daily_products`: products without an EAN. `daily_reference_price_checks`: whether each retailer's reference price follows from its list price | A view and small daily tables; tests warn with a summary per day and retailer |
| **Gold** | `fct_price_index`: monthly shelf price index (Jevons, January 2027 = 100) for the six INDEC regions and Mendoza, by category. `fct_price_index_vs_cpi`: the same index next to the INDEC and DEIE Mendoza CPI. Empty until January 2027 has 10 days of prices | One monthly microbatch averages the basket prices by product and store; the index tables are rebuilt in full, with a contract on their columns |

Key decisions, recorded in ADRs before any code:

- **The day is the unit of work.** Ingestion succeeds or fails per day, and silver rebuilds per day, so reruns are
  idempotent and a late day never overwrites later ones.
- **The current version comes from metadata, not from the newest folder.** Silver reads the version of the latest
  successful run in `ingestion_runs`.
- **A retailer's bad data does not stop the day.** Invalid rows go to `audit` with a warning. A duplicated key in
  silver is a bug in our own logic and fails the build.
- **Cleaning belongs to silver.** Bad prices are rejected before the fact, so gold only holds the rules of the index.
- **History is derived, not snapshotted.** The SCD2 versions come from the daily files in bronze, so the dimensions
  can be rebuilt at any time and `valid_from` is the day of the data, not of the run.
- **The index uses a price per litre, kilo or unit**, so a smaller package at the same price shows as inflation
  (shrinkflation). It is computed from the list price and the package size: some retailers publish the list price
  again as the reference price. The sizes are fixed in a seed and a change is confirmed by hand, because the size most
  retailers publish also moves when a chain stops publishing.
- **The basket is packaged food and drinks:** 145 products sold in the six INDEC regions. Fresh products are left out
  for now, because their codes only mean something within one chain.

Detailed diagrams of phase 1: [ingestion flow](docs/diagrams/bronze-ingestion-flow.mermaid) ·
[bronze data model](docs/diagrams/bronze-data-model.mermaid).

## Tech stack

| Area | Tools |
|---|---|
| Language | Python 3.11+, SQL |
| Ingestion | httpx (streaming download, retries), CKAN API |
| Storage and processing | DuckDB, Parquet partitioned by `date` and `version`, SQLite for pipeline metadata |
| Transformation and quality | dbt (dbt-duckdb): microbatch models, data tests |
| Tooling | uv, pytest, ruff, GitHub Actions |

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
# Rebuild the prices of one day (fct_daily_prices is a view over this table)
uv run dbt run -s int_sepa__prices_classified --event-time-start 2026-12-18 --event-time-end 2026-12-19
```

dbt reads `../data` by default; set `GONDOLA_DATA_DIR` to use another lakehouse root. The warehouse is
`data/gondola.duckdb`.

## Project structure

```
src/gondola/ingest/    # Phase 1: CKAN discovery, download, convert, storage, metadata, pipeline, CLI
tests/                 # pytest for the ingestion, no network access
transform/             # Phase 2: dbt project
├── models/staging/    # Typed views over bronze and ingestion_runs
├── models/intermediate/  # Daily microbatches: deduplication, rejection reasons, presentations
├── models/silver/     # fct_daily_prices, dim_products, dim_stores, dim_retailers
├── models/audit/      # Rejected rows and checks on the source
├── macros/            # Shared SQL: SCD2 versions, unit keys, distances
├── seeds/             # Units, regions, index basket, INDEC and DEIE CPI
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

Every pull request runs lint, the Python suite and a full `dbt build` in GitHub Actions. The real bronze is not in
the repo, so CI ingests two synthetic days from an in-memory portal (`tests/synthetic_lake.py`) and builds every
layer from them.

## Roadmap

- [x] **Phase 1 · Ingestion to bronze:** daily SEPA ingestion, idempotent and partitioned, with pipeline metadata.
- [ ] **Phase 2 · Silver and gold:** dbt on DuckDB. Done: silver (price fact with daily microbatches,
  dimensions with SCD2, rejected rows and source checks), the index basket, the official CPI seeds and gold (monthly
  price index vs the CPI) and CI with GitHub Actions. Next: dashboard. Later, the same project on Snowflake.
- [ ] **Phase 3 · Databricks:** the pipeline on Spark over Delta Lake.
- [ ] **Phase 4 · Azure:** ADLS Gen2 and Azure Data Factory for the daily schedule.

## Contributing

- Short-lived branches: `feat/<topic>`, `fix/<topic>`, `chore/<topic>`, `docs/<topic>`.
- [Conventional Commits](https://www.conventionalcommits.org/) in English, imperative mood, subject up to 72
  characters; one self-contained change per commit.
- Changes reach `main` through a pull request with the CI green, merged with rebase.
- Before committing: `ruff format`, `ruff check --fix`, `uv run pytest` and, for dbt changes, `dbt build`.
