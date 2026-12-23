# Gondola Lakehouse: Argentine Shelf Price Index

**[Live dashboard](https://gondola-lakehouse.streamlit.app)** · [Architecture](#architecture) · [Getting started](#getting-started) · [Roadmap](#roadmap)

Gondola Lakehouse is a local lakehouse of Argentine supermarket prices, built on open data to answer one question:
**does supermarket shelf inflation, in Mendoza and nationwide, match the official CPI (INDEC)?**

The source is **SEPA** (Precios Claros): large retailers in Argentina must publish the price of every product in every
store, every day. That is about 14 million rows a day, and the portal only keeps the last 7 days, so history exists
only if the pipeline ingests every day. The project combines:

- **An idempotent ingestion** in Python that keeps every day as published, as Parquet, with its run metadata.
- **A dbt project on DuckDB** that validates the prices, keeps the history of the dimensions and computes the index.
- **A public dashboard** in Streamlit that reads a small export of the results.

> **Status:** everything above runs on real data. The daily index starts on 2026-12-15. The monthly index, the one
> comparable with the CPI, starts in January 2027, the first complete month: its first change is February's.

## Architecture

```mermaid
flowchart LR
    portal["SEPA portal (CKAN)<br/>one zip per day, kept 7 days"]
    cpi["Official CPI<br/>INDEC by region · DEIE Mendoza"]

    subgraph ingest["Ingestion · Python"]
        bronze[("Bronze<br/>Parquet as published<br/>~14 M rows a day")]
        meta[("ingestion_runs<br/>SQLite")]
    end

    subgraph dbt["Transformation · dbt on DuckDB"]
        staging["Staging<br/>typed views"]
        intermediate["Intermediate<br/>one batch per day"]
        seeds["Seeds<br/>basket, units, regions, CPI"]
        silver[("Silver<br/>price fact + dimensions")]
        audit[("Audit<br/>rejected rows, source checks")]
        gold[("Gold<br/>price index vs CPI")]
    end

    release[("GitHub release<br/>small Parquet files")]
    dashboard["Dashboard<br/>Streamlit"]

    portal --> bronze
    portal -.-> meta
    cpi --> seeds
    bronze --> staging
    meta -- "current version of each day" --> staging
    staging --> intermediate
    seeds --> intermediate
    seeds --> gold
    intermediate --> silver
    intermediate --> audit
    silver --> gold
    gold --> release
    audit --> release
    release --> dashboard
```

> Diagram source: [`docs/diagrams/architecture.mermaid`](docs/diagrams/architecture.mermaid)

| Layer | What it holds |
|---|---|
| **Bronze** | The SEPA files as published, one folder per day and version |
| **Silver** | One valid price per product, store and day, plus the product, store and retailer dimensions |
| **Audit** | What was kept out of silver and why, and checks on what the retailers publish |
| **Gold** | The shelf price index by region and category: monthly, next to the official CPI, and daily |

### Ingestion flow

Each day is downloaded, validated and converted in a staging folder, and only then moved to bronze. A run that fails
halfway publishes nothing.

```mermaid
flowchart LR
    portal["SEPA portal (CKAN)<br/>one zip per day, ~16:20 ART<br/>kept for 7 days"]
    subgraph ingest["python -m gondola.ingest"]
        direction TB
        dl["download.py<br/>.part file, validation, retries"]
        cv["convert.py<br/>footer by shape, split rows merged<br/>DuckDB COPY, all strings"]
        st["storage.py<br/>_tmp/ staging + atomic rename"]
        dl --> cv --> st
    end
    subgraph bronze["data/bronze/"]
        direction TB
        c["comercio/date=YYYY-MM-DD/version=YYYYMMDDTHHMMSS/comercio.parquet"]
        s["sucursales/date=.../version=.../sucursales.parquet"]
        p["productos/date=.../version=.../productos.parquet"]
    end
    meta[("data/metadata/ingestion.db<br/>ingestion_runs<br/>PK (run_id, data_date)<br/>status: running, success, failed,<br/>not_published, skipped")]
    silver["silver<br/>reads the version of the latest<br/>success row, not the newest folder<br/>ADR 0001 §3"]
    portal --> dl
    st --> c & s & p
    st -. "one row per run and day" .-> meta
    meta --> silver
    bronze --> silver
```

> Diagram source: [`docs/diagrams/bronze-ingestion-flow.mermaid`](docs/diagrams/bronze-ingestion-flow.mermaid)

### Price validation flow

Every row goes through the same checks. A retailer's bad data never stops the day: the row goes to `audit` with its
reason and a test warns.

```mermaid
flowchart TD
    row["Price row of the day<br/>current bronze version"] --> ean{"Has an EAN?"}
    ean -- "no" --> discarded["audit.discarded_daily_products<br/>only counted"]
    ean -- "yes" --> dedup["Collapse exact duplicates"]
    dedup --> conflict{"Two prices for<br/>the same key?"}
    conflict -- "yes" --> rejected["audit.rejected_daily_prices<br/>with the reason"]
    conflict -- "no" --> valid{"List and reference<br/>price above 0?"}
    valid -- "no" --> rejected
    valid -- "yes" --> placeholder{"Placeholder price?<br/>same amount on 100+<br/>unrelated products"}
    placeholder -- "yes" --> rejected
    placeholder -- "no" --> fact[("silver.fct_daily_prices")]
    rejected -.-> warn["Test warns, the day still loads"]
```

> Diagram source: [`docs/diagrams/silver-price-validation.mermaid`](docs/diagrams/silver-price-validation.mermaid)

### Price index flow

```mermaid
flowchart TD
    prices[("fct_daily_prices")] --> filter["Keep the 145 basket products"]
    filter --> unit["Unit price = list price / package size"]
    unit --> daily["Daily index, base 2026-12-15<br/>same formula, day / base day"]
    unit --> monthly["Monthly average<br/>by product and store"]
    monthly --> days{"10+ days with a price<br/>in the month and in<br/>the base month?"}
    days -- "no" --> out["Left out of that month"]
    days -- "yes" --> relative["Price relative<br/>month / base month"]
    relative --> item["Jevons index per basket item<br/>geometric mean of the relatives"]
    item --> category["Index per category<br/>every item weighs the same"]
    category --> compare["Compare with the CPI<br/>of the same geography and base"]
    official["INDEC: six regions<br/>DEIE: Mendoza"] --> compare
```

> Diagram source: [`docs/diagrams/gold-price-index.mermaid`](docs/diagrams/gold-price-index.mermaid)

### Data model

```mermaid
erDiagram
    dim_retailers ||--o{ dim_stores : "runs"
    dim_stores ||--o{ fct_daily_prices : "publishes"
    dim_products ||--o{ fct_daily_prices : "is priced in"
    basket_products }o--|| dim_products : "selects"
    basket_products ||--o{ int_basket_daily_prices : "defines"
    fct_daily_prices ||--o| int_basket_daily_prices : "is divided by size in"
    int_basket_daily_prices }o--|| int_basket_monthly_prices : "averages into"
    int_basket_daily_prices }o--o{ fct_daily_price_index : "feeds"
    int_basket_monthly_prices }o--o{ fct_price_index : "feeds"
    fct_price_index ||--o| fct_price_index_vs_cpi : "compared in"

    fct_daily_prices {
        date price_date PK
        string retailer_id PK
        string banner_id PK
        string store_id PK
        string ean PK
        decimal list_price "shelf price, ARS"
        decimal reference_price "as published"
        decimal promo1_unit_price
        decimal promo2_unit_price
        string bronze_version
    }
    dim_retailers {
        string retailer_id PK
        string banner_id PK
        string banner_name "Vea, Jumbo, Disco"
        date first_seen_date
        date last_seen_date
    }
    dim_stores {
        string retailer_id PK
        string banner_id PK
        string store_id PK
        date valid_from PK "SCD2"
        date valid_to
        bool is_current
        string province_code
        string indec_region
        string locality
        string store_type
    }
    dim_products {
        string ean PK
        date valid_from PK "SCD2"
        date valid_to
        bool is_current
        decimal package_quantity
        string package_unit "g, ml, m, m2, unit"
        string product_description
        string brand
    }
    basket_products {
        string ean PK
        string basket_item "rice, milk"
        string coicop_code "class in the CPI"
        decimal package_quantity
        string package_unit
    }
    int_basket_daily_prices {
        date price_date PK
        string retailer_id PK
        string banner_id PK
        string store_id PK
        string ean PK
        double unit_price "ARS per g, ml or unit"
    }
    int_basket_monthly_prices {
        date price_month PK
        string retailer_id PK
        string banner_id PK
        string store_id PK
        string ean PK
        double unit_price "ARS per g, ml or unit"
        int price_days
    }
    fct_price_index {
        string geography_type PK "region, province"
        string geography PK
        string category_code PK
        date price_month PK
        date base_month
        decimal index_value "base month = 100"
        int items
        int products
        int series
        int stores
        int retailers
    }
    fct_daily_price_index {
        string geography_type PK
        string geography PK
        string category_code PK
        date price_date PK
        date base_date
        decimal index_value "base day = 100"
        int items
        int products
        int series
        int stores
        int retailers
    }
    fct_price_index_vs_cpi {
        string geography_type PK
        string geography PK
        string category_code PK
        date price_month PK
        string cpi_source "INDEC, DEIE"
        decimal shelf_index
        decimal cpi_index
        decimal shelf_monthly_change_pct
        decimal cpi_monthly_change_pct
        decimal index_gap_points
    }
```

> Diagram source: [`docs/diagrams/silver-gold-data-model.mermaid`](docs/diagrams/silver-gold-data-model.mermaid)

The source files are described in the [bronze data model](docs/diagrams/bronze-data-model.mermaid).

## Tech stack

| Component | Technology |
|---|---|
| Language | Python 3.11+, SQL |
| Ingestion | httpx (streaming download, retries), CKAN API |
| Storage | Parquet partitioned by `date` and `version` |
| Processing engine | DuckDB |
| Pipeline metadata | SQLite |
| Transformation | dbt (dbt-duckdb): microbatch models, SCD2 dimensions, model contracts |
| Data quality | dbt data tests and unit tests |
| Dashboard | Streamlit, Altair, pandas |
| Dashboard hosting | Streamlit Community Cloud, with the data in a GitHub release |
| CI | GitHub Actions |
| Testing and linting | pytest, ruff |
| Package manager | uv |

## Prerequisites

- Python 3.11+
- [uv](https://docs.astral.sh/uv/) (package manager)
- About 400 MB of disk per day of data (140 MB of bronze, the rest mostly silver)
- [GitHub CLI](https://cli.github.com/) with write access to the repository, only to publish the dashboard data

## Getting started

### Local setup

```bash
# 1. Clone the repository
git clone https://github.com/JulianOliveraBalls/gondola-lakehouse.git
cd gondola-lakehouse

# 2. Install the dependencies
uv sync

# 3. Ingest every day the portal publishes
uv run python -m gondola.ingest --all-available

# 4. Build silver and gold and run the tests
cd transform && uv run dbt build && cd ..

# 5. Export the results and open the dashboard with them
uv run python -m gondola.publish --export-only
GONDOLA_DASHBOARD_DATA=data/dashboard uv run streamlit run dashboard/app.py
```

The dashboard opens at `http://localhost:8501`.

> The portal publishes each day at about 16:20 ART and deletes it after 7 days. Run steps 3 and 4 every day.

### Environment variables

| Variable | Description | Required | Default |
|---|---|---|---|
| `GONDOLA_DATA_DIR` | Lakehouse root that dbt reads and writes | No | `../data` |
| `GONDOLA_DASHBOARD_DATA` | Folder or URL where the dashboard reads its files | No | The `dashboard-data` release |

The Python commands take the lakehouse root from `--data-dir` (default: `data`). The project needs no secrets.

## Project structure

```text
gondola-lakehouse/
├── src/gondola/
│   ├── ingest/                     # SEPA portal -> bronze
│   │   ├── ckan.py                 # Lists the published days through the CKAN API
│   │   ├── download.py             # Streaming download with validation and retries
│   │   ├── convert.py              # Cleans the files and writes them as Parquet
│   │   ├── storage.py              # Staging folder and atomic rename into bronze
│   │   ├── metadata.py             # ingestion_runs table
│   │   ├── pipeline.py             # Runs a day and decides its outcome
│   │   └── __main__.py             # CLI
│   └── publish/                    # Gold -> dashboard data
│       ├── export.py               # Exports the dashboard tables to Parquet
│       ├── release.py              # Uploads them to the GitHub release
│       └── __main__.py             # CLI
├── transform/                      # dbt project
│   ├── models/
│   │   ├── staging/                # Typed views over bronze and ingestion_runs
│   │   ├── intermediate/           # Validation, package sizes and basket prices, in batches
│   │   ├── silver/                 # fct_daily_prices and the dimensions
│   │   ├── gold/                   # Monthly and daily index, comparison with the CPI
│   │   └── audit/                  # Rejected rows and checks on the source
│   ├── macros/                     # Price index formula, SCD2 versions, unit keys, distances
│   ├── seeds/                      # Basket, units, regions, INDEC and DEIE CPI
│   └── tests/                      # Generic and singular data tests
├── dashboard/
│   ├── app.py                      # Page
│   ├── dashboard_charts.py         # Altair charts
│   ├── dashboard_data.py           # Loading and shaping of the published files
│   └── requirements.txt            # Dependencies of the deployed app
├── tests/                          # pytest, and the synthetic lake used in CI
├── docs/diagrams/                  # Mermaid sources
├── .github/workflows/ci.yml        # Lint, tests and dbt build on every pull request
└── data/                           # Local lakehouse (git-ignored)
```

## Commands

### Ingestion

| Command | Description |
|---|---|
| `uv run python -m gondola.ingest --all-available` | Every day the portal publishes |
| `uv run python -m gondola.ingest --date 2026-12-20 --date 2026-12-21` | Specific days |
| `uv run python -m gondola.ingest --all-available --data-dir <path> --log-level DEBUG` | Another lakehouse root, more detail |

It prints one outcome per day:

| Outcome | Meaning |
|---|---|
| `success` | The day is in bronze |
| `up_to_date` | Nothing new since the last run |
| `skipped` | Republished with identical content |
| `not_published` | The portal does not have that day |
| `busy` | Another run is working on the day |
| `failed` | Nothing was published; the next run retries |

The exit code is `0` if no day failed, `1` if any failed and `2` if the portal could not be queried.

### Transformation

Run them from `transform/`.

| Command | Description |
|---|---|
| `uv run dbt build` | Every model and test |
| `uv run dbt build -s +fct_daily_prices` | Silver prices and everything they need |
| `uv run dbt build -s int_basket_daily_prices+` | Only the price indices |
| `uv run dbt build -s int_basket_daily_prices+ --full-refresh` | The indices from scratch, after editing the basket |

```bash
# Rebuild the prices of one day (the end date is not included)
uv run dbt run -s int_sepa__prices_classified --event-time-start 2026-12-18 --event-time-end 2026-12-19

# Try the monthly index before January 2027 has enough days
uv run dbt build -s int_basket_monthly_prices+ --vars '{index_base_month: "2026-12-01", index_min_price_days: 5}'
```

### Dashboard

| Command | Description |
|---|---|
| `uv run streamlit run dashboard/app.py` | Local dashboard with the published data |
| `uv run python -m gondola.publish --export-only` | Writes the files to `data/dashboard`, uploads nothing |
| `uv run python -m gondola.publish` | Exports the files and replaces the published ones |

## Key concepts

### Bronze version

The portal can publish a day again. Each publication is a new `version` folder, and older ones stay. dbt reads the
version of the latest successful run in `ingestion_runs`, not the newest folder, so it never reads a half published day.

### Daily batches

The day is the unit of work from ingestion to silver. A build rewrites only the last 7 days, the ones the portal can
still change, and running it twice gives the same result. A query over the whole history does not fit in memory.

### Rejected prices

Cleaning belongs to silver; gold only holds the rules of the index. A row is rejected when its price is null, zero or
negative, when one key has two prices, or when it is a **placeholder**: one amount repeated in many products that the
retailer sells at other prices. Source errors warn. A bug of the project, such as a duplicate key, stops the build.

### SCD2 dimensions

`dim_products` and `dim_stores` keep the history of the attributes that affect the index: package size, location and
store type. The versions are derived from the daily files instead of dbt snapshots, so they can be rebuilt at any time
and `valid_from` is the day of the data.

### Basket and unit price

The basket has 145 packaged foods and drinks in 37 items, sold in the six INDEC regions. The index uses the price per
gram, milliliter or unit, so a smaller package at the same price counts as an increase (shrinkflation). Package sizes
are fixed in a seed and changes are confirmed by hand, because the size most retailers publish also moves when a chain
stops publishing.

### Price index

A Jevons index: each price is divided by the price of the same product in the same store in the base period. The index
is the geometric mean of those ratios within each item, and then across items with the same weight. The monthly and the
daily index share the formula, in one macro, so they cannot drift apart.

| | Monthly index | Daily index |
|---|---|---|
| **Question** | Does shelf inflation match the CPI? | How have prices moved since the first day of data? |
| **Base = 100** | January 2027 | 2026-12-15 |
| **Price** | Average of the month | Price of the day |
| **Products that count** | 10+ days with a price, in the month and in the base month | A price on the day and on the base day |
| **Compared with** | INDEC CPI for the six regions, DEIE CPI for Mendoza | Nothing: the CPI averages a whole month |

A product without a price on a day is left out of that day. Repeating its last price would hide that a retailer stopped
publishing.

### Limits

- It has no fresh food, because its codes only mean something within one chain. The meat and vegetable classes are not
  directly comparable with the CPI.
- It does not use the CPI weights, so a gap with the CPI mixes prices and method.
- The daily index depends on a single base day, so an unusual price on 2026-12-15 stays in every later value.
- In Mendoza, two companies publish more than 90 % of the prices of the basket.

## Testing

### Run the tests

```bash
# Python suite with coverage
uv run pytest

# One file, or one test
uv run pytest tests/test_download.py
uv run pytest tests/test_download.py::test_name

# Data tests, together with the models
cd transform && uv run dbt build
```

The Python suite never touches the network and fails under 90 % coverage. The dbt tests over the prices check the last
8 days, the ones a run can rewrite.

### Continuous integration

Every pull request runs lint, the Python suite, a full `dbt build` and the dashboard export. The real bronze is not in
the repository, so CI ingests two synthetic days from an in-memory portal (`tests/synthetic_lake.py`) and builds every
layer from them.

## Deployment

The lakehouse runs on one machine and is too big for a public app. `gondola.publish` exports only the indices and a
daily summary per retailer, a few KB, and replaces the files of the `dashboard-data` release. It stops if a required
table is empty, so a broken build never replaces good data.

```mermaid
flowchart LR
    subgraph local["Local machine, every day"]
        ingest["gondola.ingest"] --> build["dbt build"] --> export["gondola.publish<br/>exports small Parquet files"]
    end
    export --> empty{"Required table<br/>empty?"}
    empty -- "yes" --> stop["Stop<br/>keep the published data"]
    empty -- "no" --> release[("GitHub release<br/>dashboard-data")]

    pr["Pull request"] --> ci["GitHub Actions<br/>lint, tests, dbt build"]
    ci -- "green" --> main["main"]
    main -- "redeploy" --> app["Streamlit Community Cloud<br/>dashboard/app.py"]
    release -- "cached for 1 hour" --> app
```

> Diagram source: [`docs/diagrams/dashboard-deployment.mermaid`](docs/diagrams/dashboard-deployment.mermaid)

- **Code:** Streamlit Community Cloud redeploys the app when `main` changes.
- **Data:** the app reads the release again after one hour at most.
- **Sleep:** after 12 hours without visits the app goes to sleep, and the first visitor has to wake it up.

## Roadmap

- [x] **Phase 1 · Ingestion to bronze:** daily SEPA ingestion, idempotent and partitioned, with pipeline metadata.
- [x] **Phase 2 · Silver and gold:** dbt on DuckDB.
  - [x] Silver: price fact, SCD2 dimensions, rejected rows and source checks
  - [x] Gold: monthly price index vs the official CPI, and a daily index
  - [x] CI with GitHub Actions
  - [x] Public dashboard with Streamlit
- [ ] **Phase 3 · Databricks:** the pipeline on Spark over Delta Lake.
- [ ] **Phase 4 · Azure:** ADLS Gen2 and Azure Data Factory for the daily schedule.
- [ ] **Snowflake:** the same dbt project on a cloud warehouse.

## Contributing

### Branching

- Base branch: `main`, protected. It only changes through pull requests with the CI green, merged with rebase.
- Short-lived branches: `feat/<topic>`, `fix/<topic>`, `chore/<topic>`, `docs/<topic>`.

### Commits

- [Conventional Commits](https://www.conventionalcommits.org/) in English, imperative mood, subject up to 72 characters.
- One self-contained change per commit.

### Formatting

```bash
# Only the files you touched
uv run ruff format <files>
uv run ruff check --fix <files>
```

Before committing, run `uv run pytest` and, for dbt changes, `uv run dbt build`.
