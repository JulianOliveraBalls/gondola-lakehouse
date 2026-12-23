# gondola-lakehouse

Local lakehouse of Argentine supermarket prices, built on open data to answer one question:

> **Does supermarket shelf inflation, in Mendoza and nationwide, match the official CPI (INDEC)?**

**[Open the live dashboard](https://gondola-lakehouse.streamlit.app)**

The source is **SEPA** (Precios Claros): every large retailer in Argentina must publish the price of every product
in every branch, every day. That is about 14 million rows per day, and the portal only keeps the last 7 days online,
so history exists only if the pipeline ingests every day.

> **Status:** ingestion, silver and gold run on real data, with CI on every pull request. A daily index of
> the basket runs since 2026-12-15. The monthly one starts in January 2027, the first complete month, so its first
> change comparable with the CPI is February's. The [dashboard](https://gondola-lakehouse.streamlit.app)
> shows both. See the [roadmap](#roadmap).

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

### From a published price to silver

About 14 million rows a day go through the same checks. A retailer's bad data never stops the day: the row goes to
`audit` with its reason and a test warns.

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

### From silver to the price index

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

- **Basket:** 145 packaged foods and drinks, grouped in 37 items and sold in the six INDEC regions. Fresh products are
  left out for now, because their codes only mean something within one chain. That makes the meat and vegetable
  classes not directly comparable with the CPI.
- **Unit price:** a smaller package at the same price shows as inflation (shrinkflation). It is computed from the list
  price, because some retailers publish the list price again as the reference price.
- **Daily index:** the same formula on daily prices, to see how prices move before a month is complete. It is not
  compared with the CPI, which averages a whole month.
- **Geography:** six INDEC regions against the INDEC CPI, and Mendoza against the CPI of its statistics office (DEIE).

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

More diagrams: [bronze ingestion flow](docs/diagrams/bronze-ingestion-flow.mermaid) ·
[bronze data model](docs/diagrams/bronze-data-model.mermaid).

### Key decisions

| Decision | Why |
|---|---|
| The day is the unit of work, from ingestion to silver | Reruns are idempotent and a late day never overwrites later ones. A query over the whole history does not fit in memory |
| The current version of a day comes from `ingestion_runs`, not from the newest folder | A half published day is never read |
| Cleaning belongs to silver | Gold only holds the rules of the index |
| SCD2 versions are derived from the daily files, not from dbt snapshots | The dimensions can be rebuilt at any time, and `valid_from` is the day of the data |
| Package sizes of the basket are fixed in a seed and changes are confirmed by hand | The size most retailers publish also moves when a chain stops publishing |
| Every basket item weighs the same in the index | Items sold in more stores do not decide the result. These are not the CPI weights |

## Tech stack

| Area | Tools |
|---|---|
| Language | Python 3.11+, SQL |
| Ingestion | httpx (streaming download, retries), CKAN API |
| Storage and processing | DuckDB, Parquet partitioned by `date` and `version`, SQLite for pipeline metadata |
| Transformation and quality | dbt (dbt-duckdb): microbatch models, model contracts, data and unit tests |
| Tooling | uv, pytest, ruff, GitHub Actions |

## Getting started

Requires Python 3.11+, [uv](https://docs.astral.sh/uv/) and about 400 MB of disk per day of data (140 MB of
bronze, the rest mostly silver).

```bash
git clone https://github.com/JulianOliveraBalls/gondola-lakehouse.git
cd gondola-lakehouse
uv sync

# 1. Ingest every day the portal publishes (run it daily, after ~16:20 ART)
uv run python -m gondola.ingest --all-available

# 2. Build silver and gold and run the tests (from transform/)
cd transform
uv run dbt build
cd ..

# 3. Update the data of the public dashboard (needs the gh CLI and write access to the repo)
uv run python -m gondola.publish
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
uv run dbt build -s int_basket_daily_prices+        # only the price indices
# Try the index before January 2027 has enough days
uv run dbt build -s int_basket_monthly_prices+ --vars '{index_base_month: "2026-12-01", index_min_price_days: 5}'
# Rebuild the prices of one day (fct_daily_prices is a view over this table)
uv run dbt run -s int_sepa__prices_classified --event-time-start 2026-12-18 --event-time-end 2026-12-19
```

dbt reads `../data` by default; set `GONDOLA_DATA_DIR` to use another lakehouse root. The warehouse is
`data/gondola.duckdb`.

### Dashboard

The public app runs on Streamlit Community Cloud: <https://gondola-lakehouse.streamlit.app>. After 12 hours without visits it goes to
sleep, and the first visitor has to wake it up.

```bash
uv run streamlit run dashboard/app.py               # reads the published data
uv run python -m gondola.publish --export-only      # writes data/dashboard, uploads nothing
GONDOLA_DASHBOARD_DATA=data/dashboard uv run streamlit run dashboard/app.py   # reads that export
```

The lakehouse is too big for a public app, so `gondola.publish` exports only the indices and a daily summary per
retailer (a few KB) and replaces the files of the `dashboard-data` release. It stops if a table comes out empty, so a
broken build never replaces good data.

## Project structure

```
src/gondola/ingest/    # CKAN discovery, download, convert, storage, metadata, pipeline, CLI
src/gondola/publish/   # Export of the dashboard tables and upload to a GitHub release
dashboard/             # Streamlit app
tests/                 # pytest, and the synthetic lake used in CI
.github/workflows/     # CI
transform/             # dbt project
├── models/staging/    # Typed views over bronze and ingestion_runs
├── models/intermediate/  # Microbatches: price validation and package sizes by day, basket prices by day and month
├── models/silver/     # fct_daily_prices, dim_products, dim_stores, dim_retailers
├── models/gold/       # fct_price_index, fct_price_index_vs_cpi, fct_daily_price_index
├── models/audit/      # Rejected rows and checks on the source
├── macros/            # Shared SQL: price index, SCD2 versions, unit keys, distances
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
- [ ] **Phase 2 · Silver and gold:** dbt on DuckDB.
  - [x] Silver: price fact, SCD2 dimensions, rejected rows and source checks
  - [x] Gold: monthly price index vs the official CPI, and a daily index
  - [x] CI with GitHub Actions
  - [x] Public [dashboard](https://gondola-lakehouse.streamlit.app) with Streamlit
  - [ ] The same dbt project on Snowflake
- [ ] **Phase 3 · Databricks:** the pipeline on Spark over Delta Lake.
- [ ] **Phase 4 · Azure:** ADLS Gen2 and Azure Data Factory for the daily schedule.

## Contributing

- Short-lived branches: `feat/<topic>`, `fix/<topic>`, `chore/<topic>`, `docs/<topic>`.
- [Conventional Commits](https://www.conventionalcommits.org/) in English, imperative mood, subject up to 72
  characters; one self-contained change per commit.
- Changes reach `main` through a pull request with the CI green, merged with rebase.
- Before committing: `ruff format`, `ruff check --fix`, `uv run pytest` and, for dbt changes, `dbt build`.
