# Gondola Lakehouse: Argentine Shelf Price Index

**[Live dashboard](https://gondola-lakehouse.streamlit.app)** · [Architecture](#architecture) · [Getting started](#getting-started) · [Roadmap](#roadmap)

Gondola Lakehouse is a lakehouse of Argentine supermarket prices that runs by itself in Azure every day. It is built
on open data to answer one question:
**does supermarket shelf inflation, in Mendoza and nationwide, match the official CPI (INDEC)?**

The source is **SEPA** (Precios Claros): large retailers in Argentina must publish the price of every product in every
store, every day. That is about 14 million rows a day, and the portal only keeps the last 7 days. The project combines:

- **An idempotent ingestion** in Python that keeps every day as published, as Parquet, with its run metadata.
- **A dbt project on DuckDB** that validates the prices, keeps the history of the dimensions and computes the index.
- **A daily run in Azure**: Data Factory copies the files and starts a container that does the rest. Terraform
  describes every resource.
- **A public dashboard** in Streamlit that reads a small export of the results.
- **The same model on Spark**: a Databricks bundle, tested on four days against the results of dbt.

> **Status:** everything above runs on real data. The daily index starts on 2026-12-15. The monthly index, the one
> comparable with the CPI, starts in December 2025. The archive has no files from 2026-03-18 to 2026-06-30, so April,
> May and June are missing.

## First results

Change in food prices from December 2025 to November 2026. The official CPI is the INDEC's for the regions and the
DEIE's for Mendoza.

| Geography | Shelf index | Official CPI |
|---|---|---|
| GBA (Greater Buenos Aires) | +23.4 % | +27.2 % |
| Noreste | +22.2 % | +29.0 % |
| Pampeana | +20.6 % | +27.2 % |
| Patagonia | +18.0 % | +25.7 % |
| Noroeste | +17.6 % | +26.5 % |
| Cuyo | +14.6 % | +25.5 % |
| Mendoza | +14.5 % | +25.5 % |

The shelf went up less than the CPI everywhere, but that does not make the CPI wrong. The widest gap is in vegetables and
legumes, up 80 % or more in the CPI, and the basket has none of the fresh ones. In GBA, the categories closest to the
basket are only 2 to 3 points away from the CPI: oils (+31.5 % against +29.7 %) and dairy (+25.4 % against +22.2 %).

**Why Mendoza went up less than GBA.** Two chains, Carrefour and Vea, publish 88 % of the prices of Mendoza. They now list
the same products cheaper there than in GBA:

| Price in Mendoza against GBA, same chain and product | December 2025 | November 2026 |
|---|---|---|
| Carrefour (hypermarkets, Market and Express) | 1 to 2 % higher | 6 to 8 % lower |
| Vea | 0.5 % lower | 5 % lower |
| Coto | 0.5 % higher | the same |

This explains about 7 of the 9 points between the two indices; the mix of chains explains the rest. It also happens in
other provinces, such as Córdoba, San Luis and San Juan. The data does not say why. These are list prices, without
promotions, and Coto has a single store in Mendoza.

## Architecture

```mermaid
flowchart LR
    portal["SEPA portal (CKAN)<br/>keeps 7 days"] --> archive["Public archive<br/>daily copy since 2024"]
    cpi["Official CPI<br/>INDEC by region · DEIE Mendoza"]

    subgraph azure["Azure"]
        adf["Data Factory<br/>every day at 20:00 ART"]
        subgraph lake["Data Lake Storage Gen2"]
            landing[("Landing<br/>files as archived")]
            bronze[("Bronze<br/>Parquet as published<br/>~14 M rows a day")]
            state[("Metadata + warehouse<br/>SQLite · DuckDB")]
        end
        subgraph job["Container Apps job · Python + dbt on DuckDB"]
            ingest["Ingest<br/>clean and convert"]
            silver["Silver + audit<br/>validated prices, dimensions,<br/>rejected rows"]
            gold["Gold<br/>price index vs CPI"]
        end
        alert["Azure Monitor<br/>email if a run fails<br/>or does not start"]
    end

    release[("GitHub release<br/>small Parquet files")]
    dashboard["Dashboard<br/>Streamlit"]

    archive -- "copied by Data Factory" --> landing
    adf -. "starts and waits" .-> job
    adf -. "failed run" .-> alert
    landing --> ingest --> bronze
    bronze --> silver --> gold
    cpi -- "seeds" --> gold
    job <-. "state between runs" .-> state
    gold --> release --> dashboard
```

> Diagram source: [`docs/diagrams/architecture.mermaid`](docs/diagrams/architecture.mermaid)

| Layer | What it holds |
|---|---|
| **Bronze** | The SEPA files as published, one folder per day and version |
| **Silver** | One valid price per product, store and day, plus the product, store and retailer dimensions |
| **Audit** | What was kept out of silver and why, and checks on what the retailers publish |
| **Gold** | The shelf price index by region and category: monthly, next to the official CPI, and daily |

The lake keeps everything and the container keeps nothing: each run downloads the state, works on one day of prices at
a time and uploads the result. A run that is lost can simply be started again.

### Ingestion flow

Each day is downloaded, validated and converted in a staging folder, and only then moved to bronze. A run that fails
halfway publishes nothing. The diagram shows the run on a local machine, from the portal. In Azure the files come from
landing, and the steps after the download are the same code.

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
| Cloud | Azure: Data Lake Storage Gen2, Data Factory, Container Apps jobs, Key Vault, Monitor |
| Infrastructure as code | Terraform, with the state in Azure Storage |
| Packaging | Docker image in the GitHub registry |
| Language | Python 3.11+, SQL |
| Ingestion | Data Factory from the public archive, or httpx and the CKAN API from the portal |
| Storage | Parquet partitioned by `date` and `version` |
| Processing engine | DuckDB in the daily run; Spark in the Databricks version |
| Pipeline metadata | SQLite |
| Transformation | dbt (dbt-duckdb): microbatch models, SCD2 dimensions, model contracts |
| Databricks version | Asset Bundle, Auto Loader, declarative pipeline with expectations, Unity Catalog |
| Data quality | dbt data tests and unit tests |
| Dashboard | Streamlit, Altair, pandas |
| Dashboard hosting | Streamlit Community Cloud, with the data in a GitHub release |
| CI | GitHub Actions |
| Testing and linting | pytest, ruff |
| Package manager | uv |

## Prerequisites

To run it on one machine:

- Python 3.11+
- [uv](https://docs.astral.sh/uv/) (package manager)
- About 400 MB of disk per day of data (140 MB of bronze, the rest mostly silver)
- [GitHub CLI](https://cli.github.com/) with write access to the repository, only to publish the dashboard data

## Getting started

The daily run is in Azure (see [Deployment](#deployment)). These steps run the same code on one machine.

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
| `GONDOLA_LAKE_URL` | Storage account of the lake, for `gondola.cloud` | In the cloud run | |
| `GH_TOKEN`, `GH_REPO` | Token and repository that publish the dashboard | In the cloud run | |

The Python commands take the lakehouse root from `--data-dir` (default: `data`). A local run needs no secrets.

## Project structure

```text
gondola-lakehouse/
├── src/gondola/
│   ├── ingest/                     # SEPA portal -> bronze
│   │   ├── ckan.py                 # Lists the published days through the CKAN API
│   │   ├── download.py             # Streaming download with validation and retries
│   │   ├── convert.py              # Cleans the files and writes them as Parquet
│   │   ├── landing.py              # Days that Data Factory left in landing
│   │   ├── storage.py              # Staging folder and atomic rename into bronze
│   │   ├── metadata.py             # ingestion_runs table
│   │   ├── pipeline.py             # Runs a day and decides its outcome
│   │   └── __main__.py             # CLI
│   ├── cloud/                      # Daily run over the lake in Azure
│   │   ├── daily.py                # What is pending, one day at a time, and the state
│   │   ├── lake.py                 # Files of the lake
│   │   └── __main__.py             # CLI, what the container runs
│   └── publish/                    # Gold -> dashboard data
│       ├── export.py               # Exports the dashboard tables to Parquet
│       ├── release.py              # Uploads them to the GitHub release
│       └── __main__.py             # CLI
├── adf/                            # Data Factory: pipelines, datasets and trigger
├── infra/                          # Terraform: every Azure resource
├── databricks/                     # Bundle: the same bronze, silver and gold on Spark
├── Dockerfile                      # Image of the daily run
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
│   ├── dashboard_header.py         # Question and price tags at the top
│   ├── dashboard_charts.py         # Altair charts
│   ├── dashboard_data.py           # Loading and shaping of the published files
│   └── requirements.txt            # Dependencies of the deployed app
├── tests/                          # pytest, and the synthetic lake used in CI
├── docs/diagrams/                  # Mermaid sources
├── .github/workflows/
│   ├── ci.yml                      # Lint, tests and dbt build on every pull request
│   └── image.yml                   # Builds the image after a merge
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

### Cloud run

| Command | Description |
|---|---|
| `uv run python -m gondola.cloud --max-days 1` | Ingests and builds at most one pending day over the lake |
| `uv run python -m gondola.cloud --publish` | Everything pending, and the dashboard: what the container runs |

They need `GONDOLA_LAKE_URL` and an identity with access to the lake (`az login`).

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

# Try the monthly index with another base month
uv run dbt build -s int_basket_monthly_prices+ --vars '{index_base_month: "2026-12-01", index_min_price_days: 5}'
```

### Dashboard

| Command | Description |
|---|---|
| `uv run streamlit run dashboard/app.py` | Local dashboard with the published data |
| `uv run python -m gondola.publish --export-only` | Writes the files to `data/dashboard`, uploads nothing |
| `uv run python -m gondola.publish` | Exports the files and replaces the published ones |

### Databricks

Run them from `databricks/`, with the Databricks CLI logged in to a workspace.

| Command | Description |
|---|---|
| `databricks bundle validate --strict` | Checks the bundle |
| `databricks bundle deploy -t dev` | Creates the schemas, the volume, the pipeline and the job |
| `databricks bundle run medallion_job` | Copies the days, refreshes the pipeline and compares gold with dbt |

The copy reads the lake with a temporary SAS, kept in the `gondola` secret scope as `lake_sas`.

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
| **Base = 100** | December 2025 | 2026-12-15 |
| **Price** | Average of the month | Price of the day |
| **Products that count** | 10+ days with a price, in the month and in the base month | A price on the day and on the base day |
| **Compared with** | INDEC CPI for the six regions, DEIE CPI for Mendoza | Nothing: the CPI averages a whole month |

A product without a price on a day is left out of that day. Repeating its last price would hide that a retailer stopped
publishing.

### Limits

- The basket was chosen in December 2026 among the products sold in most stores. Products that left the market during
  the year are not in it.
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

Data Factory runs `pl_daily_gondola` every day. It copies the days that landing does not have, starts the container and
waits for it. The container ingests, builds and publishes. A failure sends an email, and so does a day without a run. On the first load, dbt took
about 30 seconds for each day of prices.

The dashboard never reads the lake. The run exports only the indices and a daily summary per retailer, a few KB, and
replaces the files of the `dashboard-data` release. It stops if a required table is empty, so a broken build never
replaces good data.

```mermaid
flowchart LR
    trigger["Trigger<br/>20:00 ART"] --> copy["Copy new days<br/>to landing"]
    copy --> stale{"Archive older<br/>than 3 days?"}
    stale -- "yes" --> fail["Run fails<br/>email alert"]
    stale -- "no" --> job["Container Apps job<br/>gondola.cloud --publish"]
    job -- "error" --> fail
    job --> release[("GitHub release<br/>dashboard-data")]

    pr["Pull request"] --> ci["GitHub Actions<br/>lint, tests, dbt build"]
    ci -- "green" --> main["main"]
    main -- "builds" --> image[("Container image<br/>ghcr.io")]
    image -- "pulled on every run" --> job
    main -- "redeploy" --> app["Streamlit Community Cloud<br/>dashboard/app.py"]
    release -- "cached for 1 hour" --> app
```

> Diagram source: [`docs/diagrams/dashboard-deployment.mermaid`](docs/diagrams/dashboard-deployment.mermaid)

- **Source:** the SEPA portal rejects requests from Azure, so the run reads the public archive that
  [catdevnull/preciazo](https://github.com/catdevnull/preciazo) keeps (CC BY 4.0). For 2026-12-23, its files were
  identical to the ones of the portal.
- **Access:** the services use managed identities, with one role per resource. The only secret, the GitHub token, is in
  Key Vault.
- **Warehouse:** it keeps the classified prices of the last 10 days. Bronze keeps every day and can rebuild them.
- **App:** Streamlit Community Cloud redeploys it when `main` changes.
- **Data:** the app reads the release again after one hour at most.
- **Sleep:** after 12 hours without visits the app goes to sleep, and the first visitor has to wake it up.

### Loading the history

`pl_backfill` loads old days in batches, each one within the two hours that the job can last, and away from the daily run.
Its parameter is a list of how many days back each batch goes.

### Databricks version

The daily run does not use it. It has the rules of the dbt models as a declarative pipeline over Delta tables, and it ran on
four days, about 55 million prices. Its last task compares gold with the files dbt publishes and fails if they differ: the
70 price counts and the 392 index values were the same.

That comparison found an error that no expectation had caught: a `UNION` that kept its duplicates in the pipeline and moved
some categories by up to 0.96 points.

### Infrastructure

Terraform describes every resource in `infra/`: the lake, Data Factory, the container job, the roles, the alert and the
budget. The pipelines are not there: they live in `adf/` and Data Factory reads them from GitHub.

```bash
cd infra
export ARM_SUBSCRIPTION_ID=$(az account show --query id -o tsv)
terraform init
terraform plan    # Asks for alert_email and budget_email, unless terraform.tfvars has them
```

Two things are created by hand: the `tfstate` container, which holds the state, and the value of the GitHub token.

## Roadmap

- [x] **Phase 1 · Ingestion to bronze:** daily SEPA ingestion, idempotent and partitioned, with pipeline metadata.
- [x] **Phase 2 · Silver and gold:** dbt on DuckDB.
  - [x] Silver: price fact, SCD2 dimensions, rejected rows and source checks
  - [x] Gold: monthly price index vs the official CPI, and a daily index
  - [x] CI with GitHub Actions
  - [x] Public dashboard with Streamlit
- [x] **Phase 3 · Azure:** the whole pipeline runs every day without a local machine.
  - [x] ADLS Gen2, Data Factory and a container job
  - [x] Email alert when a run fails or does not start
  - [x] Terraform
- [ ] **History:** the archived days, to compare with the CPI.
  - [x] Since December 2025
  - [ ] Since August 2024
- [ ] **Phase 4 · Databricks:** the pipeline on Spark over Delta Lake (`databricks/`).
  - [x] Auto Loader, a declarative pipeline and a job on four days, with the same results as dbt
  - [ ] The whole history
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
