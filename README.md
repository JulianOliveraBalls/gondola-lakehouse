# gondola-lakehouse

Local lakehouse of Argentine supermarket prices, built on open data to answer one question:

> **Does supermarket shelf inflation, in Mendoza and nationwide, match the official CPI (INDEC)?**

The source is **SEPA** (Precios Claros): every large retailer in Argentina must publish the price of every product
in every branch, every day. That is about 14 million rows per day, and the portal only keeps the last 7 days online,
so history exists only if the pipeline ingests every day.

> **Status:** phase 1 (ingestion to bronze) is done and running on real data. Phase 2 (silver and gold with dbt)
> is starting. See the [roadmap](#roadmap).

## Architecture

Medallion architecture: **bronze** keeps the files as published, **silver** types and cleans them, **gold** holds
the price indexes compared with the CPI.

### Ingestion flow

One run processes one or more days. The day is the unit of success and retry: each day is downloaded, validated,
converted to Parquet in a staging folder and published with an atomic rename, so a failed run never leaves a partial
day in bronze. Every attempt leaves one row in `ingestion_runs`.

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
    silver["silver (phase 2)<br/>reads the version of the latest<br/>success row, not the newest folder<br/>ADR 0001 Â§3"]
    portal --> dl
    st --> c & s & p
    st -. "one row per run and day" .-> meta
    meta --> silver
    bronze --> silver
```

> Diagram source: [`docs/diagrams/bronze-ingestion-flow.mermaid`](docs/diagrams/bronze-ingestion-flow.mermaid)

### Bronze data model

Bronze keeps every column as a string, exactly as published; typing happens in silver. A retailer (`id_comercio`)
can operate several banners (`id_bandera`), so most keys are composite. The keys below are the expected grain:
bronze does not enforce them, and real files contain a few duplicates.

```mermaid
erDiagram
    COMERCIO ||--o{ SUCURSALES : "has (id_comercio, id_bandera)"
    SUCURSALES ||--o{ PRODUCTOS : "sells (id_comercio, id_bandera, id_sucursal)"

    COMERCIO {
        string id_comercio PK "28 rows on 2026-12-21"
        string id_bandera PK "banner: Toledo, Jumbo..."
        string comercio_cuit
        string comercio_razon_social
        string comercio_bandera_nombre
        string comercio_bandera_url
        string comercio_ultima_actualizacion "ISO 8601 with -03:00"
        string comercio_version_sepa
        date date "partition: SEPA day"
        string version "partition: 20261221T161942"
    }
    SUCURSALES {
        string id_comercio PK,FK "2,904 rows"
        string id_bandera PK,FK
        string id_sucursal PK
        string sucursales_nombre
        string sucursales_tipo "Hipermercado, Supermercado..."
        string sucursales_calle
        string sucursales_numero
        string sucursales_latitud "CRLF inside the value at Comodin"
        string sucursales_longitud
        string sucursales_observaciones
        string sucursales_barrio
        string sucursales_codigo_postal
        string sucursales_localidad
        string sucursales_provincia "ISO 3166-2: AR-M is Mendoza"
        string sucursales_lunes_horario_atencion "one column per weekday"
        string sucursales_domingo_horario_atencion
        date date
        string version
    }
    PRODUCTOS {
        string id_comercio PK,FK "13.7 M rows, 123 MB per day"
        string id_bandera PK,FK
        string id_sucursal PK,FK
        string id_producto PK "EAN when productos_ean = 1"
        string productos_ean "flag 1/0"
        string productos_descripcion
        string productos_marca
        string productos_cantidad_presentacion "500.00"
        string productos_unidad_medida_presentacion "ML, GR, UN"
        string productos_precio_lista "5490.00"
        string productos_precio_referencia "price per reference unit"
        string productos_cantidad_referencia
        string productos_unidad_medida_referencia "LT, KG"
        string productos_precio_unitario_promo1
        string productos_leyenda_promo1
        string productos_precio_unitario_promo2
        string productos_leyenda_promo2 "includes validity dates"
        date date
        string version
    }
```

> Diagram source: [`docs/diagrams/bronze-data-model.mermaid`](docs/diagrams/bronze-data-model.mermaid)

## Tech stack

| Area | Tools |
|---|---|
| Language | Python 3.11+, SQL |
| Ingestion | httpx (streaming download, retries), CKAN API |
| Processing and storage | DuckDB, Parquet partitioned by `date` and `version` |
| Pipeline metadata | SQLite (`ingestion_runs`) |
| Transformation and quality (phase 2) | dbt (dbt-duckdb), dbt tests |
| Tooling | uv, pytest, ruff |

## Prerequisites

- Python 3.11 or later
- [uv](https://docs.astral.sh/uv/)
- About 130 MB of disk per ingested day

## Getting started

```bash
# 1. Clone the repository
git clone https://github.com/JulianOliveraBalls/gondola-lakehouse.git
cd gondola-lakehouse

# 2. Install runtime and dev dependencies
uv sync

# 3. Ingest every day the portal currently publishes
uv run python -m gondola.ingest --all-available
```

## Usage

```bash
# Every day the portal publishes (the last 7)
uv run python -m gondola.ingest --all-available

# Specific days
uv run python -m gondola.ingest --date 2026-12-20 --date 2026-12-21

# Another lakehouse root and more logging
uv run python -m gondola.ingest --all-available --data-dir /path/to/data --log-level DEBUG
```

The CLI prints one line per day with its outcome:

| Outcome | Meaning |
|---|---|
| `success` | A new version of the day was published to bronze |
| `up_to_date` | The portal reports the same size and date as the version already ingested; nothing downloaded |
| `skipped` | The file was re-published with identical content (same SHA-256); the existing version is kept |
| `not_published` | The portal does not list that day |
| `busy` | Another run is processing that day |
| `failed` | The day failed; nothing was published and the next run retries it |

Exit codes: `0` if no day failed, `1` if any day failed, `2` if the portal could not be queried.

The portal publishes each day at about 16:20 (ART); run the ingestion daily so no day expires.

## Project structure

```
src/gondola/
└── ingest/
    ├── ckan.py        # Resource discovery through the CKAN package_show API
    ├── download.py    # Streaming download with validation and retries
    ├── convert.py     # Footer stripping + DuckDB COPY to Parquet
    ├── storage.py     # _tmp/ staging and atomic rename into bronze
    ├── metadata.py    # ingestion_runs table in SQLite
    ├── pipeline.py    # Orchestration of a run: one outcome per day
    └── __main__.py    # CLI: python -m gondola.ingest
tests/                 # pytest, no network access
docs/diagrams/         # Mermaid sources of the diagrams in this README
data/                  # Local lakehouse (git-ignored)
├── landing/           # Zip of the day being ingested; deleted after the run
├── bronze/            # <table>/date=YYYY-MM-DD/version=YYYYMMDDTHHMMSS/<table>.parquet
└── metadata/          # ingestion.db
```

## Testing

Tests never touch the network (`httpx.MockTransport`) and build small synthetic zips under `tmp_path`.
Coverage below 90 % fails the run.

```bash
# Full suite with coverage
uv run pytest

# One test
uv run pytest tests/test_download.py::test_name

# Format and lint the files you touched
uv run ruff format <files>
uv run ruff check --fix <files>
```

## Roadmap

- [x] **Phase 1 · Ingestion to bronze:** daily SEPA ingestion, idempotent and partitioned, with pipeline metadata
  and tests.
- [ ] **Phase 2 · Silver and gold:** dbt on DuckDB with SCD2, incremental models and data quality tests; price
  indexes vs the INDEC CPI; CI with GitHub Actions; dashboard. Later, the same dbt project on Snowflake.
- [ ] **Phase 3 · Databricks:** the pipeline on Spark over Delta Lake.
- [ ] **Phase 4 · Azure and orchestration:** ADLS Gen2 and Azure Data Factory for the daily schedule.

Each phase starts with an architecture decision record (ADR) before any code.

## Contributing

- Short-lived branches: `feat/<topic>`, `fix/<topic>`, `chore/<topic>`, `docs/<topic>`.
- [Conventional Commits](https://www.conventionalcommits.org/) in English, imperative mood, subject up to 72
  characters; one self-contained change per commit.
- Before committing: `ruff format`, `ruff check --fix`, then `uv run pytest`.
