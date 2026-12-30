# Image of the daily run in the cloud (python -m gondola.cloud).
FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PATH="/app/.venv/bin:$PATH" \
    GONDOLA_DATA_DIR=/data

WORKDIR /app

# Dependencies change less than the code: their own layer is reused between builds.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --locked --no-default-groups --group cloud --no-install-project

COPY src ./src
RUN uv sync --locked --no-default-groups --group cloud --no-editable

COPY transform ./transform

RUN useradd --create-home gondola \
    && mkdir /data \
    && chown -R gondola /data /app/transform
USER gondola

# dbt attaches ingestion_runs with this extension; without it every run would download it.
RUN python -c "import duckdb; duckdb.sql('INSTALL sqlite')"

CMD ["python", "-m", "gondola.cloud"]
