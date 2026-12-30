# Image of the daily run in the cloud (python -m gondola.cloud).
FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PATH="/app/.venv/bin:$PATH" \
    GONDOLA_DATA_DIR=/data

# The gh CLI uploads the dashboard files. Pinned with its checksum: it handles a token.
ARG GH_VERSION=2.108.0
ARG GH_SHA256=09e70fd99387e52be0194131aafbac111d3404970ccc0a936f77654bba5f691e
RUN python - <<'EOF'
import hashlib, io, os, tarfile, urllib.request

name = f"gh_{os.environ['GH_VERSION']}_linux_amd64"
url = f"https://github.com/cli/cli/releases/download/v{os.environ['GH_VERSION']}/{name}.tar.gz"
content = urllib.request.urlopen(url, timeout=60).read()
if hashlib.sha256(content).hexdigest() != os.environ["GH_SHA256"]:
    raise SystemExit("gh: unexpected checksum")
with tarfile.open(fileobj=io.BytesIO(content)) as tar:
    binary = tar.extractfile(f"{name}/bin/gh").read()
with open("/usr/local/bin/gh", "wb") as target:
    target.write(binary)
os.chmod("/usr/local/bin/gh", 0o755)
EOF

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

CMD ["python", "-m", "gondola.cloud", "--publish"]
