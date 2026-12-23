"""Export of the dashboard tables from the DuckDB warehouse to Parquet files."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import duckdb

if TYPE_CHECKING:
    from pathlib import Path

logger = logging.getLogger(__name__)

# File name (without extension) -> query. Only aggregates leave the lakehouse: the files are
# public and the app downloads them on every start.
DASHBOARD_QUERIES = {
    "daily_price_index": "select * from gold.fct_daily_price_index",
    "price_index": "select * from gold.fct_price_index",
    "price_index_vs_cpi": "select * from gold.fct_price_index_vs_cpi",
    "daily_retailer_prices": "select * from audit.daily_retailer_prices",
    "retailers": """
        select
            retailer_id,
            string_agg(distinct banner_name, ', ' order by banner_name) as banners,
            any_value(legal_name) as legal_name,
            min(first_seen_date) as first_seen_date
        from silver.dim_retailers
        group by retailer_id
    """,
}

# The monthly tables are empty until the base month is complete, so they may have no rows.
REQUIRED_TABLES = ("daily_price_index", "daily_retailer_prices", "retailers")


class ExportError(Exception):
    """The warehouse cannot produce the dashboard files."""


def export_tables(warehouse: Path, destination: Path) -> list[Path]:
    """Write one Parquet file per dashboard table.

    Args:
        warehouse: DuckDB file built by dbt.
        destination: Directory for the files; created if missing.

    Returns:
        The files written, in the order of ``DASHBOARD_QUERIES``.

    Raises:
        ExportError: If the warehouse or a table is missing, or a required table is empty.
    """
    if not warehouse.is_file():
        raise ExportError(f"Warehouse not found: {warehouse}. Run dbt build first.")
    destination.mkdir(parents=True, exist_ok=True)

    files = []
    try:
        with duckdb.connect(str(warehouse), read_only=True) as connection:
            for name, query in DASHBOARD_QUERIES.items():
                table = connection.sql(query)
                rows = table.aggregate("count(*)").fetchall()[0][0]
                # An empty required table means a broken build: stop before it replaces the
                # good data already published.
                if rows == 0 and name in REQUIRED_TABLES:
                    raise ExportError(f"{name} has no rows")
                path = destination / f"{name}.parquet"
                table.write_parquet(str(path), compression="zstd")
                logger.info("Exported %s: %d rows, %d bytes", name, rows, path.stat().st_size)
                files.append(path)
    except duckdb.Error as error:
        raise ExportError(f"Could not export from {warehouse}: {error}") from error
    return files
