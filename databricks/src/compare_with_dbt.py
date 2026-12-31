"""Check that the gold tables of Databricks match the ones dbt publishes for the dashboard.

Both sides run the same rules on two engines, so any difference is a bug in one of them.
The expectations of the pipeline look at one row at a time and cannot see, for example, a
join that repeats rows.
"""

from __future__ import annotations

import argparse
import logging
from typing import TYPE_CHECKING

import pandas as pd

if TYPE_CHECKING:
    from collections.abc import Sequence

RELEASE_URL = (
    "https://github.com/JulianOliveraBalls/gondola-lakehouse/releases/download/dashboard-data"
)
PRICE_KEYS = ("price_date", "retailer_id", "price_status")
PRICE_VALUES = ("price_rows", "products", "stores")
INDEX_KEYS = ("geography_type", "geography", "category_code", "price_date", "base_date")
INDEX_VALUES = ("index_value", "items", "products", "series", "stores", "retailers")
# The index has four decimals on both sides: allow one unit of rounding in the last one.
TOLERANCE = 0.00011

logger = logging.getLogger(__name__)


class ComparisonError(Exception):
    """The two versions differ, or they have no day in common."""


def find_differences(
    actual: pd.DataFrame, expected: pd.DataFrame, keys: Sequence[str], values: Sequence[str]
) -> pd.DataFrame:
    """Compare two tables on the days that both have.

    Args:
        actual: Table built by Databricks.
        expected: Table published by dbt.
        keys: Columns that identify a row, price_date among them.
        values: Numeric columns to compare.

    Returns:
        The rows that are missing on one side or have a different value.

    Raises:
        ComparisonError: If the tables have no day in common.
    """
    actual = _normalize(actual, keys, values)
    expected = _normalize(expected, keys, values)
    days = set(actual["price_date"]) & set(expected["price_date"])
    if not days:
        raise ComparisonError("The tables have no day in common")

    merged = actual[actual["price_date"].isin(days)].merge(
        expected[expected["price_date"].isin(days)],
        on=list(keys),
        how="outer",
        suffixes=("_databricks", "_dbt"),
        indicator=True,
    )
    differs = merged["_merge"] != "both"
    for value in values:
        distance = (merged[f"{value}_databricks"] - merged[f"{value}_dbt"]).abs()
        differs |= distance > TOLERANCE
    logger.info("%d rows compared over %d days", len(merged), len(days))
    return merged[differs]


def _normalize(table: pd.DataFrame, keys: Sequence[str], values: Sequence[str]) -> pd.DataFrame:
    """Give both sides the same types, whatever engine they come from.

    Args:
        table: Table to normalize.
        keys: Key columns, compared as text.
        values: Value columns, compared as floats.

    Returns:
        A table with only the keys and the values.
    """
    normalized = table[[*keys, *values]].copy()
    for key in keys:
        if key.endswith("_date"):
            normalized[key] = pd.to_datetime(normalized[key]).dt.strftime("%Y-%m-%d")
        else:
            normalized[key] = normalized[key].astype(str)
    return normalized.astype(dict.fromkeys(values, float))


def main() -> None:
    """Compare both gold tables from the command line of the job.

    Raises:
        ComparisonError: If any row differs.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True, help="Catalog of the gold schema")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    from databricks.sdk.runtime import spark  # only exists in Databricks

    failed = []
    for table, published, keys, values in (
        ("daily_retailer_prices", "daily_retailer_prices", PRICE_KEYS, PRICE_VALUES),
        ("fct_daily_price_index", "daily_price_index", INDEX_KEYS, INDEX_VALUES),
    ):
        differences = find_differences(
            spark.table(f"{args.catalog}.gold.{table}").toPandas(),
            pd.read_parquet(f"{RELEASE_URL}/{published}.parquet"),
            keys,
            values,
        )
        if differences.empty:
            logger.info("%s matches dbt", table)
        else:
            logger.error("%s: %d rows differ\n%s", table, len(differences), differences.head(20))
            failed.append(table)
    if failed:
        raise ComparisonError(f"Different from dbt: {', '.join(failed)}")


if __name__ == "__main__":
    main()
