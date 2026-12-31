"""Loading and shaping of the published tables, without any Streamlit code."""

from __future__ import annotations

import os
from dataclasses import dataclass

import pandas as pd

RELEASE_URL = (
    "https://github.com/JulianOliveraBalls/gondola-lakehouse/releases/download/dashboard-data"
)

TOTAL = "total"
FOOD = "01"
# 01.1.1 and 02.1: the other codes are sums of these.
DETAILED_CODES = r"^(\d\d\.\d\.\d|02\.1)$"
CATEGORY_NAMES = {
    TOTAL: "Whole basket",
    FOOD: "Food and non-alcoholic drinks",
    "01.1": "Food",
    "01.1.1": "Bread and cereals",
    "01.1.2": "Meat (mostly cold cuts)",
    "01.1.4": "Milk, dairy and eggs",
    "01.1.5": "Oils and fats",
    "01.1.7": "Vegetables and legumes (canned, dry)",
    "01.1.8": "Sugar, jam and sweets",
    "01.1.9": "Other food",
    "01.2": "Non-alcoholic drinks",
    "01.2.1": "Coffee, tea, yerba and cocoa",
    "01.2.2": "Water, soft drinks and juices",
    "02.1": "Alcoholic drinks",
}
# GBA first: it has the most stores and retailers, so its index is the most solid one.
GEOGRAPHIES = [
    "GBA",
    "Mendoza",
    "Cuyo",
    "Pampeana",
    "Noroeste",
    "Noreste",
    "Patagonia",
]
# The INDEC calls it GBA, which says little outside Argentina.
PLACE_NAMES = {"GBA": "Greater Buenos Aires"}
REASON_NAMES = {
    "invalid_reference_price": "Invalid reference price",
    "placeholder_price": "Placeholder price",
    "invalid_list_price": "Invalid list price",
    "conflicting_prices": "Conflicting prices",
}


@dataclass(frozen=True)
class DashboardTables:
    """The published tables.

    Attributes:
        daily_index: Daily shelf price index by geography and category.
        monthly_vs_cpi: Monthly index next to the official CPI; empty until the base month.
        retailer_prices: Price rows by day, retailer and status (valid or rejected).
        retailers: One row per retailer with the names of its banners.
    """

    daily_index: pd.DataFrame
    monthly_vs_cpi: pd.DataFrame
    retailer_prices: pd.DataFrame
    retailers: pd.DataFrame


def _read(name: str) -> pd.DataFrame:
    """Read one published table, with plain types for the charts.

    Args:
        name: File name without extension.

    Returns:
        The table, with dates as timestamps and decimals as floats.
    """
    source = os.environ.get("GONDOLA_DASHBOARD_DATA", RELEASE_URL)
    table = pd.read_parquet(f"{source}/{name}.parquet")
    for column in table.columns:
        if column.endswith(("_date", "_month")):
            table[column] = pd.to_datetime(table[column])
        elif column.endswith(("_index", "_value", "_pct", "_points")):
            table[column] = table[column].astype(float)
    return table


def load_tables() -> DashboardTables:
    """Read every table from the release, or from ``GONDOLA_DASHBOARD_DATA`` if it is set.

    Returns:
        The published tables.
    """
    return DashboardTables(
        daily_index=_read("daily_price_index"),
        monthly_vs_cpi=_read("price_index_vs_cpi"),
        retailer_prices=_read("daily_retailer_prices"),
        retailers=_read("retailers"),
    )


def cpi_comparison(monthly: pd.DataFrame, geography: str) -> pd.DataFrame:
    """Get the food index of a geography next to its official CPI, month by month.

    Args:
        monthly: Monthly index next to the official CPI.
        geography: Geography to keep.

    Returns:
        One row per calendar month from the base month. The months without prices have null
        indices, so that a chart shows a gap instead of joining their neighbours.
    """
    rows = monthly[monthly["geography"] == geography]
    # The INDEC publishes food by itself; the DEIE, only food and drinks as a whole.
    category = FOOD if (rows["category_code"] == FOOD).any() else TOTAL
    rows = rows[rows["category_code"] == category].set_index("price_month").sort_index()
    if rows.empty:
        return rows.reset_index()
    months = pd.date_range(rows.index.min(), rows.index.max(), freq="MS", name="price_month")
    return rows.reindex(months).reset_index()


def cpi_by_category(monthly: pd.DataFrame, geography: str) -> pd.DataFrame:
    """Compare each category with the CPI on the last month that has both.

    Args:
        monthly: Monthly index next to the official CPI.
        geography: Geography to keep.

    Returns:
        The most detailed categories with ``shelf_pct`` and ``cpi_pct``, the changes since
        the base month, the highest CPI first. Empty if the source has no categories.
    """
    rows = monthly[
        (monthly["geography"] == geography)
        & monthly["cpi_index"].notna()
        & monthly["category_code"].str.match(DETAILED_CODES)
    ]
    latest = rows[rows["price_month"] == rows["price_month"].max()]
    return latest.assign(
        category=latest["category_code"].map(CATEGORY_NAMES),
        shelf_pct=latest["shelf_index"] - 100,
        cpi_pct=latest["cpi_index"] - 100,
    ).sort_values("cpi_pct", ascending=False)


def category_changes(daily_index: pd.DataFrame, geography: str) -> pd.DataFrame:
    """Compare the categories of a geography on the latest day.

    Args:
        daily_index: Daily index.
        geography: Geography to keep.

    Returns:
        The most detailed categories (classes, and alcoholic drinks) with the change since
        the base day in percent, highest first.
    """
    latest = daily_index[
        (daily_index["geography"] == geography)
        & (daily_index["price_date"] == daily_index["price_date"].max())
        & (daily_index["category_code"].str.match(DETAILED_CODES))
    ]
    return latest.assign(
        category=latest["category_code"].map(CATEGORY_NAMES).fillna(latest["category_code"]),
        change_pct=latest["index_value"] - 100,
    ).sort_values("change_pct", ascending=False)


def retailer_presence(tables: DashboardTables, days: int) -> pd.DataFrame:
    """List which retailers published prices on each of the latest days.

    Args:
        tables: Published tables.
        days: How many published days to look back.

    Returns:
        One row per retailer and day since its first day, with ``status`` Published or
        Missing and the number of valid ``price_rows``.
    """
    valid = tables.retailer_prices[tables.retailer_prices["price_status"] == "valid"]
    # Days nobody published are not a retailer's fault, so only days with data count.
    dates = sorted(tables.retailer_prices["price_date"].unique())[-days:]
    grid = tables.retailers.merge(pd.DataFrame({"price_date": dates}), how="cross")
    grid = grid[grid["price_date"] >= grid["first_seen_date"]]
    grid = grid.merge(
        valid[["price_date", "retailer_id", "price_rows"]],
        on=["price_date", "retailer_id"],
        how="left",
    )
    grid["status"] = grid["price_rows"].notna().map({True: "Published", False: "Missing"})
    grid["price_rows"] = grid["price_rows"].fillna(0).astype(int)
    grid["retailer"] = grid["banners"].fillna(grid["legal_name"])
    return grid[["retailer", "price_date", "status", "price_rows"]]


def rejected_rows(retailer_prices: pd.DataFrame) -> pd.DataFrame:
    """Count the rows kept out of silver by day and reason.

    Args:
        retailer_prices: Price rows by day, retailer and status.

    Returns:
        One row per day and reason, with a readable ``reason``.
    """
    rejected = retailer_prices[retailer_prices["price_status"] != "valid"]
    counts = rejected.groupby(["price_date", "price_status"], as_index=False)["price_rows"].sum()
    counts["reason"] = (
        counts["price_status"].map(REASON_NAMES).fillna(counts["price_status"]).astype(str)
    )
    return counts
