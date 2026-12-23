"""Public dashboard of the shelf price index.

Run it from the repository root::

    uv run streamlit run dashboard/app.py

It reads the files that ``python -m gondola.publish`` uploads to the GitHub release. Set
``GONDOLA_DASHBOARD_DATA=data/dashboard`` to read a local export instead.
"""

from __future__ import annotations

import dashboard_charts as charts
import streamlit as st
from dashboard_data import (
    CATEGORY_NAMES,
    GEOGRAPHIES,
    TOTAL,
    DashboardTables,
    category_changes,
    load_tables,
    rejected_rows,
    retailer_presence,
)

CACHE_SECONDS = 3600
PRESENCE_DAYS = 14
REPOSITORY_URL = "https://github.com/JulianOliveraBalls/gondola-lakehouse"


@st.cache_data(ttl=CACHE_SECONDS, show_spinner="Loading the latest prices…")
def _cached_tables() -> DashboardTables:
    """Load the published tables at most once per hour.

    Returns:
        The published tables.
    """
    return load_tables()


def _show_index(
    tables: DashboardTables, geography: str, category: str, theme: charts.Theme
) -> None:
    """Show the daily index, its categories and the comparison with the CPI.

    Args:
        tables: Published tables.
        geography: Selected geography.
        category: Selected category code.
        theme: Colors of the current mode.
    """
    index = tables.daily_index[tables.daily_index["category_code"] == category]
    selected = index[index["geography"] == geography].sort_values("price_date")
    if selected.empty:
        st.info("There are no prices for this category in this geography yet.")
        return
    latest = selected.iloc[-1]

    change, prices, retailers = st.columns(3)
    change.metric(
        f"Change since {latest['base_date']:%b %d, %Y}", f"{latest['index_value'] - 100:+.2f}%"
    )
    prices.metric("Prices compared", f"{latest['series']:,}", help="One product in one store")
    retailers.metric("Retailers · stores", f"{latest['retailers']} · {latest['stores']:,}")

    st.subheader(f"{CATEGORY_NAMES[category]}: {geography} against the other geographies")
    st.altair_chart(charts.geography_lines(index, geography, theme), theme=None)
    st.caption("Gray lines are the other geographies. Hover over one to see its name and value.")
    with st.expander("See the data"):
        table = index.pivot(index="price_date", columns="geography", values="index_value")
        table.index = table.index.strftime("%Y-%m-%d")
        st.dataframe(table.round(2))

    st.subheader(f"What moved in {geography}")
    st.altair_chart(
        charts.category_bars(category_changes(tables.daily_index, geography), theme), theme=None
    )

    st.subheader("Against the official CPI")
    monthly = tables.monthly_vs_cpi
    comparison = monthly[
        (monthly["geography"] == geography) & (monthly["category_code"] == category)
    ]
    if not comparison.empty:
        st.altair_chart(charts.index_vs_cpi(comparison, theme), theme=None)
        with st.expander("See the data"):
            st.dataframe(comparison, hide_index=True)
    elif monthly.empty:
        st.info(
            "The monthly index starts in January 2027, the first complete month of prices. "
            "The first change comparable with the CPI is February's. The daily index above is "
            "not comparable: the CPI averages a whole month."
        )
    else:
        st.info("The official source does not publish this category for this geography.")


def _show_coverage(tables: DashboardTables, category: str) -> None:
    """Show how many prices support the index of each geography.

    Args:
        tables: Published tables.
        category: Selected category code.
    """
    index = tables.daily_index
    latest = index[
        (index["price_date"] == index["price_date"].max()) & (index["category_code"] == category)
    ]
    st.subheader(f"What supports the index: {CATEGORY_NAMES[category]}")
    st.write(
        "An index that rests on a few retailers is fragile: one of them can move it. In "
        "Mendoza, two companies (Cencosud and Carrefour) publish most of the prices."
    )
    columns = {
        "geography": "Geography",
        "series": "Prices compared",
        "products": "Products",
        "stores": "Stores",
        "retailers": "Retailers",
    }
    table = latest[list(columns)].rename(columns=columns)
    st.dataframe(
        table.sort_values("Prices compared", ascending=False),
        hide_index=True,
        column_config={
            name: st.column_config.NumberColumn(format="localized")
            for name in ("Prices compared", "Stores")
        },
    )
    st.caption("Mendoza is also part of Cuyo, so the rows do not add up.")


def _show_quality(tables: DashboardTables, theme: charts.Theme) -> None:
    """Show the retailers that did not publish and the rejected prices.

    Args:
        tables: Published tables.
        theme: Colors of the current mode.
    """
    presence = retailer_presence(tables, PRESENCE_DAYS)
    last_day = presence["price_date"].max()
    missing = presence[(presence["price_date"] == last_day) & (presence["status"] == "Missing")]
    st.subheader("Retailers that published each day")
    if missing.empty:
        st.write(f"Every known retailer published on {last_day:%b %d}.")
    else:
        st.write(f"Missing on {last_day:%b %d}: **{'; '.join(sorted(missing['retailer']))}**.")
    st.altair_chart(charts.presence_grid(presence, theme), theme=None)

    st.subheader("Prices rejected before the index")
    rejected = rejected_rows(tables.retailer_prices)
    st.write(
        "Rejected rows stay in the lakehouse with their reason. A placeholder price is one "
        "amount repeated in many products that the retailer sells at other prices."
    )
    if rejected.empty:
        st.info("No prices were rejected.")
        return
    recent = rejected[rejected["price_date"].isin(presence["price_date"].unique())]
    st.altair_chart(charts.rejected_bars(recent, theme), theme=None)
    with st.expander("See the data"):
        table = recent[["price_date", "reason", "price_rows"]].copy()
        table["price_date"] = table["price_date"].dt.strftime("%Y-%m-%d")
        st.dataframe(table, hide_index=True)


def _show_method() -> None:
    """Explain how the index is built and its limits."""
    st.subheader("How it works")
    st.markdown(
        f"""
- **Source:** SEPA (Precios Claros). Large retailers must publish every price of every store,
  every day: about 14 million rows a day.
- **Basket:** 145 packaged foods and drinks in 37 items.
- **Unit price:** price per gram, milliliter or unit, so a smaller package at the same price
  counts as an increase.
- **Formula:** Jevons. Each price is divided by the price of the same product in the same
  store on the base day. The index is the geometric mean per item, and then across items with
  the same weight.

**Limits**

- It has no fresh food (meat, fruit, vegetables, bread), which weighs a lot in the CPI.
- It does not use the CPI weights, so a gap with the CPI mixes prices and method.
- It only covers the retailers that must publish in SEPA.

The code, the data model and the decisions are in the [repository]({REPOSITORY_URL}).
"""
    )


def main() -> None:
    """Draw the page."""
    st.set_page_config(page_title="Gondola · Shelf price index", page_icon="🛒", layout="wide")
    st.title("Is shelf inflation the same as the official CPI?")
    st.write(
        "A daily price index of packaged food and drinks in Argentine supermarkets, built from "
        "the prices they publish every day."
    )
    theme = charts.DARK if st.context.theme.type == "dark" else charts.LIGHT
    tables = _cached_tables()

    geography_column, category_column, _ = st.columns([1, 1, 1])
    geography = geography_column.selectbox("Geography", GEOGRAPHIES)
    category = category_column.selectbox(
        "Category", list(CATEGORY_NAMES), format_func=CATEGORY_NAMES.__getitem__
    )
    st.caption(f"Data up to {tables.daily_index['price_date'].max():%B %d, %Y}.")

    index_tab, coverage_tab, quality_tab, method_tab = st.tabs(
        ["Price index", "Coverage", "Data quality", "Method"]
    )
    with index_tab:
        _show_index(tables, geography, category or TOTAL, theme)
    with coverage_tab:
        _show_coverage(tables, category or TOTAL)
    with quality_tab:
        _show_quality(tables, theme)
    with method_tab:
        _show_method()


main()
