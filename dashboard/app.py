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
    PLACE_NAMES,
    DashboardTables,
    category_changes,
    cpi_by_category,
    cpi_comparison,
    load_tables,
    rejected_rows,
    retailer_presence,
)
from dashboard_header import header_html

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


def _place(geography: str) -> str:
    """Name a geography for the reader.

    Args:
        geography: Geography as the tables have it.

    Returns:
        Its full name.
    """
    return PLACE_NAMES.get(geography, geography)


def _category_selector(key: str) -> str:
    """Ask for a category, inside the tab that uses it.

    Args:
        key: Identifier of the widget.

    Returns:
        The code of the category.
    """
    return st.selectbox(
        "Category", list(CATEGORY_NAMES), format_func=CATEGORY_NAMES.__getitem__, key=key, width=360
    )


def _show_cpi(tables: DashboardTables, geography: str, theme: charts.Theme) -> None:
    """Show the monthly index next to the official CPI, and what explains the gap.

    Args:
        tables: Published tables.
        geography: Selected geography.
        theme: Colors of the current mode.
    """
    monthly = tables.monthly_vs_cpi
    comparison = cpi_comparison(monthly, geography)
    both = comparison.dropna(subset=["shelf_index", "cpi_index"])
    if both.empty:
        st.info("The monthly index, the one comparable with the CPI, has no data yet.")
        return
    st.subheader(f"Month by month in {_place(geography)}")
    st.altair_chart(charts.index_vs_cpi(comparison, theme), theme=None)
    st.caption(
        "A cut in a line means that there is no data. From mid March to June 2026 nobody "
        "archived the prices."
    )
    with st.expander("See the data"):
        table = comparison[["price_month", "shelf_index", "cpi_index"]].copy()
        table["price_month"] = table["price_month"].dt.strftime("%Y-%m")
        st.dataframe(table.round(2), hide_index=True)

    # The DEIE does not open food by category: the region of Mendoza does.
    region = "Cuyo" if geography == "Mendoza" else geography
    categories = cpi_by_category(monthly, region)
    if categories.empty:
        return
    st.subheader(
        f"Category by category in {_place(region)}, {categories['price_month'].iloc[0]:%B %Y}"
    )
    st.write(
        "**A gap does not mean that the CPI is wrong.** The basket only has packaged products. "
        "The official categories also have fresh fruit, vegetables, meat and bread, whose "
        "prices move on their own. Oils, dairy and drinks are the fairest comparison."
    )
    st.altair_chart(charts.cpi_category_bars(categories, theme), theme=None)


def _show_index(
    tables: DashboardTables, geography: str, category: str, theme: charts.Theme
) -> None:
    """Show the daily index and its categories.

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

    st.subheader(f"{CATEGORY_NAMES[category]}: {_place(geography)} against the others")
    st.altair_chart(charts.geography_lines(index, geography, theme), theme=None)
    st.caption("Gray lines are the other geographies. Hover over one to see its name and value.")
    with st.expander("See the data"):
        table = index.pivot(index="price_date", columns="geography", values="index_value")
        table.index = table.index.strftime("%Y-%m-%d")
        st.dataframe(table.round(2))

    st.subheader(f"What moved in {_place(geography)}")
    st.altair_chart(
        charts.category_bars(category_changes(tables.daily_index, geography), theme), theme=None
    )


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
  store in the base period. The index is the geometric mean per item, and then across items with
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
    theme = charts.DARK if st.context.theme.type == "dark" else charts.LIGHT
    tables = _cached_tables()

    # The header goes first on the page, but it needs the geography chosen below it.
    header = st.container()
    geography = st.selectbox("Geography", GEOGRAPHIES, format_func=_place, width=360)
    source = "DEIE" if geography == "Mendoza" else "INDEC"
    comparison = cpi_comparison(tables.monthly_vs_cpi, geography)
    header.html(header_html(comparison, _place(geography), source))
    st.caption(f"Data up to {tables.daily_index['price_date'].max():%B %d, %Y}.")

    cpi_tab, index_tab, coverage_tab, quality_tab, method_tab = st.tabs(
        ["Against the CPI", "Daily index", "Coverage", "Data quality", "Method"]
    )
    with cpi_tab:
        _show_cpi(tables, geography, theme)
    with index_tab:
        _show_index(tables, geography, _category_selector("index_category"), theme)
    with coverage_tab:
        _show_coverage(tables, _category_selector("coverage_category"))
    with quality_tab:
        _show_quality(tables, theme)
    with method_tab:
        _show_method()


main()
