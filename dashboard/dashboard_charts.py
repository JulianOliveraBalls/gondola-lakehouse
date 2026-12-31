"""Altair charts of the dashboard. Each function takes a table and returns a chart."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import altair as alt
from dashboard_data import REASON_NAMES

if TYPE_CHECKING:
    import pandas as pd

DAY_FORMAT = "%b %d"
BAR_SIZE = 18
ROW_HEIGHT = 26


@dataclass(frozen=True)
class Theme:
    """Colors of one mode. The categorical order is safe for color-blind readers.

    Attributes:
        surface: Page background, used as the gap between marks.
        ink: Main text.
        muted_ink: Axis labels and legends.
        grid: Grid lines.
        context: Lines that only give context.
        series: Categorical colors, always assigned in this order.
        present: Cells where a retailer published.
        missing: Cells where a retailer is missing.
        shelf: Shelf index next to the CPI, close to its price tag in the header.
        official: Official CPI.
    """

    surface: str
    ink: str
    muted_ink: str
    grid: str
    context: str
    series: tuple[str, ...]
    present: str
    missing: str
    shelf: str
    official: str


LIGHT = Theme(
    surface="#ffffff",
    ink="#191919",
    muted_ink="#666666",
    grid="#e7e7e7",
    context="#c2c2c2",
    series=("#257de0", "#f47230", "#00b894", "#f2a600"),
    present="#cce3fd",
    missing="#dc3c3d",
    shelf="#d99a00",
    official="#0f7d58",
)
DARK = Theme(
    surface="#191919",
    ink="#efefef",
    muted_ink="#9c9c9c",
    grid="#303030",
    context="#5c5c5c",
    series=("#338ced", "#e76624", "#00a888", "#d28e05"),
    present="#0f4a96",
    missing="#dc3c3d",
    shelf="#bd8500",
    official="#2a8f69",
)


def _style(chart: alt.Chart | alt.LayerChart, theme: Theme) -> alt.Chart | alt.LayerChart:
    """Apply the shared axes, fonts and legend.

    Args:
        chart: Chart to style.
        theme: Colors of the current mode.

    Returns:
        The styled chart.
    """
    return (
        chart.configure(background="transparent", font="system-ui, 'Segoe UI', sans-serif")
        .configure_view(stroke=None)
        .configure_axis(
            gridColor=theme.grid,
            domainColor=theme.context,
            tickColor=theme.context,
            labelColor=theme.muted_ink,
            titleColor=theme.muted_ink,
            titleFontWeight="normal",
            labelFontSize=12,
            titleFontSize=12,
        )
        .configure_legend(
            labelColor=theme.muted_ink,
            titleColor=theme.muted_ink,
            orient="top",
            labelFontSize=12,
            title=None,
        )
    )


def _days_axis(count: int) -> alt.Axis:
    """Build a day axis that never repeats a date.

    Args:
        count: Number of different days.

    Returns:
        The axis, with one tick per day at most.
    """
    return alt.Axis(format=DAY_FORMAT, title=None, grid=False, tickCount=min(count, 10))


def geography_lines(index: pd.DataFrame, geography: str, theme: Theme) -> alt.LayerChart:
    """Draw the daily index of one geography over the others, in gray.

    Args:
        index: Daily index of one category, for every geography.
        geography: Geography to highlight.
        theme: Colors of the current mode.

    Returns:
        A line chart with a tooltip per day.
    """
    selected = index[index["geography"] == geography]
    x = alt.X("price_date:T", axis=_days_axis(index["price_date"].nunique()))
    y = alt.Y(
        "index_value:Q",
        title="Index, Dec 15, 2026 = 100",
        scale=alt.Scale(zero=False, nice=True),
        axis=alt.Axis(tickCount=6, format=".1f"),
    )
    tooltip = [
        alt.Tooltip("geography:N", title="Geography"),
        alt.Tooltip("price_date:T", title="Day", format="%b %d, %Y"),
        alt.Tooltip("index_value:Q", title="Index", format=".2f"),
        alt.Tooltip("series:Q", title="Prices compared", format=","),
    ]
    others = (
        alt.Chart(index[index["geography"] != geography])
        .mark_line(strokeWidth=1.5, color=theme.context)
        .encode(x=x, y=y, detail="geography:N", tooltip=tooltip)
    )
    base = alt.Chart(selected).encode(x=x, y=y, tooltip=tooltip)
    line = base.mark_line(strokeWidth=2, color=theme.series[0])
    points = base.mark_circle(size=64, color=theme.series[0], opacity=1, stroke=theme.surface)
    label = (
        alt.Chart(selected.nlargest(1, "price_date"))
        .mark_text(align="right", dy=-14, color=theme.ink, fontWeight="bold", fontSize=13)
        .encode(x=x, y=y, text=alt.value(geography))
    )
    return _style((others + line + points + label).properties(height=340), theme)


def category_bars(changes: pd.DataFrame, theme: Theme) -> alt.LayerChart:
    """Draw the change of each category since the base day.

    Args:
        changes: Output of ``category_changes``.
        theme: Colors of the current mode.

    Returns:
        A horizontal bar chart with the value next to each bar.
    """
    base = alt.Chart(changes).encode(
        y=alt.Y("category:N", sort=None, title=None, axis=alt.Axis(labelLimit=260, ticks=False)),
        x=alt.X(
            "change_pct:Q",
            title="Change since Dec 15, 2026 (%)",
            scale=alt.Scale(padding=36),
            axis=alt.Axis(tickCount=6),
        ),
        tooltip=[
            alt.Tooltip("category:N", title="Category"),
            alt.Tooltip("change_pct:Q", title="Change (%)", format="+.2f"),
            alt.Tooltip("products:Q", title="Products"),
            alt.Tooltip("series:Q", title="Prices compared", format=","),
        ],
    )
    bars = base.mark_bar(size=BAR_SIZE, color=theme.series[0], cornerRadiusEnd=4)
    text = {"baseline": "middle", "color": theme.ink, "fontSize": 12}
    positive = base.transform_filter("datum.change_pct >= 0").mark_text(align="left", dx=5, **text)
    negative = base.transform_filter("datum.change_pct < 0").mark_text(align="right", dx=-5, **text)
    value = alt.Text("change_pct:Q", format="+.2f")
    layers = bars + positive.encode(text=value) + negative.encode(text=value)
    return _style(layers.properties(height=ROW_HEIGHT * len(changes) + 50), theme)


def index_vs_cpi(monthly: pd.DataFrame, theme: Theme) -> alt.LayerChart:
    """Draw the monthly shelf index and the official CPI on the same base.

    Args:
        monthly: Output of ``cpi_comparison``. A null breaks the line.
        theme: Colors of the current mode.

    Returns:
        A chart with two lines and a legend.
    """
    names = {"shelf_index": "Shelf index", "cpi_index": "Official CPI"}
    lines = monthly.melt("price_month", list(names), "source", "value")
    lines["source"] = lines["source"].map(names)
    base = alt.Chart(lines).encode(
        x=alt.X("price_month:T", axis=alt.Axis(format="%b %Y", title=None, grid=False)),
        y=alt.Y("value:Q", title="Index, base month = 100", scale=alt.Scale(zero=False)),
        color=alt.Color(
            "source:N",
            scale=alt.Scale(domain=list(names.values()), range=[theme.shelf, theme.official]),
        ),
        tooltip=[
            alt.Tooltip("source:N", title="Source"),
            alt.Tooltip("price_month:T", title="Month", format="%b %Y"),
            alt.Tooltip("value:Q", title="Index", format=".2f"),
        ],
    )
    chart = base.mark_line(strokeWidth=2) + base.mark_circle(size=64, opacity=1)
    return _style(chart.properties(height=320), theme)


def cpi_category_bars(categories: pd.DataFrame, theme: Theme) -> alt.LayerChart:
    """Draw the change of each category on the shelf and in the official CPI.

    Args:
        categories: Output of ``cpi_by_category``.
        theme: Colors of the current mode.

    Returns:
        A horizontal chart with two bars per category, in the colors of ``index_vs_cpi``.
    """
    names = {"shelf_pct": "Shelf index", "cpi_pct": "Official CPI"}
    bars = categories.melt("category", list(names), "source", "change_pct")
    bars["source"] = bars["source"].map(names)
    order = list(names.values())
    base = alt.Chart(bars).encode(
        y=alt.Y(
            "category:N",
            sort=list(categories["category"]),
            title=None,
            axis=alt.Axis(labelLimit=260, ticks=False),
        ),
        yOffset=alt.YOffset("source:N", sort=order),
        x=alt.X("change_pct:Q", title="Change since the base month (%)"),
        tooltip=[
            alt.Tooltip("category:N", title="Category"),
            alt.Tooltip("source:N", title="Source"),
            alt.Tooltip("change_pct:Q", title="Change (%)", format="+.1f"),
        ],
    )
    marks = base.mark_bar(cornerRadiusEnd=4).encode(
        color=alt.Color(
            "source:N",
            scale=alt.Scale(domain=order, range=[theme.shelf, theme.official]),
            sort=order,
        )
    )
    values = base.mark_text(
        align="left", baseline="middle", dx=5, color=theme.ink, fontSize=12
    ).encode(text=alt.Text("change_pct:Q", format="+.1f"))
    height = 2 * ROW_HEIGHT * len(categories) + 50
    return _style((marks + values).properties(height=height), theme)


def presence_grid(presence: pd.DataFrame, theme: Theme) -> alt.LayerChart:
    """Draw which retailers published on each day.

    Args:
        presence: Output of ``retailer_presence``.
        theme: Colors of the current mode.

    Returns:
        A grid with a cross on the missing days, so color is not the only cue.
    """
    base = alt.Chart(presence).encode(
        x=alt.X(
            "yearmonthdate(price_date):O",
            title=None,
            axis=alt.Axis(format=DAY_FORMAT, labelAngle=0, ticks=False, domain=False),
        ),
        y=alt.Y(
            "retailer:N",
            title=None,
            axis=alt.Axis(labelLimit=280, ticks=False, domain=False),
        ),
        tooltip=[
            alt.Tooltip("retailer:N", title="Retailer"),
            alt.Tooltip("price_date:T", title="Day", format="%b %d, %Y"),
            alt.Tooltip("status:N", title="Status"),
            alt.Tooltip("price_rows:Q", title="Valid prices", format=","),
        ],
    )
    cells = base.mark_rect(stroke=theme.surface, strokeWidth=2, cornerRadius=3).encode(
        color=alt.Color(
            "status:N",
            scale=alt.Scale(domain=["Published", "Missing"], range=[theme.present, theme.missing]),
        )
    )
    crosses = base.transform_filter("datum.status == 'Missing'").mark_text(
        text="✕", color="#ffffff", fontSize=12
    )
    height = ROW_HEIGHT * presence["retailer"].nunique() + 40
    return _style((cells + crosses).properties(height=height), theme)


def rejected_bars(rejected: pd.DataFrame, theme: Theme) -> alt.Chart:
    """Draw the rejected rows per day, split by reason.

    Args:
        rejected: Output of ``rejected_rows``.
        theme: Colors of the current mode.

    Returns:
        A stacked column chart with a legend.
    """
    chart = (
        alt.Chart(rejected)
        .mark_bar(size=24, stroke=theme.surface, strokeWidth=2)
        .encode(
            x=alt.X(
                "yearmonthdate(price_date):O",
                title=None,
                axis=alt.Axis(format=DAY_FORMAT, labelAngle=0, ticks=False),
            ),
            y=alt.Y("price_rows:Q", title="Rejected rows", axis=alt.Axis(tickCount=5, format=",d")),
            color=alt.Color(
                "reason:N",
                # Every reason has a fixed color, also on days when only one appears.
                scale=alt.Scale(domain=list(REASON_NAMES.values()), range=list(theme.series)),
            ),
            tooltip=[
                alt.Tooltip("price_date:T", title="Day", format="%b %d, %Y"),
                alt.Tooltip("reason:N", title="Reason"),
                alt.Tooltip("price_rows:Q", title="Rows", format=","),
            ],
        )
    )
    return _style(chart.properties(height=280), theme)
