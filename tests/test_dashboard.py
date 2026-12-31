"""Tests for the Streamlit dashboard, run without a browser or network."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pytest
from dashboard_data import (
    category_changes,
    cpi_by_category,
    cpi_comparison,
    load_tables,
    retailer_presence,
)
from dashboard_header import header_html
from streamlit.testing.v1 import AppTest

APP = Path(__file__).parents[1] / "dashboard" / "app.py"
DAYS = [date(2026, 12, 15), date(2026, 12, 16)]


def _write_tables(directory: Path, *, with_cpi: bool = False) -> None:
    """Write a small export with two days, two geographies and two retailers.

    Args:
        directory: Where to write the files.
        with_cpi: Whether the monthly comparison already has rows.
    """
    index = pd.DataFrame(
        [
            {
                "geography": geography,
                "category_code": category,
                "price_date": day,
                "base_date": DAYS[0],
                "index_value": 100.0 + position,
                "products": 3,
                "series": 1200,
                "stores": 5,
                "retailers": 2,
            }
            for geography in ("Mendoza", "GBA")
            for category in ("total", "01", "01.1", "01.1.1", "02.1")
            for position, day in enumerate(DAYS)
        ]
    )
    cpi = pd.DataFrame(
        [
            (geography, category, date(2026, month, 1), shelf, official)
            for geography, category in (("Mendoza", "total"), ("Cuyo", "01"), ("Cuyo", "01.1.5"))
            # February is missing, and April has no official CPI yet.
            for month, shelf, official in ((1, 100.0, 100.0), (3, 103.0, 105.5), (4, 104.0, None))
        ],
        columns=["geography", "category_code", "price_month", "shelf_index", "cpi_index"],
    )
    prices = pd.DataFrame(
        [
            (DAYS[0], "9", "valid", 10),
            (DAYS[0], "12", "valid", 20),
            (DAYS[1], "9", "valid", 11),
            (DAYS[1], "9", "placeholder_price", 4),
        ],
        columns=["price_date", "retailer_id", "price_status", "price_rows"],
    )
    retailers = pd.DataFrame(
        {
            "retailer_id": ["9", "12"],
            "banners": ["Jumbo, Vea", "Coto"],
            "legal_name": ["Cencosud S.A.", "Coto C.I.C.S.A."],
            "first_seen_date": [DAYS[0], DAYS[0]],
        }
    )
    index.to_parquet(directory / "daily_price_index.parquet")
    (cpi if with_cpi else cpi.iloc[:0]).to_parquet(directory / "price_index_vs_cpi.parquet")
    prices.to_parquet(directory / "daily_retailer_prices.parquet")
    retailers.to_parquet(directory / "retailers.parquet")


@pytest.fixture
def export(tmp_path, monkeypatch):
    """Point the dashboard at a local export."""
    monkeypatch.setenv("GONDOLA_DASHBOARD_DATA", str(tmp_path))
    _write_tables(tmp_path)
    return tmp_path


def _run_app() -> AppTest:
    """Run the app from scratch.

    Returns:
        The rendered app.
    """
    app = AppTest.from_file(str(APP), default_timeout=30)
    # The cache outlives a test, and each test writes its own tables.
    import streamlit

    streamlit.cache_data.clear()
    return app.run()


def test_app_opens_with_the_whole_basket_of_gba(export):
    app = _run_app()

    assert not app.exception
    assert app.selectbox[0].value == "GBA"
    assert app.metric[0].value == "+1.00%"
    assert "no data yet" in app.info[0].value


def test_app_shows_the_cpi_once_it_exists(export):
    _write_tables(export, with_cpi=True)

    app = _run_app()
    app.selectbox[0].select("Mendoza").run()

    assert not app.exception
    assert not app.info


def test_header_shows_the_last_month_with_cpi(export):
    _write_tables(export, with_cpi=True)
    comparison = cpi_comparison(load_tables().monthly_vs_cpi, "Cuyo")

    html = header_html(comparison, "Cuyo", "INDEC")

    assert "January 2026 to March 2026" in html
    assert "<strong>+3.0%</strong>" in html
    assert "<strong>+5.5%</strong>" in html


def test_header_has_no_price_tags_without_cpi(export):
    _write_tables(export, with_cpi=True)
    comparison = cpi_comparison(load_tables().monthly_vs_cpi, "Cuyo").assign(cpi_index=None)

    assert "<strong>" not in header_html(comparison, "Cuyo", "INDEC")


def test_month_without_prices_is_a_gap(export):
    _write_tables(export, with_cpi=True)

    comparison = cpi_comparison(load_tables().monthly_vs_cpi, "Cuyo")

    assert set(comparison["category_code"].dropna()) == {"01"}
    assert list(comparison["shelf_index"].isna()) == [False, True, False, False]


def test_categories_use_the_last_month_with_cpi(export):
    _write_tables(export, with_cpi=True)
    monthly = load_tables().monthly_vs_cpi

    [row] = cpi_by_category(monthly, "Cuyo").to_dict("records")

    assert (row["category"], row["shelf_pct"], row["cpi_pct"]) == ("Oils and fats", 3.0, 5.5)
    assert cpi_by_category(monthly, "Mendoza").empty


def test_app_explains_a_category_without_prices(export):
    app = _run_app()

    app.selectbox[1].select("01.1.4").run()

    assert not app.exception
    assert any("no prices for this category" in info.value for info in app.info)


def test_missing_retailer_is_listed(export):
    presence = retailer_presence(load_tables(), days=14)

    missing = presence[presence["status"] == "Missing"]
    assert list(missing["retailer"]) == ["Coto"]
    assert list(missing["price_date"].dt.date) == [DAYS[1]]


def test_category_changes_skip_the_aggregates(export):
    changes = category_changes(load_tables().daily_index, "Mendoza")

    assert sorted(changes["category_code"]) == ["01.1.1", "02.1"]
    assert set(changes["change_pct"]) == {1.0}
