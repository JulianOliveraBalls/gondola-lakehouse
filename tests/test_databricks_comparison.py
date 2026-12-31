"""Tests of the comparison between the Databricks and the dbt gold tables."""

from __future__ import annotations

import datetime
from decimal import Decimal

import pandas as pd
import pytest
from compare_with_dbt import ComparisonError, find_differences

KEYS = ("price_date", "geography")
VALUES = ("index_value", "items")


def _table(*rows: tuple[object, ...]) -> pd.DataFrame:
    """Build a small gold table.

    Args:
        rows: Day, geography, index and items of each row.

    Returns:
        The table.
    """
    return pd.DataFrame(rows, columns=[*KEYS, *VALUES])


def test_same_values_match_across_engine_types():
    databricks = _table((datetime.date(2026, 12, 29), "Cuyo", Decimal("100.5542"), 37))
    dbt = _table((pd.Timestamp("2026-12-29"), "Cuyo", 100.5542, 37))

    assert find_differences(databricks, dbt, KEYS, VALUES).empty


def test_reports_different_values():
    databricks = _table(("2026-12-29", "Cuyo", 100.5274, 145), ("2026-12-29", "GBA", 100.0, 37))
    dbt = _table(("2026-12-29", "Cuyo", 100.5542, 37), ("2026-12-29", "GBA", 100.0, 37))

    assert list(find_differences(databricks, dbt, KEYS, VALUES)["geography"]) == ["Cuyo"]


def test_reports_rows_missing_on_either_side():
    databricks = _table(("2026-12-29", "Cuyo", 100.0, 37), ("2026-12-29", "GBA", 100.0, 37))
    dbt = _table(("2026-12-29", "Cuyo", 100.0, 37), ("2026-12-29", "Mendoza", 100.0, 37))

    differences = find_differences(databricks, dbt, KEYS, VALUES)

    assert sorted(differences["geography"]) == ["GBA", "Mendoza"]


def test_ignores_days_that_only_one_side_has():
    databricks = _table(("2026-12-29", "Cuyo", 100.0, 37))
    dbt = _table(("2026-12-29", "Cuyo", 100.0, 37), ("2026-12-30", "Cuyo", 101.0, 37))

    assert find_differences(databricks, dbt, KEYS, VALUES).empty


def test_fails_without_days_in_common():
    with pytest.raises(ComparisonError, match="no day in common"):
        find_differences(
            _table(("2026-12-29", "Cuyo", 100.0, 37)),
            _table(("2026-12-30", "Cuyo", 100.0, 37)),
            KEYS,
            VALUES,
        )
