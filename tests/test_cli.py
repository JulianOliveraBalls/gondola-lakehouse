"""Tests for the ``python -m gondola.ingest`` entry point."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from gondola.ingest import __main__ as cli
from gondola.ingest.ckan import CkanError
from gondola.ingest.pipeline import DataPaths, DayOutcome, DayResult


class FakeIngest:
    """Stand-in for ``pipeline.ingest`` that records its arguments."""

    def __init__(
        self, results: list[DayResult] | None = None, error: Exception | None = None
    ) -> None:
        """Configure what the fake returns or raises.

        Args:
            results: Results to return.
            error: Exception to raise instead.
        """
        self.results = results or []
        self.error = error
        self.calls: list[tuple[DataPaths, list[date] | None]] = []

    def __call__(self, paths: DataPaths, dates: list[date] | None) -> list[DayResult]:
        """Record the call and return or raise.

        Args:
            paths: Data paths received.
            dates: Days received.

        Returns:
            The configured results.

        Raises:
            Exception: The configured error, if any.
        """
        self.calls.append((paths, dates))
        if self.error is not None:
            raise self.error
        return self.results


def test_all_available_passes_no_dates_and_default_data_dir(monkeypatch, capsys) -> None:
    fake = FakeIngest(
        [DayResult(date(2026, 12, 21), DayOutcome.SUCCESS, version="20261221T161942")]
    )
    monkeypatch.setattr(cli, "ingest", fake)

    exit_code = cli.main(["--all-available"])

    assert exit_code == cli.EXIT_OK
    assert fake.calls == [(DataPaths(Path("data")), None)]
    assert capsys.readouterr().out == "2026-12-21  success        version=20261221T161942\n"


def test_repeated_dates_and_data_dir_are_parsed(monkeypatch, tmp_path: Path) -> None:
    fake = FakeIngest()
    monkeypatch.setattr(cli, "ingest", fake)

    cli.main(["--date", "2026-12-20", "--date", "2026-12-21", "--data-dir", str(tmp_path)])

    assert fake.calls == [(DataPaths(tmp_path), [date(2026, 12, 20), date(2026, 12, 21)])]


def test_a_failed_day_makes_the_exit_code_non_zero(monkeypatch, capsys) -> None:
    fake = FakeIngest(
        [
            DayResult(date(2026, 12, 20), DayOutcome.FAILED, error_message="boom"),
            DayResult(date(2026, 12, 21), DayOutcome.NOT_PUBLISHED),
        ]
    )
    monkeypatch.setattr(cli, "ingest", fake)

    exit_code = cli.main(["--all-available"])

    assert exit_code == cli.EXIT_DAY_FAILED
    assert capsys.readouterr().out.splitlines() == [
        "2026-12-20  failed         boom",
        "2026-12-21  not_published",
    ]


def test_portal_unavailable_exits_with_its_own_code(monkeypatch) -> None:
    monkeypatch.setattr(cli, "ingest", FakeIngest(error=CkanError("down")))

    assert cli.main(["--all-available"]) == cli.EXIT_SOURCE_UNAVAILABLE


@pytest.mark.parametrize(
    "argv",
    [[], ["--all-available", "--date", "2026-12-21"], ["--date", "21/12/2026"]],
    ids=["no-target", "both-targets", "bad-date"],
)
def test_invalid_arguments_are_rejected(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        cli.main(argv)

    assert exc_info.value.code == 2
