"""Tests for the export and upload of the dashboard data."""

from __future__ import annotations

import subprocess
from typing import TYPE_CHECKING

import duckdb
import pytest

from gondola.publish import __main__ as cli
from gondola.publish.export import DASHBOARD_QUERIES, ExportError, export_tables
from gondola.publish.release import PublishError, upload_files

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path


def _build_warehouse(path: Path, *, index_rows: int = 1) -> Path:
    """Create a warehouse with the tables the dashboard needs.

    Args:
        path: DuckDB file to create.
        index_rows: Rows of the daily index.

    Returns:
        The same path.
    """
    with duckdb.connect(str(path)) as connection:
        connection.execute(
            f"""
            create schema gold; create schema audit; create schema silver;
            create table gold.fct_daily_price_index as
                select 'Mendoza' as geography from range({index_rows});
            create table gold.fct_price_index (geography varchar);
            create table gold.fct_price_index_vs_cpi (geography varchar);
            create table audit.daily_retailer_prices as select '9' as retailer_id;
            create table silver.dim_retailers as
                select '9' as retailer_id, unnest(['Vea', 'Jumbo']) as banner_name,
                    'Cencosud S.A.' as legal_name, date '2026-12-15' as first_seen_date;
            """
        )
    return path


class FakeGh:
    """Records the ``gh`` commands and answers with fixed exit codes."""

    def __init__(self, exit_codes: dict[str, int]) -> None:
        """Set the exit code of each release subcommand.

        Args:
            exit_codes: Subcommand (view, create, upload) to exit code; 0 if missing.
        """
        self.exit_codes = exit_codes
        self.commands: list[list[str]] = []

    def __call__(self, command: Sequence[str]) -> subprocess.CompletedProcess[str]:
        """Record a command.

        Args:
            command: Program and arguments.

        Returns:
            A finished process with the configured exit code.
        """
        self.commands.append(list(command))
        code = self.exit_codes.get(command[2], 0)
        return subprocess.CompletedProcess(command, code, stdout="", stderr="boom")

    @property
    def subcommands(self) -> list[str]:
        """Release subcommands run so far."""
        return [command[2] for command in self.commands]


def test_export_writes_one_file_per_table(tmp_path):
    files = export_tables(_build_warehouse(tmp_path / "w.duckdb"), tmp_path / "out")

    assert [file.stem for file in files] == list(DASHBOARD_QUERIES)
    retailers = duckdb.sql(f"select * from '{(tmp_path / 'out/retailers.parquet').as_posix()}'")
    assert [row[:3] for row in retailers.fetchall()] == [("9", "Jumbo, Vea", "Cencosud S.A.")]


def test_export_accepts_empty_monthly_tables(tmp_path):
    export_tables(_build_warehouse(tmp_path / "w.duckdb"), tmp_path / "out")

    assert (tmp_path / "out/price_index.parquet").is_file()


def test_export_rejects_an_empty_daily_index(tmp_path):
    warehouse = _build_warehouse(tmp_path / "w.duckdb", index_rows=0)

    with pytest.raises(ExportError, match="daily_price_index has no rows"):
        export_tables(warehouse, tmp_path / "out")


def test_export_reports_a_missing_warehouse(tmp_path):
    with pytest.raises(ExportError, match="Run dbt build first"):
        export_tables(tmp_path / "missing.duckdb", tmp_path / "out")


def test_export_reports_a_missing_table(tmp_path):
    duckdb.connect(str(tmp_path / "empty.duckdb")).close()

    with pytest.raises(ExportError, match="Could not export"):
        export_tables(tmp_path / "empty.duckdb", tmp_path / "out")


def test_upload_replaces_the_files_of_an_existing_release(tmp_path):
    gh = FakeGh({})

    upload_files([tmp_path / "a.parquet"], run=gh)

    assert gh.subcommands == ["view", "upload"]
    assert "--clobber" in gh.commands[-1]
    assert str(tmp_path / "a.parquet") in gh.commands[-1]


def test_upload_creates_the_release_the_first_time(tmp_path):
    gh = FakeGh({"view": 1})

    upload_files([tmp_path / "a.parquet"], run=gh)

    assert gh.subcommands == ["view", "create", "upload"]


def test_upload_reports_a_failed_command(tmp_path):
    with pytest.raises(PublishError, match="gh release upload failed: boom"):
        upload_files([tmp_path / "a.parquet"], run=FakeGh({"upload": 1}))


def test_upload_reports_a_missing_gh(tmp_path):
    def missing(command: Sequence[str]) -> subprocess.CompletedProcess[str]:
        raise FileNotFoundError(command[0])

    with pytest.raises(PublishError, match="not installed"):
        upload_files([tmp_path / "a.parquet"], run=missing)


def test_cli_exports_without_uploading(tmp_path, monkeypatch):
    _build_warehouse(tmp_path / "gondola.duckdb")
    monkeypatch.setattr(cli, "upload_files", lambda files: pytest.fail("uploaded"))

    assert cli.main(["--data-dir", str(tmp_path), "--export-only"]) == cli.EXIT_OK
    assert (tmp_path / "dashboard/daily_price_index.parquet").is_file()


def test_cli_uploads_what_it_exported(tmp_path, monkeypatch):
    _build_warehouse(tmp_path / "gondola.duckdb")
    uploaded = []
    monkeypatch.setattr(cli, "upload_files", uploaded.extend)

    assert cli.main(["--data-dir", str(tmp_path)]) == cli.EXIT_OK
    assert len(uploaded) == len(DASHBOARD_QUERIES)


def test_cli_fails_without_a_warehouse(tmp_path):
    assert cli.main(["--data-dir", str(tmp_path)]) == cli.EXIT_FAILED
