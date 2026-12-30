"""Tests for the daily run in the cloud, with a lake in memory and without dbt."""

from __future__ import annotations

import subprocess
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING

import duckdb
import pytest
from azure.core.exceptions import ResourceNotFoundError

from gondola.cloud import __main__ as cli
from gondola.cloud.daily import (
    METADATA_NAME,
    PRICE_WINDOW_DAYS,
    PRICES_TABLE,
    WAREHOUSE_FILE,
    WAREHOUSE_NAME,
    DailyRunError,
    dbt_runner,
    run_daily,
)
from gondola.cloud.lake import Lake, LakeError
from tests.factories import archive_members, dataset_info, make_archive, store_files

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

DAY = date(2026, 12, 21)
STORE = "sepa_1_comercio-sepa-1"


class FakeContainer:
    """In-memory replacement of ``ContainerClient``."""

    def __init__(self) -> None:
        """Start empty."""
        self.blobs: dict[str, tuple[bytes, datetime]] = {}

    def list_blobs(self, name_starts_with: str, include: str) -> list[SimpleNamespace]:
        """List blobs, plus the folder mark of a hierarchical namespace."""
        folder = SimpleNamespace(
            name=name_starts_with.rstrip("/"),
            last_modified=datetime.now(UTC),
            metadata={"hdi_isfolder": "true"},
        )
        return [folder] + [
            SimpleNamespace(name=name, last_modified=modified, metadata=None)
            for name, (_, modified) in self.blobs.items()
            if name.startswith(name_starts_with)
        ]

    def download_blob(self, name: str, max_concurrency: int) -> SimpleNamespace:
        """Return a downloader of the blob."""
        if name not in self.blobs:
            raise ResourceNotFoundError(name)
        return SimpleNamespace(readinto=lambda target: target.write(self.blobs[name][0]))

    def upload_blob(self, name: str, source, overwrite: bool, max_concurrency: int) -> None:
        """Store the content."""
        self.blobs[name] = (source.read(), datetime.now(UTC))


class FakeDbt:
    """Records the calls and writes a price per built day, like the classified prices."""

    def __init__(self, root: Path) -> None:
        """Point at the warehouse under ``root``."""
        self.root = root
        self.calls: list[str] = []
        self.fail_on: str | None = None

    def __call__(self, arguments: Sequence[str]) -> None:
        """Simulate one dbt command."""
        self.calls.append(arguments[0])
        if arguments[0] == self.fail_on:
            raise DailyRunError("dbt failed")
        if arguments[0] == "seed":
            return
        day = arguments[arguments.index("--event-time-start") + 1]
        productos = list((self.root / "bronze" / "productos").rglob("*.parquet"))
        assert [path.parts[-3] for path in productos] == [f"date={day}"]
        with duckdb.connect(str(self.root / WAREHOUSE_FILE)) as connection:
            connection.execute("create schema if not exists intermediate")
            connection.execute(f"create table if not exists {PRICES_TABLE} (price_date date)")
            connection.execute(f"insert into {PRICES_TABLE} values (?)", [day])


@pytest.fixture
def container() -> FakeContainer:
    """Provide an empty container."""
    return FakeContainer()


def land(container: FakeContainer, day: date, content: bytes | None = None) -> None:
    """Put the archive of a day in landing.

    Args:
        container: The lake.
        day: Day of the data.
        content: Raw content; a well-formed archive by default.
    """
    if content is None:
        members = archive_members(day, {STORE: store_files()})
        published = datetime(day.year, day.month, day.day, 16, 19, 42)
        members["./dataset-info.json"] = dataset_info(day, published)
        content = make_archive(members)
    name = f"landing/sepa/date={day}/revision=r1/sepa.tar.zst"
    container.blobs[name] = (content, datetime.now(UTC))


def run(container: FakeContainer, tmp_path: Path, name: str, **options: object) -> tuple:
    """Run the daily process on an empty disk.

    Args:
        container: The lake.
        tmp_path: pytest temporary directory.
        name: Name of the scratch directory, one per run.
        **options: Extra arguments of ``run_daily``.

    Returns:
        The days built and the dbt commands.
    """
    dbt = FakeDbt(tmp_path / name)
    return run_daily(Lake(container), tmp_path / name, dbt, **options), dbt.calls


def test_landed_days_are_ingested_built_and_uploaded(container, tmp_path: Path) -> None:
    container.blobs["landing/sepa/old.zip"] = (b"", datetime.now(UTC))
    days = [DAY, DAY + timedelta(1)]
    for day in days:
        land(container, day)

    built, calls = run(container, tmp_path, "first")

    assert built == days
    # Every day but the last runs only the models that work day by day.
    assert calls == ["seed", "run", "build"]
    assert {METADATA_NAME, WAREHOUSE_NAME} <= container.blobs.keys()
    bronze = [name for name in container.blobs if name.startswith("bronze/")]
    assert len(bronze) == len(days) * 3


def test_second_run_builds_only_the_new_day(container, tmp_path: Path) -> None:
    land(container, DAY)
    run(container, tmp_path, "first")
    assert run(container, tmp_path, "second") == ([], [])

    land(container, DAY + timedelta(1))

    assert run(container, tmp_path, "third") == ([DAY + timedelta(1)], ["build"])


def test_known_day_landed_again_is_checked_only_once(container, tmp_path: Path, caplog) -> None:
    land(container, DAY)
    run(container, tmp_path, "first")
    land(container, DAY)

    with caplog.at_level("INFO"):
        assert run(container, tmp_path, "second") == ([], [])
        assert "1 landed file(s) to ingest" in caplog.text
        caplog.clear()
        run(container, tmp_path, "third")
        assert "0 landed file(s) to ingest" in caplog.text


def test_max_days_leaves_the_rest_for_the_next_run(container, tmp_path: Path) -> None:
    for offset in range(3):
        land(container, DAY + timedelta(offset))

    assert run(container, tmp_path, "first", max_days=1)[0] == [DAY]
    assert run(container, tmp_path, "second")[0] == [DAY + timedelta(1), DAY + timedelta(2)]


def test_failed_file_does_not_stop_the_other_days(container, tmp_path: Path) -> None:
    land(container, DAY, b"broken")
    land(container, DAY + timedelta(1))

    with pytest.raises(DailyRunError, match="1 landed file"):
        run(container, tmp_path, "first")

    assert WAREHOUSE_NAME in container.blobs
    assert any(f"date={DAY + timedelta(1)}" in name for name in container.blobs)


def test_warehouse_is_not_uploaded_when_dbt_fails(container, tmp_path: Path) -> None:
    land(container, DAY)
    dbt = FakeDbt(tmp_path / "first")
    dbt.fail_on = "build"

    with pytest.raises(DailyRunError):
        run_daily(Lake(container), tmp_path / "first", dbt)

    assert WAREHOUSE_NAME not in container.blobs
    assert run(container, tmp_path, "second")[0] == [DAY]


def test_dashboard_is_published_after_the_upload_and_without_new_days(
    container, tmp_path: Path
) -> None:
    land(container, DAY)
    published = []

    def publish(warehouse: Path) -> None:
        published.append((warehouse.is_file(), WAREHOUSE_NAME in container.blobs))

    run(container, tmp_path, "first", publish=publish)
    run(container, tmp_path, "second", publish=publish)

    assert published == [(True, True), (True, True)]


def test_old_prices_leave_the_warehouse(container, tmp_path: Path) -> None:
    for offset in range(PRICE_WINDOW_DAYS + 2):
        land(container, DAY + timedelta(offset))

    run(container, tmp_path, "first")

    with duckdb.connect(str(tmp_path / "first" / WAREHOUSE_FILE)) as connection:
        days = connection.execute(f"select min(price_date), count(*) from {PRICES_TABLE}")
        assert days.fetchone() == (DAY + timedelta(2), PRICE_WINDOW_DAYS)


def test_lake_errors_are_translated(container, tmp_path: Path, monkeypatch) -> None:
    lake = Lake(container)
    source = tmp_path / "source"
    source.write_bytes(b"x")

    with pytest.raises(LakeError, match="could not download"):
        lake.download("missing", tmp_path / "file")
    assert not (tmp_path / "file.part").exists()

    def fail(*_args: object, **_kwargs: object) -> None:
        raise ResourceNotFoundError("gone")

    monkeypatch.setattr(container, "upload_blob", fail)
    monkeypatch.setattr(container, "list_blobs", fail)
    with pytest.raises(LakeError, match="could not upload"):
        lake.upload(source, "name")
    with pytest.raises(LakeError, match="could not list"):
        lake.list_files("bronze/")


def test_cli_publishes_the_exported_tables(tmp_path: Path, monkeypatch) -> None:
    uploaded = []
    monkeypatch.setenv("GONDOLA_DATA_DIR", "restored by monkeypatch")
    monkeypatch.setattr(cli, "export_tables", lambda warehouse, folder: [warehouse, folder])
    monkeypatch.setattr(cli, "upload_files", uploaded.extend)
    monkeypatch.setattr(
        cli, "run_daily", lambda _lake, root, _dbt, publish, **_: publish(root / "w") or []
    )
    args = ["--account-url", "https://lake.example", "--data-dir", str(tmp_path), "--publish"]

    assert cli.main(args) == cli.EXIT_OK
    assert uploaded == [tmp_path / "w", tmp_path / "dashboard"]


def test_dbt_runner_raises_when_dbt_fails(tmp_path: Path, monkeypatch) -> None:
    codes = iter([0, 1])
    monkeypatch.setattr(
        subprocess, "run", lambda *_args, **_kwargs: SimpleNamespace(returncode=next(codes))
    )
    runner = dbt_runner(tmp_path)

    runner(["build"])
    with pytest.raises(DailyRunError, match="dbt build failed"):
        runner(["build"])


@pytest.mark.parametrize(("error", "code"), [(None, cli.EXIT_OK), ("x", cli.EXIT_FAILED)])
def test_cli_exit_code(tmp_path: Path, monkeypatch, error: str | None, code: int) -> None:
    def fake_run(*_args: object, **_kwargs: object) -> list[date]:
        if error:
            raise DailyRunError(error)
        return [DAY]

    monkeypatch.setenv("GONDOLA_DATA_DIR", "restored by monkeypatch")
    monkeypatch.setattr(cli, "run_daily", fake_run)
    args = ["--account-url", "https://lake.example", "--data-dir", str(tmp_path)]

    assert cli.main(args) == code
