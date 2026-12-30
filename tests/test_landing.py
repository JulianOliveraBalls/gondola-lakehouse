"""Tests for the ingestion of archives already in the landing area."""

from __future__ import annotations

from datetime import date, datetime
from typing import TYPE_CHECKING

import duckdb
import pytest

from gondola.ingest.__main__ import EXIT_DAY_FAILED, EXIT_OK, EXIT_SOURCE_UNAVAILABLE, main
from gondola.ingest.convert import (
    ConversionError,
    ConversionResult,
    convert_daily_archive,
    convert_daily_zip,
)
from gondola.ingest.landing import LandedFile, LandingError, list_landed_files, read_resource
from gondola.ingest.metadata import IngestionRuns
from gondola.ingest.pipeline import DataPaths, DayOutcome, ingest, ingest_landed
from tests.factories import (
    HEADERS,
    ROWS,
    archive_members,
    dataset_info,
    make_archive,
    make_daily_zip,
    make_store_zip,
    sepa_csv,
    store_files,
)
from tests.fake_portal import FakePortal

if TYPE_CHECKING:
    from pathlib import Path

MONDAY = date(2026, 12, 21)
PUBLISHED = datetime(2026, 12, 21, 16, 19, 42)
STORE = "sepa_1_comercio-sepa-1"


def land(
    root: Path,
    revision: str = "r1",
    last_modified: datetime = PUBLISHED,
    size: int = 1000,
    **files: bytes | None,
) -> LandedFile:
    """Write a one-store archive for Monday into a landing directory.

    Args:
        root: Landing directory.
        revision: Revision folder.
        last_modified: Publication time in the metadata.
        size: Size of the original zip in the metadata.
        **files: Replacement CSVs keyed by table name, as in ``store_files``.

    Returns:
        The landed file.
    """
    members = archive_members(MONDAY, {STORE: store_files(**files)})
    members["./dataset-info.json"] = dataset_info(MONDAY, last_modified, size)
    path = root / f"date={MONDAY}" / f"revision={revision}" / "sepa.tar.zst"
    path.parent.mkdir(parents=True)
    path.write_bytes(make_archive(members))
    return LandedFile(MONDAY, path)


def convert(tmp_path: Path, content: bytes) -> ConversionResult:
    """Convert an archive with the given content.

    Args:
        tmp_path: pytest temporary directory.
        content: Raw file content.

    Returns:
        The conversion result.
    """
    path = tmp_path / "sepa.tar.zst"
    path.write_bytes(content)
    return convert_daily_archive(path, tmp_path / "out", tmp_path / "work")


def read(result: ConversionResult, table: str) -> list[tuple]:
    """Read a converted table back.

    Args:
        result: Conversion result.
        table: Table name.

    Returns:
        All rows, ordered.
    """
    path = result.parquet_files[table].as_posix()
    return duckdb.sql(f"SELECT * FROM read_parquet('{path}') ORDER BY ALL").fetchall()


def test_archive_converts_to_the_same_rows_as_the_zip(tmp_path: Path) -> None:
    zip_path = tmp_path / "sepa.zip"
    zip_path.write_bytes(make_daily_zip({f"{STORE}.zip": make_store_zip()}))
    from_zip = convert_daily_zip(zip_path, tmp_path / "zip", tmp_path / "zip_work")
    from_archive = convert(tmp_path, make_archive(archive_members(MONDAY, {STORE: store_files()})))

    assert from_archive.tables == from_zip.tables
    for table in ROWS:
        assert read(from_archive, table) == read(from_zip, table)


def test_store_folder_without_files_counts_as_empty(tmp_path: Path) -> None:
    members = archive_members(MONDAY, {STORE: store_files(), "empty": {}})

    result = convert(tmp_path, make_archive(members))

    assert (result.store_files, result.empty_store_files) == (2, 1)


def test_macos_metadata_files_are_ignored(tmp_path: Path) -> None:
    members = archive_members(MONDAY, {STORE: store_files()})
    day = f"./{MONDAY.isoformat()}"
    extra = {"./._.": b"x", f"{day}/._{STORE}": b"x", f"{day}/{STORE}/._productos.csv": b"x"}

    result = convert(tmp_path, make_archive(members | extra))

    assert (result.store_files, result.empty_store_files) == (1, 0)


def test_empty_store_zip_left_in_the_archive_counts_as_empty(tmp_path: Path) -> None:
    members = archive_members(MONDAY, {STORE: store_files(), "empty": {}})
    members[f"./{MONDAY.isoformat()}/empty.zip"] = b""

    result = convert(tmp_path, make_archive(members))

    assert (result.store_files, result.empty_store_files) == (2, 1)


@pytest.mark.parametrize(
    ("members", "message"),
    [
        (archive_members(MONDAY, {STORE: store_files(productos=None)}), "missing productos.csv"),
        (archive_members(MONDAY, {STORE: {"notes.txt": b"x"}}), "unexpected member"),
        (archive_members(MONDAY, {"a b": store_files()}), "invalid store name"),
        ({f"./{MONDAY.isoformat()}/full.zip": b"x"}, "unexpected member"),
        ({"./dataset-info.json": b"{}"}, "contains no stores"),
    ],
    ids=["missing-table", "unexpected-file", "store-name", "store-zip", "no-stores"],
)
def test_archive_with_an_unexpected_shape_fails(
    tmp_path: Path, members: dict[str, bytes | None], message: str
) -> None:
    with pytest.raises(ConversionError, match=message):
        convert(tmp_path, make_archive(members))


def test_file_that_is_not_an_archive_fails(tmp_path: Path) -> None:
    with pytest.raises(ConversionError, match=r"not a readable tar\.zst"):
        convert(tmp_path, b"not an archive")


def test_landed_day_reaches_bronze_and_the_file_is_kept(tmp_path: Path) -> None:
    paths = DataPaths(tmp_path / "data")
    landed = land(tmp_path / "landing")

    [result] = ingest_landed(paths, [landed])

    assert (result.outcome, result.version) == (DayOutcome.SUCCESS, "20261221T161942")
    partition = paths.bronze / "productos" / f"date={MONDAY}" / "version=20261221T161942"
    assert (partition / "productos.parquet").is_file()
    assert landed.path.is_file()


def test_day_ingested_from_the_portal_is_skipped(tmp_path: Path) -> None:
    paths = DataPaths(tmp_path / "data")
    portal = FakePortal()
    content = make_daily_zip({f"{STORE}.zip": make_store_zip()})
    portal.publish(MONDAY, content)
    ingest(paths, client=portal.client())

    [result] = ingest_landed(paths, [land(tmp_path / "landing", size=len(content))])

    assert (result.outcome, result.version) == (DayOutcome.SKIPPED, "20261221T161942")
    with IngestionRuns(paths.metadata_db) as runs:
        assert runs.current_versions() == {MONDAY: "20261221T161942"}


def test_last_published_revision_is_the_current_one(tmp_path: Path) -> None:
    paths = DataPaths(tmp_path / "data")
    productos = sepa_csv(HEADERS["productos"], ROWS["productos"][:1])
    newer = land(tmp_path / "landing", "a", datetime(2026, 12, 21, 20, 0), 900, productos=productos)
    older = land(tmp_path / "landing", "b")

    results = ingest_landed(paths, [newer, older])

    assert [result.version for result in results] == ["20261221T161942", "20261221T200000"]
    with IngestionRuns(paths.metadata_db) as runs:
        assert runs.latest_settled(MONDAY).version == "20261221T200000"


def test_unreadable_file_fails_without_stopping_the_run(tmp_path: Path) -> None:
    broken = tmp_path / "broken.tar.zst"
    broken.write_bytes(b"not an archive")
    files = [LandedFile(MONDAY, broken), land(tmp_path / "landing")]

    results = ingest_landed(DataPaths(tmp_path / "data"), files)

    assert [result.outcome for result in results] == [DayOutcome.FAILED, DayOutcome.SUCCESS]


@pytest.mark.parametrize(
    ("members", "message"),
    [
        ({"./x": None}, r"no dataset-info\.json"),
        ({"./dataset-info.json": b"{"}, "unreadable metadata"),
        (
            {"./dataset-info.json": dataset_info(date(2026, 12, 22), PUBLISHED)},
            "does not list 2026-12-21",
        ),
    ],
    ids=["missing", "invalid-json", "other-day"],
)
def test_archive_that_does_not_describe_its_day_is_rejected(
    tmp_path: Path, members: dict[str, bytes | None], message: str
) -> None:
    path = tmp_path / "sepa.tar.zst"
    path.write_bytes(make_archive(members))

    with pytest.raises(LandingError, match=message):
        read_resource(LandedFile(MONDAY, path))


def test_cli_ingests_a_landing_directory(tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    landed = land(landing)
    args = ["--landing-dir", str(landing), "--data-dir", str(tmp_path / "data")]

    assert list_landed_files(landing) == [landed]
    assert main(args) == EXIT_OK

    landed.path.write_bytes(b"broken")
    assert main(args) == EXIT_DAY_FAILED


def test_cli_rejects_an_invalid_date_folder(tmp_path: Path) -> None:
    path = tmp_path / "landing" / "date=2026-13-45" / "revision=r1" / "sepa.tar.zst"
    path.parent.mkdir(parents=True)
    path.touch()

    args = ["--landing-dir", str(tmp_path / "landing"), "--data-dir", str(tmp_path / "data")]
    assert main(args) == EXIT_SOURCE_UNAVAILABLE
