"""End-to-end tests for gondola.ingest.pipeline (ADR 0001 §6).

A fake portal answers both ``package_show`` and the downloads through
httpx.MockTransport, so each test runs the real download, conversion, publication and
metadata code without network.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING

import duckdb
import httpx
import pytest

from gondola.ingest.ckan import CkanError
from gondola.ingest.convert import TABLES
from gondola.ingest.metadata import IngestionRuns
from gondola.ingest.pipeline import DataPaths, DayOutcome, ingest, new_run_id
from tests.factories import HEADERS, make_daily_zip, make_store_zip, sepa_csv, store_files

if TYPE_CHECKING:
    from pathlib import Path

MONDAY = date(2026, 12, 21)
SUNDAY = date(2026, 12, 20)
WEEKDAYS = ("lunes", "martes", "miercoles", "jueves", "viernes", "sabado", "domingo")
BASE = "https://datos.example"


def day_zip(price: str = "4500.00") -> bytes:
    """Build a one-store daily zip whose single product has ``price``.

    Args:
        price: Product price, used to tell contents apart.

    Returns:
        The daily zip as bytes.
    """
    productos = sepa_csv(HEADERS["productos"], [f"1|1|1|0779000000001|Yerba 1 kg|{price}"])
    return make_daily_zip(
        {"sepa_1_comercio-sepa-1.zip": make_store_zip(store_files(productos=productos))}
    )


@dataclass
class FakePortal:
    """In-memory CKAN portal publishing one zip per day.

    Attributes:
        files: Day to (zip content, last_modified).
        downloads: URLs downloaded so far.
        fail_downloads_with: If set, every download answers with this status code.
    """

    files: dict[date, tuple[bytes, datetime]] = field(default_factory=dict)
    downloads: list[str] = field(default_factory=list)
    fail_downloads_with: int | None = None

    def publish(self, data_date: date, content: bytes, hour: int = 16) -> None:
        """Publish (or re-publish) a day.

        Args:
            data_date: Day of the data.
            content: Zip content.
            hour: Hour of ``last_modified`` on the data day, to tell publications apart.
        """
        last_modified = datetime(data_date.year, data_date.month, data_date.day, hour, 19, 42)
        self.files[data_date] = (content, last_modified)

    def url(self, data_date: date) -> str:
        """Download URL of a day.

        Args:
            data_date: Day of the data.

        Returns:
            The URL.
        """
        return f"{BASE}/download/sepa_{WEEKDAYS[data_date.weekday()]}.zip"

    def handler(self, request: httpx.Request) -> httpx.Response:
        """Serve package_show and the zips.

        Args:
            request: Incoming request.

        Returns:
            The response.
        """
        if request.url.path.endswith("/package_show"):
            resources = [
                {
                    "url": self.url(data_date),
                    "size": len(content),
                    "last_modified": last_modified.isoformat(),
                    "description": f"Precios SEPA Minoristas, {data_date.isoformat()}",
                }
                for data_date, (content, last_modified) in self.files.items()
            ]
            return httpx.Response(200, json={"success": True, "result": {"resources": resources}})
        self.downloads.append(str(request.url))
        if self.fail_downloads_with is not None:
            return httpx.Response(self.fail_downloads_with)
        for data_date, (content, _) in self.files.items():
            if str(request.url) == self.url(data_date):
                return httpx.Response(200, content=content)
        return httpx.Response(404)

    def client(self) -> httpx.Client:
        """Build an HTTP client backed by this portal.

        Returns:
            The client.
        """
        return httpx.Client(base_url=BASE, transport=httpx.MockTransport(self.handler))


@pytest.fixture
def portal() -> FakePortal:
    """Provide an empty fake portal."""
    return FakePortal()


@pytest.fixture
def paths(tmp_path: Path) -> DataPaths:
    """Provide data paths under a temporary directory."""
    return DataPaths(tmp_path / "data")


def run(paths: DataPaths, portal: FakePortal, dates: list[date] | None = None) -> dict:
    """Run the pipeline against the fake portal.

    Args:
        paths: Data paths.
        portal: Fake portal.
        dates: Days to ingest; ``None`` for every published day.

    Returns:
        Day to DayResult.
    """
    results = ingest(paths, dates, client=portal.client(), sleep=lambda _seconds: None)
    return {result.data_date: result for result in results}


def runs_table(paths: DataPaths) -> list[sqlite3.Row]:
    """Read ingestion_runs ordered by start time.

    Args:
        paths: Data paths.

    Returns:
        All rows.
    """
    conn = sqlite3.connect(paths.metadata_db)
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute("SELECT * FROM ingestion_runs ORDER BY started_at, run_id").fetchall()
    finally:
        conn.close()


def prices(paths: DataPaths, data_date: date, version: str) -> list[str]:
    """Read the product prices of one published day and version.

    Args:
        paths: Data paths.
        data_date: Day of the data.
        version: Bronze version.

    Returns:
        Prices, as stored (strings).
    """
    path = (
        paths.bronze
        / "productos"
        / f"date={data_date}"
        / f"version={version}"
        / "productos.parquet"
    )
    query = f"SELECT productos_precio_lista FROM '{path.as_posix()}'"
    return [row[0] for row in duckdb.sql(query).fetchall()]


def test_first_run_publishes_every_table_and_records_success(paths, portal) -> None:
    portal.publish(MONDAY, day_zip())

    result = run(paths, portal)[MONDAY]

    assert result.outcome is DayOutcome.SUCCESS
    assert result.version == "20261221T161942"
    for table in TABLES:
        assert (
            paths.bronze
            / table
            / "date=2026-12-21"
            / "version=20261221T161942"
            / f"{table}.parquet"
        ).exists()
    assert prices(paths, MONDAY, result.version) == ["4500.00"]
    [row] = runs_table(paths)
    assert (row["status"], row["rows_written"], row["version"]) == ("success", 4, result.version)
    assert len(row["content_sha256"]) == 64
    # Neither the zip nor staging survive a successful day.
    assert list(paths.landing.iterdir()) == []
    assert list((paths.bronze / "_tmp").iterdir()) == []


def test_second_run_is_idempotent(paths, portal) -> None:
    portal.publish(MONDAY, day_zip())
    run(paths, portal)

    result = run(paths, portal)[MONDAY]

    assert result.outcome is DayOutcome.UP_TO_DATE
    assert result.version == "20261221T161942"
    assert len(portal.downloads) == 1  # checking needs no download
    assert len(runs_table(paths)) == 1
    assert prices(paths, MONDAY, result.version) == ["4500.00"]


def test_republished_identical_content_is_skipped_once(paths, portal) -> None:
    portal.publish(MONDAY, day_zip())
    run(paths, portal)
    portal.publish(MONDAY, day_zip(), hour=18)  # new last_modified, same bytes

    skipped = run(paths, portal)[MONDAY]
    third = run(paths, portal)[MONDAY]

    assert skipped.outcome is DayOutcome.SKIPPED
    assert skipped.version == "20261221T161942"  # points at the existing data
    assert third.outcome is DayOutcome.UP_TO_DATE  # the new last_modified was stored
    assert len(portal.downloads) == 2
    assert not (paths.bronze / "productos" / "date=2026-12-21" / "version=20261221T181942").exists()
    statuses = [row["status"] for row in runs_table(paths)]
    assert statuses == ["success", "skipped"]


def test_republished_changed_content_creates_a_new_version(paths, portal) -> None:
    portal.publish(MONDAY, day_zip("4500.00"))
    run(paths, portal)
    portal.publish(MONDAY, day_zip("4999.99"), hour=18)

    result = run(paths, portal)[MONDAY]

    assert result.outcome is DayOutcome.SUCCESS
    assert result.version == "20261221T181942"
    assert prices(paths, MONDAY, "20261221T161942") == ["4500.00"]  # old version kept
    assert prices(paths, MONDAY, "20261221T181942") == ["4999.99"]
    with IngestionRuns(paths.metadata_db) as runs:
        settled = runs.latest_settled(MONDAY)
    assert settled is not None
    assert settled.version == "20261221T181942"


def test_requested_day_not_listed_is_recorded_as_not_published(paths, portal) -> None:
    portal.publish(MONDAY, day_zip())

    results = run(paths, portal, [SUNDAY, MONDAY])

    assert results[SUNDAY].outcome is DayOutcome.NOT_PUBLISHED
    assert results[MONDAY].outcome is DayOutcome.SUCCESS
    assert [row["status"] for row in runs_table(paths)] == ["not_published", "success"]


def test_a_failed_day_leaves_no_partition_and_does_not_stop_the_run(paths, portal) -> None:
    broken = sepa_csv(HEADERS["productos"], ["1|1|1|0779|x|1.00"], footer=None)
    portal.publish(SUNDAY, make_daily_zip({"s.zip": make_store_zip(store_files(productos=broken))}))
    portal.publish(MONDAY, day_zip())

    results = run(paths, portal)

    assert results[SUNDAY].outcome is DayOutcome.FAILED
    assert "footer not found" in results[SUNDAY].error_message
    assert results[MONDAY].outcome is DayOutcome.SUCCESS
    assert not (paths.bronze / "productos" / "date=2026-12-20").exists()
    assert list((paths.bronze / "_tmp").iterdir()) == []
    sunday_row = next(row for row in runs_table(paths) if row["data_date"] == "2026-12-20")
    assert sunday_row["status"] == "failed"
    assert "footer not found" in sunday_row["error_message"]


def test_failed_day_is_retried_on_the_next_run(paths, portal) -> None:
    portal.publish(MONDAY, day_zip())
    portal.fail_downloads_with = 404
    assert run(paths, portal)[MONDAY].outcome is DayOutcome.FAILED

    portal.fail_downloads_with = None
    result = run(paths, portal)[MONDAY]

    assert result.outcome is DayOutcome.SUCCESS
    assert [row["status"] for row in runs_table(paths)] == ["failed", "success"]


def test_leftovers_of_a_crashed_run_are_cleaned_and_the_day_redone(paths, portal) -> None:
    # A previous process died mid-publication: a stale running row and a partition
    # that was never marked as valid.
    portal.publish(MONDAY, day_zip())
    long_ago = datetime(2026, 12, 21, 10, 0).astimezone()
    with IngestionRuns(paths.metadata_db, now=lambda: long_ago) as runs:
        runs.start(
            "crashed", MONDAY, size_bytes=1, last_modified=datetime(2026, 12, 21, 16, 19, 42)
        )
    leftover = paths.bronze / "comercio" / "date=2026-12-21" / "version=20261221T161942"
    leftover.mkdir(parents=True)
    (leftover / "comercio.parquet").write_bytes(b"half-written")

    result = run(paths, portal)[MONDAY]

    assert result.outcome is DayOutcome.SUCCESS
    rows = {row["run_id"]: row for row in runs_table(paths)}
    assert rows["crashed"]["status"] == "failed"
    assert rows["crashed"]["error_message"].startswith("stale")
    assert (leftover / "comercio.parquet").read_bytes() != b"half-written"


def test_day_with_an_active_run_is_left_alone(paths, portal) -> None:
    portal.publish(MONDAY, day_zip())
    with IngestionRuns(paths.metadata_db) as runs:
        runs.start("other", MONDAY, size_bytes=1, last_modified=datetime(2026, 12, 21, 16, 19, 42))

    result = run(paths, portal)[MONDAY]

    assert result.outcome is DayOutcome.BUSY
    assert portal.downloads == []


def test_same_last_modified_with_different_content_fails_without_overwriting(paths, portal) -> None:
    portal.publish(MONDAY, day_zip("4500.00"))
    run(paths, portal)
    portal.publish(MONDAY, day_zip("4500.0"))  # one byte shorter, same last_modified

    result = run(paths, portal)[MONDAY]

    assert result.outcome is DayOutcome.FAILED
    assert "already published with different content" in result.error_message
    assert prices(paths, MONDAY, "20261221T161942") == ["4500.00"]


def test_portal_unavailable_raises_and_records_nothing(paths) -> None:
    client = httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(503)))

    with pytest.raises(CkanError):
        ingest(paths, None, client=client)

    assert not paths.metadata_db.exists()


def test_run_ids_sort_by_start_time_and_are_unique() -> None:
    earlier = new_run_id(datetime(2026, 12, 21, 20, 0).astimezone())
    later = new_run_id(datetime(2026, 12, 21, 20, 0).astimezone() + timedelta(seconds=1))

    assert earlier < later
    assert new_run_id() != new_run_id()
