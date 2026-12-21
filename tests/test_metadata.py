"""Tests for gondola.ingest.metadata (ADR 0001 §3 and §5)."""

from __future__ import annotations

import sqlite3
from datetime import UTC, date, datetime, timedelta, timezone
from typing import TYPE_CHECKING

import pytest

from gondola.ingest.metadata import IngestionRuns, RowCounts, RunStatus

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

DAY = date(2026, 12, 21)
PORTAL_TIME = datetime(2026, 12, 21, 16, 19, 42)
COUNTS = RowCounts(
    rows_read=100, rows_written=95, rows_discarded=3, rows_merged=2, empty_store_files=1
)


class Clock:
    """Controllable clock for the metadata store."""

    def __init__(self) -> None:
        """Start at a fixed instant."""
        self.current = datetime(2026, 12, 21, 20, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        """Return the current instant."""
        return self.current

    def advance(self, **kwargs: float) -> None:
        """Move the clock forward.

        Args:
            **kwargs: ``timedelta`` arguments.
        """
        self.current += timedelta(**kwargs)


@pytest.fixture
def clock() -> Clock:
    """Provide a controllable clock."""
    return Clock()


@pytest.fixture
def runs(tmp_path: Path, clock: Clock) -> Iterator[IngestionRuns]:
    """Provide an IngestionRuns store on a temporary database."""
    with IngestionRuns(tmp_path / "metadata" / "ingestion.db", now=clock) as store:
        yield store


def rows(tmp_path: Path) -> list[sqlite3.Row]:
    """Read every row of ingestion_runs with a separate connection.

    Args:
        tmp_path: pytest temporary directory.

    Returns:
        All rows, ordered by start time.
    """
    conn = sqlite3.connect(tmp_path / "metadata" / "ingestion.db")
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute("SELECT * FROM ingestion_runs ORDER BY started_at").fetchall()
    finally:
        conn.close()


def start(runs: IngestionRuns, run_id: str, last_modified: datetime = PORTAL_TIME) -> None:
    """Start a day with default portal metadata.

    Args:
        runs: Store under test.
        run_id: Run identifier.
        last_modified: Portal ``last_modified``.
    """
    runs.start(run_id, DAY, size_bytes=322145052, last_modified=last_modified)


def test_running_row_is_visible_before_the_day_finishes(runs: IngestionRuns, tmp_path) -> None:
    start(runs, "run-1")

    [row] = rows(tmp_path)
    assert (row["status"], row["finished_at"], row["source_size_bytes"]) == (
        "running",
        None,
        322145052,
    )


def test_success_records_version_hash_and_counts(runs: IngestionRuns, tmp_path, clock) -> None:
    start(runs, "run-1")
    clock.advance(minutes=7)

    runs.finish_success(
        "run-1", DAY, version="20261221T161942", content_sha256="abc", counts=COUNTS
    )

    [row] = rows(tmp_path)
    assert row["status"] == "success"
    assert row["finished_at"] == "2026-12-21T20:07:00+00:00"
    assert (row["version"], row["content_sha256"], row["rows_merged"]) == (
        "20261221T161942",
        "abc",
        2,
    )
    settled = runs.latest_settled(DAY)
    assert settled is not None
    assert (settled.status, settled.version, settled.source_last_modified) == (
        RunStatus.SUCCESS,
        "20261221T161942",
        PORTAL_TIME,
    )


def test_skipped_keeps_new_last_modified_and_existing_version(runs: IngestionRuns, clock) -> None:
    # ADR 0001 design review, point 2: otherwise the zip is downloaded again every day.
    start(runs, "run-1")
    runs.finish_success(
        "run-1", DAY, version="20261221T161942", content_sha256="abc", counts=COUNTS
    )
    clock.advance(days=1)
    republished = PORTAL_TIME + timedelta(hours=3)
    start(runs, "run-2", last_modified=republished)

    runs.finish_skipped("run-2", DAY, version="20261221T161942", content_sha256="abc")

    settled = runs.latest_settled(DAY)
    assert settled is not None
    assert (settled.run_id, settled.status) == ("run-2", RunStatus.SKIPPED)
    assert settled.source_last_modified == republished
    assert settled.version == "20261221T161942"


def test_failed_running_and_not_published_rows_do_not_count(runs: IngestionRuns, clock) -> None:
    runs.record_not_published("run-1", DAY)
    clock.advance(days=1)
    start(runs, "run-2")
    runs.finish_failed("run-2", DAY, error_message="boom")
    clock.advance(days=1)
    start(runs, "run-3")

    assert runs.latest_settled(DAY) is None


def test_latest_settled_ignores_a_later_failure(runs: IngestionRuns, clock) -> None:
    start(runs, "run-1")
    runs.finish_success("run-1", DAY, version="v1", content_sha256="abc", counts=COUNTS)
    clock.advance(days=1)
    start(runs, "run-2")
    runs.finish_failed("run-2", DAY, error_message="disk full")

    settled = runs.latest_settled(DAY)
    assert settled is not None
    assert settled.run_id == "run-1"


def test_failed_row_keeps_the_error(runs: IngestionRuns, tmp_path) -> None:
    start(runs, "run-1")

    runs.finish_failed("run-1", DAY, error_message="sepa-9/productos.csv: footer not found")

    [row] = rows(tmp_path)
    assert (row["status"], row["error_message"]) == (
        "failed",
        "sepa-9/productos.csv: footer not found",
    )


def test_not_published_is_recorded_as_finished(runs: IngestionRuns, tmp_path) -> None:
    runs.record_not_published("run-1", DAY)

    [row] = rows(tmp_path)
    assert row["status"] == "not_published"
    assert row["finished_at"] == row["started_at"]


def test_closing_a_row_that_is_not_running_fails(runs: IngestionRuns) -> None:
    start(runs, "run-1")
    runs.finish_failed("run-1", DAY, error_message="boom")

    with pytest.raises(LookupError, match="no running row for run run-1"):
        runs.finish_success("run-1", DAY, version="v1", content_sha256="abc", counts=COUNTS)


def test_has_success_guards_published_versions(runs: IngestionRuns) -> None:
    start(runs, "run-1")
    runs.finish_success("run-1", DAY, version="v1", content_sha256="abc", counts=COUNTS)

    assert runs.has_success(DAY, "v1")
    assert not runs.has_success(DAY, "v2")
    assert not runs.has_success(date(2026, 12, 20), "v1")


def test_stale_running_rows_expire_after_45_minutes(runs: IngestionRuns, tmp_path, clock) -> None:
    start(runs, "run-1")
    clock.advance(minutes=44)

    assert runs.has_active_run(DAY)
    assert runs.expire_stale_runs() == 0

    clock.advance(minutes=1)

    assert not runs.has_active_run(DAY)
    assert runs.expire_stale_runs() == 1
    [row] = rows(tmp_path)
    assert (row["status"], row["error_message"]) == (
        "failed",
        "stale: still running after 45 minutes",
    )


def test_invalid_status_is_rejected_by_the_schema(runs: IngestionRuns, tmp_path) -> None:
    conn = sqlite3.connect(tmp_path / "metadata" / "ingestion.db")
    try:
        with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint failed"):
            conn.execute(
                "INSERT INTO ingestion_runs (run_id, data_date, status, started_at) "
                "VALUES ('r', '2026-12-21', 'done', '2026-12-21T00:00:00')"
            )
    finally:
        conn.close()


def test_schema_creation_is_idempotent(tmp_path: Path, clock: Clock) -> None:
    db = tmp_path / "metadata" / "ingestion.db"
    with IngestionRuns(db, now=clock) as first:
        first.record_not_published("run-1", DAY)

    with IngestionRuns(db, now=clock) as second:
        assert second.latest_settled(DAY) is None

    assert len(rows(tmp_path)) == 1


def test_default_clock_is_utc(tmp_path: Path) -> None:
    with IngestionRuns(tmp_path / "metadata" / "ingestion.db") as runs:
        runs.record_not_published("run-1", DAY)

    [row] = rows(tmp_path)
    assert row["started_at"].endswith("+00:00")


def test_timestamps_are_stored_in_utc_whatever_the_clock_offset(tmp_path: Path) -> None:
    # Text comparison of ISO timestamps is only correct with a single offset.
    local = timezone(timedelta(hours=-3))
    current = [datetime(2026, 12, 21, 17, 0, tzinfo=local)]
    with IngestionRuns(tmp_path / "metadata" / "ingestion.db", now=lambda: current[0]) as runs:
        start(runs, "run-1")
        current[0] += timedelta(minutes=46)

        assert runs.expire_stale_runs() == 1

    [row] = rows(tmp_path)
    assert row["started_at"] == "2026-12-21T20:00:00+00:00"
