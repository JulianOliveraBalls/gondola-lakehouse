"""The ``ingestion_runs`` table in SQLite (ADR 0001 §3 and §5).

One row per run and data date, keyed by ``(run_id, data_date)``. A row is inserted as
``running`` when a day starts, so a run that dies still leaves a trace, and is closed
as ``success``, ``skipped`` or ``failed``. Days the portal does not list are recorded
directly as ``not_published``.

Only ``success`` and ``skipped`` rows describe what bronze holds. The question "do I
already have this day?" compares the portal's size and ``last_modified`` against the
latest of those rows; ``failed``, ``running`` and ``not_published`` rows never count.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path
    from types import TracebackType

STALE_RUNNING_AFTER = timedelta(minutes=45)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS ingestion_runs (
    run_id               TEXT    NOT NULL,
    data_date            TEXT    NOT NULL,
    status               TEXT    NOT NULL CHECK (
        status IN ('running', 'success', 'failed', 'not_published', 'skipped')
    ),
    started_at           TEXT    NOT NULL,
    finished_at          TEXT,
    source_size_bytes    INTEGER,
    source_last_modified TEXT,
    content_sha256       TEXT,
    version              TEXT,
    rows_read            INTEGER,
    rows_written         INTEGER,
    rows_discarded       INTEGER,
    rows_merged          INTEGER,
    empty_store_files    INTEGER,
    error_message        TEXT,
    PRIMARY KEY (run_id, data_date)
);
CREATE INDEX IF NOT EXISTS ix_ingestion_runs_date_status
    ON ingestion_runs (data_date, status, started_at);
"""


class RunStatus(StrEnum):
    """Lifecycle of one row of ``ingestion_runs``."""

    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    NOT_PUBLISHED = "not_published"
    SKIPPED = "skipped"


@dataclass(frozen=True, slots=True)
class RowCounts:
    """Row accounting of a converted day, summed over its tables.

    Attributes:
        rows_read: Physical lines read.
        rows_written: Rows written to Parquet.
        rows_discarded: Blank lines and footers.
        rows_merged: Lines merged into a previous row.
        empty_store_files: Store zips skipped because they were empty.
    """

    rows_read: int
    rows_written: int
    rows_discarded: int
    rows_merged: int
    empty_store_files: int


@dataclass(frozen=True, slots=True)
class SettledRun:
    """The latest ``success`` or ``skipped`` row of a day: what bronze holds.

    Attributes:
        run_id: Run that wrote the row.
        status: ``success`` or ``skipped``.
        source_size_bytes: Size the portal reported at that time.
        source_last_modified: ``last_modified`` the portal reported at that time.
        content_sha256: Hash of the zip whose data is in bronze.
        version: Bronze version directory holding the data.
        finished_at: When the row was closed, in UTC.
    """

    run_id: str
    status: RunStatus
    source_size_bytes: int
    source_last_modified: datetime
    content_sha256: str
    version: str
    finished_at: datetime


class IngestionRuns:
    """Read and write access to ``ingestion_runs``.

    Every write commits immediately: a row must survive the process dying right after.
    Use as a context manager to close the connection.
    """

    def __init__(self, db_path: Path, *, now: Callable[[], datetime] | None = None) -> None:
        """Open (and create if needed) the metadata database.

        Args:
            db_path: SQLite file; its parent directory is created if missing.
            now: Clock returning an aware datetime (injected in tests). Defaults to UTC.
        """
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._now = now or (lambda: datetime.now(UTC))
        self._conn = sqlite3.connect(db_path)
        self._conn.row_factory = sqlite3.Row
        with self._conn:
            self._conn.executescript(_SCHEMA)

    def __enter__(self) -> IngestionRuns:
        """Return this instance."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the connection.

        Args:
            exc_type: Exception type, if any.
            exc: Exception, if any.
            traceback: Traceback, if any.
        """
        self.close()

    def close(self) -> None:
        """Close the connection."""
        self._conn.close()

    def start(
        self, run_id: str, data_date: date, *, size_bytes: int, last_modified: datetime
    ) -> None:
        """Insert a ``running`` row for a day, before any work on it.

        Args:
            run_id: Identifier of the current run.
            data_date: Day being processed.
            size_bytes: Size reported by ``package_show``.
            last_modified: ``last_modified`` reported by ``package_show``.
        """
        self._execute(
            """
            INSERT INTO ingestion_runs (
                run_id, data_date, status, started_at, source_size_bytes, source_last_modified
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                data_date.isoformat(),
                RunStatus.RUNNING,
                self._timestamp(),
                size_bytes,
                last_modified.isoformat(),
            ),
        )

    def finish_success(
        self, run_id: str, data_date: date, *, version: str, content_sha256: str, counts: RowCounts
    ) -> None:
        """Close a day as ``success``, after its last table was published.

        Args:
            run_id: Identifier of the current run.
            data_date: Day processed.
            version: Bronze version directory written.
            content_sha256: Hash of the downloaded zip.
            counts: Row accounting of the conversion.
        """
        self._close_row(
            run_id,
            data_date,
            RunStatus.SUCCESS,
            version=version,
            content_sha256=content_sha256,
            rows_read=counts.rows_read,
            rows_written=counts.rows_written,
            rows_discarded=counts.rows_discarded,
            rows_merged=counts.rows_merged,
            empty_store_files=counts.empty_store_files,
        )

    def finish_skipped(
        self, run_id: str, data_date: date, *, version: str, content_sha256: str
    ) -> None:
        """Close a day as ``skipped``: re-published by the portal with the same content.

        The row keeps the new ``source_last_modified`` written by ``start`` (so the next
        run does not download it again) and points ``version`` at the existing data
        (ADR 0001 §3).

        Args:
            run_id: Identifier of the current run.
            data_date: Day processed.
            version: Existing bronze version that holds this content.
            content_sha256: Hash of the existing (and identical) content.
        """
        self._close_row(
            run_id, data_date, RunStatus.SKIPPED, version=version, content_sha256=content_sha256
        )

    def finish_failed(self, run_id: str, data_date: date, *, error_message: str) -> None:
        """Close a day as ``failed``.

        Args:
            run_id: Identifier of the current run.
            data_date: Day processed.
            error_message: What went wrong, including the store when known.
        """
        self._close_row(run_id, data_date, RunStatus.FAILED, error_message=error_message)

    def record_not_published(self, run_id: str, data_date: date) -> None:
        """Record that the portal does not list a day. It is not an error.

        Args:
            run_id: Identifier of the current run.
            data_date: Day that was looked for.
        """
        timestamp = self._timestamp()
        self._execute(
            """
            INSERT INTO ingestion_runs (run_id, data_date, status, started_at, finished_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (run_id, data_date.isoformat(), RunStatus.NOT_PUBLISHED, timestamp, timestamp),
        )

    def latest_settled(self, data_date: date) -> SettledRun | None:
        """Return the latest ``success`` or ``skipped`` row of a day.

        Args:
            data_date: Day to look up.

        Returns:
            The row, or ``None`` if bronze holds nothing valid for that day.
        """
        row = self._conn.execute(
            """
            SELECT run_id, status, source_size_bytes, source_last_modified,
                   content_sha256, version, finished_at
            FROM ingestion_runs
            WHERE data_date = ? AND status IN (?, ?)
            ORDER BY finished_at DESC
            LIMIT 1
            """,
            (data_date.isoformat(), RunStatus.SUCCESS, RunStatus.SKIPPED),
        ).fetchone()
        if row is None:
            return None
        return SettledRun(
            run_id=row["run_id"],
            status=RunStatus(row["status"]),
            source_size_bytes=row["source_size_bytes"],
            source_last_modified=datetime.fromisoformat(row["source_last_modified"]),
            content_sha256=row["content_sha256"],
            version=row["version"],
            finished_at=datetime.fromisoformat(row["finished_at"]),
        )

    def current_versions(self) -> dict[date, str]:
        """Return the bronze version that silver reads for each day.

        Same rule as the dbt model ``stg_metadata__current_versions``: the version of the
        latest ``success`` row (ADR 0001 §3).

        Returns:
            Day to version.
        """
        rows = self._conn.execute(
            """
            SELECT data_date, version FROM ingestion_runs
            WHERE status = ? ORDER BY finished_at
            """,
            (RunStatus.SUCCESS,),
        )
        return {date.fromisoformat(row["data_date"]): row["version"] for row in rows}

    def has_success(self, data_date: date, version: str) -> bool:
        """Tell whether a version of a day was ever published successfully.

        Guards ``BronzeStore.discard``: a version with a ``success`` row must never be
        deleted.

        Args:
            data_date: Day to look up.
            version: Bronze version directory.

        Returns:
            True if a ``success`` row points at that version.
        """
        row = self._conn.execute(
            """
            SELECT 1 FROM ingestion_runs
            WHERE data_date = ? AND version = ? AND status = ?
            LIMIT 1
            """,
            (data_date.isoformat(), version, RunStatus.SUCCESS),
        ).fetchone()
        return row is not None

    def has_active_run(self, data_date: date) -> bool:
        """Tell whether a day has a ``running`` row that is not stale yet.

        Args:
            data_date: Day to look up.

        Returns:
            True if another run is (presumably) still working on that day.
        """
        cutoff = (self._utc_now() - STALE_RUNNING_AFTER).isoformat()
        row = self._conn.execute(
            """
            SELECT 1 FROM ingestion_runs
            WHERE data_date = ? AND status = ? AND started_at > ?
            LIMIT 1
            """,
            (data_date.isoformat(), RunStatus.RUNNING, cutoff),
        ).fetchone()
        return row is not None

    def expire_stale_runs(self) -> int:
        """Mark ``running`` rows older than the timeout as ``failed``.

        A process that died leaves its row in ``running``; without this, that day would
        stay blocked forever (ADR 0001 §5).

        Returns:
            Number of rows expired.
        """
        now = self._utc_now()
        cutoff = (now - STALE_RUNNING_AFTER).isoformat()
        minutes = int(STALE_RUNNING_AFTER.total_seconds() // 60)
        with self._conn:
            cursor = self._conn.execute(
                """
                UPDATE ingestion_runs
                SET status = ?, finished_at = ?, error_message = ?
                WHERE status = ? AND started_at <= ?
                """,
                (
                    RunStatus.FAILED,
                    now.isoformat(),
                    f"stale: still running after {minutes} minutes",
                    RunStatus.RUNNING,
                    cutoff,
                ),
            )
        return cursor.rowcount

    def _close_row(
        self, run_id: str, data_date: date, status: RunStatus, **columns: str | int
    ) -> None:
        """Move a ``running`` row to a final status and set extra columns.

        Args:
            run_id: Identifier of the run.
            data_date: Day of the row.
            status: Final status.
            **columns: Column name to value. Names come from this module only.

        Raises:
            LookupError: If there is no ``running`` row for that run and day.
        """
        # Column names come from this module's own keyword arguments, never from
        # input; every value is a bound parameter.
        assignments = "".join(f", {name} = ?" for name in columns)
        with self._conn:
            cursor = self._conn.execute(
                f"""
                UPDATE ingestion_runs
                SET status = ?, finished_at = ?{assignments}
                WHERE run_id = ? AND data_date = ? AND status = ?
                """,
                (
                    status,
                    self._timestamp(),
                    *columns.values(),
                    run_id,
                    data_date.isoformat(),
                    RunStatus.RUNNING,
                ),
            )
        if cursor.rowcount != 1:
            raise LookupError(f"no running row for run {run_id} and day {data_date}")

    def _execute(self, sql: str, params: tuple[object, ...]) -> None:
        """Run one write statement in its own transaction.

        Args:
            sql: Statement.
            params: Bound values.
        """
        with self._conn:
            self._conn.execute(sql, params)

    def _timestamp(self) -> str:
        """Return the current UTC time as an ISO 8601 string.

        Returns:
            The timestamp.
        """
        return self._utc_now().isoformat()

    def _utc_now(self) -> datetime:
        """Return the clock's current time converted to UTC.

        Timestamps are stored and compared as ISO 8601 text, which only orders
        correctly when every value has the same offset.

        Returns:
            The current time in UTC.
        """
        return self._now().astimezone(UTC)
