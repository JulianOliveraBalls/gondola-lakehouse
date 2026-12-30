"""Orchestrate the ingestion of SEPA days into bronze (ADR 0001).

For each day the portal lists:

1. Skip it without downloading when the latest ``success`` / ``skipped`` row has the
   same size and ``last_modified`` the portal reports now (``up_to_date``, no row).
2. Otherwise insert a ``running`` row, download the zip and hash it. If the hash is
   the one bronze already holds, close the row as ``skipped`` pointing at the existing
   version: the portal re-published identical content.
3. Otherwise clear any leftovers of an unfinished run of that version, convert into
   bronze ``_tmp/``, publish table by table and close the row as ``success``.

A failure closes the day as ``failed`` and the run moves on to the next day: the unit
of success and retry is the day. Requested days the portal does not list are recorded
as ``not_published``.

``ingest_landed`` runs the same steps over files that something else already downloaded
(gondola.ingest.landing), without calling the portal.
"""

from __future__ import annotations

import hashlib
import logging
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING

from gondola.ingest.ckan import list_daily_resources
from gondola.ingest.convert import TABLES, convert_daily_archive, convert_daily_zip
from gondola.ingest.download import download
from gondola.ingest.landing import LandingError, read_resource
from gondola.ingest.metadata import IngestionRuns, RowCounts
from gondola.ingest.storage import BronzeStore, version_name

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable
    from datetime import date
    from pathlib import Path

    import httpx

    from gondola.ingest.ckan import DailyResource
    from gondola.ingest.convert import ConversionResult
    from gondola.ingest.landing import LandedFile
    from gondola.ingest.metadata import SettledRun

logger = logging.getLogger(__name__)

HASH_CHUNK_BYTES = 1024 * 1024


class DayOutcome(StrEnum):
    """What a run did with one day."""

    SUCCESS = "success"
    SKIPPED = "skipped"
    UP_TO_DATE = "up_to_date"
    NOT_PUBLISHED = "not_published"
    BUSY = "busy"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class DayResult:
    """Outcome of one day in a run.

    Attributes:
        data_date: Day processed.
        outcome: What the run did with it.
        version: Bronze version holding the day's data, when there is one.
        error_message: Why it failed, for ``failed`` days.
    """

    data_date: date
    outcome: DayOutcome
    version: str | None = None
    error_message: str | None = None


@dataclass(frozen=True, slots=True)
class DataPaths:
    """Locations of the local lakehouse under one root directory.

    Attributes:
        root: Data root (``data/`` by default, git-ignored).
    """

    root: Path

    @property
    def landing(self) -> Path:
        """Directory for downloaded zips while a day is processed."""
        return self.root / "landing"

    @property
    def bronze(self) -> Path:
        """Bronze layer root."""
        return self.root / "bronze"

    @property
    def metadata_db(self) -> Path:
        """SQLite file holding ``ingestion_runs``."""
        return self.root / "metadata" / "ingestion.db"


def new_run_id(now: datetime | None = None) -> str:
    """Build a run identifier that sorts by start time and is unique.

    Args:
        now: Start time; defaults to the current UTC time.

    Returns:
        For example ``20261221T200000Z-1a2b3c4d``.
    """
    started = (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%SZ")
    return f"{started}-{uuid.uuid4().hex[:8]}"


def ingest(
    paths: DataPaths,
    dates: Iterable[date] | None = None,
    *,
    client: httpx.Client | None = None,
    run_id: str | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> list[DayResult]:
    """Ingest the requested days, or every published day, into bronze.

    Args:
        paths: Data locations.
        dates: Days to ingest. ``None`` means every day the portal lists
            (``--all-available``).
        client: HTTP client for the CKAN API and the downloads (injected in tests).
        run_id: Identifier of this run; generated if omitted.
        sleep: Wait function for download retries (injected in tests).

    Returns:
        One result per day, oldest first.

    Raises:
        CkanError: If the list of published days cannot be obtained. Nothing is
            recorded in that case: no day was looked at.
    """
    run_id = run_id or new_run_id()
    resources = {resource.data_date: resource for resource in list_daily_resources(client=client)}
    requested = sorted(resources if dates is None else set(dates))
    logger.info("Run %s: %d day(s) to check", run_id, len(requested))

    store = BronzeStore(paths.bronze)
    results: list[DayResult] = []
    with IngestionRuns(paths.metadata_db) as runs:
        expired = runs.expire_stale_runs()
        if expired:
            logger.warning("Expired %d stale running row(s)", expired)
        for data_date in requested:
            resource = resources.get(data_date)
            if resource is None:
                runs.record_not_published(run_id, data_date)
                results.append(DayResult(data_date, DayOutcome.NOT_PUBLISHED))
                logger.info("%s: not published", data_date)
                continue
            result = _ingest_published_day(
                resource, run_id, runs, store, paths.landing, client=client, sleep=sleep
            )
            logger.info("%s: %s", data_date, result.outcome)
            results.append(result)
    return results


def ingest_landed(
    paths: DataPaths, files: Iterable[LandedFile], *, run_id: str | None = None
) -> list[DayResult]:
    """Ingest files already in the landing area into bronze. The files are kept.

    Args:
        paths: Data locations.
        files: Landed files. Revisions of one day are taken in the order the portal
            published them, so the last one ends up as the current version.
        run_id: Identifier of this run; generated if omitted.

    Returns:
        One result per file: first the unreadable ones, then the rest, oldest day first.
    """
    run_id = run_id or new_run_id()
    results: list[DayResult] = []
    described: list[tuple[DailyResource, LandedFile]] = []
    for landed in files:
        try:
            described.append((read_resource(landed), landed))
        except LandingError as exc:
            # There is no size or last_modified to open a row with, so the result is the
            # only record of this failure.
            logger.exception("%s: failed", landed.data_date)
            results.append(DayResult(landed.data_date, DayOutcome.FAILED, error_message=str(exc)))
    described.sort(key=lambda item: (item[0].data_date, item[0].last_modified))
    logger.info("Run %s: %d landed file(s) to check", run_id, len(described))

    store = BronzeStore(paths.bronze)
    seen: set[date] = set()
    with IngestionRuns(paths.metadata_db) as runs:
        expired = runs.expire_stale_runs()
        if expired:
            logger.warning("Expired %d stale running row(s)", expired)
        for position, (resource, landed) in enumerate(described):
            # ingestion_runs is keyed by run and day: another revision needs its own run.
            day_run_id = f"{run_id}-{position}" if resource.data_date in seen else run_id
            seen.add(resource.data_date)
            result = _ingest_day(
                resource,
                day_run_id,
                runs,
                store,
                fetch=lambda path=landed.path: path,
                convert=convert_daily_archive,
            )
            if result.outcome is DayOutcome.UP_TO_DATE:
                result = _record_known_file(resource, day_run_id, runs)
            logger.info("%s: %s", resource.data_date, result.outcome)
            results.append(result)
    return results


def _record_known_file(resource: DailyResource, run_id: str, runs: IngestionRuns) -> DayResult:
    """Leave a ``skipped`` row for a landed file whose day is already in bronze.

    Unlike the portal, checking a landed file means reading it whole. The row tells the
    next run that this file was already looked at.

    Args:
        resource: The day as described by the file.
        run_id: Identifier of the current run.
        runs: Metadata store.

    Returns:
        The day's outcome.
    """
    settled = runs.latest_settled(resource.data_date)
    runs.start(
        run_id,
        resource.data_date,
        size_bytes=resource.size_bytes,
        last_modified=resource.last_modified,
    )
    runs.finish_skipped(
        run_id,
        resource.data_date,
        version=settled.version,
        content_sha256=settled.content_sha256,
    )
    return DayResult(resource.data_date, DayOutcome.SKIPPED, version=settled.version)


def _ingest_published_day(
    resource: DailyResource,
    run_id: str,
    runs: IngestionRuns,
    store: BronzeStore,
    landing: Path,
    *,
    client: httpx.Client | None,
    sleep: Callable[[float], None],
) -> DayResult:
    """Download a day from the portal and ingest it.

    Args:
        resource: The day as listed by ``package_show``.
        run_id: Identifier of the current run.
        runs: Metadata store.
        store: Bronze store.
        landing: Directory for the downloaded zip.
        client: HTTP client for the download.
        sleep: Wait function for download retries.

    Returns:
        The day's outcome.
    """
    zip_path = landing / f"sepa_{resource.data_date.isoformat()}.zip"

    def fetch() -> Path:
        """Download the zip.

        Returns:
            The downloaded file.
        """
        download(resource.url, zip_path, resource.size_bytes, client=client, sleep=sleep)
        return zip_path

    try:
        return _ingest_day(resource, run_id, runs, store, fetch=fetch, convert=convert_daily_zip)
    finally:
        # The zip is not kept (ADR 0001 §1).
        zip_path.unlink(missing_ok=True)


def _ingest_day(
    resource: DailyResource,
    run_id: str,
    runs: IngestionRuns,
    store: BronzeStore,
    *,
    fetch: Callable[[], Path],
    convert: Callable[[Path, Path, Path], ConversionResult],
) -> DayResult:
    """Ingest one published day.

    Args:
        resource: The day as listed by ``package_show``.
        run_id: Identifier of the current run.
        runs: Metadata store.
        store: Bronze store.
        fetch: Returns the daily file; only called when the day has to be processed.
        convert: Converts the file into an output directory, given a work directory.

    Returns:
        The day's outcome. Failures are recorded and returned, not raised.
    """
    data_date = resource.data_date
    if runs.has_active_run(data_date):
        logger.warning("%s: another run is working on this day; leaving it alone", data_date)
        return DayResult(data_date, DayOutcome.BUSY)

    settled = runs.latest_settled(data_date)
    if _matches_portal(settled, resource):
        return DayResult(data_date, DayOutcome.UP_TO_DATE, version=settled.version)

    runs.start(
        run_id,
        data_date,
        size_bytes=resource.size_bytes,
        last_modified=resource.last_modified,
    )
    version = version_name(resource.last_modified)
    try:
        daily_file = fetch()
        content_sha256 = _sha256(daily_file)

        if settled is not None and settled.content_sha256 == content_sha256:
            runs.finish_skipped(
                run_id, data_date, version=settled.version, content_sha256=content_sha256
            )
            return DayResult(data_date, DayOutcome.SKIPPED, version=settled.version)

        if runs.has_success(data_date, version):
            # Same last_modified as a published version but different content: the
            # version directory is taken and must not be overwritten (ADR 0001 §3).
            raise RuntimeError(f"version {version} is already published with different content")

        store.discard(TABLES, data_date, version)
        staging = store.staging_dir(data_date, version)
        conversion = convert(daily_file, staging, staging / "_work")
        store.publish(conversion.parquet_files, data_date, version)
        runs.finish_success(
            run_id,
            data_date,
            version=version,
            content_sha256=content_sha256,
            counts=RowCounts(
                rows_read=conversion.rows_read,
                rows_written=conversion.rows_written,
                rows_discarded=conversion.rows_discarded,
                rows_merged=conversion.rows_merged,
                empty_store_files=conversion.empty_store_files,
            ),
        )
        return DayResult(data_date, DayOutcome.SUCCESS, version=version)
    except Exception as exc:
        error_message = f"{type(exc).__name__}: {exc}"
        logger.exception("%s: failed", data_date)
        if not runs.has_success(data_date, version):
            # Never published, so nothing valid can be deleted here.
            store.discard(TABLES, data_date, version)
        runs.finish_failed(run_id, data_date, error_message=error_message)
        return DayResult(data_date, DayOutcome.FAILED, error_message=error_message)


def _matches_portal(settled: SettledRun | None, resource: DailyResource) -> bool:
    """Tell whether bronze already holds the file the portal lists now.

    Args:
        settled: Latest ``success`` / ``skipped`` row of the day, if any.
        resource: The day as listed by ``package_show``.

    Returns:
        True if size and ``last_modified`` are unchanged (ADR 0001 §3).
    """
    return (
        settled is not None
        and settled.source_size_bytes == resource.size_bytes
        and settled.source_last_modified == resource.last_modified
    )


def _sha256(path: Path) -> str:
    """Hash a file without reading it into memory at once.

    Args:
        path: File to hash.

    Returns:
        Hex SHA-256 digest.
    """
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(HASH_CHUNK_BYTES), b""):
            digest.update(chunk)
    return digest.hexdigest()
