"""Daily run in the cloud: landing to bronze, and bronze to silver and gold with dbt.

The container starts empty and its disk is small, so the lake keeps the state between runs
and each step only brings the files it needs::

    landing/sepa/       archives copied by Data Factory
    bronze/             Parquet files, same layout as the local lakehouse
    metadata/           ingestion.db (ingestion_runs)
    warehouse/          gondola.duckdb, built by dbt

1. Ingest every landed archive that bronze does not know yet, one at a time. Bronze is
   uploaded before the metadata: a crash in between leaves files that nobody reads.
2. Build every day whose current bronze version is not in the warehouse, oldest first.
   ``ops.built_days``, inside the warehouse, records them, so the list and the tables it
   describes are always uploaded together.
3. Delete old days from the classified prices and upload the warehouse.
4. Publish the dashboard tables, also when there was nothing to build: a publication that
   failed is repeated by the next run.
"""

from __future__ import annotations

import logging
import re
import shutil
import subprocess
from datetime import date, timedelta
from typing import TYPE_CHECKING

import duckdb

from gondola.ingest.convert import TABLES
from gondola.ingest.landing import ARCHIVE_NAME, LandedFile
from gondola.ingest.metadata import IngestionRuns
from gondola.ingest.pipeline import DataPaths, DayOutcome, ingest_landed

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from pathlib import Path

    from gondola.cloud.lake import Lake

    DbtRunner = Callable[[Sequence[str]], None]
    Publisher = Callable[[Path], None]

logger = logging.getLogger(__name__)

LANDING_PREFIX = "landing/sepa/"
METADATA_NAME = "metadata/ingestion.db"
WAREHOUSE_NAME = "warehouse/gondola.duckdb"
WAREHOUSE_FILE = "gondola.duckdb"

# Trade-off: the classified prices grow ~230 MB a day and nothing reads old days once the
# basket prices are extracted, so the warehouse keeps a window. It has to cover the days the
# data tests look at (var tested_days). Bronze keeps the history and can rebuild any day.
PRICE_WINDOW_DAYS = 10
PRICES_TABLE = "intermediate.int_sepa__prices_classified"

_LANDED_RE = re.compile(
    rf"{LANDING_PREFIX}(?P<path>date=(?P<date>\d{{4}}-\d{{2}}-\d{{2}})/revision=[^/]+/"
    rf"{re.escape(ARCHIVE_NAME)})"
)


class DailyRunError(Exception):
    """The run could not leave the lake up to date."""


def run_daily(
    lake: Lake,
    root: Path,
    run_dbt: DbtRunner,
    *,
    publish: Publisher | None = None,
    max_days: int | None = None,
) -> list[date]:
    """Bring bronze and the warehouse up to date with landing.

    Args:
        lake: The lake.
        root: Local scratch directory, laid out as the local lakehouse.
        run_dbt: Runs dbt with the given arguments and raises if it fails.
        publish: Publishes the dashboard from the warehouse; omitted, nothing is published.
        max_days: Most days to ingest and to build in this run; no limit if omitted.

    Returns:
        The days built, oldest first.

    Raises:
        DailyRunError: If a landed file could not be ingested. The other days are still
            ingested, built and published before raising.
    """
    paths = DataPaths(root)
    if lake.list_files(METADATA_NAME):
        lake.download(METADATA_NAME, paths.metadata_db)
    failed = _ingest_pending(lake, paths, max_days)

    warehouse = root / WAREHOUSE_FILE
    if lake.list_files(WAREHOUSE_NAME):
        lake.download(WAREHOUSE_NAME, warehouse)
    pending = _pending_builds(paths, warehouse)[:max_days]
    if pending:
        _build(lake, paths, warehouse, pending, run_dbt)
        lake.upload(warehouse, WAREHOUSE_NAME)
    else:
        logger.info("The warehouse is up to date")
    if publish:
        publish(warehouse)

    if failed:
        raise DailyRunError(f"{len(failed)} landed file(s) failed: {'; '.join(failed)}")
    return [day for day, _ in pending]


def _ingest_pending(lake: Lake, paths: DataPaths, max_days: int | None) -> list[str]:
    """Ingest the landed archives newer than what the metadata knows of their day.

    Args:
        lake: The lake.
        paths: Local data locations.
        max_days: Most files to ingest; no limit if omitted.

    Returns:
        Error messages of the files that failed.
    """
    with IngestionRuns(paths.metadata_db) as runs:
        pending = []
        for file in lake.list_files(LANDING_PREFIX):
            match = _LANDED_RE.fullmatch(file.name)
            if match is None:
                logger.warning("Ignoring unexpected file in landing: %s", file.name)
                continue
            data_date = date.fromisoformat(match["date"])
            settled = runs.latest_settled(data_date)
            if settled is None or settled.finished_at < file.last_modified:
                pending.append((file.name, LandedFile(data_date, paths.landing / match["path"])))
    logger.info("%d landed file(s) to ingest", len(pending))

    failed = []
    for name, landed in pending[:max_days]:
        lake.download(name, landed.path)
        [result] = ingest_landed(paths, [landed])
        landed.path.unlink()
        if result.outcome is DayOutcome.FAILED:
            failed.append(f"{result.data_date}: {result.error_message}")
        elif result.outcome is DayOutcome.SUCCESS:
            for table in TABLES:
                partition = _partition(table, result.data_date, result.version)
                lake.upload(paths.bronze / partition, f"bronze/{partition}")
                if table == "productos":
                    # Downloaded again when its turn to be built comes: many pending days
                    # do not fit in the disk of the container.
                    (paths.bronze / partition).unlink()
        lake.upload(paths.metadata_db, METADATA_NAME)
    return failed


def _pending_builds(paths: DataPaths, warehouse: Path) -> list[tuple[date, str]]:
    """List the days whose current version is not in the warehouse, oldest first.

    Args:
        paths: Local data locations.
        warehouse: DuckDB file; it may not exist yet.

    Returns:
        Day and bronze version.
    """
    with IngestionRuns(paths.metadata_db) as runs:
        current = runs.current_versions()
    with duckdb.connect(str(warehouse)) as connection:
        connection.execute("create schema if not exists ops")
        connection.execute(
            "create table if not exists ops.built_days (data_date date primary key, version text)"
        )
        built = dict(connection.execute("from ops.built_days").fetchall())
    return sorted((day, version) for day, version in current.items() if built.get(day) != version)


def _build(
    lake: Lake,
    paths: DataPaths,
    warehouse: Path,
    pending: Sequence[tuple[date, str]],
    run_dbt: DbtRunner,
) -> None:
    """Run dbt for each pending day; the last one also builds the rest and runs the tests.

    Args:
        lake: The lake.
        paths: Local data locations.
        warehouse: DuckDB file.
        pending: Days to build, oldest first.
        run_dbt: Runs dbt with the given arguments and raises if it fails.
    """
    # The dimensions read the whole history of these two tables: ~0.2 MB a day.
    for table in ("comercio", "sucursales"):
        for file in lake.list_files(f"bronze/{table}/"):
            local = paths.root / file.name
            if not local.exists():
                lake.download(file.name, local)

    if len(pending) > 1:
        run_dbt(["seed"])
    for position, (day, version) in enumerate(pending, start=1):
        logger.info("Building %s (%d of %d)", day, position, len(pending))
        partition = _partition("productos", day, version)
        # Only the day being built is on disk. Other folders would be read too.
        shutil.rmtree(paths.bronze / "productos", ignore_errors=True)
        lake.download(f"bronze/{partition}", paths.bronze / partition)

        event_time = ["--event-time-start", f"{day}", "--event-time-end", f"{day + timedelta(1)}"]
        if position < len(pending):
            # Only the models that work day by day; the leading + brings the views they read.
            run_dbt(["run", "--select", "+config.incremental_strategy:microbatch", *event_time])
        else:
            run_dbt(["build", *event_time])
        with duckdb.connect(str(warehouse)) as connection:
            connection.execute(
                "insert or replace into ops.built_days values (?, ?)", [day, version]
            )
            connection.execute(
                f"""
                delete from {PRICES_TABLE}
                where price_date <= (select max(data_date) from ops.built_days) - ?
                """,
                [PRICE_WINDOW_DAYS],
            )
            # Without a checkpoint the space of the deleted rows is not reused.
            connection.execute("checkpoint")


def _partition(table: str, data_date: date, version: str) -> str:
    """Path of a bronze file from the bronze root, the same in the lake and on disk.

    Args:
        table: Table name.
        data_date: Day of the data.
        version: Bronze version.

    Returns:
        The relative path.
    """
    return f"{table}/date={data_date.isoformat()}/version={version}/{table}.parquet"


def dbt_runner(project_dir: Path) -> DbtRunner:
    """Build a runner that calls the dbt CLI.

    Args:
        project_dir: Folder of the dbt project, which also holds ``profiles.yml``.

    Returns:
        The runner.
    """

    def run(arguments: Sequence[str]) -> None:
        """Run dbt and wait for it.

        Args:
            arguments: Command and options.

        Raises:
            DailyRunError: If dbt ends with an error.
        """
        logger.info("dbt %s", " ".join(arguments))
        result = subprocess.run(["dbt", *arguments], cwd=project_dir, check=False)
        if result.returncode != 0:
            raise DailyRunError(f"dbt {arguments[0]} failed with exit code {result.returncode}")

    return run
