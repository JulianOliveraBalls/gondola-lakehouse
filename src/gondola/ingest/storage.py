"""Bronze layout, staging and atomic publication of a day (ADR 0001 §2 and §3).

Layout, one Hive-style partition per table, day and version::

    <root>/
    ├── _tmp/                                   # staging, same filesystem as bronze
    │   └── date=2026-12-21_version=20261221T161942/
    └── productos/
        └── date=2026-12-21/
            └── version=20261221T161942/
                └── productos.parquet

Each table is published with one directory rename, which is atomic on the same
filesystem. The three renames together are not: the day becomes valid only when the
metadata row turns ``success`` after the last rename. Readers (silver) pick the version
recorded in ``ingestion_runs``, never the newest directory they find, so a half
published day is invisible.
"""

from __future__ import annotations

import logging
import shutil
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping
    from datetime import date, datetime
    from pathlib import Path

logger = logging.getLogger(__name__)

STAGING_DIR_NAME = "_tmp"
VERSION_FORMAT = "%Y%m%dT%H%M%S"


class StorageError(Exception):
    """Bronze is not in the state a publication expects."""


def version_name(last_modified: datetime) -> str:
    """Derive the version directory name from the portal's ``last_modified``.

    ISO 8601 basic format without fractional seconds (``20261218T161952``): Windows does
    not allow ``:`` in directory names, and the name still sorts chronologically. The
    same content always lands in the same directory, whatever the order of the runs.

    Args:
        last_modified: Modification time reported by ``package_show``.

    Returns:
        The version name, without the ``version=`` prefix.
    """
    return last_modified.strftime(VERSION_FORMAT)


@dataclass(frozen=True, slots=True)
class BronzeStore:
    """Paths and publication operations of the bronze layer.

    Attributes:
        root: Bronze root directory.
    """

    root: Path

    def partition_dir(self, table: str, data_date: date, version: str) -> Path:
        """Directory that holds one table's data for one day and version.

        Args:
            table: Table name.
            data_date: Day the data refers to.
            version: Version name, as returned by ``version_name``.

        Returns:
            ``<root>/<table>/date=<data_date>/version=<version>``.
        """
        return self.root / table / f"date={data_date.isoformat()}" / f"version={version}"

    def staging_dir(self, data_date: date, version: str) -> Path:
        """Scratch directory for building one day and version before publishing it.

        It lives under the bronze root so the final renames stay on one filesystem.

        Args:
            data_date: Day the data refers to.
            version: Version name.

        Returns:
            ``<root>/_tmp/date=<data_date>_version=<version>``.
        """
        return self.root / STAGING_DIR_NAME / f"date={data_date.isoformat()}_version={version}"

    def discard(self, tables: Iterable[str], data_date: date, version: str) -> None:
        """Remove everything a run of this day and version may have left behind.

        Deletes the staging directory and the partition directories of every table.
        Called before retrying a day so that no rename lands on an existing directory,
        which fails on Windows. Only safe for a version that never reached ``success``:
        the caller checks that in ``ingestion_runs`` first (ADR 0001 §2).

        Args:
            tables: Table names.
            data_date: Day the data refers to.
            version: Version name.
        """
        for path in [
            self.staging_dir(data_date, version),
            *(self.partition_dir(table, data_date, version) for table in tables),
        ]:
            if path.exists():
                logger.warning("Removing leftovers of an unfinished run: %s", path)
                shutil.rmtree(path)

    def publish(self, files: Mapping[str, Path], data_date: date, version: str) -> dict[str, Path]:
        """Move staged Parquet files into their partitions, one rename per table.

        Args:
            files: Table name to staged Parquet file, all inside
                ``staging_dir(data_date, version)``.
            data_date: Day the data refers to.
            version: Version name.

        Returns:
            Table name to the published Parquet file.

        Raises:
            StorageError: If a staged file is outside the staging directory, or a
                target partition already exists (call ``discard`` first).
        """
        staging = self.staging_dir(data_date, version)
        targets = {table: self.partition_dir(table, data_date, version) for table in files}
        for table, source in files.items():
            if source.parent != staging:
                raise StorageError(f"{source} is not in the staging directory {staging}")
            if targets[table].exists():
                raise StorageError(f"partition already exists: {targets[table]}")

        published: dict[str, Path] = {}
        for table, source in files.items():
            # Wrap the file in its own directory inside staging, then rename that
            # directory into place: a single atomic step per table.
            table_staging = staging / table
            table_staging.mkdir()
            source.rename(table_staging / source.name)
            targets[table].parent.mkdir(parents=True, exist_ok=True)
            table_staging.rename(targets[table])
            published[table] = targets[table] / source.name
            logger.info("Published %s", published[table])

        shutil.rmtree(staging, ignore_errors=True)
        return published
