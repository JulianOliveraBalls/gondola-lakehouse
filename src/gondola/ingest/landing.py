"""Daily files copied from the public archive into the landing area.

The SEPA portal rejects cloud addresses, so in the cloud Data Factory copies each day from
the archive of catdevnull/preciazo, one ``tar.zst`` per day and revision::

    landing/sepa/date=2026-12-29/revision=<CKAN revision>/sepa.tar.zst

Each archive carries the ``package_show`` response of the moment it was taken
(``dataset-info.json``). Size and ``last_modified`` come from there, so a day gets the same
bronze version, and is recognised as already ingested, whichever way it arrived.
"""

from __future__ import annotations

import json
import re
import tarfile
from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

import zstandard

from gondola.ingest.ckan import CkanError, DailyResource, parse_daily_resources
from gondola.ingest.convert import ConversionError, iter_archive

if TYPE_CHECKING:
    from pathlib import Path

ARCHIVE_NAME = "sepa.tar.zst"
DATASET_INFO_NAME = "dataset-info.json"
_DATE_DIR_RE = re.compile(r"date=(?P<date>\d{4}-\d{2}-\d{2})")


class LandingError(Exception):
    """A landed file cannot be identified."""


@dataclass(frozen=True, slots=True)
class LandedFile:
    """One archive in the landing area.

    Attributes:
        data_date: Day in the folder name.
        path: The ``tar.zst`` file.
    """

    data_date: date
    path: Path


def list_landed_files(root: Path) -> list[LandedFile]:
    """Find the archives under a landing directory, oldest day first.

    Args:
        root: Directory holding the ``date=`` folders.

    Returns:
        One entry per day and revision.

    Raises:
        LandingError: If a date folder has an invalid date.
    """
    landed = []
    for path in sorted(root.glob(f"date=*/revision=*/{ARCHIVE_NAME}")):
        folder = path.parent.parent.name
        match = _DATE_DIR_RE.fullmatch(folder)
        try:
            data_date = date.fromisoformat(match["date"] if match else "")
        except ValueError as exc:
            raise LandingError(f"{path}: invalid date folder {folder!r}") from exc
        landed.append(LandedFile(data_date, path))
    return landed


def read_resource(landed: LandedFile) -> DailyResource:
    """Read how the portal described the day when the archive was taken.

    Trade-off: the metadata is the last member, so this decompresses the whole file (a few
    seconds) before the conversion does it again. In exchange a known day is not converted,
    and an archive cut short is rejected because it has no metadata.

    Args:
        landed: File to identify.

    Returns:
        The portal's description of the day.

    Raises:
        LandingError: If the archive is unreadable or does not describe the day.
    """
    body = None
    try:
        for path, content in iter_archive(landed.path):
            if path.name == DATASET_INFO_NAME and content is not None:
                body = json.load(content)
        if body is None:
            raise LandingError(f"{landed.path}: no {DATASET_INFO_NAME}")
        resources = parse_daily_resources(body.get("result", body))
    except (
        CkanError,
        ConversionError,
        EOFError,
        ValueError,
        tarfile.TarError,
        zstandard.ZstdError,
    ) as exc:
        raise LandingError(f"{landed.path}: unreadable metadata: {exc}") from exc

    for resource in resources:
        if resource.data_date == landed.data_date:
            return resource
    raise LandingError(f"{landed.path}: the metadata does not list {landed.data_date}")
