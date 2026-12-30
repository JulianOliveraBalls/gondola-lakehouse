"""Discover the published SEPA daily files through the CKAN API (ADR 0001 §3).

The portal keeps one resource per weekday (``sepa_lunes.zip`` … ``sepa_domingo.zip``)
and overwrites it every week, so only the last 7 days are available. The data date is
not in the URL: it is taken from the resource description and cross-checked against
the weekday in the file name.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import date, datetime
from typing import TYPE_CHECKING, Any

import httpx

if TYPE_CHECKING:
    from collections.abc import Mapping

logger = logging.getLogger(__name__)

CKAN_BASE_URL = "https://datos.produccion.gob.ar"
DATASET_ID = "sepa-precios"
TIMEOUT_SECONDS = 30.0

# Index matches date.weekday(): Monday is 0. File names carry no accents.
WEEKDAYS = ("lunes", "martes", "miercoles", "jueves", "viernes", "sabado", "domingo")
_DAILY_FILE_RE = re.compile(r"/sepa_(?P<weekday>[a-z]+)\.zip$")
_DESCRIPTION_DATE_RE = re.compile(r"(?P<date>\d{4}-\d{2}-\d{2})\s*$")


class CkanError(Exception):
    """The CKAN API could not be queried or returned unexpected metadata."""


@dataclass(frozen=True, slots=True)
class DailyResource:
    """One published daily SEPA file, as described by ``package_show``.

    Attributes:
        data_date: Day the prices refer to (not the day the file was published).
        url: Download URL of the zip.
        size_bytes: File size reported by the portal.
        last_modified: Last modification time reported by the portal.
    """

    data_date: date
    url: str
    size_bytes: int
    last_modified: datetime


def list_daily_resources(
    *,
    client: httpx.Client | None = None,
    base_url: str = CKAN_BASE_URL,
    dataset_id: str = DATASET_ID,
) -> list[DailyResource]:
    """List the daily SEPA files currently published, oldest first.

    A day missing from the result has not been published (yet); callers record it as
    ``not_published`` instead of treating it as an error (ADR 0001 §4).

    Args:
        client: HTTP client to use. A default one is created and closed if omitted.
        base_url: Root URL of the CKAN portal.
        dataset_id: CKAN dataset name or id.

    Returns:
        One entry per published daily zip, sorted by ``data_date``.

    Raises:
        CkanError: On a network or HTTP error, an unsuccessful API response, or a
            daily resource whose metadata cannot be parsed.
    """
    # Trade-off: no retries here, unlike the zip download. package_show is a single
    # small request; if it fails, the whole run fails fast and is retried as a unit,
    # which keeps the retry policy in one place (download.py) for the expensive part.
    owns_client = client is None
    http = client or httpx.Client(timeout=TIMEOUT_SECONDS, follow_redirects=True)
    try:
        package = _package_show(http, base_url, dataset_id)
    finally:
        if owns_client:
            http.close()

    resources = parse_daily_resources(package)
    logger.info(
        "package_show lists %d daily files: %s",
        len(resources),
        ", ".join(resource.data_date.isoformat() for resource in resources),
    )
    return resources


def parse_daily_resources(package: Mapping[str, Any]) -> list[DailyResource]:
    """Read the daily files out of the dataset metadata.

    Args:
        package: The ``result`` object of ``package_show``.

    Returns:
        One entry per daily zip, sorted by ``data_date``.

    Raises:
        CkanError: If the metadata of a daily zip cannot be parsed.
    """
    resources = [
        _parse_resource(resource)
        for resource in package.get("resources", [])
        if _DAILY_FILE_RE.search(resource.get("url", ""))
    ]
    return sorted(resources, key=lambda resource: resource.data_date)


def _package_show(client: httpx.Client, base_url: str, dataset_id: str) -> dict[str, Any]:
    """Call ``package_show`` and return the dataset metadata.

    Args:
        client: HTTP client used for the request.
        base_url: Root URL of the CKAN portal.
        dataset_id: CKAN dataset name or id.

    Returns:
        The ``result`` object of the API response.

    Raises:
        CkanError: On a network or HTTP error, a non-JSON body, or ``success: false``.
    """
    url = f"{base_url.rstrip('/')}/api/3/action/package_show"
    try:
        response = client.get(url, params={"id": dataset_id})
        response.raise_for_status()
        body = response.json()
    except (httpx.HTTPError, ValueError) as exc:
        raise CkanError(f"package_show for {dataset_id!r} failed: {exc}") from exc
    if not body.get("success") or not isinstance(body.get("result"), dict):
        raise CkanError(f"package_show for {dataset_id!r} was unsuccessful: {body.get('error')}")
    return body["result"]


def _parse_resource(resource: Mapping[str, Any]) -> DailyResource:
    """Build a DailyResource from a CKAN resource entry of a daily zip.

    Args:
        resource: One element of ``result.resources`` whose URL is a ``sepa_<day>.zip``.

    Returns:
        The parsed resource.

    Raises:
        CkanError: If the description has no date, the date does not fall on the
            weekday in the file name, or size / last_modified are missing or invalid.
    """
    url = resource["url"]
    weekday = _DAILY_FILE_RE.search(url)["weekday"]

    # Fail loudly instead of skipping: a silently skipped resource would be recorded
    # as not_published every day, and the portal deletes it after a week.
    match = _DESCRIPTION_DATE_RE.search(resource.get("description") or "")
    if match is None:
        raise CkanError(f"{url}: no date in description {resource.get('description')!r}")
    try:
        data_date = date.fromisoformat(match["date"])
        last_modified = datetime.fromisoformat(resource["last_modified"])
        size_bytes = int(resource["size"])
    except (KeyError, TypeError, ValueError) as exc:
        raise CkanError(f"{url}: invalid metadata: {exc!r}") from exc

    if WEEKDAYS[data_date.weekday()] != weekday:
        raise CkanError(
            f"{url}: description date {data_date} is a "
            f"{WEEKDAYS[data_date.weekday()]}, file name says {weekday}"
        )
    if size_bytes <= 0:
        raise CkanError(f"{url}: invalid size {size_bytes}")

    return DailyResource(
        data_date=data_date, url=url, size_bytes=size_bytes, last_modified=last_modified
    )
