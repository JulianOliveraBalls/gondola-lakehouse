"""Copy some days of the bronze layer from the Azure lake into a Unity Catalog Volume."""

from __future__ import annotations

import argparse
import logging
import shutil
from pathlib import Path
from typing import TYPE_CHECKING

import httpx

if TYPE_CHECKING:
    from collections.abc import Sequence

ACCOUNT_URL = "https://stgondoladev01.dfs.core.windows.net"
CONTAINER = "lake"
TABLES = ("productos", "sucursales", "comercio")
CHUNK_BYTES = 8 * 1024 * 1024
TIMEOUT_SECONDS = 60.0

logger = logging.getLogger(__name__)


class CopyError(Exception):
    """A day of bronze could not be copied completely."""


def list_files(client: httpx.Client, sas: str, directory: str) -> dict[str, int]:
    """List the Parquet files under a directory of the lake.

    Args:
        client: HTTP client.
        sas: Shared access signature, without the leading question mark.
        directory: Directory inside the container.

    Returns:
        The size in bytes of each file, by its path inside the container.

    Raises:
        CopyError: If the lake rejects the request or the directory has no Parquet files.
    """
    files: dict[str, int] = {}
    continuation = ""
    while True:
        params = {"resource": "filesystem", "directory": directory, "recursive": "true"}
        if continuation:
            params["continuation"] = continuation
        url = httpx.URL(f"{ACCOUNT_URL}/{CONTAINER}?{sas}").copy_merge_params(params)
        response = client.get(url)
        _check_status(response, directory)
        for entry in response.json()["paths"]:
            if entry["name"].endswith(".parquet"):
                files[entry["name"]] = int(entry["contentLength"])
        continuation = response.headers.get("x-ms-continuation", "")
        if not continuation:
            break
    if not files:
        raise CopyError(f"No Parquet files under {directory}")
    return files


def copy_file(client: httpx.Client, sas: str, name: str, expected_size: int, target: Path) -> bool:
    """Copy one file of the lake, unless it is already in the target.

    Args:
        client: HTTP client.
        sas: Shared access signature, without the leading question mark.
        name: Path of the file inside the container.
        expected_size: Size in bytes reported by the lake.
        target: Root folder of the Volume.

    Returns:
        True if the file was copied, False if it was already there.

    Raises:
        CopyError: If the request fails or the copy is incomplete.
    """
    destination = target / name
    if destination.exists() and destination.stat().st_size == expected_size:
        logger.info("Already copied: %s", name)
        return False

    # Staged outside bronze/ and renamed at the end: Auto Loader must never see half a file.
    staging = target / "_tmp" / name.replace("/", "_")
    staging.parent.mkdir(parents=True, exist_ok=True)
    with client.stream("GET", f"{ACCOUNT_URL}/{CONTAINER}/{name}?{sas}") as response:
        _check_status(response, name)
        with staging.open("wb") as output:
            for chunk in response.iter_bytes(CHUNK_BYTES):
                output.write(chunk)
    copied_size = staging.stat().st_size
    if copied_size != expected_size:
        raise CopyError(f"{name}: copied {copied_size} of {expected_size} bytes")
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(staging, destination)
    logger.info("Copied %s (%d bytes)", name, copied_size)
    return True


def copy_days(client: httpx.Client, sas: str, dates: Sequence[str], target: Path) -> int:
    """Copy every bronze table of some days.

    Args:
        client: HTTP client.
        sas: Shared access signature, without the leading question mark.
        dates: Data dates, as YYYY-MM-DD.
        target: Root folder of the Volume.

    Returns:
        How many files were copied.
    """
    copied = 0
    for date in dates:
        for table in TABLES:
            files = list_files(client, sas, f"bronze/{table}/date={date}")
            for name, size in files.items():
                copied += copy_file(client, sas, name, size, target)
    return copied


def _check_status(response: httpx.Response, name: str) -> None:
    """Fail on an HTTP error without showing the URL, which carries the signature.

    Args:
        response: Response of the lake.
        name: File or directory requested.

    Raises:
        CopyError: If the status is not a success.
    """
    if not response.is_success:
        raise CopyError(f"{name}: the lake answered HTTP {response.status_code}")


def _read_sas(scope: str) -> str:
    """Read the signature from a Databricks secret scope.

    Args:
        scope: Name of the secret scope.

    Returns:
        The signature, without the leading question mark.
    """
    from databricks.sdk.runtime import dbutils  # only exists in Databricks

    return dbutils.secrets.get(scope, "lake_sas").strip().lstrip("?")


def main() -> None:
    """Run the copy from the command line of the job."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dates", required=True, help="Comma-separated dates")
    parser.add_argument("--target", required=True, type=Path, help="Root of the Volume")
    parser.add_argument("--secret-scope", required=True, help="Scope that holds lake_sas")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    # httpx logs every URL at INFO, and the URL carries the signature.
    logging.getLogger("httpx").setLevel(logging.WARNING)

    dates = [date.strip() for date in args.dates.split(",")]
    with httpx.Client(timeout=TIMEOUT_SECONDS) as client:
        copied = copy_days(client, _read_sas(args.secret_scope), dates, args.target)
    logger.info("Done: %d files copied", copied)


if __name__ == "__main__":
    main()
