"""Download a SEPA zip into the landing area (ADR 0001 §4, "interrupted download").

Guarantee: ``dest`` exists only if the file arrived complete. The body is streamed to a
temporary ``.part`` file next to ``dest``, validated (size reported by ``package_show``
and zip integrity) and only then renamed. On failure the temporary file is deleted and
the download is retried with exponential backoff, so an incomplete zip never reaches
conversion or bronze.
"""

from __future__ import annotations

import logging
import time
import zipfile
import zlib
from typing import TYPE_CHECKING

import httpx

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

logger = logging.getLogger(__name__)

MAX_ATTEMPTS = 5
# Waits of 30, 60, 120 and 240 s (~7.5 min in total) ride out a short network outage;
# with 1 s, a two-minute cut failed every remaining day of a run.
BASE_DELAY_SECONDS = 30.0
CHUNK_BYTES = 1024 * 1024
TIMEOUT_SECONDS = 30.0
# A 404 for a file that package_show does list will not fix itself by waiting.
# 408 (request timeout) and 429 (too many requests) can, like any 5xx.
RETRYABLE_STATUS_CODES = frozenset({408, 429})


class DownloadError(Exception):
    """The download failed permanently; nothing was left at the destination."""


class _RetryableError(Exception):
    """A transient failure that is worth another attempt."""


def download(
    url: str,
    dest: Path,
    expected_size: int,
    *,
    client: httpx.Client | None = None,
    max_attempts: int = MAX_ATTEMPTS,
    base_delay: float = BASE_DELAY_SECONDS,
    sleep: Callable[[float], None] = time.sleep,
) -> Path:
    """Download ``url`` to ``dest``, validating it before it becomes visible.

    Args:
        url: File URL, as listed by ``package_show``.
        dest: Final path of the file. Its parent directory is created if missing.
        expected_size: Size in bytes reported by ``package_show``.
        client: HTTP client to use. A default one is created and closed if omitted.
        max_attempts: Total attempts before giving up.
        base_delay: Wait before the second attempt; it doubles on each retry.
        sleep: Function used to wait between attempts (injected in tests).

    Returns:
        ``dest``, once it holds the complete, validated file.

    Raises:
        DownloadError: On a non-retryable HTTP error, or when every attempt failed.
            Neither ``dest`` nor the temporary file exist afterwards.
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    # The temporary file lives on the same filesystem as dest, so the final
    # rename is atomic: readers see either no file or the complete one.
    tmp = dest.with_name(f"{dest.name}.part")
    owns_client = client is None
    http = client or httpx.Client(timeout=TIMEOUT_SECONDS, follow_redirects=True)

    try:
        for attempt in range(1, max_attempts + 1):
            try:
                _fetch(http, url, tmp)
                _validate(tmp, expected_size)
            except _RetryableError as exc:
                tmp.unlink(missing_ok=True)
                if attempt == max_attempts:
                    msg = f"{url}: failed after {max_attempts} attempts; last error: {exc}"
                    raise DownloadError(msg) from exc
                delay = base_delay * 2 ** (attempt - 1)
                logger.warning(
                    "Attempt %d/%d for %s failed (%s); retrying in %.0f s",
                    attempt,
                    max_attempts,
                    url,
                    exc,
                    delay,
                )
                sleep(delay)
            except BaseException:
                # Includes DownloadError and KeyboardInterrupt: never leave a partial file.
                tmp.unlink(missing_ok=True)
                raise
            else:
                tmp.replace(dest)
                logger.info("Downloaded %s (%d bytes) to %s", url, expected_size, dest)
                return dest
    finally:
        if owns_client:
            http.close()

    # Unreachable: the last attempt either returns or raises.
    raise AssertionError  # pragma: no cover


def _fetch(client: httpx.Client, url: str, tmp: Path) -> None:
    """Stream the response body to ``tmp`` without holding it in memory.

    Args:
        client: HTTP client used for the request.
        url: File URL.
        tmp: Temporary file to write; it is overwritten if it exists.

    Raises:
        _RetryableError: On a 5xx, 408 or 429 response, or a network error
            (timeout, refused or dropped connection).
        DownloadError: On any other 4xx response.
    """
    try:
        with client.stream("GET", url) as response:
            status = response.status_code
            if status >= 500 or status in RETRYABLE_STATUS_CODES:
                raise _RetryableError(f"HTTP {status}")
            if status >= 400:
                raise DownloadError(f"{url}: HTTP {status}, not retried")
            with tmp.open("wb") as f:
                for chunk in response.iter_bytes(CHUNK_BYTES):
                    f.write(chunk)
    except httpx.TransportError as exc:
        raise _RetryableError(f"{type(exc).__name__}: {exc}") from exc


def _validate(path: Path, expected_size: int) -> None:
    """Check that a downloaded file is complete and is a readable zip.

    Args:
        path: File to validate.
        expected_size: Size in bytes reported by ``package_show``.

    Raises:
        _RetryableError: If the size differs or the archive is corrupt.
    """
    size = path.stat().st_size
    if size != expected_size:
        raise _RetryableError(f"got {size} bytes, package_show reports {expected_size}")
    # Trade-off: testzip() reads the whole archive again (~300 MB) to verify every CRC.
    # It costs a few seconds per day, but catches a corrupt zip whose size happens to
    # match, which the size check alone would let through to bronze.
    try:
        with zipfile.ZipFile(path) as archive:
            corrupt_member = archive.testzip()
    except (zipfile.BadZipFile, zlib.error, EOFError) as exc:
        # testzip() reports a CRC mismatch by returning the member name, but a damaged
        # deflate stream makes it raise zlib.error (or EOFError) instead.
        raise _RetryableError(f"not a readable zip: {exc}") from exc
    if corrupt_member is not None:
        raise _RetryableError(f"bad CRC in member {corrupt_member}")
