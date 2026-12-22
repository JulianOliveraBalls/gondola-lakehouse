"""Tests for gondola.ingest.download (ADR 0001 §4, "interrupted download").

No network: httpx.MockTransport plays the portal, and ``sleep`` is replaced so the
backoff does not actually wait.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import httpx
import pytest

from gondola.ingest.download import DownloadError, download
from tests.factories import make_sepa_zip, make_zip

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path

URL = "https://datos.example/sepa_lunes.zip"
ZIP = make_sepa_zip()


class RecordingSleep:
    """Stand-in for ``time.sleep`` that records the requested delays."""

    def __init__(self) -> None:
        """Start with no recorded delays."""
        self.delays: list[float] = []

    def __call__(self, seconds: float) -> None:
        """Record ``seconds`` instead of waiting.

        Args:
            seconds: Requested delay.
        """
        self.delays.append(seconds)


def client_for(responders: list[Callable[[httpx.Request], httpx.Response]]) -> httpx.Client:
    """Build a client that answers each request with the next responder in the list.

    Args:
        responders: One callable per expected request, in order.

    Returns:
        An httpx client backed by a mock transport.
    """
    pending = iter(responders)
    return httpx.Client(transport=httpx.MockTransport(lambda request: next(pending)(request)))


def complete(_request: httpx.Request) -> httpx.Response:
    """Serve the full zip."""
    return httpx.Response(200, content=ZIP)


def truncated(_request: httpx.Request) -> httpx.Response:
    """Serve only the first half of the zip, as a cut-short transfer would."""
    return httpx.Response(200, content=ZIP[: len(ZIP) // 2])


def status(code: int) -> Callable[[httpx.Request], httpx.Response]:
    """Build a responder that returns an empty response with ``code``.

    Args:
        code: HTTP status code.

    Returns:
        The responder.
    """
    return lambda _request: httpx.Response(code)


def test_truncated_zip_is_retried_until_complete(tmp_path: Path) -> None:
    dest = tmp_path / "landing" / "sepa.zip"
    sleep = RecordingSleep()

    download(URL, dest, len(ZIP), client=client_for([truncated, truncated, complete]), sleep=sleep)

    assert dest.read_bytes() == ZIP
    assert sleep.delays == [30, 60]
    assert list(dest.parent.iterdir()) == [dest]


def test_truncated_zip_never_reaches_destination(tmp_path: Path) -> None:
    dest = tmp_path / "sepa.zip"
    sleep = RecordingSleep()

    with pytest.raises(DownloadError, match="failed after 5 attempts"):
        download(URL, dest, len(ZIP), client=client_for([truncated] * 5), sleep=sleep)

    assert list(tmp_path.iterdir()) == []
    assert sleep.delays == [30, 60, 120, 240]


def test_corrupt_zip_with_expected_size_never_reaches_destination(tmp_path: Path) -> None:
    garbage = b"x" * len(ZIP)
    responders = [lambda _request: httpx.Response(200, content=garbage)] * 5

    with pytest.raises(DownloadError, match="not a readable zip"):
        download(
            URL,
            tmp_path / "sepa.zip",
            len(ZIP),
            client=client_for(responders),
            sleep=RecordingSleep(),
        )

    assert list(tmp_path.iterdir()) == []


def test_zip_with_bad_crc_never_reaches_destination(tmp_path: Path) -> None:
    # Stored (uncompressed) member: flipping a content byte keeps the archive
    # parseable, so only the CRC check can catch it.
    payload = b"id_comercio|id_producto\n" * 50
    archive = bytearray(make_zip({"productos.csv": payload}))
    archive[archive.index(payload) + 10] ^= 0xFF
    responders = [lambda _request: httpx.Response(200, content=bytes(archive))] * 5

    with pytest.raises(DownloadError, match=r"bad CRC in member productos\.csv"):
        download(
            URL,
            tmp_path / "sepa.zip",
            len(archive),
            client=client_for(responders),
            sleep=RecordingSleep(),
        )

    assert list(tmp_path.iterdir()) == []


def test_connection_dropped_mid_body_is_retried(tmp_path: Path) -> None:
    class DroppedStream(httpx.SyncByteStream):
        """Body that yields a few bytes and then loses the connection."""

        def __iter__(self) -> Iterator[bytes]:
            """Yield the first bytes, then raise a read error."""
            yield ZIP[:100]
            raise httpx.ReadError("connection reset by peer")

    dest = tmp_path / "sepa.zip"
    dropped = [lambda _request: httpx.Response(200, stream=DroppedStream())]

    download(URL, dest, len(ZIP), client=client_for([*dropped, complete]), sleep=RecordingSleep())

    assert dest.read_bytes() == ZIP


@pytest.mark.parametrize("code", [500, 503, 408, 429])
def test_transient_http_errors_are_retried(tmp_path: Path, code: int) -> None:
    dest = tmp_path / "sepa.zip"

    download(
        URL, dest, len(ZIP), client=client_for([status(code), complete]), sleep=RecordingSleep()
    )

    assert dest.read_bytes() == ZIP


@pytest.mark.parametrize("code", [404, 403, 410])
def test_client_errors_fail_without_retrying(tmp_path: Path, code: int) -> None:
    requests: list[httpx.Request] = []

    def failing(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(code)

    sleep = RecordingSleep()
    with pytest.raises(DownloadError, match=f"HTTP {code}, not retried"):
        download(
            URL, tmp_path / "sepa.zip", len(ZIP), client=client_for([failing] * 5), sleep=sleep
        )

    assert len(requests) == 1
    assert sleep.delays == []
    assert list(tmp_path.iterdir()) == []


def test_default_client_is_created_and_closed(tmp_path: Path, monkeypatch) -> None:
    created: list[httpx.Client] = []
    real_client = httpx.Client

    def fake_client(**kwargs: object) -> httpx.Client:
        client = real_client(transport=httpx.MockTransport(complete), **kwargs)
        created.append(client)
        return client

    monkeypatch.setattr(httpx, "Client", fake_client)

    download(URL, tmp_path / "sepa.zip", len(ZIP), sleep=RecordingSleep())

    assert len(created) == 1
    assert created[0].is_closed
