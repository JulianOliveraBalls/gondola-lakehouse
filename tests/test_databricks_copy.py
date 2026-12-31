"""Tests of the copy of bronze days into the Databricks Volume."""

from __future__ import annotations

from typing import TYPE_CHECKING

import copy_bronze
import httpx
import pytest

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

SAS = "sv=2026&sig=secret%2Fvalue%3D"
CONTENT = b"parquet bytes"
NAME = "bronze/comercio/date=2026-12-29/version=20261229T161906/comercio.parquet"


def _client(handler: Callable[[httpx.Request], httpx.Response]) -> httpx.Client:
    """Build a client that never reaches the network.

    Args:
        handler: Function that answers each request.

    Returns:
        The client.
    """
    return httpx.Client(transport=httpx.MockTransport(handler))


def _lake(request: httpx.Request) -> httpx.Response:
    """Answer like a lake with one file per table and day.

    Args:
        request: Request to answer.

    Returns:
        A listing or the content of a file.
    """
    if request.url.params.get("resource") == "filesystem":
        directory = request.url.params["directory"]
        table = directory.split("/")[1]
        name = f"{directory}/version=1/{table}.parquet"
        return httpx.Response(
            200,
            json={
                "paths": [
                    {"name": f"{directory}/version=1", "isDirectory": "true"},
                    {"name": name, "contentLength": str(len(CONTENT))},
                ]
            },
        )
    return httpx.Response(200, content=CONTENT)


def test_copy_days_keeps_the_folders_of_the_lake(tmp_path: Path):
    copied = copy_bronze.copy_days(_client(_lake), SAS, ["2026-12-28", "2026-12-29"], tmp_path)

    assert copied == 6
    file = tmp_path / "bronze/productos/date=2026-12-29/version=1/productos.parquet"
    assert file.read_bytes() == CONTENT


def test_copy_days_skips_what_is_already_there(tmp_path: Path):
    copy_bronze.copy_days(_client(_lake), SAS, ["2026-12-29"], tmp_path)

    assert copy_bronze.copy_days(_client(_lake), SAS, ["2026-12-29"], tmp_path) == 0


def test_list_files_follows_every_page_and_signs_the_requests():
    requests = []

    def pages(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        page = len(requests)
        headers = {"x-ms-continuation": "next"} if page == 1 else {}
        paths = [{"name": f"{page}.parquet", "contentLength": "1"}]
        return httpx.Response(200, json={"paths": paths}, headers=headers)

    files = copy_bronze.list_files(_client(pages), SAS, "bronze/comercio")

    assert files == {"1.parquet": 1, "2.parquet": 1}
    assert requests[1].url.params["continuation"] == "next"
    assert all(request.url.params["sig"] == "secret/value=" for request in requests)


def test_list_files_fails_when_the_day_is_missing():
    client = _client(lambda request: httpx.Response(200, json={"paths": []}))

    with pytest.raises(copy_bronze.CopyError, match="No Parquet files"):
        copy_bronze.list_files(client, SAS, "bronze/comercio/date=2020-01-01")


def test_incomplete_copy_never_reaches_bronze(tmp_path: Path):
    with pytest.raises(copy_bronze.CopyError, match="copied 13 of 99 bytes"):
        copy_bronze.copy_file(_client(_lake), SAS, NAME, 99, tmp_path)

    assert not (tmp_path / NAME).exists()


def test_errors_do_not_show_the_signature(tmp_path: Path):
    client = _client(lambda request: httpx.Response(403))

    with pytest.raises(copy_bronze.CopyError, match="HTTP 403") as error:
        copy_bronze.copy_file(client, SAS, NAME, 13, tmp_path)

    assert "secret" not in str(error.value)
