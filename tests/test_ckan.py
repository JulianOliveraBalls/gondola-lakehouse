"""Tests for gondola.ingest.ckan.

The payloads mirror the real ``package_show`` response for ``sepa-precios``, trimmed to
the fields the module reads. No network: httpx.MockTransport plays the portal.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import TYPE_CHECKING, Any

import httpx
import pytest

from gondola.ingest.ckan import CkanError, DailyResource, list_daily_resources

if TYPE_CHECKING:
    from collections.abc import Callable

BASE = "https://datos.example"
DOWNLOAD = f"{BASE}/dataset/x/resource"


def daily(weekday: str, data_date: str, **overrides: object) -> dict[str, Any]:
    """Build a daily zip resource entry as package_show returns it.

    Args:
        weekday: Spanish weekday used in the file name, without accents.
        data_date: ISO date at the end of the description.
        **overrides: Fields to replace in the entry.

    Returns:
        The resource entry.
    """
    resource = {
        "url": f"{DOWNLOAD}/{weekday}/download/sepa_{weekday}.zip",
        "format": "ZIP",
        "size": 339071575,
        "last_modified": f"{data_date}T16:19:52.276819",
        "description": f"Precios SEPA Minoristas {weekday}, {data_date}",
    }
    resource.update(overrides)
    return resource


NON_DAILY = [
    {
        "url": f"{DOWNLOAD}/p/download/maestro-provincias.xlsx",
        "format": "XLSX",
        "size": 8950,
        "last_modified": "2024-08-20T17:24:22.110823",
        "description": "Excel para decodificar el nombre de la provincia.",
    },
    {
        "url": f"{DOWNLOAD}/m/download/anexo_6201340_2.pdf",
        "format": "PDF",
        "size": 321021,
        "last_modified": "2024-08-20T16:54:55.573247",
        "description": "Contiene un detalle de lo que se debería cargar en cada campo.",
    },
]


def client_returning(
    resources: list[dict[str, Any]], *, seen: list[httpx.Request] | None = None
) -> httpx.Client:
    """Build a client whose package_show returns ``resources``.

    Args:
        resources: Resource entries for the dataset.
        seen: If given, every request is appended to it.

    Returns:
        An httpx client backed by a mock transport.
    """

    def handler(request: httpx.Request) -> httpx.Response:
        if seen is not None:
            seen.append(request)
        return httpx.Response(200, json={"success": True, "result": {"resources": resources}})

    return httpx.Client(transport=httpx.MockTransport(handler))


def client_with(handler: Callable[[httpx.Request], httpx.Response]) -> httpx.Client:
    """Build a client backed by an arbitrary mock handler.

    Args:
        handler: Callable that receives the request and returns a response.

    Returns:
        An httpx client backed by a mock transport.
    """
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_lists_daily_zips_sorted_by_date_and_ignores_other_files() -> None:
    resources = [
        daily("viernes", "2026-12-18"),
        daily("lunes", "2026-12-21"),
        *NON_DAILY,
        daily("miercoles", "2026-12-16"),
    ]

    result = list_daily_resources(client=client_returning(resources), base_url=BASE)

    assert [r.data_date for r in result] == [
        date(2026, 12, 16),
        date(2026, 12, 18),
        date(2026, 12, 21),
    ]
    assert result[1] == DailyResource(
        data_date=date(2026, 12, 18),
        url=f"{DOWNLOAD}/viernes/download/sepa_viernes.zip",
        size_bytes=339071575,
        last_modified=datetime(2026, 12, 18, 16, 19, 52, 276819),
    )


def test_calls_package_show_for_the_dataset() -> None:
    seen: list[httpx.Request] = []

    list_daily_resources(client=client_returning([], seen=seen), base_url=f"{BASE}/")

    assert len(seen) == 1
    assert seen[0].url.path == "/api/3/action/package_show"
    assert seen[0].url.params["id"] == "sepa-precios"


def test_unpublished_day_is_simply_absent() -> None:
    resources = [daily("lunes", "2026-12-21"), daily("domingo", "2026-12-20")]

    result = list_daily_resources(client=client_returning(resources), base_url=BASE)

    assert date(2026, 12, 19) not in {r.data_date for r in result}


@pytest.mark.parametrize(
    ("override", "message"),
    [
        ({"description": "Precios SEPA Minoristas viernes"}, "no date in description"),
        ({"description": None}, "no date in description"),
        ({"description": "Precios SEPA Minoristas viernes, 2026-12-19"}, "is a sabado"),
        ({"size": None}, "invalid metadata"),
        ({"size": 0}, "invalid size"),
        ({"last_modified": "yesterday"}, "invalid metadata"),
    ],
)
def test_malformed_daily_resource_fails_loudly(override: dict[str, object], message: str) -> None:
    resources = [daily("viernes", "2026-12-18", **override)]

    with pytest.raises(CkanError, match=message):
        list_daily_resources(client=client_returning(resources), base_url=BASE)


def test_unsuccessful_api_response_raises() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"success": False, "error": {"message": "Not found"}})

    with pytest.raises(CkanError, match="unsuccessful"):
        list_daily_resources(client=client_with(handler), base_url=BASE)


@pytest.mark.parametrize(
    "response",
    [httpx.Response(500), httpx.Response(404), httpx.Response(200, text="<html>maintenance")],
)
def test_http_error_or_non_json_body_raises(response: httpx.Response) -> None:
    with pytest.raises(CkanError, match="package_show for 'sepa-precios' failed"):
        list_daily_resources(client=client_with(lambda _request: response), base_url=BASE)


def test_network_error_raises() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("timed out", request=request)

    with pytest.raises(CkanError, match="timed out"):
        list_daily_resources(client=client_with(handler), base_url=BASE)


def test_default_client_is_created_and_closed(monkeypatch) -> None:
    created: list[httpx.Client] = []
    real_client = httpx.Client

    def fake_client(**kwargs: object) -> httpx.Client:
        client = real_client(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "result": {}})
            ),
            **kwargs,
        )
        created.append(client)
        return client

    monkeypatch.setattr(httpx, "Client", fake_client)

    assert list_daily_resources() == []
    assert len(created) == 1
    assert created[0].is_closed
