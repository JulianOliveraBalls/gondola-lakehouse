"""In-memory CKAN portal, to run the real ingestion without network.

Shared by the pipeline tests and by the synthetic lake that dbt builds in CI.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime

import httpx

from gondola.ingest.ckan import WEEKDAYS

BASE = "https://datos.example"


@dataclass
class FakePortal:
    """In-memory CKAN portal publishing one zip per day.

    Attributes:
        files: Day to (zip content, last_modified).
        downloads: URLs downloaded so far.
        fail_downloads_with: If set, every download answers with this status code.
    """

    files: dict[date, tuple[bytes, datetime]] = field(default_factory=dict)
    downloads: list[str] = field(default_factory=list)
    fail_downloads_with: int | None = None

    def publish(self, data_date: date, content: bytes, hour: int = 16) -> None:
        """Publish (or re-publish) a day.

        Args:
            data_date: Day of the data.
            content: Zip content.
            hour: Hour of ``last_modified`` on the data day, to tell publications apart.
        """
        last_modified = datetime(data_date.year, data_date.month, data_date.day, hour, 19, 42)
        self.files[data_date] = (content, last_modified)

    def url(self, data_date: date) -> str:
        """Download URL of a day.

        Args:
            data_date: Day of the data.

        Returns:
            The URL.
        """
        return f"{BASE}/download/sepa_{WEEKDAYS[data_date.weekday()]}.zip"

    def handler(self, request: httpx.Request) -> httpx.Response:
        """Serve package_show and the zips.

        Args:
            request: Incoming request.

        Returns:
            The response.
        """
        if request.url.path.endswith("/package_show"):
            resources = [
                {
                    "url": self.url(data_date),
                    "size": len(content),
                    "last_modified": last_modified.isoformat(),
                    "description": f"Precios SEPA Minoristas, {data_date.isoformat()}",
                }
                for data_date, (content, last_modified) in self.files.items()
            ]
            return httpx.Response(200, json={"success": True, "result": {"resources": resources}})
        self.downloads.append(str(request.url))
        if self.fail_downloads_with is not None:
            return httpx.Response(self.fail_downloads_with)
        for data_date, (content, _) in self.files.items():
            if str(request.url) == self.url(data_date):
                return httpx.Response(200, content=content)
        return httpx.Response(404)

    def client(self) -> httpx.Client:
        """Build an HTTP client backed by this portal.

        Returns:
            The client.
        """
        return httpx.Client(base_url=BASE, transport=httpx.MockTransport(self.handler))
