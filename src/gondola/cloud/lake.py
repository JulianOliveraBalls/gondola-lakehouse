"""Files of the lake in Azure Data Lake Storage."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

from azure.core.exceptions import AzureError
from azure.identity import DefaultAzureCredential
from azure.storage.blob import ContainerClient

if TYPE_CHECKING:
    from datetime import datetime
    from pathlib import Path

logger = logging.getLogger(__name__)

PARALLEL_TRANSFERS = 4


class LakeError(Exception):
    """The lake could not be read or written."""


@dataclass(frozen=True, slots=True)
class LakeFile:
    """One file of the lake.

    Attributes:
        name: Path from the root of the container.
        last_modified: When it was written, in UTC.
    """

    name: str
    last_modified: datetime


class Lake:
    """Read and write whole files of one container."""

    def __init__(self, container: ContainerClient) -> None:
        """Wrap a container client.

        Args:
            container: Client of the lake container (replaced in tests).
        """
        self._container = container

    @classmethod
    def connect(cls, account_url: str, container: str) -> Lake:
        """Connect with the identity of the environment: managed identity or ``az login``.

        Args:
            account_url: Blob endpoint of the storage account.
            container: Container name.

        Returns:
            The lake. The first operation is the one that authenticates.
        """
        return cls(ContainerClient(account_url, container, credential=DefaultAzureCredential()))

    def list_files(self, prefix: str) -> list[LakeFile]:
        """List the files under a prefix, by name.

        Args:
            prefix: Start of the names, usually a folder ending in ``/``.

        Returns:
            The files found, without folders.

        Raises:
            LakeError: If the listing fails.
        """
        try:
            # With a hierarchical namespace, folders are listed as empty blobs with a mark.
            files = [
                LakeFile(blob.name, blob.last_modified)
                for blob in self._container.list_blobs(name_starts_with=prefix, include="metadata")
                if (blob.metadata or {}).get("hdi_isfolder") != "true"
            ]
        except AzureError as exc:
            raise LakeError(f"could not list {prefix}: {exc}") from exc
        return sorted(files, key=lambda file: file.name)

    def download(self, name: str, path: Path) -> None:
        """Download a file, replacing the local one only when it is complete.

        Args:
            name: File in the lake.
            path: Local destination; its folder is created if missing.

        Raises:
            LakeError: If the download fails.
        """
        path.parent.mkdir(parents=True, exist_ok=True)
        partial = path.with_name(f"{path.name}.part")
        try:
            with partial.open("wb") as target:
                self._container.download_blob(name, max_concurrency=PARALLEL_TRANSFERS).readinto(
                    target
                )
        except AzureError as exc:
            partial.unlink(missing_ok=True)
            raise LakeError(f"could not download {name}: {exc}") from exc
        partial.replace(path)
        logger.info("Downloaded %s (%.1f MB)", name, path.stat().st_size / 1e6)

    def upload(self, path: Path, name: str) -> None:
        """Upload a file, replacing the one in the lake.

        Readers see the previous content until the upload ends: the blob is committed whole.

        Args:
            path: Local file.
            name: Destination in the lake.

        Raises:
            LakeError: If the upload fails.
        """
        try:
            with path.open("rb") as source:
                self._container.upload_blob(
                    name, source, overwrite=True, max_concurrency=PARALLEL_TRANSFERS
                )
        except AzureError as exc:
            raise LakeError(f"could not upload {name}: {exc}") from exc
        logger.info("Uploaded %s (%.1f MB)", name, path.stat().st_size / 1e6)
