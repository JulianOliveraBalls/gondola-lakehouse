"""Upload of the dashboard files to a GitHub Release with the ``gh`` CLI."""

from __future__ import annotations

import logging
import subprocess
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from pathlib import Path

    CommandRunner = Callable[[Sequence[str]], subprocess.CompletedProcess[str]]

logger = logging.getLogger(__name__)

RELEASE_TAG = "dashboard-data"
RELEASE_NOTES = (
    "Data files of the public dashboard, replaced on every publication. "
    "This is not a version of the code."
)


class PublishError(Exception):
    """The files could not be uploaded to the release."""


def _run(command: Sequence[str]) -> subprocess.CompletedProcess[str]:
    """Run a command and capture its output.

    Args:
        command: Program and arguments.

    Returns:
        The finished process, whatever its exit code.
    """
    return subprocess.run(command, capture_output=True, text=True, encoding="utf-8", check=False)


def _run_or_raise(run: CommandRunner, command: Sequence[str]) -> None:
    """Run a command and raise if it fails.

    Args:
        run: Command runner.
        command: Program and arguments.

    Raises:
        PublishError: If the command exits with an error.
    """
    result = run(command)
    if result.returncode != 0:
        raise PublishError(f"{' '.join(command[:3])} failed: {result.stderr.strip()}")


def upload_files(files: Sequence[Path], *, run: CommandRunner = _run) -> None:
    """Replace the files of the dashboard release, creating it the first time.

    Trade-off: release assets instead of commits. The files change every day; in git each
    version would stay in the history forever and need a pull request. In exchange, there
    is no history of the published data, but the lakehouse can rebuild it.

    Args:
        files: Files to upload; each one replaces the asset with the same name.
        run: Command runner, replaceable in tests.

    Raises:
        PublishError: If ``gh`` is not installed or a command fails.
    """
    try:
        if run(["gh", "release", "view", RELEASE_TAG]).returncode != 0:
            logger.info("Creating release %s", RELEASE_TAG)
            _run_or_raise(
                run,
                [
                    *("gh", "release", "create", RELEASE_TAG),
                    *("--title", "Dashboard data", "--notes", RELEASE_NOTES),
                    *("--latest=false", "--prerelease"),
                ],
            )
        _run_or_raise(
            run,
            ["gh", "release", "upload", RELEASE_TAG, *(str(file) for file in files), "--clobber"],
        )
    except FileNotFoundError as error:
        raise PublishError("The gh CLI is not installed") from error
    logger.info("Uploaded %d files to release %s", len(files), RELEASE_TAG)
