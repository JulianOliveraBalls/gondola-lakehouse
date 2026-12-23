"""Command-line entry point: ``python -m gondola.publish``.

Examples::

    python -m gondola.publish
    python -m gondola.publish --export-only
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path
from typing import TYPE_CHECKING

from gondola.publish.export import ExportError, export_tables
from gondola.publish.release import PublishError, upload_files

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger("gondola.publish")

EXIT_OK = 0
EXIT_FAILED = 1


def build_parser() -> argparse.ArgumentParser:
    """Build the argument parser.

    Returns:
        The configured parser.
    """
    parser = argparse.ArgumentParser(
        prog="python -m gondola.publish",
        description="Export the dashboard tables and upload them to the GitHub release.",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("data"),
        help="Root of the local lakehouse (default: %(default)s).",
    )
    parser.add_argument(
        "--export-only",
        action="store_true",
        help="Write the Parquet files to <data-dir>/dashboard and do not upload them.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Export the tables and upload them.

    Args:
        argv: Command-line arguments; defaults to ``sys.argv[1:]``.

    Returns:
        0 if everything was published, 1 otherwise.
    """
    args = build_parser().parse_args(argv)
    logging.basicConfig(level="INFO", format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        files = export_tables(args.data_dir / "gondola.duckdb", args.data_dir / "dashboard")
        if not args.export_only:
            upload_files(files)
    except (ExportError, PublishError):
        logger.exception("The dashboard data was not published")
        return EXIT_FAILED
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
