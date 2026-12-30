"""Command-line entry point: ``python -m gondola.ingest``.

Examples::

    python -m gondola.ingest --all-available
    python -m gondola.ingest --date 2026-12-20 --date 2026-12-21 --data-dir data
    python -m gondola.ingest --landing-dir landing/sepa
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

from gondola.ingest.ckan import CkanError
from gondola.ingest.landing import LandingError, list_landed_files
from gondola.ingest.pipeline import DataPaths, DayOutcome, ingest, ingest_landed

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger("gondola.ingest")

EXIT_OK = 0
EXIT_DAY_FAILED = 1
EXIT_SOURCE_UNAVAILABLE = 2


def build_parser() -> argparse.ArgumentParser:
    """Build the argument parser.

    Returns:
        The configured parser.
    """
    parser = argparse.ArgumentParser(
        prog="python -m gondola.ingest",
        description="Ingest daily SEPA price files into the bronze layer.",
    )
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument(
        "--date",
        dest="dates",
        action="append",
        type=date.fromisoformat,
        metavar="YYYY-MM-DD",
        help="Day to ingest; repeat for several days.",
    )
    target.add_argument(
        "--all-available",
        action="store_true",
        help="Ingest every day the portal currently publishes (the last 7).",
    )
    target.add_argument(
        "--landing-dir",
        type=Path,
        metavar="DIR",
        help="Ingest the archives under DIR (date=*/revision=*) without calling the portal.",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("data"),
        help="Root of the local lakehouse (default: %(default)s).",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging level (default: %(default)s).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the ingestion and print one line per day.

    Args:
        argv: Command-line arguments; defaults to ``sys.argv[1:]``.

    Returns:
        0 if no day failed, 1 if any day failed, 2 if the source could not be listed.
    """
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=args.log_level, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    paths = DataPaths(args.data_dir)
    try:
        if args.landing_dir:
            results = ingest_landed(paths, list_landed_files(args.landing_dir))
        else:
            results = ingest(paths, None if args.all_available else args.dates)
    except (CkanError, LandingError):
        logger.exception("Could not list the days to ingest")
        return EXIT_SOURCE_UNAVAILABLE

    for result in results:
        detail = result.error_message or (f"version={result.version}" if result.version else "")
        print(f"{result.data_date}  {result.outcome:<13}  {detail}".rstrip())
    failed = any(result.outcome is DayOutcome.FAILED for result in results)
    return EXIT_DAY_FAILED if failed else EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
