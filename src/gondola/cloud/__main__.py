"""Command-line entry point: ``python -m gondola.cloud``.

Examples::

    python -m gondola.cloud --account-url https://<account>.blob.core.windows.net
    python -m gondola.cloud --max-days 1
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING

from gondola.cloud.daily import DailyRunError, dbt_runner, run_daily
from gondola.cloud.lake import Lake, LakeError

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger("gondola.cloud")

EXIT_OK = 0
EXIT_FAILED = 1


def build_parser() -> argparse.ArgumentParser:
    """Build the argument parser. The defaults come from the environment of the container.

    Returns:
        The configured parser.
    """
    parser = argparse.ArgumentParser(
        prog="python -m gondola.cloud",
        description="Bring bronze and the warehouse of the lake up to date with landing.",
    )
    account_url = os.environ.get("GONDOLA_LAKE_URL")
    parser.add_argument(
        "--account-url",
        default=account_url,
        required=account_url is None,
        help="Blob endpoint of the storage account (default: $GONDOLA_LAKE_URL).",
    )
    parser.add_argument(
        "--container", default="lake", help="Container of the lake (default: %(default)s)."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path(os.environ.get("GONDOLA_DATA_DIR", "data")),
        help="Local scratch directory (default: $GONDOLA_DATA_DIR or data).",
    )
    parser.add_argument(
        "--project-dir",
        type=Path,
        default=Path("transform"),
        help="Folder of the dbt project (default: %(default)s).",
    )
    parser.add_argument(
        "--max-days", type=int, help="Most days to ingest and to build (default: no limit)."
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the daily process.

    Args:
        argv: Command-line arguments; defaults to ``sys.argv[1:]``.

    Returns:
        0 if the lake is up to date, 1 otherwise.
    """
    args = build_parser().parse_args(argv)
    logging.basicConfig(level="INFO", format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    # The SDK logs every request at INFO.
    logging.getLogger("azure").setLevel(logging.WARNING)

    data_dir = args.data_dir.resolve()
    # dbt runs from another folder and finds the data through this variable.
    os.environ["GONDOLA_DATA_DIR"] = data_dir.as_posix()
    try:
        built = run_daily(
            Lake.connect(args.account_url, args.container),
            data_dir,
            dbt_runner(args.project_dir),
            max_days=args.max_days,
        )
    except (DailyRunError, LakeError):
        logger.exception("The daily run failed")
        return EXIT_FAILED
    logger.info("Built %d day(s): %s", len(built), ", ".join(map(str, built)) or "none")
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
