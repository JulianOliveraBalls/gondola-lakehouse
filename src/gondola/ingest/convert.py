"""Convert a daily SEPA zip into one Parquet file per table (ADR 0001 §1, §2, §4).

The daily zip holds one nested zip per store, each with ``comercio.csv``,
``sucursales.csv`` and ``productos.csv`` (pipe-separated, UTF-8 with BOM, blank lines
and a trailing "Última actualización" footer that is sometimes in another encoding).

Pipeline, per day:

1. Extract each store zip to a work directory. Empty store zips are skipped and
   counted: SEPA publishes them routinely.
2. Clean each CSV as a byte stream: drop blank lines and exactly one footer line,
   then decode the remaining lines as strict UTF-8 and validate the header.
3. Consolidate every store into one Parquet file per table with DuckDB ``COPY``,
   all columns as strings. DuckDB streams by row groups, so ~14 M rows per day
   never need to fit in memory.
4. Check that rows read = rows written + rows discarded.

Any surprise (missing footer, footer in the wrong place, invalid UTF-8 in a data row,
missing columns, unexpected files) raises ConversionError: the portal deletes the
source after 7 days, so a silent bug here could not be reprocessed.
"""

from __future__ import annotations

import logging
import shutil
import zipfile
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, BinaryIO

import duckdb

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

logger = logging.getLogger(__name__)

TABLES = ("comercio", "sucursales", "productos")

# Minimum columns each table must have; extra columns are kept as they come.
REQUIRED_COLUMNS: dict[str, frozenset[str]] = {
    "comercio": frozenset({"id_comercio", "id_bandera", "comercio_cuit"}),
    "sucursales": frozenset({"id_comercio", "id_bandera", "id_sucursal"}),
    "productos": frozenset(
        {"id_comercio", "id_bandera", "id_sucursal", "id_producto", "productos_precio_lista"}
    ),
}

# The ASCII tail of "Última actualización": identical in UTF-8 and Latin-1, so the
# footer is recognised before decoding, whatever its encoding (ADR 0001 §4). Matched
# case-insensitively: stores write "Última actualización", "Ultima actualizacion" and
# "Ultima Actualizacion".
FOOTER_MARKER = b"ltima actualizaci"
UTF8_BOM = b"\xef\xbb\xbf"
DELIMITER = "|"
DELIMITER_BYTES = DELIMITER.encode()
BLANK_BYTES = b" \t\r\x00"
EMPTY_STORE_WARNING_RATIO = 0.10


class ConversionError(Exception):
    """The daily zip does not have the expected shape; nothing should reach bronze."""


@dataclass(slots=True)
class TableStats:
    """Row accounting for one table of one day.

    Attributes:
        rows_read: Physical lines read after the header.
        rows_written: Rows written to Parquet.
        rows_discarded: Blank lines (including NUL-only lines) plus the footer.
        rows_merged: Physical lines appended to the previous one to rebuild a row
            that the source split across lines.

    Invariant: ``rows_read == rows_written + rows_discarded + rows_merged``.
    """

    rows_read: int = 0
    rows_written: int = 0
    rows_discarded: int = 0
    rows_merged: int = 0

    def add(self, other: TableStats) -> None:
        """Accumulate ``other`` into this instance.

        Args:
            other: Stats to add.
        """
        self.rows_read += other.rows_read
        self.rows_written += other.rows_written
        self.rows_discarded += other.rows_discarded
        self.rows_merged += other.rows_merged

    @property
    def balanced(self) -> bool:
        """Whether every line read is accounted for."""
        return self.rows_read == self.rows_written + self.rows_discarded + self.rows_merged


@dataclass(slots=True)
class ConversionResult:
    """Outcome of converting one daily zip.

    Attributes:
        parquet_files: Path of the Parquet file written for each table.
        tables: Row accounting for each table.
        store_files: Store zips found in the daily zip.
        empty_store_files: Store zips skipped because they were empty.
    """

    parquet_files: dict[str, Path] = field(default_factory=dict)
    tables: dict[str, TableStats] = field(default_factory=dict)
    store_files: int = 0
    empty_store_files: int = 0

    @property
    def rows_read(self) -> int:
        """Total rows read across tables."""
        return sum(stats.rows_read for stats in self.tables.values())

    @property
    def rows_written(self) -> int:
        """Total rows written across tables."""
        return sum(stats.rows_written for stats in self.tables.values())

    @property
    def rows_discarded(self) -> int:
        """Total rows discarded across tables."""
        return sum(stats.rows_discarded for stats in self.tables.values())

    @property
    def rows_merged(self) -> int:
        """Total physical lines merged into a previous row across tables."""
        return sum(stats.rows_merged for stats in self.tables.values())


def convert_daily_zip(
    zip_path: Path,
    output_dir: Path,
    work_dir: Path,
    *,
    memory_limit: str = "2GB",
) -> ConversionResult:
    """Convert a daily SEPA zip into ``<output_dir>/<table>.parquet`` for each table.

    The caller owns both directories: ``output_dir`` is expected to be a staging area
    (bronze ``_tmp/``) that is renamed into place only after the whole day succeeds.

    Args:
        zip_path: Validated daily zip, as left by ``download``.
        output_dir: Directory for the Parquet files; created if missing.
        work_dir: Scratch directory for extracted and cleaned files. It is created,
            and removed when the conversion ends, whether it succeeds or not.
        memory_limit: DuckDB memory limit; above it DuckDB spills to ``work_dir``.

    Returns:
        Paths and row accounting of the written files.

    Raises:
        ConversionError: If the zip or any CSV in it does not have the expected shape,
            or the row accounting does not balance.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    work_dir.mkdir(parents=True, exist_ok=True)
    result = ConversionResult(tables={table: TableStats() for table in TABLES})
    try:
        _clean_stores(zip_path, work_dir, result)
        _write_parquet(work_dir, output_dir, result, memory_limit)
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)

    if result.store_files and result.empty_store_files / result.store_files > (
        EMPTY_STORE_WARNING_RATIO
    ):
        # ADR 0001 §4: warn only until there is data to calibrate a failure threshold.
        logger.warning(
            "%d of %d store zips are empty (above %.0f %%)",
            result.empty_store_files,
            result.store_files,
            EMPTY_STORE_WARNING_RATIO * 100,
        )
    logger.info(
        "Converted %s: %d stores (%d empty), %d rows written, %d discarded, %d merged",
        zip_path.name,
        result.store_files,
        result.empty_store_files,
        result.rows_written,
        result.rows_discarded,
        result.rows_merged,
    )
    return result


def _clean_stores(zip_path: Path, work_dir: Path, result: ConversionResult) -> None:
    """Clean every store's CSVs into ``<work_dir>/<table>/<store>.csv``.

    Args:
        zip_path: Daily zip.
        work_dir: Scratch directory.
        result: Accumulator for store counts and row accounting.

    Raises:
        ConversionError: If the daily zip or a store zip has an unexpected shape.
    """
    for table in TABLES:
        (work_dir / table).mkdir()
    extracted = work_dir / "store.zip"

    try:
        daily = zipfile.ZipFile(zip_path)
    except zipfile.BadZipFile as exc:
        raise ConversionError(f"{zip_path.name}: not a readable zip: {exc}") from exc

    with daily:
        members = [info for info in daily.infolist() if not info.is_dir()]
        if not members:
            raise ConversionError(f"{zip_path.name}: contains no store zips")
        for info in members:
            if not info.filename.lower().endswith(".zip"):
                raise ConversionError(f"{zip_path.name}: unexpected member {info.filename}")
            result.store_files += 1
            if info.file_size == 0:
                logger.debug("Skipping empty store zip %s", info.filename)
                result.empty_store_files += 1
                continue
            # Trade-off: the store zip is copied to disk instead of opened in place.
            # zipfile needs to seek, and seeking inside a deflated member means
            # decompressing it again from the start; a temporary copy is cheaper.
            with daily.open(info) as src, extracted.open("wb") as dst:
                shutil.copyfileobj(src, dst)
            _clean_store(extracted, info.filename, work_dir, result)
    extracted.unlink(missing_ok=True)


def _clean_store(store_zip: Path, name: str, work_dir: Path, result: ConversionResult) -> None:
    """Clean the three CSVs of one store zip.

    Args:
        store_zip: Extracted store zip.
        name: Member name of the store zip, used in file names and error messages.
        work_dir: Scratch directory.
        result: Accumulator for row accounting.

    Raises:
        ConversionError: If the store zip is unreadable or a table is missing.
    """
    try:
        store = zipfile.ZipFile(store_zip)
    except zipfile.BadZipFile as exc:
        raise ConversionError(f"{name}: not a readable zip: {exc}") from exc

    with store:
        members = {
            info.filename.rsplit("/", 1)[-1].lower(): info
            for info in store.infolist()
            if not info.is_dir()
        }
        if not members:
            # A store zip with no files is the same situation as a 0-byte one.
            result.empty_store_files += 1
            return
        stem = name.rsplit("/", 1)[-1].removesuffix(".zip")
        for table in TABLES:
            info = members.get(f"{table}.csv")
            if info is None:
                raise ConversionError(f"{name}: missing {table}.csv")
            source = f"{name}/{info.filename}"
            with store.open(info) as src, (work_dir / table / f"{stem}.csv").open("wb") as dst:
                stats = _clean_csv(src, dst, source, REQUIRED_COLUMNS[table])
            if stats.rows_merged:
                logger.warning(
                    "%s: rebuilt rows split across lines (%d lines merged)",
                    source,
                    stats.rows_merged,
                )
            result.tables[table].add(stats)


def _clean_csv(
    src: BinaryIO, dst: BinaryIO, source: str, required_columns: frozenset[str]
) -> TableStats:
    r"""Copy a SEPA CSV from ``src`` to ``dst`` without blank lines and footer.

    Works on bytes, one line at a time, so memory use does not depend on file size.
    The footer is recognised by its marker before decoding and must be the last
    non-blank line. Data rows are decoded as strict UTF-8 before being written; the
    footer is never decoded, because it is the only part allowed to be in another
    encoding (ADR 0001 §4).

    Some stores break a row across physical lines (e.g. a line break inside the
    latitude field). Since SEPA never quotes fields, every ``|`` is a delimiter, so a
    line with fewer delimiters than the header is joined with the following ones until
    the count matches exactly.

    Args:
        src: Binary stream of the source CSV.
        dst: Binary stream for the cleaned CSV (UTF-8, no BOM, ``\n`` line endings).
        source: Human-readable origin, used in error messages.
        required_columns: Columns the header must include.

    Returns:
        Row accounting for this file.

    Raises:
        ConversionError: On a missing or malformed header, invalid UTF-8 in the header
            or a data row, a row with too many fields or left incomplete, a missing
            footer, or anything but blank lines after the footer.
    """
    stats = TableStats()
    numbered_lines = enumerate(_strip_line_endings(src), start=1)

    header = next((line for _, line in numbered_lines if not _is_blank(line)), None)
    if header is None:
        raise ConversionError(f"{source}: file is empty")
    header_text = _decode(header.removeprefix(UTF8_BOM), source, "header")
    # Some stores pad the header with trailing spaces; column names are trimmed.
    columns = [column.strip() for column in header_text.split(DELIMITER)]
    missing = required_columns.difference(columns)
    if missing:
        raise ConversionError(f"{source}: missing columns {sorted(missing)} in header")
    dst.write(DELIMITER.join(columns).encode() + b"\n")
    expected_delimiters = len(columns) - 1

    row = b""
    row_start = 0
    footer_line = 0
    for line_number, line in numbered_lines:
        stats.rows_read += 1
        if _is_blank(line):
            stats.rows_discarded += 1
            continue
        if footer_line:
            raise ConversionError(
                f"{source}: line {line_number} comes after the footer at line {footer_line}"
            )
        if _is_footer(line):
            if row:
                raise ConversionError(f"{source}: row at line {row_start} is incomplete")
            footer_line = line_number
            stats.rows_discarded += 1
            continue

        if row:
            row += line
            stats.rows_merged += 1
        else:
            row, row_start = line, line_number
        delimiters = row.count(DELIMITER_BYTES)
        if delimiters > expected_delimiters:
            raise ConversionError(
                f"{source}: row at line {row_start} has {delimiters + 1} fields, "
                f"header has {expected_delimiters + 1}"
            )
        if delimiters == expected_delimiters:
            _decode(row, source, f"line {row_start}")
            dst.write(row + b"\n")
            stats.rows_written += 1
            row = b""

    if row:
        raise ConversionError(f"{source}: row at line {row_start} is incomplete")
    if not footer_line:
        raise ConversionError(f"{source}: footer not found")
    return stats


def _strip_line_endings(src: BinaryIO) -> Iterator[bytes]:
    r"""Yield the lines of ``src`` without ``\n`` or ``\r\n``.

    Args:
        src: Binary stream.

    Yields:
        Each line as bytes.
    """
    for line in src:
        yield line.rstrip(b"\r\n")


def _is_blank(line: bytes) -> bool:
    r"""Tell whether a raw line has no content.

    Lines made only of whitespace or NUL bytes count as blank: at least one store
    pads its files with a lone ``\x00`` line before the footer.

    Args:
        line: Raw line, without line ending.

    Returns:
        True if the line has nothing but whitespace or NUL bytes.
    """
    return not line.strip(BLANK_BYTES)


def _is_footer(line: bytes) -> bool:
    """Tell whether a raw line carries the footer marker.

    ``bytes.lower()`` only changes ASCII letters, so it is safe on undecoded lines in
    any ASCII-compatible encoding.

    Args:
        line: Raw line, without line ending.

    Returns:
        True if the line holds the marker, ignoring case.
    """
    return FOOTER_MARKER in line.lower()


def _decode(raw: bytes, source: str, where: str) -> str:
    """Decode ``raw`` as strict UTF-8.

    Args:
        raw: Bytes to decode.
        source: Human-readable origin, used in error messages.
        where: Location inside the source, used in error messages.

    Returns:
        The decoded text.

    Raises:
        ConversionError: If ``raw`` is not valid UTF-8.
    """
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ConversionError(f"{source}: invalid UTF-8 at {where}: {exc}") from exc


def _write_parquet(
    work_dir: Path, output_dir: Path, result: ConversionResult, memory_limit: str
) -> None:
    """Consolidate the cleaned CSVs of each table into one Parquet file.

    Args:
        work_dir: Scratch directory holding ``<table>/*.csv``.
        output_dir: Directory for ``<table>.parquet``.
        result: Accumulator; receives Parquet paths and rows written by DuckDB.
        memory_limit: DuckDB memory limit.

    Raises:
        ConversionError: If DuckDB fails or its row count does not balance.
    """
    with duckdb.connect(config={"memory_limit": memory_limit}) as con:
        con.execute("SET temp_directory = ?", [str(work_dir / "duckdb_tmp")])
        # Trade-off: row order inside the Parquet file is not guaranteed. Bronze has no
        # meaningful order, and dropping it lets DuckDB stream with far less memory.
        con.execute("SET preserve_insertion_order = false")
        con.execute("SET enable_progress_bar = false")
        for table in TABLES:
            stats = result.tables[table]
            target = output_dir / f"{table}.parquet"
            csv_files = sorted((work_dir / table).glob("*.csv"))
            if not csv_files:
                raise ConversionError(f"no {table}.csv in any store zip")
            # all_varchar: bronze does not interpret values (EAN "0779…" stays text).
            # quote/escape disabled: SEPA does not quote fields, so a stray '"' in a
            # description is data, not the start of a quoted field.
            # union_by_name: stores may order or extend columns differently.
            query = """
                COPY (
                    SELECT * FROM read_csv(
                        ?, delim = '|', header = true, all_varchar = true,
                        quote = '', escape = '', union_by_name = true,
                        auto_detect = false
                    )
                ) TO ? (FORMAT parquet, COMPRESSION zstd)
            """
            try:
                written = con.execute(
                    query, [[str(path) for path in csv_files], str(target)]
                ).fetchone()[0]
            except duckdb.Error as exc:
                raise ConversionError(f"DuckDB failed writing {table}: {exc}") from exc

            if written != stats.rows_written:
                raise ConversionError(
                    f"{table}: cleaned {stats.rows_written} rows but DuckDB wrote {written}"
                )
            if not stats.balanced:
                raise ConversionError(
                    f"{table}: {stats.rows_read} rows read != {stats.rows_written} written "
                    f"+ {stats.rows_discarded} discarded + {stats.rows_merged} merged"
                )
            result.parquet_files[table] = target
