"""Tests for gondola.ingest.convert (ADR 0001 §1, §2, §4 and §6).

Every quirk tested here was either specified in the ADR or found in the real SEPA
files: optional BOM, CRLF, header padded with spaces, footer spelled in several ways
and sometimes in Latin-1, NUL-only lines and rows split across lines.
"""

from __future__ import annotations

import logging
import re
from typing import TYPE_CHECKING

import duckdb
import pytest

from gondola.ingest.convert import TABLES, ConversionError, ConversionResult, convert_daily_zip
from tests.factories import (
    FOOTER,
    HEADERS,
    ROWS,
    make_daily_zip,
    make_store_zip,
    sepa_csv,
    store_files,
)

if TYPE_CHECKING:
    from pathlib import Path

STORE = "sepa_1_comercio-sepa-1.zip"


def run(tmp_path: Path, stores: dict[str, bytes]) -> ConversionResult:
    """Write a daily zip with ``stores`` and convert it into ``tmp_path / "out"``.

    Args:
        tmp_path: pytest temporary directory.
        stores: Store zip name to content.

    Returns:
        The conversion result.
    """
    zip_path = tmp_path / "sepa.zip"
    zip_path.write_bytes(make_daily_zip(stores))
    return convert_daily_zip(zip_path, tmp_path / "out", tmp_path / "work")


def run_with_products(tmp_path: Path, productos: bytes) -> ConversionResult:
    """Convert a one-store day whose ``productos.csv`` is ``productos``.

    Args:
        tmp_path: pytest temporary directory.
        productos: Raw content of ``productos.csv``.

    Returns:
        The conversion result.
    """
    return run(tmp_path, {STORE: make_store_zip(store_files(productos=productos))})


def read(result: ConversionResult, table: str, columns: str = "*") -> list[tuple]:
    """Read a table back from the Parquet file written by the conversion.

    Args:
        result: Conversion result holding the Parquet paths.
        table: Table name.
        columns: SQL select list.

    Returns:
        All rows, ordered by every selected column.
    """
    path = result.parquet_files[table].as_posix()
    query = f"SELECT {columns} FROM read_parquet('{path}') ORDER BY ALL"
    return duckdb.sql(query).fetchall()


def test_well_formed_day_writes_one_parquet_per_table(tmp_path: Path) -> None:
    result = run(tmp_path, {STORE: make_store_zip()})

    assert set(result.parquet_files) == set(TABLES)
    for table in TABLES:
        assert result.parquet_files[table] == tmp_path / "out" / f"{table}.parquet"
        assert len(read(result, table)) == len(ROWS[table])
    assert result.rows_written == sum(len(rows) for rows in ROWS.values())


def test_all_columns_are_strings_and_leading_zeros_survive(tmp_path: Path) -> None:
    result = run(tmp_path, {STORE: make_store_zip()})

    path = result.parquet_files["productos"].as_posix()
    types = {row[1] for row in duckdb.sql(f"DESCRIBE SELECT * FROM '{path}'").fetchall()}
    assert types == {"VARCHAR"}
    assert ("0779000000001", "4500.00") in read(
        result, "productos", "id_producto, productos_precio_lista"
    )


def test_footer_and_blank_lines_are_discarded_and_counted(tmp_path: Path) -> None:
    rows = ROWS["productos"]
    result = run_with_products(
        tmp_path, sepa_csv(HEADERS["productos"], rows, trailing_blank_lines=3)
    )

    stats = result.tables["productos"]
    assert stats.rows_written == len(rows)
    assert stats.rows_discarded == 4  # three blank lines + footer
    assert stats.rows_read == stats.rows_written + stats.rows_discarded
    assert len(read(result, "productos")) == len(rows)


@pytest.mark.parametrize(
    "footer",
    [
        FOOTER,
        b"Ultima actualizacion: 2026-12-20T16:00:02-03:00",
        b"Ultima Actualizacion: 2026-12-21T05:02:04-03:00",
        "Última actualización: 2026-12-21".encode("latin-1"),
        b"Generated 2026-12-21 09:00",
    ],
    ids=["utf8", "no-accents", "capitalised", "latin1", "any-text"],
)
def test_footer_variants_are_recognised(tmp_path: Path, footer: bytes) -> None:
    result = run_with_products(
        tmp_path, sepa_csv(HEADERS["productos"], ROWS["productos"], footer=footer)
    )

    assert result.tables["productos"].rows_written == len(ROWS["productos"])


def test_missing_footer_fails(tmp_path: Path) -> None:
    with pytest.raises(ConversionError, match=re.escape("productos.csv: footer not found")):
        run_with_products(tmp_path, sepa_csv(HEADERS["productos"], ROWS["productos"], footer=None))


def test_data_after_the_footer_fails(tmp_path: Path) -> None:
    csv = sepa_csv(HEADERS["productos"], ROWS["productos"]) + b"1|1|1|9|late|1.00\r\n"

    with pytest.raises(ConversionError, match="has no delimiters but is not the last line"):
        run_with_products(tmp_path, csv)


def test_another_line_after_the_footer_fails(tmp_path: Path) -> None:
    csv = sepa_csv(HEADERS["productos"], ROWS["productos"]) + b"End of file\r\n"

    with pytest.raises(ConversionError, match="has no delimiters but is not the last line"):
        run_with_products(tmp_path, csv)


def test_line_without_delimiters_in_the_middle_fails(tmp_path: Path) -> None:
    rows = [ROWS["productos"][0], "stray text", ROWS["productos"][1]]

    with pytest.raises(ConversionError, match="line 3 has no delimiters but is not the last"):
        run_with_products(tmp_path, sepa_csv(HEADERS["productos"], rows))


def test_piece_without_delimiters_inside_a_split_row_is_merged(tmp_path: Path) -> None:
    csv = (
        HEADERS["productos"].encode()
        + b"\r\n1|1|1|0779000000001|Yerba\r\n"
        + b" mate\r\n"  # no delimiters, but a row is open: it is a piece, not the footer
        + b" 1 kg|4500.00\r\n"
        + FOOTER
        + b"\r\n"
    )

    result = run_with_products(tmp_path, csv)

    assert read(result, "productos", "productos_descripcion") == [("Yerba mate 1 kg",)]
    assert result.tables["productos"].rows_merged == 2


def test_invalid_utf8_in_a_data_row_fails(tmp_path: Path) -> None:
    csv = (
        HEADERS["productos"].encode()
        + b"\r\n"
        + ROWS["productos"][0].encode()
        + b"\r\n1|1|1|0779000000009|Az\xfacar 1 kg|10.00\r\n"  # "ú" in Latin-1
        + FOOTER
        + b"\r\n"
    )

    with pytest.raises(ConversionError, match="invalid UTF-8 at line 3"):
        run_with_products(tmp_path, csv)


@pytest.mark.parametrize("line", [b"\x00", b"&#032;"], ids=["nul", "html-space"])
def test_line_with_only_padding_is_treated_as_blank(tmp_path: Path, line: bytes) -> None:
    csv = sepa_csv(HEADERS["productos"], ROWS["productos"], footer=line + b"\r\n" + FOOTER)

    result = run_with_products(tmp_path, csv)

    assert result.tables["productos"].rows_written == len(ROWS["productos"])


def test_footer_repeated_with_another_date_is_discarded(tmp_path: Path) -> None:
    csv = sepa_csv(HEADERS["productos"], ROWS["productos"])
    again = FOOTER.replace(b"2026-12-21", b"2026-12-22")

    stats = run_with_products(tmp_path, csv + b"\r\n" + again + b"\r\n").tables["productos"]

    assert stats.rows_written == len(ROWS["productos"])
    assert stats.balanced


@pytest.mark.parametrize("encoding", ["utf-16-le", "utf-16-be"])
def test_utf16_file_gives_the_same_rows(tmp_path: Path, encoding: str) -> None:
    csv = sepa_csv(HEADERS["productos"], ROWS["productos"]).removeprefix(b"\xef\xbb\xbf")
    expected = read(run_with_products(tmp_path, csv), "productos")

    result = run_with_products(tmp_path, ("\ufeff" + csv.decode()).encode(encoding))

    assert read(result, "productos") == expected


def test_cut_utf16_file_fails(tmp_path: Path) -> None:
    csv = sepa_csv(HEADERS["productos"], ROWS["productos"]).decode("utf-8-sig")

    with pytest.raises(ConversionError, match="invalid UTF-16"):
        run_with_products(tmp_path, csv.encode("utf-16")[:-1])


def test_header_without_bom_with_padding_and_lf_endings(tmp_path: Path) -> None:
    csv = sepa_csv(HEADERS["productos"] + "      ", ROWS["productos"], bom=False, newline=b"\n")

    result = run_with_products(tmp_path, csv)

    path = result.parquet_files["productos"].as_posix()
    names = [row[0] for row in duckdb.sql(f"DESCRIBE SELECT * FROM '{path}'").fetchall()]
    assert names == HEADERS["productos"].split("|")


def test_missing_required_column_fails(tmp_path: Path) -> None:
    header = HEADERS["productos"].replace("productos_precio_lista", "precio")

    with pytest.raises(ConversionError, match=r"missing columns \['productos_precio_lista'\]"):
        run_with_products(tmp_path, sepa_csv(header, ["1|1|1|0779|x|1.00"]))


def test_row_split_across_lines_is_rebuilt(tmp_path: Path) -> None:
    # Real case: a store puts a CRLF inside the latitude field of every branch.
    csv = (
        HEADERS["productos"].encode()
        + b"\r\n1|1|1|0779000000001|Yerba\r\n"
        + b" 1 kg|4500.00\r\n"
        + b"1|1|1|0779000000002|Az\xc3\xbacar 1 kg|1200.50\r\n"
        + FOOTER
        + b"\r\n"
    )

    result = run_with_products(tmp_path, csv)

    stats = result.tables["productos"]
    assert read(result, "productos", "id_producto, productos_descripcion") == [
        ("0779000000001", "Yerba 1 kg"),
        ("0779000000002", "Azúcar 1 kg"),
    ]
    assert (stats.rows_read, stats.rows_written, stats.rows_merged) == (4, 2, 1)
    assert stats.balanced


def test_row_with_too_many_fields_fails(tmp_path: Path) -> None:
    csv = sepa_csv(HEADERS["productos"], ["1|1|1|0779|Yerba|4500.00|extra"])

    with pytest.raises(ConversionError, match="row at line 2 has 7 fields, header has 6"):
        run_with_products(tmp_path, csv)


def test_incomplete_row_before_footer_fails(tmp_path: Path) -> None:
    csv = sepa_csv(HEADERS["productos"], ["1|1|1|0779"], trailing_blank_lines=0)

    with pytest.raises(ConversionError, match="row at line 2 is incomplete"):
        run_with_products(tmp_path, csv)


def test_incomplete_row_at_end_of_file_fails(tmp_path: Path) -> None:
    csv = sepa_csv(HEADERS["productos"], ["1|1|1|0779"], footer=None)

    with pytest.raises(ConversionError, match="row at line 2 is incomplete"):
        run_with_products(tmp_path, csv)


def test_empty_csv_fails(tmp_path: Path) -> None:
    with pytest.raises(ConversionError, match=re.escape("productos.csv: file is empty")):
        run_with_products(tmp_path, b"\r\n\r\n")


def test_empty_store_zips_are_skipped_and_counted(tmp_path: Path) -> None:
    result = run(
        tmp_path,
        {
            STORE: make_store_zip(),
            "sepa_1_comercio-sepa-2.zip": b"",
            "sepa_1_comercio-sepa-3.zip": make_store_zip({}),
        },
    )

    assert (result.store_files, result.empty_store_files) == (3, 2)
    assert len(read(result, "productos")) == len(ROWS["productos"])


def test_too_many_empty_stores_only_warns(tmp_path: Path, caplog) -> None:
    stores = {STORE: make_store_zip(), "sepa_1_comercio-sepa-2.zip": b""}

    with caplog.at_level(logging.WARNING, logger="gondola.ingest.convert"):
        result = run(tmp_path, stores)

    assert result.empty_store_files == 1
    assert "1 of 2 stores are empty" in caplog.text


def test_stores_with_different_column_order_are_aligned_by_name(tmp_path: Path) -> None:
    columns = HEADERS["productos"].split("|")
    reordered = "|".join(reversed(columns))
    row = "|".join(reversed(["2", "1", "1", "0779000000003", "Leche 1 l", "900.00"]))

    result = run(
        tmp_path,
        {
            STORE: make_store_zip(),
            "sepa_2_comercio-sepa-2.zip": make_store_zip(
                store_files(productos=sepa_csv(reordered, [row]))
            ),
        },
    )

    assert ("2", "0779000000003", "900.00") in read(
        result, "productos", "id_comercio, id_producto, productos_precio_lista"
    )


def test_store_zip_missing_a_table_fails(tmp_path: Path) -> None:
    with pytest.raises(ConversionError, match=re.escape("missing sucursales.csv")):
        run(tmp_path, {STORE: make_store_zip(store_files(sucursales=None))})


def test_unexpected_member_in_daily_zip_fails(tmp_path: Path) -> None:
    with pytest.raises(ConversionError, match=re.escape("unexpected member 2026-12-21/readme.txt")):
        run(tmp_path, {STORE: make_store_zip(), "readme.txt": b"hello"})


def test_daily_zip_without_stores_fails(tmp_path: Path) -> None:
    with pytest.raises(ConversionError, match="contains no store zips"):
        run(tmp_path, {})


def test_unreadable_daily_zip_fails(tmp_path: Path) -> None:
    zip_path = tmp_path / "sepa.zip"
    zip_path.write_bytes(b"not a zip")

    with pytest.raises(ConversionError, match=re.escape("sepa.zip: not a readable zip")):
        convert_daily_zip(zip_path, tmp_path / "out", tmp_path / "work")


def test_unreadable_store_zip_fails(tmp_path: Path) -> None:
    with pytest.raises(ConversionError, match=f"{STORE}: not a readable zip"):
        run(tmp_path, {STORE: b"not a zip"})


def test_day_with_only_empty_stores_fails(tmp_path: Path) -> None:
    with pytest.raises(ConversionError, match=re.escape("no comercio.csv in any store zip")):
        run(tmp_path, {STORE: b""})


@pytest.mark.parametrize("succeeds", [True, False])
def test_work_dir_is_removed_whether_conversion_succeeds_or_not(
    tmp_path: Path, succeeds: bool
) -> None:
    productos = sepa_csv(HEADERS["productos"], ROWS["productos"], footer=None)
    store = make_store_zip() if succeeds else make_store_zip(store_files(productos=productos))

    if succeeds:
        run(tmp_path, {STORE: store})
    else:
        with pytest.raises(ConversionError):
            run(tmp_path, {STORE: store})

    assert not (tmp_path / "work").exists()


def test_duckdb_failure_is_wrapped(tmp_path: Path, monkeypatch) -> None:
    real_connect = duckdb.connect

    class FailingConnection:
        """Connection whose COPY statements fail."""

        def __init__(self) -> None:
            """Open a real in-memory connection to delegate SET statements to."""
            self._con = real_connect()

        def __enter__(self) -> FailingConnection:
            """Enter the context manager."""
            return self

        def __exit__(self, *_exc: object) -> None:
            """Close the underlying connection."""
            self._con.close()

        def execute(self, query: str, params: list | None = None) -> object:
            """Fail on COPY, delegate everything else.

            Args:
                query: SQL statement.
                params: Statement parameters.

            Returns:
                The DuckDB result of non-COPY statements.
            """
            if "COPY" in query:
                raise duckdb.IOException("disk full")
            return self._con.execute(query, params)

    monkeypatch.setattr(duckdb, "connect", lambda **_kwargs: FailingConnection())

    with pytest.raises(ConversionError, match=r"DuckDB failed writing comercio: .*disk full"):
        run(tmp_path, {STORE: make_store_zip()})
