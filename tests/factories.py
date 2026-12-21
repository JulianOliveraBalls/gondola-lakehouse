"""Builders for small synthetic SEPA files used across the test suite."""

from __future__ import annotations

import io
import zipfile

DEFAULT_PRODUCTS_CSV = "id_comercio|id_producto\n1|0779000000001\n"


def make_sepa_zip(products_csv: str = DEFAULT_PRODUCTS_CSV) -> bytes:
    """Build a daily SEPA zip with one nested store zip inside, like the real source.

    Args:
        products_csv: Content of the store's ``productos.csv``.

    Returns:
        The outer zip as bytes.
    """
    store = io.BytesIO()
    with zipfile.ZipFile(store, "w") as archive:
        archive.writestr("productos.csv", products_csv)
    outer = io.BytesIO()
    with zipfile.ZipFile(outer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("sepa_1_comercio-sepa-1.zip", store.getvalue())
    return outer.getvalue()
