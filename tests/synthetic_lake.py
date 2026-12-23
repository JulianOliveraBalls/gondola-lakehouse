"""Small synthetic lake to run ``dbt build`` in CI, where the real bronze does not exist.

It runs the real ingestion against an in-memory portal, so dbt reads the same Parquet
layout and ``ingestion_runs`` table as in production. Usage, from the repo root::

    python -m tests.synthetic_lake <data-dir>

The two days are yesterday and today: the dbt data tests only look at recent days.
"""

from __future__ import annotations

import csv
import logging
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from gondola.ingest.pipeline import DataPaths, DayOutcome, ingest
from tests.factories import make_daily_zip, make_store_zip, sepa_csv
from tests.fake_portal import FakePortal

BASKET_SEED = Path(__file__).parents[1] / "transform" / "seeds" / "basket_products.csv"

RETAILER_HEADER = (
    "id_comercio|id_bandera|comercio_cuit|comercio_razon_social|comercio_bandera_nombre"
    "|comercio_bandera_url|comercio_ultima_actualizacion|comercio_version_sepa"
)
STORE_HEADER = (
    "id_comercio|id_bandera|id_sucursal|sucursales_nombre|sucursales_tipo|sucursales_calle"
    "|sucursales_numero|sucursales_latitud|sucursales_longitud|sucursales_observaciones"
    "|sucursales_barrio|sucursales_codigo_postal|sucursales_localidad|sucursales_provincia"
)
PRICE_HEADER = (
    "id_comercio|id_bandera|id_sucursal|id_producto|productos_ean|productos_descripcion"
    "|productos_cantidad_presentacion|productos_unidad_medida_presentacion|productos_marca"
    "|productos_precio_lista|productos_precio_referencia|productos_cantidad_referencia"
    "|productos_unidad_medida_referencia|productos_precio_unitario_promo1"
    "|productos_leyenda_promo1|productos_precio_unitario_promo2|productos_leyenda_promo2"
)

# One store in Mendoza (Cuyo) and one in the city of Buenos Aires (GBA).
STORES = [
    "1|1|1|Centro|Supermercado|San Martin|100|-32.8895|-68.8458|||5500|MENDOZA|AR-M",
    "1|1|2|Obelisco|Supermercado|Corrientes|900|-34.6037|-58.3816|||1043|CABA|AR-C",
]


def _price_row(store_id: int, ean: str, name: str, size: float, unit: str, price: float) -> str:
    """Build one valid line of ``productos.csv``.

    Args:
        store_id: Store of retailer 1.
        ean: Product EAN.
        name: Product description.
        size: Package size in ``unit``.
        unit: Unit of measure of the package and of the reference price.
        price: List price.

    Returns:
        The pipe-separated line.
    """
    return (
        f"1|1|{store_id}|{ean}|1|{name}|{size:.2f}|{unit}|Marca"
        f"|{price:.2f}|{price / size:.2f}|1.00|{unit}||||"
    )


def _day_zip(day_number: int) -> bytes:
    """Build the daily zip of a retailer that sells the whole index basket.

    Args:
        day_number: 0 for the first day; prices go up 1 % a day.

    Returns:
        The daily zip as bytes.
    """
    with BASKET_SEED.open(encoding="utf-8", newline="") as seed:
        basket = list(csv.DictReader(seed))
    rows = [
        _price_row(
            store_id,
            product["ean"],
            product["product_name"],
            float(product["package_quantity"]),
            # Retailers never publish the canonical "unit", only spellings like "un".
            product["package_unit"].replace("unit", "un"),
            (1000 + 10 * position) * 1.01**day_number,
        )
        for store_id in (1, 2)
        for position, product in enumerate(basket)
    ]
    # One row for each path out of silver: no EAN (discarded), and a key with two prices
    # and a negative price (rejected).
    no_ean = _price_row(1, "123", "Pan del dia", 1000, "g", 900).replace("|123|1|", "|123|0|")
    rows += [
        no_ean,
        _price_row(1, "7790000000017", "Precio doble", 500, "g", 1000),
        _price_row(1, "7790000000017", "Precio doble", 500, "g", 1200),
        _price_row(1, "7790000000024", "Precio negativo", 500, "g", -1000),
    ]
    store_zip = make_store_zip(
        {
            "comercio.csv": sepa_csv(
                RETAILER_HEADER,
                ["1|1|30123456789|Super Uno S.A.|Super Uno|https://uno.example||1.0"],
            ),
            "sucursales.csv": sepa_csv(STORE_HEADER, STORES),
            "productos.csv": sepa_csv(PRICE_HEADER, rows),
        }
    )
    return make_daily_zip({"sepa_1_comercio-sepa-1.zip": store_zip})


def build_synthetic_lake(root: Path, today: date) -> None:
    """Ingest two synthetic days into a new data directory.

    Args:
        root: Data directory, the one ``GONDOLA_DATA_DIR`` points dbt at.
        today: Last day to publish.

    Raises:
        RuntimeError: If a day does not end up in bronze.
    """
    portal = FakePortal()
    for day_number, data_date in enumerate((today - timedelta(days=1), today)):
        portal.publish(data_date, _day_zip(day_number))
    with portal.client() as client:
        results = ingest(DataPaths(root), client=client)
    failed = [result for result in results if result.outcome is not DayOutcome.SUCCESS]
    if failed:
        raise RuntimeError(f"Synthetic days not ingested: {failed}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    build_synthetic_lake(Path(sys.argv[1]), datetime.now(UTC).date())
