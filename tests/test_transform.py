"""Pruebas de la capa silver sobre el mini-Olist de conftest.py."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from olist_etl.extract import run_extract
from olist_etl.transform import run_transform, strip_accents


@pytest.fixture
def silver_dir(raw_dir: Path, tmp_path: Path) -> Path:
    bronze, silver = tmp_path / "bronze", tmp_path / "silver"
    run_extract(raw_dir, bronze)
    run_transform(bronze, silver)
    return silver


def read(silver_dir: Path, name: str) -> pl.DataFrame:
    return pl.read_parquet(silver_dir / f"{name}.parquet")


def test_fechas_quedan_tipadas_y_se_calculan_dias(silver_dir):
    orders = read(silver_dir, "orders")
    assert orders.schema["order_purchase_timestamp"] == pl.Datetime("us")
    o1 = orders.filter(pl.col("order_id") == "o1").row(0, named=True)
    assert o1["delivery_days"] == pytest.approx(8.44, abs=0.01)
    assert o1["is_late"] is False
    # Pedido cancelado: sin fecha de entrega, sin días calculados.
    o2 = orders.filter(pl.col("order_id") == "o2").row(0, named=True)
    assert o2["delivery_days"] is None


def test_codigo_postal_conserva_cero_inicial(silver_dir):
    assert read(silver_dir, "customers")["customer_zip_code_prefix"].to_list()[0] == "01310"


def test_geolocalizacion_una_fila_por_codigo_postal(silver_dir):
    geo = read(silver_dir, "geolocation")
    assert geo.height == geo["geolocation_zip_code_prefix"].n_unique() == 1


def test_productos_columna_corregida_y_categoria_traducida(silver_dir):
    products = read(silver_dir, "products")
    assert "product_name_length" in products.columns
    assert "product_name_lenght" not in products.columns
    cats = dict(products.select("product_id", "product_category_name_english").iter_rows())
    assert cats == {"p1": "perfumery", "p2": "pc_gamer"}


def test_resenas_sin_saltos_de_linea(silver_dir):
    msg = read(silver_dir, "order_reviews").filter(pl.col("order_id") == "o1")[
        "review_comment_message"
    ][0]
    assert msg == "Chegou antes do prazo"


def test_linaje_se_conserva(silver_dir):
    for name in ("orders", "products", "geolocation"):
        cols = read(silver_dir, name).columns
        assert {"_batch_id", "_source_file", "_silver_at"} <= set(cols)


def test_strip_accents():
    assert strip_accents("São Paulo") == "Sao Paulo"
    assert strip_accents(None) is None
