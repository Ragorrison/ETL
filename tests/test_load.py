"""Pruebas de integración de la carga a PostgreSQL.

Necesitan una base de datos de PRUEBA en OLIST_TEST_PG_DSN (el esquema olist_dw se borra
al empezar cada prueba). Sin esa variable, las pruebas se omiten.

    docker compose up -d
    $env:OLIST_TEST_PG_DSN = "postgresql://olist:olist@localhost:5432/olist_test"
"""

from __future__ import annotations

import os
from pathlib import Path

import polars as pl
import pytest

psycopg = pytest.importorskip("psycopg")

from olist_etl.extract import run_extract  # noqa: E402
from olist_etl.gold import run_gold  # noqa: E402
from olist_etl.load import run_load  # noqa: E402
from olist_etl.transform import run_transform  # noqa: E402

DSN = os.getenv("OLIST_TEST_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="OLIST_TEST_PG_DSN no definido")


@pytest.fixture
def dirs(raw_dir: Path, tmp_path: Path) -> dict[str, Path]:
    d = {k: tmp_path / k for k in ("bronze", "silver", "gold")}
    run_extract(raw_dir, d["bronze"])
    run_transform(d["bronze"], d["silver"])
    run_gold(d["silver"], d["gold"])
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS olist_dw CASCADE")
    return d


def stats(results):
    return {r.table: (r.inserted, r.updated, r.closed) for r in results}


def query(sql: str):
    with psycopg.connect(DSN) as conn:
        conn.execute("SET search_path TO olist_dw")
        return conn.execute(sql).fetchall()


def test_primera_carga_inserta_todo(dirs):
    s = stats(run_load(dirs["gold"], DSN))
    assert s["fact_orders"] == (2, 0, 0)
    assert s["fact_order_items"] == (2, 0, 0)
    assert s["dim_customer"] == (2, 0, 0)
    assert query("SELECT count(*) FROM etl_load_log")[0][0] == 6


def test_segunda_carga_no_cambia_nada(dirs):
    run_load(dirs["gold"], DSN)
    s = stats(run_load(dirs["gold"], DSN))
    assert all(v == (0, 0, 0) for v in s.values()), s


def test_scd2_cambio_de_vendedor_crea_version(dirs):
    run_load(dirs["gold"], DSN)

    # El origen no dice cuándo se mudó el vendedor: la versión nueva vale desde la carga.
    path = dirs["silver"] / "sellers.parquet"
    pl.read_parquet(path).with_columns(pl.lit("santos").alias("seller_city")).write_parquet(path)
    run_gold(dirs["silver"], dirs["gold"])

    s = stats(run_load(dirs["gold"], DSN))
    assert s["dim_seller"] == (1, 0, 1)  # 1 versión cerrada, 1 nueva
    assert query("SELECT seller_city, is_current FROM dim_seller ORDER BY seller_sk") == [
        ("campinas", False),
        ("santos", True),
    ]
    # Las ventas de 2017 siguen apuntando al vendedor como era entonces.
    assert query(
        "SELECT DISTINCT seller_city FROM fact_order_items JOIN dim_seller USING (seller_sk)"
    ) == [("campinas",)]


CITY_BY_ORDER = (
    "SELECT f.order_id, c.customer_city FROM fact_orders f "
    "JOIN dim_customer c USING (customer_sk) ORDER BY 1"
)


def second_order_same_person(dirs) -> None:
    """o2 pasa a ser de u1, que en 2018 compra desde otra ciudad."""
    path = dirs["silver"] / "customers.parquet"
    pl.read_parquet(path).with_columns(pl.lit("u1").alias("customer_unique_id")).write_parquet(path)
    run_gold(dirs["silver"], dirs["gold"])


def test_cada_pedido_conserva_su_direccion(dirs):
    second_order_same_person(dirs)
    run_load(dirs["gold"], DSN)
    assert query(CITY_BY_ORDER) == [("o1", "sao paulo"), ("o2", "rio de janeiro")]
    assert query(
        "SELECT customer_city, is_current, valid_from::date::text FROM dim_customer ORDER BY 3"
    ) == [("sao paulo", False, "1900-01-01"), ("rio de janeiro", True, "2018-01-15")]


def test_corrige_un_almacen_cargado_con_solo_la_ultima_direccion(dirs):
    second_order_same_person(dirs)
    run_load(dirs["gold"], DSN)
    with psycopg.connect(DSN) as conn:  # así lo dejaba la versión anterior del pipeline
        conn.execute("SET search_path TO olist_dw")
        last = "(SELECT customer_sk FROM dim_customer WHERE is_current)"
        conn.execute(f"UPDATE fact_orders SET customer_sk = {last}")
        conn.execute(f"UPDATE fact_order_items SET customer_sk = {last}")
        conn.execute("DELETE FROM dim_customer WHERE NOT is_current")
        conn.execute("UPDATE dim_customer SET valid_from = '1900-01-01'")

    run_load(dirs["gold"], DSN)
    assert query(CITY_BY_ORDER) == [("o1", "sao paulo"), ("o2", "rio de janeiro")]
    s = stats(run_load(dirs["gold"], DSN))
    assert all(v == (0, 0, 0) for v in s.values()), s


def test_version_que_sobra_se_elimina(dirs):
    run_load(dirs["gold"], DSN)
    with psycopg.connect(DSN) as conn:  # versión con vigencia desde la carga, como antes
        conn.execute("SET search_path TO olist_dw")
        conn.execute(
            "UPDATE dim_customer SET valid_to = '2017-01-01', is_current = false "
            "WHERE customer_unique_id = 'u1'"
        )
        conn.execute(
            "INSERT INTO dim_customer (customer_unique_id, customer_city, row_hash, valid_from, "
            "loaded_run_id) VALUES ('u1', 'otra', 'x', '2017-01-01', 'viejo')"
        )
        conn.execute(
            "UPDATE fact_orders SET customer_sk = "
            "(SELECT customer_sk FROM dim_customer WHERE customer_city = 'otra') "
            "WHERE order_id = 'o1'"
        )
    run_load(dirs["gold"], DSN)
    assert query(CITY_BY_ORDER) == [("o1", "sao paulo"), ("o2", "rio de janeiro")]
    assert query("SELECT count(*) FROM dim_customer") == [(2,)]


def test_cambio_en_hecho_se_actualiza(dirs):
    run_load(dirs["gold"], DSN)
    path = dirs["gold"] / "fact_orders.parquet"
    facts = pl.read_parquet(path).with_columns(
        pl.when(pl.col("order_id") == "o1")
        .then(4)
        .otherwise(pl.col("review_score"))
        .cast(pl.Int8)
        .alias("review_score")
    )
    facts.write_parquet(path)
    s = stats(run_load(dirs["gold"], DSN))
    assert s["fact_orders"] == (0, 1, 0)
    assert query("SELECT review_score FROM fact_orders WHERE order_id = 'o1'") == [(4,)]
