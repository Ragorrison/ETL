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


def test_scd2_cambio_de_direccion_crea_version(dirs):
    run_load(dirs["gold"], DSN)

    # El cliente u1 se muda a Campinas: cambia un atributo tipo 2.
    path = dirs["silver"] / "customers.parquet"
    customers = pl.read_parquet(path).with_columns(
        pl.when(pl.col("customer_unique_id") == "u1")
        .then(pl.lit("campinas"))
        .otherwise(pl.col("customer_city"))
        .alias("customer_city")
    )
    customers.write_parquet(path)
    run_gold(dirs["silver"], dirs["gold"])

    s = stats(run_load(dirs["gold"], DSN))
    assert s["dim_customer"] == (1, 0, 1)  # 1 versión cerrada, 1 nueva
    versions = query(
        "SELECT customer_city, is_current, valid_to < '9999-12-31' AS closed "
        "FROM dim_customer WHERE customer_unique_id = 'u1' ORDER BY customer_sk"
    )
    assert versions == [("sao paulo", False, True), ("campinas", True, False)]

    # El pedido de 2017 sigue apuntando a la dirección que tenía cuando compró.
    city_at_purchase = query(
        "SELECT c.customer_city FROM fact_orders f "
        "JOIN dim_customer c USING (customer_sk) WHERE f.order_id = 'o1'"
    )
    assert city_at_purchase == [("sao paulo",)]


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
