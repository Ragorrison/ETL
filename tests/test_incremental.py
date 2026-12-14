"""Pruebas de las cargas incrementales: detectar cambios, no perder nada, no repetir trabajo."""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path

import polars as pl
import psycopg
import pytest
from polars.testing import assert_frame_equal

from olist_etl import load as load_mod
from olist_etl.contracts import CONTRACTS
from olist_etl.extract import read_table, run_extract
from olist_etl.gold import build_facts, read_silver, run_gold
from olist_etl.incremental import diff, order_fingerprints
from olist_etl.simulate import run_simulate
from olist_etl.transform import run_transform

DSN = os.getenv("OLIST_TEST_PG_DSN")
needs_pg = pytest.mark.skipif(not DSN, reason="OLIST_TEST_PG_DSN no definido")

# o1 se compra el 2017-10-02, se envía el 10-04 y se entrega el 10-10; o2 es de 2018.
EN_CAMINO = date(2017, 10, 5)
COMPLETO = date(2018, 12, 31)


@pytest.fixture
def pipeline(raw_dir: Path, tmp_path: Path):
    """Función que deja gold como se vería en una fecha de corte."""

    def run(until: date) -> Path:
        run_simulate(raw_dir, tmp_path / "sim", until)
        run_extract(tmp_path / "sim", tmp_path / "bronze")
        run_transform(tmp_path / "bronze", tmp_path / "silver")
        run_gold(tmp_path / "silver", tmp_path / "gold")
        return tmp_path / "gold"

    return run


@pytest.fixture
def warehouse():
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS olist_dw CASCADE")
        yield lambda sql: conn.execute(sql).fetchall()


def staged(results) -> dict[str, int]:
    return {r.table: r.rows_staged for r in results if r.table.startswith("fact_")}


# --------------------------------------------------------------------------------- huellas


def test_huella_ignora_orden_y_linaje():
    a = pl.DataFrame({"order_id": ["x", "x", "y"], "v": [1, 2, 3], "_batch_id": ["1"] * 3})
    b = a.reverse().with_columns(pl.lit("2").alias("_batch_id"))
    assert_frame_equal(order_fingerprints(a), order_fingerprints(b))


def test_huella_distingue_nulo_de_vacio():
    a = pl.DataFrame({"order_id": ["x"], "v": [None]}, schema_overrides={"v": pl.String})
    b = pl.DataFrame({"order_id": ["x"], "v": [""]})
    assert diff(order_fingerprints(a), order_fingerprints(b)).modified == ["x"]


def test_diff_clasifica_los_pedidos():
    previous = pl.DataFrame({"order_id": ["igual", "cambia", "falta"], "fingerprint": list("abc")})
    current = pl.DataFrame({"order_id": ["igual", "cambia", "nuevo"], "fingerprint": list("axd")})
    changes = diff(current, previous)
    assert (changes.new, changes.modified, changes.missing) == (["nuevo"], ["cambia"], ["falta"])


# ------------------------------------------------------------------------------ simulación


def test_corte_oculta_lo_que_no_ha_pasado(raw_dir, tmp_path):
    rows = run_simulate(raw_dir, tmp_path / "sim", EN_CAMINO)
    contract = CONTRACTS["orders"]
    order = read_table(contract, tmp_path / "sim" / contract.file_name).row(0, named=True)
    assert rows["orders"] == 1
    assert rows["order_reviews"] == 0
    assert order["order_status"] == "shipped"
    assert order["order_delivered_customer_date"] is None


def test_corte_final_es_igual_al_original(raw_dir, tmp_path):
    run_simulate(raw_dir, tmp_path / "sim", COMPLETO)
    for c in CONTRACTS.values():
        assert_frame_equal(
            read_table(c, raw_dir / c.file_name), read_table(c, tmp_path / "sim" / c.file_name)
        )


def test_simulacion_no_pisa_los_originales(raw_dir):
    with pytest.raises(ValueError):
        run_simulate(raw_dir, raw_dir, COMPLETO)


# ------------------------------------------------------------------------------------ gold


def test_gold_por_partes_es_igual_al_completo(pipeline, tmp_path):
    pipeline(EN_CAMINO)
    gold_dir = pipeline(COMPLETO)
    for name, expected in build_facts(read_silver(tmp_path / "silver")).items():
        assert_frame_equal(pl.read_parquet(gold_dir / f"{name}.parquet"), expected)


# ----------------------------------------------------------------------------------- carga


@needs_pg
def test_solo_se_cargan_los_pedidos_que_cambiaron(pipeline, warehouse):
    load_mod.run_load(pipeline(EN_CAMINO), DSN)
    gold_dir = pipeline(COMPLETO)
    results = load_mod.run_load(gold_dir, DSN)
    orders = next(r for r in results if r.table == "fact_orders")
    assert (orders.inserted, orders.updated) == (1, 1)  # o2 es nuevo y o1 ya se entregó
    assert warehouse("SELECT order_status FROM olist_dw.fact_orders WHERE order_id = 'o1'") == [
        ("delivered",)
    ]
    assert staged(load_mod.run_load(gold_dir, DSN)) == {"fact_order_items": 0, "fact_orders": 0}
    forced = load_mod.run_load(gold_dir, DSN, force=True)
    assert staged(forced) == {"fact_order_items": 2, "fact_orders": 2}


@needs_pg
def test_carga_fallida_se_retoma(pipeline, warehouse, monkeypatch):
    load_mod.run_load(pipeline(EN_CAMINO), DSN)
    gold_dir = pipeline(COMPLETO)

    def fail(*args):
        raise load_mod.LoadIntegrityError("fallo simulado")

    with monkeypatch.context() as m:
        m.setattr(load_mod, "reconcile_warehouse", fail)
        with pytest.raises(load_mod.LoadIntegrityError):
            load_mod.run_load(gold_dir, DSN)
    assert warehouse("SELECT count(*) FROM olist_dw.fact_orders") == [(1,)]

    assert staged(load_mod.run_load(gold_dir, DSN))["fact_orders"] == 2
    assert warehouse("SELECT count(*) FROM olist_dw.fact_orders") == [(2,)]


@needs_pg
def test_pedido_que_desaparece_se_conserva_y_se_marca(pipeline, warehouse):
    missing = "SELECT order_id FROM olist_dw.etl_order_state WHERE missing_since IS NOT NULL"
    load_mod.run_load(pipeline(COMPLETO), DSN)
    load_mod.run_load(pipeline(EN_CAMINO), DSN)  # o2 ya no viene
    assert warehouse("SELECT count(*) FROM olist_dw.fact_orders") == [(2,)]
    assert warehouse(missing) == [("o2",)]

    load_mod.run_load(pipeline(COMPLETO), DSN)
    assert warehouse(missing) == []
