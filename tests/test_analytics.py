"""Pruebas de las vistas de analítica y del dashboard, con el mini-Olist en PostgreSQL."""

from __future__ import annotations

import os
from pathlib import Path

import psycopg
import pytest

from olist_etl.config import get_settings
from olist_etl.extract import run_extract
from olist_etl.gold import run_gold
from olist_etl.load import run_load
from olist_etl.transform import run_transform

DSN = os.getenv("OLIST_TEST_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="OLIST_TEST_PG_DSN no definido")
APP = Path(__file__).parents[1] / "dashboard" / "app.py"


@pytest.fixture
def query(raw_dir: Path, tmp_path: Path):
    """Agrega o3 (u1 compra de nuevo en diciembre) y o4 (cancelado) y carga el almacén."""

    def append(file: str, *lines: str) -> None:
        with (raw_dir / file).open("a", encoding="utf-8") as fh:
            fh.writelines(f"{line}\n" for line in lines)

    append("olist_customers_dataset.csv", "c3,u1,22041,rio de janeiro,RJ", "c4,u4,01310,sp,SP")
    append(
        "olist_orders_dataset.csv",
        "o3,c3,delivered,2017-12-05 10:00:00,2017-12-05 11:00:00,2017-12-06 10:00:00,"
        "2017-12-25 10:00:00,2017-12-20 00:00:00",
        "o4,c4,canceled,2017-12-06 10:00:00,,,,2017-12-30 00:00:00",
    )
    append(
        "olist_order_items_dataset.csv",
        "o3,1,p1,s1,2017-12-07 10:00:00,100.00,10.00",
        "o4,1,p1,s1,2017-12-07 10:00:00,500.00,10.00",
    )
    layers = [tmp_path / x for x in ("bronze", "silver", "gold")]
    run_extract(raw_dir, layers[0])
    run_transform(layers[0], layers[1])
    run_gold(layers[1], layers[2])
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS olist_dw CASCADE")
        run_load(layers[2], DSN)
        conn.execute("SET search_path TO olist_dw")
        yield lambda sql: conn.execute(sql).fetchall()


def test_ventas_excluyen_cancelados(query):
    assert query("SELECT month::text, state, orders, gmv::float8 FROM v_sales ORDER BY 1") == [
        ("2017-10-01", "SP", 1, 39.99),
        ("2017-12-01", "RJ", 1, 100.0),
    ]


def test_ventas_por_categoria_suman_lo_mismo(query):
    assert query("SELECT sum(gmv) FROM v_category_sales") == query("SELECT sum(gmv) FROM v_sales")


def test_entregas_tarde(query):
    assert query("SELECT month::text, is_late, orders FROM v_deliveries ORDER BY 1") == [
        ("2017-10-01", False, 1),
        ("2017-12-01", True, 1),
    ]


def test_cohortes_incluyen_meses_sin_recompra(query):
    assert query("SELECT month_number, customers FROM v_cohorts ORDER BY 1") == [
        (0, 1),
        (1, 0),
        (2, 1),
    ]


def test_rfm(query):
    assert query("SELECT frequency, monetary::float8, recency_days, segment FROM v_rfm") == [
        (2, 139.99, 0, "Recurrentes activos")
    ]


def test_todos_los_estados_tienen_region(query):
    from olist_etl.transform import VALID_STATES

    ddl = query("SELECT pg_get_viewdef('v_orders'::regclass)")[0][0]
    assert [s for s in VALID_STATES if f"'{s}'" not in ddl] == []


@pytest.fixture
def app(monkeypatch):
    testing = pytest.importorskip("streamlit.testing.v1")
    import streamlit as st

    def run(dsn: str):
        monkeypatch.setenv("OLIST_PG_DSN", dsn)
        get_settings.cache_clear()
        st.cache_data.clear()
        return testing.AppTest.from_file(str(APP), default_timeout=60).run()

    yield run
    get_settings.cache_clear()


def test_dashboard_muestra_las_tres_vistas(query, app):
    at = app(DSN)
    assert not at.exception
    assert [m.value for m in at.metric][:3] == ["R$ 139,99", "2", "R$ 70,00"]

    at.multiselect[0].select("Sudeste").run()
    assert not at.exception

    at.segmented_control[0].set_value("Entregas").run()
    assert not at.exception
    assert at.metric[1].value == "50,0 %"

    at.segmented_control[0].set_value("Clientes").run()
    assert not at.exception
    assert at.metric[1].value == "100,0 %"


def test_dashboard_sin_base_de_datos_explica_que_hacer(app):
    at = app("postgresql://olist:olist@localhost:1/nada")
    assert not at.exception
    assert "docker compose up -d" in at.error[0].value


def test_dashboard_sin_vistas_explica_que_hacer(app):
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS olist_dw CASCADE")
    at = app(DSN)
    assert not at.exception
    assert "flow --load" in at.error[0].value
