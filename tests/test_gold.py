"""Pruebas del modelo estrella (gold) sobre el mini-Olist de conftest.py."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from olist_etl.extract import run_extract
from olist_etl.gold import ReconciliationError, build_gold, read_silver, reconcile, run_gold
from olist_etl.transform import run_transform


@pytest.fixture
def silver_dir(raw_dir: Path, tmp_path: Path) -> Path:
    run_extract(raw_dir, tmp_path / "bronze")
    run_transform(tmp_path / "bronze", tmp_path / "silver")
    return tmp_path / "silver"


@pytest.fixture
def gold(silver_dir: Path) -> dict[str, pl.DataFrame]:
    return build_gold(read_silver(silver_dir))


def test_granos_de_los_hechos(gold):
    assert gold["fact_order_items"].height == 2  # o1 tiene 2 ítems
    assert gold["fact_orders"].height == 2  # o1 y o2
    assert gold["fact_orders"]["order_id"].is_unique().all()


def test_resumen_del_pedido(gold):
    o1 = gold["fact_orders"].filter(pl.col("order_id") == "o1").row(0, named=True)
    assert o1["items_count"] == 2
    assert o1["items_value"] == pytest.approx(39.99)
    assert o1["payment_value"] == pytest.approx(57.43)
    assert o1["review_score"] == 5
    assert o1["purchase_date_key"] == 20171002
    # 39.99 + 17.44 de flete = 57.43 -> el pago cuadra
    assert o1["has_payment_mismatch"] is False


def test_pedido_cancelado_sin_items(gold):
    o2 = gold["fact_orders"].filter(pl.col("order_id") == "o2").row(0, named=True)
    assert o2["items_count"] == 0
    assert o2["delivered_date_key"] is None


def test_calendario_cubre_todas_las_fechas(gold):
    keys = set(gold["dim_date"]["date_key"].to_list())
    facts = gold["fact_orders"]
    for col in ("purchase_date_key", "delivered_date_key", "estimated_date_key"):
        assert set(facts[col].drop_nulls().to_list()) <= keys


def test_conciliacion_detecta_filas_perdidas(silver_dir):
    silver = read_silver(silver_dir)
    gold = build_gold(silver)
    gold["fact_order_items"] = gold["fact_order_items"].head(1)
    with pytest.raises(ReconciliationError):
        reconcile(silver, gold)


def test_run_gold_escribe_parquet(silver_dir, tmp_path):
    results = run_gold(silver_dir, tmp_path / "gold")
    assert {r.table for r in results} == {
        "dim_date",
        "dim_customer",
        "dim_seller",
        "dim_product",
        "fact_order_items",
        "fact_orders",
    }
    assert all(Path(r.output_path).exists() for r in results)
