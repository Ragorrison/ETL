"""Genera los CSV de Olist como se habrían visto en una fecha de corte.

El dataset es una foto final, así que por sí solo no permite probar cargas incrementales.
Con cortes sucesivos, los pedidos aparecen, avanzan de estado y reciben pago y reseña.

Simplificación: Olist no trae la fecha de cancelación, así que un pedido cancelado aparece
cancelado desde el día de la compra.
"""

from __future__ import annotations

import logging
import shutil
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from olist_etl.contracts import CONTRACTS
from olist_etl.extract import read_table
from olist_etl.logging_setup import log

logger = logging.getLogger(__name__)

EVENTS = ["order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date"]


def cut_orders(orders: pl.DataFrame, limit: str) -> pl.DataFrame:
    """Pedidos comprados antes de `limit`, sin los eventos que aún no habían ocurrido."""
    # Las fechas son texto AAAA-MM-DD HH:MM:SS: el orden alfabético es el cronológico.
    has_future = pl.any_horizontal([pl.col(c) >= limit for c in EVENTS]).fill_null(False)
    return (
        orders.filter(pl.col("order_purchase_timestamp") < limit)
        .with_columns(has_future.alias("_future"))
        .with_columns([pl.when(pl.col(c) < limit).then(pl.col(c)).alias(c) for c in EVENTS])
        .with_columns(
            pl.when(~pl.col("_future"))
            .then(pl.col("order_status"))
            .when(pl.col("order_delivered_carrier_date").is_not_null())
            .then(pl.lit("shipped"))
            .when(pl.col("order_approved_at").is_not_null())
            .then(pl.lit("approved"))
            .otherwise(pl.lit("created"))
            .alias("order_status")
        )
        .drop("_future")
    )


def run_simulate(raw_dir: Path, out_dir: Path, until: date) -> dict[str, int]:
    """Escribe en `out_dir` los 9 CSV con lo ocurrido hasta el final del día `until`."""
    if out_dir.resolve() == raw_dir.resolve():
        raise ValueError("La simulación no puede escribir sobre los CSV originales")
    limit = (until + timedelta(days=1)).isoformat()
    raw = {
        name: read_table(c, raw_dir / c.file_name)
        for name, c in CONTRACTS.items()
        if name not in ("geolocation", "category_translation")
    }

    orders = cut_orders(raw["orders"], limit)
    # El pago se registra cuando se aprueba.
    unpaid = raw["orders"].filter(pl.col("order_approved_at") >= limit)
    items = raw["order_items"].join(orders, on="order_id", how="semi")
    out = {
        "orders": orders,
        "order_items": items,
        "order_payments": raw["order_payments"]
        .join(orders, on="order_id", how="semi")
        .join(unpaid, on="order_id", how="anti"),
        "order_reviews": raw["order_reviews"]
        .filter(pl.col("review_answer_timestamp") < limit)
        .join(orders, on="order_id", how="semi"),
        "customers": raw["customers"].join(orders, on="customer_id", how="semi"),
        "products": raw["products"].join(items, on="product_id", how="semi"),
        "sellers": raw["sellers"].join(items, on="seller_id", how="semi"),
    }

    out_dir.mkdir(parents=True, exist_ok=True)
    for name, df in out.items():
        df.write_csv(out_dir / CONTRACTS[name].file_name)
    for name in ("geolocation", "category_translation"):
        shutil.copyfile(raw_dir / CONTRACTS[name].file_name, out_dir / CONTRACTS[name].file_name)

    rows = {name: df.height for name, df in out.items()}
    log(logger, "corte simulado", until=until, output=str(out_dir), **rows)
    return rows
