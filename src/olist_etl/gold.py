"""Capa gold: modelo estrella listo para análisis.

Dimensiones (una fila por llave natural, salvo dim_customer):
- dim_date      -> calendario con llave entera AAAAMMDD
- dim_customer  -> la persona (customer_unique_id), no el customer_id de cada pedido, con una
  fila por cada dirección que ha usado
- dim_seller    -> vendedor con su ubicación
- dim_product   -> producto con categoría traducida y medidas

Hechos:
- fact_order_items -> grano: un ítem de un pedido (order_id + order_item_id)
- fact_orders      -> grano: un pedido, con pagos, reseña y tiempos de entrega ya resumidos

El historial de direcciones de los clientes sale de sus pedidos. Vendedores y productos salen
como "foto actual", porque el origen no dice cuándo cambiaron: su historial (SCD tipo 2) lo arma
la carga a PostgreSQL comparando la foto contra lo que ya hay en el almacén (ver load.py).

Los hechos se calculan solo para los pedidos nuevos o modificados y se unen a los que ya
estaban en gold. Las dimensiones se calculan completas: son pequeñas y dependen de todo el
historial (por ejemplo, el número de pedidos de un cliente).
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import polars as pl

from olist_etl.incremental import diff, empty_state, order_fingerprints
from olist_etl.logging_setup import log

logger = logging.getLogger(__name__)

SILVER_TABLES = (
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "customers",
    "sellers",
    "products",
    "geolocation",
)

FACT_KEYS = {"fact_order_items": ["order_id", "order_item_id"], "fact_orders": ["order_id"]}
STATE_NAME = "_order_state.parquet"

# Vigencia de la primera y de la última versión de una dimensión con historial.
FIRST_VERSION = datetime(1900, 1, 1)
OPEN_VERSION = datetime(9999, 12, 31)

# Diferencia máxima (en reales) aceptada entre lo pagado y lo cobrado en ítems + flete.
PAYMENT_TOLERANCE = 1.0


class ReconciliationError(Exception):
    """Gold no cuadra con silver: algo se perdió o se duplicó en el modelo."""


@dataclass
class GoldResult:
    table: str
    rows: int
    output_path: str


def date_key(col: str) -> pl.Expr:
    """2017-10-02 14:30 -> 20171002 (entero). Nulo si la fecha es nula."""
    return pl.col(col).dt.strftime("%Y%m%d").cast(pl.Int32)


# --------------------------------------------------------------------------- dimensiones


def build_dim_date(orders: pl.DataFrame) -> pl.DataFrame:
    cols = [
        "order_purchase_timestamp",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
    bounds = orders.select(
        pl.min_horizontal([pl.col(c).min() for c in cols]).alias("start"),
        pl.max_horizontal([pl.col(c).max() for c in cols]).alias("end"),
    ).row(0)
    days = pl.date_range(bounds[0].date(), bounds[1].date(), interval="1d", eager=True)
    return (
        pl.DataFrame({"date": days})
        .with_columns(
            pl.col("date").dt.strftime("%Y%m%d").cast(pl.Int32).alias("date_key"),
            pl.col("date").dt.year().alias("year"),
            pl.col("date").dt.quarter().alias("quarter"),
            pl.col("date").dt.month().alias("month"),
            pl.col("date").dt.strftime("%B").alias("month_name"),
            pl.col("date").dt.strftime("%Y-%m").alias("year_month"),
            pl.col("date").dt.day().alias("day"),
            pl.col("date").dt.weekday().alias("day_of_week"),  # 1 = lunes
            pl.col("date").dt.strftime("%A").alias("day_name"),
            (pl.col("date").dt.weekday() >= 6).alias("is_weekend"),
        )
        .select(
            "date_key",
            "date",
            "year",
            "quarter",
            "month",
            "month_name",
            "year_month",
            "day",
            "day_of_week",
            "day_name",
            "is_weekend",
        )
    )


def build_dim_customer(
    customers: pl.DataFrame, orders: pl.DataFrame, geo: pl.DataFrame
) -> pl.DataFrame:
    """Una fila por persona y dirección, en el orden en que las fue usando.

    Cada pedido trae la dirección de esa compra, así que el historial sale de los datos: una
    versión vale desde el primer pedido con esa dirección hasta que aparece otra distinta.
    """
    address = ["customer_zip_code_prefix", "customer_city", "customer_state"]
    person = "customer_unique_id"
    purchases = (
        customers.join(
            orders.select("customer_id", "order_purchase_timestamp"), on="customer_id", how="left"
        )
        .sort(person, "order_purchase_timestamp", "customer_id")
        .with_columns(
            pl.col("customer_id").n_unique().over(person).alias("orders_count"),
            pl.col("order_purchase_timestamp").min().over(person).alias("first_purchase_at"),
        )
    )
    is_first = pl.col(person).ne_missing(pl.col(person).shift())
    moved = pl.any_horizontal([pl.col(c).ne_missing(pl.col(c).shift()) for c in address])
    return (
        purchases.with_columns(is_first.alias("is_first"))
        .filter(pl.col("is_first") | moved)
        .with_columns(
            pl.when("is_first")
            .then(pl.lit(FIRST_VERSION))
            .otherwise("order_purchase_timestamp")
            .alias("valid_from")
        )
        .with_columns(
            pl.col("valid_from").shift(-1).over(person).fill_null(OPEN_VERSION).alias("valid_to")
        )
        .with_columns((pl.col("valid_to") == OPEN_VERSION).alias("is_current"))
        .join(
            geo.select(
                pl.col("geolocation_zip_code_prefix").alias("customer_zip_code_prefix"),
                pl.col("geolocation_lat").alias("customer_lat"),
                pl.col("geolocation_lng").alias("customer_lng"),
            ),
            on="customer_zip_code_prefix",
            how="left",
        )
        .select(
            person,
            *address,
            "customer_lat",
            "customer_lng",
            "first_purchase_at",
            "orders_count",
            "valid_from",
            "valid_to",
            "is_current",
        )
        .sort(person, "valid_from")
    )


def build_dim_seller(sellers: pl.DataFrame, geo: pl.DataFrame) -> pl.DataFrame:
    return (
        sellers.join(
            geo.select(
                pl.col("geolocation_zip_code_prefix").alias("seller_zip_code_prefix"),
                pl.col("geolocation_lat").alias("seller_lat"),
                pl.col("geolocation_lng").alias("seller_lng"),
            ),
            on="seller_zip_code_prefix",
            how="left",
        )
        .select(
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
            "seller_lat",
            "seller_lng",
        )
        .sort("seller_id")
    )


def build_dim_product(products: pl.DataFrame) -> pl.DataFrame:
    return products.select(
        "product_id",
        "product_category_name",
        "product_category_name_english",
        "product_name_length",
        "product_description_length",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
        "product_volume_cm3",
    ).sort("product_id")


# --------------------------------------------------------------------------------- hechos


def _customer_map(customers: pl.DataFrame) -> pl.DataFrame:
    return customers.select("customer_id", "customer_unique_id")


def build_fact_order_items(
    items: pl.DataFrame, orders: pl.DataFrame, customers: pl.DataFrame
) -> pl.DataFrame:
    return (
        items.join(
            orders.select("order_id", "customer_id", "order_status", "order_purchase_timestamp"),
            on="order_id",
            how="left",
        )
        .join(_customer_map(customers), on="customer_id", how="left")
        .with_columns(date_key("order_purchase_timestamp").alias("purchase_date_key"))
        .select(
            "order_id",
            "order_item_id",
            "customer_unique_id",
            "seller_id",
            "product_id",
            "purchase_date_key",
            "order_purchase_timestamp",
            "order_status",
            "shipping_limit_date",
            "price",
            "freight_value",
            "item_total_value",
        )
        .sort("order_id", "order_item_id")
    )


def build_fact_orders(
    orders: pl.DataFrame,
    items: pl.DataFrame,
    payments: pl.DataFrame,
    reviews: pl.DataFrame,
    customers: pl.DataFrame,
) -> pl.DataFrame:
    item_totals = items.group_by("order_id").agg(
        pl.len().alias("items_count"),
        pl.col("seller_id").n_unique().alias("sellers_count"),
        pl.col("price").sum().round(2).alias("items_value"),
        pl.col("freight_value").sum().round(2).alias("freight_value"),
    )
    payment_totals = (
        # El segundo criterio desempata: sin él, el resultado dependería del orden de las filas.
        payments.sort("payment_value", "payment_sequential", descending=[True, False])
        .group_by("order_id")
        .agg(
            pl.col("payment_value").sum().round(2).alias("payment_value"),
            pl.col("payment_installments").max().alias("max_installments"),
            pl.col("payment_type").first().alias("main_payment_type"),
            pl.len().alias("payments_count"),
        )
    )
    # Un pedido puede tener varias reseñas: queda la respondida más recientemente.
    last_review = (
        reviews.sort("review_answer_timestamp", "review_id", nulls_last=False)
        .group_by("order_id")
        .agg(pl.col("review_score").last(), pl.col("has_comment").last())
    )
    return (
        orders.join(_customer_map(customers), on="customer_id", how="left")
        .join(item_totals, on="order_id", how="left")
        .join(payment_totals, on="order_id", how="left")
        .join(last_review, on="order_id", how="left")
        .with_columns(
            date_key("order_purchase_timestamp").alias("purchase_date_key"),
            date_key("order_delivered_customer_date").alias("delivered_date_key"),
            date_key("order_estimated_delivery_date").alias("estimated_date_key"),
            pl.col("items_count").fill_null(0).cast(pl.Int32),
            (
                (
                    pl.col("payment_value")
                    - pl.col("items_value").fill_null(0)
                    - pl.col("freight_value").fill_null(0)
                ).abs()
                > PAYMENT_TOLERANCE
            )
            .fill_null(False)
            .alias("has_payment_mismatch"),
        )
        .select(
            "order_id",
            "customer_unique_id",
            "purchase_date_key",
            "delivered_date_key",
            "estimated_date_key",
            "order_status",
            "order_purchase_timestamp",
            "items_count",
            "sellers_count",
            "items_value",
            "freight_value",
            "payment_value",
            "payments_count",
            "max_installments",
            "main_payment_type",
            "review_score",
            "has_comment",
            "approval_hours",
            "delivery_days",
            "estimated_delivery_days",
            "is_late",
            "has_date_inconsistency",
            "has_payment_mismatch",
        )
        .sort("order_id")
    )


# -------------------------------------------------------------------------- conciliación


def reconcile(silver: dict[str, pl.DataFrame], gold: dict[str, pl.DataFrame]) -> dict:
    """Comprueba que el modelo estrella no pierda ni duplique filas ni dinero."""
    checks = {
        "pedidos": (silver["orders"].height, gold["fact_orders"].height),
        "items": (silver["order_items"].height, gold["fact_order_items"].height),
        "personas": (
            silver["customers"]["customer_unique_id"].n_unique(),
            gold["dim_customer"].filter("is_current").height,
        ),
        "ventas_centavos": (
            round(silver["order_items"]["price"].sum() * 100),
            round(gold["fact_order_items"]["price"].sum() * 100),
        ),
        "pagos_centavos": (
            round(silver["order_payments"]["payment_value"].sum() * 100),
            round(gold["fact_orders"]["payment_value"].sum() * 100),
        ),
    }
    failed = {k: v for k, v in checks.items() if v[0] != v[1]}
    if failed:
        raise ReconciliationError(f"Gold no cuadra con silver: {failed}")

    orphans = {
        "items_sin_producto": gold["fact_order_items"]
        .join(gold["dim_product"], on="product_id", how="anti")
        .height,
        "items_sin_vendedor": gold["fact_order_items"]
        .join(gold["dim_seller"], on="seller_id", how="anti")
        .height,
        "pedidos_sin_cliente": gold["fact_orders"]
        .join(gold["dim_customer"], on="customer_unique_id", how="anti")
        .height,
        "pedidos_sin_fecha": gold["fact_orders"]
        .join(gold["dim_date"], left_on="purchase_date_key", right_on="date_key", how="anti")
        .height,
    }
    if any(orphans.values()):
        raise ReconciliationError(f"Llaves huérfanas en gold: {orphans}")
    return {k: v[1] for k, v in checks.items()}


# ------------------------------------------------------------------------------ orquesta


def build_dims(silver: dict[str, pl.DataFrame]) -> dict[str, pl.DataFrame]:
    s = silver
    return {
        "dim_date": build_dim_date(s["orders"]),
        "dim_customer": build_dim_customer(s["customers"], s["orders"], s["geolocation"]),
        "dim_seller": build_dim_seller(s["sellers"], s["geolocation"]),
        "dim_product": build_dim_product(s["products"]),
    }


def build_facts(silver: dict[str, pl.DataFrame]) -> dict[str, pl.DataFrame]:
    s = silver
    return {
        "fact_order_items": build_fact_order_items(s["order_items"], s["orders"], s["customers"]),
        "fact_orders": build_fact_orders(
            s["orders"], s["order_items"], s["order_payments"], s["order_reviews"], s["customers"]
        ),
    }


def build_gold(silver: dict[str, pl.DataFrame]) -> dict[str, pl.DataFrame]:
    """Modelo completo, calculado desde cero."""
    return {**build_dims(silver), **build_facts(silver)}


def silver_fingerprints(silver: dict[str, pl.DataFrame]) -> pl.DataFrame:
    """Huella de todo lo que usan los hechos de cada pedido, incluida la persona que compró."""
    orders = silver["orders"].join(_customer_map(silver["customers"]), on="customer_id", how="left")
    return order_fingerprints(
        orders, silver["order_items"], silver["order_payments"], silver["order_reviews"]
    )


def read_state(gold_dir: Path, logic: str) -> pl.DataFrame:
    """Huellas de los pedidos que ya están en gold, o vacío si hay que calcularlo todo."""
    needed = [gold_dir / STATE_NAME, *(gold_dir / f"{t}.parquet" for t in FACT_KEYS)]
    if not all(p.exists() for p in needed):
        return empty_state()
    state = pl.read_parquet(needed[0])
    # Si cambió el código de este módulo, los hechos anteriores pueden estar desactualizados.
    if state.filter(pl.col("logic") != logic).height:
        log(logger, "cambió la lógica de gold, se recalculan todos los pedidos")
        return empty_state()
    return state.select("order_id", "fingerprint")


def build_facts_incremental(
    silver: dict[str, pl.DataFrame], gold_dir: Path, current: pl.DataFrame, previous: pl.DataFrame
) -> dict[str, pl.DataFrame]:
    """Calcula los hechos de los pedidos que cambiaron y conserva los demás."""
    changes = diff(current, previous)
    log(
        logger,
        "pedidos por procesar en gold",
        nuevos=len(changes.new),
        modificados=len(changes.modified),
        sin_cambios=current.height - len(changes.new) - len(changes.modified),
    )
    if previous.is_empty():
        return build_facts(silver)

    ids = changes.to_process
    by_order = ("orders", "order_items", "order_payments", "order_reviews")
    subset = {
        **silver,
        **{t: silver[t].join(ids, on="order_id", how="semi") for t in by_order},
    }
    unchanged = current.join(ids, on="order_id", how="anti")
    return {
        name: pl.concat(
            [
                pl.read_parquet(gold_dir / f"{name}.parquet").join(
                    unchanged, on="order_id", how="semi"
                ),
                df,
            ]
        ).sort(FACT_KEYS[name])
        for name, df in build_facts(subset).items()
    }


def _write(df: pl.DataFrame, path: Path) -> None:
    tmp = path.with_suffix(".parquet.tmp")
    df.write_parquet(tmp, compression="zstd")
    tmp.replace(path)


def read_silver(silver_dir: Path) -> dict[str, pl.DataFrame]:
    missing = [t for t in SILVER_TABLES if not (silver_dir / f"{t}.parquet").exists()]
    if missing:
        raise FileNotFoundError(
            f"Faltan tablas en silver: {missing}. Corre primero: python -m olist_etl transform"
        )
    return {t: pl.read_parquet(silver_dir / f"{t}.parquet") for t in SILVER_TABLES}


def run_gold(silver_dir: Path, gold_dir: Path, force: bool = False) -> list[GoldResult]:
    """Con `force` recalcula todos los pedidos, no solo los que cambiaron."""
    gold_dir.mkdir(parents=True, exist_ok=True)
    silver = read_silver(silver_dir)
    logic = hashlib.md5(Path(__file__).read_bytes()).hexdigest()
    current = silver_fingerprints(silver)
    previous = empty_state() if force else read_state(gold_dir, logic)
    gold = {
        **build_dims(silver),
        **build_facts_incremental(silver, gold_dir, current, previous),
    }
    totals = reconcile(silver, gold)
    log(logger, "conciliación silver vs gold correcta", **totals)

    results = []
    for name, df in gold.items():
        out = gold_dir / f"{name}.parquet"
        _write(df, out)
        results.append(GoldResult(name, df.height, str(out)))
        log(logger, "tabla gold escrita", table=name, rows=df.height)
    # Al final: si algo falló antes, la próxima corrida vuelve a procesar estos pedidos.
    _write(current.with_columns(pl.lit(logic).alias("logic")), gold_dir / STATE_NAME)
    return results
