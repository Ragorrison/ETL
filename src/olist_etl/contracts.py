"""Contratos de datos de las 9 tablas de Olist.

Un contrato dice, para cada archivo de origen:
- qué columnas deben venir y con qué tipo se leen,
- cuál es la llave primaria (grano de la tabla),
- qué columnas no pueden venir vacías,
- con qué otras tablas se relaciona (llaves foráneas).

Tenerlo en un solo lugar evita que los tipos y las reglas queden regados por el código.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import polars as pl


@dataclass(frozen=True)
class ForeignKey:
    column: str
    ref_table: str
    ref_column: str


@dataclass(frozen=True)
class TableContract:
    name: str
    file_name: str
    schema: dict[str, pl.DataType]
    primary_key: tuple[str, ...]
    not_null: tuple[str, ...] = ()
    foreign_keys: tuple[ForeignKey, ...] = ()
    datetime_cols: tuple[str, ...] = field(default=())
    # Algunas tablas de Olist traen duplicados conocidos en su llave (reviews, geolocation).
    # Se registran como advertencia y no como error para no frenar el pipeline.
    pk_is_soft: bool = False


DT = pl.Datetime("us")

CONTRACTS: dict[str, TableContract] = {
    c.name: c
    for c in [
        TableContract(
            name="customers",
            file_name="olist_customers_dataset.csv",
            schema={
                "customer_id": pl.String,
                "customer_unique_id": pl.String,
                "customer_zip_code_prefix": pl.String,
                "customer_city": pl.String,
                "customer_state": pl.String,
            },
            primary_key=("customer_id",),
            not_null=("customer_id", "customer_unique_id"),
        ),
        TableContract(
            name="geolocation",
            file_name="olist_geolocation_dataset.csv",
            schema={
                "geolocation_zip_code_prefix": pl.String,
                "geolocation_lat": pl.Float64,
                "geolocation_lng": pl.Float64,
                "geolocation_city": pl.String,
                "geolocation_state": pl.String,
            },
            primary_key=("geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng"),
            pk_is_soft=True,
        ),
        TableContract(
            name="orders",
            file_name="olist_orders_dataset.csv",
            schema={
                "order_id": pl.String,
                "customer_id": pl.String,
                "order_status": pl.String,
                "order_purchase_timestamp": pl.String,
                "order_approved_at": pl.String,
                "order_delivered_carrier_date": pl.String,
                "order_delivered_customer_date": pl.String,
                "order_estimated_delivery_date": pl.String,
            },
            primary_key=("order_id",),
            not_null=("order_id", "customer_id", "order_status", "order_purchase_timestamp"),
            foreign_keys=(ForeignKey("customer_id", "customers", "customer_id"),),
            datetime_cols=(
                "order_purchase_timestamp",
                "order_approved_at",
                "order_delivered_carrier_date",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
            ),
        ),
        TableContract(
            name="order_items",
            file_name="olist_order_items_dataset.csv",
            schema={
                "order_id": pl.String,
                "order_item_id": pl.Int32,
                "product_id": pl.String,
                "seller_id": pl.String,
                "shipping_limit_date": pl.String,
                "price": pl.Float64,
                "freight_value": pl.Float64,
            },
            primary_key=("order_id", "order_item_id"),
            not_null=("order_id", "order_item_id", "product_id", "seller_id", "price"),
            foreign_keys=(
                ForeignKey("order_id", "orders", "order_id"),
                ForeignKey("product_id", "products", "product_id"),
                ForeignKey("seller_id", "sellers", "seller_id"),
            ),
            datetime_cols=("shipping_limit_date",),
        ),
        TableContract(
            name="order_payments",
            file_name="olist_order_payments_dataset.csv",
            schema={
                "order_id": pl.String,
                "payment_sequential": pl.Int32,
                "payment_type": pl.String,
                "payment_installments": pl.Int32,
                "payment_value": pl.Float64,
            },
            primary_key=("order_id", "payment_sequential"),
            not_null=("order_id", "payment_type", "payment_value"),
            foreign_keys=(ForeignKey("order_id", "orders", "order_id"),),
        ),
        TableContract(
            name="order_reviews",
            file_name="olist_order_reviews_dataset.csv",
            schema={
                "review_id": pl.String,
                "order_id": pl.String,
                "review_score": pl.Int8,
                "review_comment_title": pl.String,
                "review_comment_message": pl.String,
                "review_creation_date": pl.String,
                "review_answer_timestamp": pl.String,
            },
            primary_key=("review_id", "order_id"),
            not_null=("review_id", "order_id", "review_score"),
            foreign_keys=(ForeignKey("order_id", "orders", "order_id"),),
            datetime_cols=("review_creation_date", "review_answer_timestamp"),
            pk_is_soft=True,
        ),
        TableContract(
            name="products",
            file_name="olist_products_dataset.csv",
            schema={
                "product_id": pl.String,
                "product_category_name": pl.String,
                # "lenght" viene mal escrito en el origen: se respeta aquí
                # y se corrige en la transformación.
                "product_name_lenght": pl.Int32,
                "product_description_lenght": pl.Int32,
                "product_photos_qty": pl.Int32,
                "product_weight_g": pl.Int32,
                "product_length_cm": pl.Int32,
                "product_height_cm": pl.Int32,
                "product_width_cm": pl.Int32,
            },
            primary_key=("product_id",),
            not_null=("product_id",),
        ),
        TableContract(
            name="sellers",
            file_name="olist_sellers_dataset.csv",
            schema={
                "seller_id": pl.String,
                "seller_zip_code_prefix": pl.String,
                "seller_city": pl.String,
                "seller_state": pl.String,
            },
            primary_key=("seller_id",),
            not_null=("seller_id",),
        ),
        TableContract(
            name="category_translation",
            file_name="product_category_name_translation.csv",
            schema={
                "product_category_name": pl.String,
                "product_category_name_english": pl.String,
            },
            primary_key=("product_category_name",),
            not_null=("product_category_name", "product_category_name_english"),
        ),
    ]
}
