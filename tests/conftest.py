"""Crea un mini-Olist en una carpeta temporal para probar sin el dataset real.

Incluye a propósito los problemas conocidos del origen: BOM en el encabezado de la
traducción, código postal con cero inicial, comentario de reseña con salto de línea,
review_id duplicado y una categoría sin traducción.
"""

from __future__ import annotations

from pathlib import Path

import pytest

FILES = {
    "olist_customers_dataset.csv": (
        "customer_id,customer_unique_id,customer_zip_code_prefix,customer_city,customer_state\n"
        "c1,u1,01310,sao paulo,SP\n"
        "c2,u2,22041,rio de janeiro,RJ\n"
    ),
    "olist_geolocation_dataset.csv": (
        "geolocation_zip_code_prefix,geolocation_lat,geolocation_lng,geolocation_city,geolocation_state\n"
        "01310,-23.56,-46.65,sao paulo,SP\n"
        "01310,-23.56,-46.65,sao paulo,SP\n"
    ),
    "olist_orders_dataset.csv": (
        "order_id,customer_id,order_status,order_purchase_timestamp,order_approved_at,"
        "order_delivered_carrier_date,order_delivered_customer_date,order_estimated_delivery_date\n"
        "o1,c1,delivered,2017-10-02 10:56:33,2017-10-02 11:07:15,2017-10-04 19:55:00,"
        "2017-10-10 21:25:13,2017-10-18 00:00:00\n"
        "o2,c2,canceled,2018-01-15 08:00:00,,,,2018-02-01 00:00:00\n"
    ),
    "olist_order_items_dataset.csv": (
        "order_id,order_item_id,product_id,seller_id,shipping_limit_date,price,freight_value\n"
        "o1,1,p1,s1,2017-10-06 11:07:15,29.99,8.72\n"
        "o1,2,p2,s1,2017-10-06 11:07:15,10.00,8.72\n"
    ),
    "olist_order_payments_dataset.csv": (
        "order_id,payment_sequential,payment_type,payment_installments,payment_value\n"
        "o1,1,credit_card,2,57.43\n"
    ),
    "olist_order_reviews_dataset.csv": (
        "review_id,order_id,review_score,review_comment_title,review_comment_message,"
        "review_creation_date,review_answer_timestamp\n"
        'r1,o1,5,,"Chegou antes\ndo prazo",2017-10-11 00:00:00,2017-10-12 03:43:48\n'
        "r1,o2,1,,,2018-02-02 00:00:00,2018-02-03 10:00:00\n"
    ),
    "olist_products_dataset.csv": (
        "product_id,product_category_name,product_name_lenght,product_description_lenght,"
        "product_photos_qty,product_weight_g,product_length_cm,product_height_cm,product_width_cm\n"
        "p1,perfumaria,40,287,1,225,16,10,14\n"
        "p2,pc_gamer,,,,,,,\n"
    ),
    "olist_sellers_dataset.csv": (
        "seller_id,seller_zip_code_prefix,seller_city,seller_state\ns1,13023,campinas,SP\n"
    ),
    "product_category_name_translation.csv": (
        "﻿product_category_name,product_category_name_english\nperfumaria,perfumery\n"
    ),
}


@pytest.fixture
def raw_dir(tmp_path: Path) -> Path:
    raw = tmp_path / "raw"
    raw.mkdir()
    for name, content in FILES.items():
        (raw / name).write_text(content, encoding="utf-8")
    return raw
