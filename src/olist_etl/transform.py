"""Transformación: capa bronze -> capa silver.

Silver es la versión limpia y tipada de cada tabla, todavía con el mismo grano del origen.
Aquí se resuelven los problemas que la fase de calidad dejó como advertencias:

- fechas como texto -> Datetime real;
- pagos con 0 cuotas -> 1 cuota (se marca la fila corregida);
- columnas mal escritas en el origen ("lenght") -> nombre correcto;
- categorías sin traducción -> traducción manual documentada;
- texto de ciudades con tildes, mayúsculas y espacios -> forma normalizada;
- geolocalización con filas repetidas -> una sola coordenada por código postal;
- reseñas repetidas -> una fila por llave (review_id, order_id).

Cada tabla conserva el linaje de bronze (_batch_id, _source_file) y agrega _silver_at.
"""

from __future__ import annotations

import logging
import unicodedata
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from olist_etl.logging_setup import log

logger = logging.getLogger(__name__)

DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"
LINEAGE_COLS = ["_batch_id", "_source_file"]

# Límites aproximados de Brasil. Olist trae algunas coordenadas fuera del país (errores
# de captura); se descartan antes de calcular la coordenada de cada código postal.
BRAZIL_LAT = (-33.75, 5.27)
BRAZIL_LNG = (-73.99, -34.79)

# Las dos categorías que faltan en product_category_name_translation.csv.
MISSING_TRANSLATIONS = {
    "pc_gamer": "pc_gamer",
    "portateis_cozinha_e_preparadores_de_alimentos": "portable_kitchen_and_food_preparers",
}

VALID_STATES = [
    "AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO", "MA", "MG", "MS", "MT", "PA",
    "PB", "PE", "PI", "PR", "RJ", "RN", "RO", "RR", "RS", "SC", "SE", "SP", "TO",
]  # fmt: skip


@dataclass
class TransformResult:
    table: str
    rows_in: int
    rows_out: int
    output_path: str


# --------------------------------------------------------------------------- utilidades


def strip_accents(text: str | None) -> str | None:
    if text is None:
        return None
    normalized = unicodedata.normalize("NFKD", text)
    return "".join(ch for ch in normalized if not unicodedata.combining(ch))


def normalize_city(col: str) -> pl.Expr:
    """'São Paulo ' y 'sao paulo' quedan iguales: sin tildes, minúsculas y un solo espacio."""
    return (
        pl.col(col)
        .map_elements(strip_accents, return_dtype=pl.String)
        .str.to_lowercase()
        .str.replace_all(r"\s+", " ")
        .str.strip_chars()
        .alias(col)
    )


def to_datetime(*cols: str) -> list[pl.Expr]:
    return [pl.col(c).str.to_datetime(DATETIME_FORMAT, strict=False) for c in cols]


def _days(end: str, start: str) -> pl.Expr:
    return (pl.col(end) - pl.col(start)).dt.total_seconds() / 86_400


# ------------------------------------------------------------------------- tablas silver


def silver_orders(df: pl.DataFrame) -> pl.DataFrame:
    dates = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
    return df.with_columns(to_datetime(*dates)).with_columns(
        _days("order_approved_at", "order_purchase_timestamp")
        .mul(24)
        .round(2)
        .alias("approval_hours"),
        _days("order_delivered_customer_date", "order_purchase_timestamp")
        .round(2)
        .alias("delivery_days"),
        _days("order_estimated_delivery_date", "order_purchase_timestamp")
        .round(2)
        .alias("estimated_delivery_days"),
        (pl.col("order_delivered_customer_date") > pl.col("order_estimated_delivery_date")).alias(
            "is_late"
        ),
        # Secuencia imposible: entregado al cliente antes de salir con la transportadora,
        # o aprobado antes de la compra. No se borra: se marca para que el análisis decida.
        (
            (pl.col("order_delivered_customer_date") < pl.col("order_delivered_carrier_date"))
            | (pl.col("order_approved_at") < pl.col("order_purchase_timestamp"))
        )
        .fill_null(False)
        .alias("has_date_inconsistency"),
    )


def silver_order_items(df: pl.DataFrame) -> pl.DataFrame:
    return df.with_columns(
        to_datetime("shipping_limit_date")
        + [(pl.col("price") + pl.col("freight_value")).round(2).alias("item_total_value")]
    )


def silver_order_payments(df: pl.DataFrame) -> pl.DataFrame:
    return df.with_columns(
        (pl.col("payment_installments") < 1).alias("installments_fixed"),
        pl.when(pl.col("payment_installments") < 1)
        .then(1)
        .otherwise(pl.col("payment_installments"))
        .cast(pl.Int32)
        .alias("payment_installments"),
    )


def silver_order_reviews(df: pl.DataFrame) -> pl.DataFrame:
    """Una fila por (review_id, order_id); si se repite, queda la respuesta más reciente."""
    return (
        df.with_columns(
            to_datetime("review_creation_date", "review_answer_timestamp")
            + [
                pl.col("review_comment_title").str.strip_chars(),
                pl.col("review_comment_message").str.replace_all(r"[\r\n]+", " ").str.strip_chars(),
            ]
        )
        .with_columns(
            pl.col("review_comment_message").is_not_null().alias("has_comment"),
            _days("review_answer_timestamp", "review_creation_date").round(2).alias("answer_days"),
        )
        .sort("review_answer_timestamp", nulls_last=True)
        .unique(subset=["review_id", "order_id"], keep="last", maintain_order=True)
    )


def silver_customers(df: pl.DataFrame) -> pl.DataFrame:
    return df.with_columns(
        normalize_city("customer_city"),
        pl.col("customer_state").str.to_uppercase(),
        pl.col("customer_zip_code_prefix").str.zfill(5),
    )


def silver_sellers(df: pl.DataFrame) -> pl.DataFrame:
    return df.with_columns(
        normalize_city("seller_city"),
        pl.col("seller_state").str.to_uppercase(),
        pl.col("seller_zip_code_prefix").str.zfill(5),
    )


def silver_category_translation(df: pl.DataFrame) -> pl.DataFrame:
    extra = pl.DataFrame(
        {
            "product_category_name": list(MISSING_TRANSLATIONS),
            "product_category_name_english": list(MISSING_TRANSLATIONS.values()),
        }
    )
    base = df.select("product_category_name", "product_category_name_english")
    return pl.concat(
        [
            base.with_columns(pl.lit(False).alias("is_manual")),
            extra.with_columns(pl.lit(True).alias("is_manual")),
        ]
    ).unique(subset="product_category_name", keep="first", maintain_order=True)


def silver_products(df: pl.DataFrame, translation: pl.DataFrame) -> pl.DataFrame:
    return (
        df.rename(
            {
                "product_name_lenght": "product_name_length",
                "product_description_lenght": "product_description_length",
            }
        )
        .join(
            translation.select("product_category_name", "product_category_name_english"),
            on="product_category_name",
            how="left",
        )
        .with_columns(
            pl.col("product_category_name").fill_null("sem_categoria"),
            pl.col("product_category_name_english").fill_null("unknown"),
            (
                pl.col("product_length_cm")
                * pl.col("product_height_cm")
                * pl.col("product_width_cm")
            ).alias("product_volume_cm3"),
        )
    )


def silver_geolocation(df: pl.DataFrame) -> pl.DataFrame:
    """Una coordenada por código postal: mediana de los puntos dentro de Brasil."""
    lat, lng = pl.col("geolocation_lat"), pl.col("geolocation_lng")
    clean = (
        df.unique(
            subset=[
                "geolocation_zip_code_prefix",
                "geolocation_lat",
                "geolocation_lng",
                "geolocation_city",
                "geolocation_state",
            ]
        )
        .filter(lat.is_between(*BRAZIL_LAT) & lng.is_between(*BRAZIL_LNG))
        .with_columns(
            normalize_city("geolocation_city"),
            pl.col("geolocation_zip_code_prefix").str.zfill(5),
        )
    )
    return (
        clean.group_by("geolocation_zip_code_prefix")
        .agg(
            lat.median().round(6).alias("geolocation_lat"),
            lng.median().round(6).alias("geolocation_lng"),
            pl.col("geolocation_city").mode().sort().first().alias("geolocation_city"),
            pl.col("geolocation_state").mode().sort().first().alias("geolocation_state"),
            pl.len().alias("points_used"),
            pl.col("_batch_id").first(),
            pl.col("_source_file").first(),
        )
        .sort("geolocation_zip_code_prefix")
    )


# ------------------------------------------------------------------------------ orquesta

SIMPLE: dict[str, Callable[[pl.DataFrame], pl.DataFrame]] = {
    "orders": silver_orders,
    "order_items": silver_order_items,
    "order_payments": silver_order_payments,
    "order_reviews": silver_order_reviews,
    "customers": silver_customers,
    "sellers": silver_sellers,
    "geolocation": silver_geolocation,
    "category_translation": silver_category_translation,
}


def _write(df: pl.DataFrame, path: Path) -> None:
    tmp = path.with_suffix(".parquet.tmp")
    df.write_parquet(tmp, compression="zstd")
    tmp.replace(path)


def run_transform(bronze_dir: Path, silver_dir: Path) -> list[TransformResult]:
    silver_dir.mkdir(parents=True, exist_ok=True)
    now = datetime.now(UTC)
    bronze = {p.stem: pl.read_parquet(p) for p in sorted(bronze_dir.glob("*.parquet"))}
    missing = (set(SIMPLE) | {"products"}) - set(bronze)
    if missing:
        raise FileNotFoundError(
            f"Faltan tablas en bronze: {sorted(missing)}. "
            "Corre primero: python -m olist_etl extract"
        )

    silver: dict[str, pl.DataFrame] = {name: fn(bronze[name]) for name, fn in SIMPLE.items()}
    silver["products"] = silver_products(bronze["products"], silver["category_translation"])

    results = []
    for name, df in silver.items():
        keep_lineage = [c for c in LINEAGE_COLS if c in df.columns]
        df = df.select(
            [c for c in df.columns if not c.startswith("_")] + keep_lineage
        ).with_columns(pl.lit(now).alias("_silver_at"))
        out = silver_dir / f"{name}.parquet"
        _write(df, out)
        results.append(TransformResult(name, bronze[name].height, df.height, str(out)))
        log(
            logger,
            "tabla silver escrita",
            table=name,
            rows_in=bronze[name].height,
            rows_out=df.height,
        )
    return results


def format_results(results: list[TransformResult]) -> str:
    lines = [f"{'tabla':<22}{'bronze':>12}{'silver':>12}"]
    lines += [f"{r.table:<22}{r.rows_in:>12,}{r.rows_out:>12,}" for r in results]
    return "\n".join(lines)
