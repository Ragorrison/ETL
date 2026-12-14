"""Detección de cambios por pedido, la base de las cargas incrementales.

Filtrar por "fecha de compra posterior a la última carga" no sirve aquí: un pedido de junio
se entrega en julio y recibe su reseña en agosto. En su lugar, cada pedido tiene una huella
con todo su contenido, y se procesa si la huella es nueva o distinta a la ya procesada.

Gold y la carga guardan cada una sus propias huellas, y solo al terminar bien. Si una etapa
falla, sus huellas no avanzan y la corrida siguiente retoma los mismos pedidos.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

import polars as pl

STATE_SCHEMA = {"order_id": pl.String, "fingerprint": pl.String}


@dataclass(frozen=True)
class Changes:
    new: list[str]
    modified: list[str]
    missing: list[str]  # ya procesados que no vienen en los datos actuales

    @property
    def to_process(self) -> pl.DataFrame:
        return pl.DataFrame({"order_id": self.new + self.modified}, schema={"order_id": pl.String})


def order_fingerprints(*tables: pl.DataFrame) -> pl.DataFrame:
    """Una huella md5 por order_id con el contenido de todas sus filas en `tables`.

    No depende del orden de las filas e ignora las columnas de linaje (las que empiezan por _).
    """
    parts = []
    for i, df in enumerate(tables):
        cols = sorted(c for c in df.columns if not c.startswith("_"))
        # El nulo lleva su propia marca para no confundirse con un texto vacío.
        row = pl.concat_str(
            [pl.col(c).cast(pl.String).fill_null("\x00") for c in cols], separator="\x1f"
        )
        parts.append(
            df.select("order_id", row.alias("row"))
            .group_by("order_id")
            .agg(pl.col("row").sort().str.join("\x1e"))
            .with_columns(pl.lit(i).alias("table"))
        )
    return (
        pl.concat(parts)
        .sort("order_id", "table")
        .group_by("order_id", maintain_order=True)
        .agg(pl.concat_str(pl.col("table").cast(pl.String), "row", separator="\x1d").str.join("\n"))
        .select(
            "order_id",
            pl.col("table")
            .map_elements(lambda s: hashlib.md5(s.encode()).hexdigest(), return_dtype=pl.String)
            .alias("fingerprint"),
        )
    )


def diff(current: pl.DataFrame, previous: pl.DataFrame) -> Changes:
    joined = current.join(previous, on="order_id", how="left", suffix="_prev")
    is_new = pl.col("fingerprint_prev").is_null()
    return Changes(
        new=joined.filter(is_new)["order_id"].to_list(),
        modified=joined.filter(~is_new & (pl.col("fingerprint") != pl.col("fingerprint_prev")))[
            "order_id"
        ].to_list(),
        missing=previous.join(current, on="order_id", how="anti")["order_id"].to_list(),
    )


def empty_state() -> pl.DataFrame:
    return pl.DataFrame(schema=STATE_SCHEMA)
