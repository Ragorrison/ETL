"""Chequeos de calidad sobre la capa bronze.

Cada chequeo devuelve un resultado con severidad:
- error: el dato rompe el contrato y no debe avanzar a la transformación.
- warning: es un problema conocido del origen; se documenta y se trata más adelante.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from olist_etl.contracts import CONTRACTS, TableContract
from olist_etl.logging_setup import log

logger = logging.getLogger(__name__)

DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"

# Reglas de dominio: (tabla, chequeo, expresión que marca las filas MALAS, severidad)
DOMAIN_RULES: list[tuple[str, str, pl.Expr, str]] = [
    (
        "order_reviews",
        "review_score_entre_1_y_5",
        ~pl.col("review_score").is_between(1, 5),
        "error",
    ),
    ("order_items", "price_no_negativo", pl.col("price") < 0, "error"),
    ("order_items", "freight_no_negativo", pl.col("freight_value") < 0, "error"),
    ("order_payments", "payment_value_no_negativo", pl.col("payment_value") < 0, "error"),
    # En el origen hay 2 pagos con tarjeta y 0 cuotas: se corrigen en silver (cuotas = 1).
    ("order_payments", "cuotas_minimo_1", pl.col("payment_installments") < 1, "warning"),
    ("order_payments", "tipo_pago_definido", pl.col("payment_type") == "not_defined", "warning"),
    ("customers", "estado_dos_letras", pl.col("customer_state").str.len_chars() != 2, "error"),
    ("sellers", "estado_dos_letras", pl.col("seller_state").str.len_chars() != 2, "error"),
    (
        "orders",
        "status_valido",
        ~pl.col("order_status").is_in(
            [
                "delivered",
                "shipped",
                "canceled",
                "unavailable",
                "invoiced",
                "processing",
                "created",
                "approved",
            ]
        ),
        "error",
    ),
]


@dataclass
class CheckResult:
    table: str
    check: str
    severity: str  # "error" | "warning"
    passed: bool
    failed_rows: int
    detail: str = ""


def _check(table, name, failed, severity="error", detail="") -> CheckResult:
    return CheckResult(table, name, severity if failed else "ok", failed == 0, int(failed), detail)


def check_table(contract: TableContract, df: pl.DataFrame) -> list[CheckResult]:
    results = [_check(contract.name, "tiene_filas", int(df.height == 0))]

    pk = list(contract.primary_key)
    dupes = df.height - df.select(pk).unique().height
    results.append(
        _check(
            contract.name,
            f"pk_unica({','.join(pk)})",
            dupes,
            "warning" if contract.pk_is_soft else "error",
        )
    )

    for col in contract.not_null:
        results.append(_check(contract.name, f"no_nulo({col})", df[col].null_count()))

    for col in contract.datetime_cols:
        parsed = df[col].str.to_datetime(DATETIME_FORMAT, strict=False)
        bad = int((df[col].is_not_null() & parsed.is_null()).sum())
        results.append(_check(contract.name, f"fecha_valida({col})", bad))

    for table, name, bad_expr, severity in DOMAIN_RULES:
        if table == contract.name:
            bad = df.filter(bad_expr.fill_null(False)).height
            results.append(_check(table, name, bad, severity))
    return results


def check_foreign_keys(frames: dict[str, pl.DataFrame]) -> list[CheckResult]:
    results = []
    for contract in CONTRACTS.values():
        for fk in contract.foreign_keys:
            child = frames[contract.name].select(fk.column).drop_nulls().unique()
            parent = frames[fk.ref_table].select(pl.col(fk.ref_column).alias(fk.column)).unique()
            orphans = child.join(parent, on=fk.column, how="anti").height
            results.append(
                _check(contract.name, f"fk({fk.column}->{fk.ref_table}.{fk.ref_column})", orphans)
            )

    # Categorías de producto que no tienen traducción (problema conocido de Olist).
    cats = frames["products"].select("product_category_name").drop_nulls().unique()
    trans = frames["category_translation"].select("product_category_name")
    missing = cats.join(trans, on="product_category_name", how="anti")
    results.append(
        _check(
            "products",
            "categoria_con_traduccion",
            missing.height,
            "warning",
            ", ".join(sorted(missing["product_category_name"].to_list())),
        )
    )
    return results


class QualityError(Exception):
    """Bronze viola el contrato de datos: no se puede continuar."""


def run_quality(bronze_dir: Path, reports_dir: Path) -> tuple[list[CheckResult], Path]:
    frames = {name: pl.read_parquet(bronze_dir / f"{name}.parquet") for name in CONTRACTS}
    results: list[CheckResult] = []
    for name, contract in CONTRACTS.items():
        results += check_table(contract, frames[name])
    results += check_foreign_keys(frames)

    reports_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
    report = {
        "generated_at": stamp,
        "row_counts": {n: f.height for n, f in frames.items()},
        "summary": {
            "checks": len(results),
            "errors": sum(r.severity == "error" for r in results),
            "warnings": sum(r.severity == "warning" for r in results),
        },
        "results": [asdict(r) for r in results],
    }
    path = reports_dir / f"quality_{stamp}.json"
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    log(logger, "calidad evaluada", report=str(path), **report["summary"])
    return results, path


def raise_on_errors(results: list[CheckResult], path: Path) -> None:
    errors = [r for r in results if r.severity == "error"]
    if errors:
        raise QualityError(f"{len(errors)} chequeos con error. Detalle en {path}")


def format_table(results: list[CheckResult]) -> str:
    icon = {"ok": "OK  ", "warning": "WARN", "error": "FAIL"}
    lines = [f"{icon[r.severity]}  {r.table:<22} {r.check:<55} {r.failed_rows:>8}" for r in results]
    return "\n".join(lines)
