"""Orquestación del pipeline con Prefect.

Cada etapa es una tarea que llama a la misma función `run_*` que usa la línea de comandos:
aquí no hay lógica de datos, solo orden, reintentos y registro.

Solo se reintentan los fallos que el tiempo puede arreglar (un archivo abierto en otro
programa, PostgreSQL arrancando, un deadlock). Un error de contrato, de calidad o de
conciliación daría el mismo resultado cada vez, así que detiene el flujo de inmediato.
Reintentar es seguro porque las etapas son idempotentes y la carga es una sola transacción.
"""

from __future__ import annotations

import psycopg
from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE

from olist_etl.config import get_settings
from olist_etl.extract import run_extract
from olist_etl.gold import run_gold
from olist_etl.load import format_stats, run_load
from olist_etl.quality import format_table, run_quality
from olist_etl.transform import format_results, run_transform


class QualityError(Exception):
    """Bronze viola el contrato de datos: no se puede continuar."""


def is_transient(exc: BaseException) -> bool:
    if isinstance(exc, FileNotFoundError):
        return False
    return isinstance(exc, (OSError, psycopg.OperationalError))


def retry_if_transient(task, task_run, state) -> bool:
    return is_transient(state.result(raise_on_failure=False))


# NO_CACHE: el resultado depende de los archivos en disco, no de los parámetros de la tarea.
FILE_TASK = {
    "retries": 2,
    "retry_delay_seconds": [5, 15],
    "retry_condition_fn": retry_if_transient,
    "cache_policy": NO_CACHE,
}
DB_TASK = {**FILE_TASK, "retries": 3, "retry_delay_seconds": [5, 15, 45]}


@task(name="extract", **FILE_TASK)
def extract_task(force: bool = False) -> None:
    s = get_settings()
    results = run_extract(s.raw_dir, s.bronze_dir, force=force)
    loaded = sum(r.status == "loaded" for r in results)
    get_run_logger().info("%d tablas extraídas, %d sin cambios", loaded, len(results) - loaded)


@task(name="quality", **FILE_TASK)
def quality_task() -> None:
    s = get_settings()
    results, path = run_quality(s.bronze_dir, s.reports_dir)
    get_run_logger().info("Reporte: %s\n%s", path, format_table(results))
    errors = [r for r in results if r.severity == "error"]
    if errors:
        raise QualityError(f"{len(errors)} chequeos con error. Detalle en {path}")


@task(name="transform", **FILE_TASK)
def transform_task() -> None:
    s = get_settings()
    results = run_transform(s.bronze_dir, s.silver_dir)
    get_run_logger().info("Silver\n%s", format_results(results))


@task(name="gold", **FILE_TASK)
def gold_task(force: bool = False) -> None:
    s = get_settings()
    results = run_gold(s.silver_dir, s.gold_dir, force=force)
    lines = [f"{r.table:<20}{r.rows:>10,}" for r in results]
    get_run_logger().info("Gold\n%s", "\n".join(lines))


@task(name="load", **DB_TASK)
def load_task(force: bool = False) -> None:
    # El DSN se lee aquí y no llega como parámetro: Prefect guarda y muestra los parámetros.
    s = get_settings()
    results = run_load(s.gold_dir, s.pg_dsn, force=force)
    get_run_logger().info("Almacén\n%s", format_stats(results))


@flow(name="olist-etl")
def olist_flow(force: bool = False, load: bool = False) -> None:
    """extract -> quality -> transform -> gold -> load (opcional).

    Con `force` se reprocesa todo, no solo los pedidos que cambiaron.
    """
    extract_task(force)
    quality_task()
    transform_task()
    gold_task(force)
    if load:
        load_task(force)
