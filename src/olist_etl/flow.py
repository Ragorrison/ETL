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
from olist_etl.load import changed_rows, format_stats, run_load
from olist_etl.monitor import new_run_id, track
from olist_etl.quality import format_table, raise_on_errors, run_quality
from olist_etl.transform import format_results, run_transform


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
def extract_task(run_id: str, force: bool = False) -> None:
    s = get_settings()
    with track(run_id, "extract") as info:
        results = run_extract(s.raw_dir, s.bronze_dir, force=force)
        info["rows"] = sum(r.rows for r in results)
    loaded = sum(r.status == "loaded" for r in results)
    get_run_logger().info("%d tablas extraídas, %d sin cambios", loaded, len(results) - loaded)


@task(name="quality", **FILE_TASK)
def quality_task(run_id: str) -> None:
    s = get_settings()
    with track(run_id, "quality") as info:
        results, path = run_quality(s.bronze_dir, s.reports_dir)
        info["warnings"] = sum(r.severity == "warning" for r in results)
        get_run_logger().info("Reporte: %s\n%s", path, format_table(results))
        raise_on_errors(results, path)


@task(name="transform", **FILE_TASK)
def transform_task(run_id: str) -> None:
    s = get_settings()
    with track(run_id, "transform") as info:
        results = run_transform(s.bronze_dir, s.silver_dir)
        info["rows"] = sum(r.rows_out for r in results)
    get_run_logger().info("Silver\n%s", format_results(results))


@task(name="gold", **FILE_TASK)
def gold_task(run_id: str, force: bool = False) -> None:
    s = get_settings()
    with track(run_id, "gold") as info:
        results = run_gold(s.silver_dir, s.gold_dir, force=force)
        info["rows"] = sum(r.rows for r in results)
    lines = [f"{r.table:<20}{r.rows:>10,}" for r in results]
    get_run_logger().info("Gold\n%s", "\n".join(lines))


@task(name="load", **DB_TASK)
def load_task(run_id: str, force: bool = False) -> None:
    # El DSN se lee aquí y no llega como parámetro: Prefect guarda y muestra los parámetros.
    s = get_settings()
    with track(run_id, "load") as info:
        results = run_load(s.gold_dir, s.pg_dsn, run_id=run_id, force=force)
        info["rows"] = changed_rows(results)
    get_run_logger().info("Almacén\n%s", format_stats(results))


@flow(name="olist-etl")
def olist_flow(force: bool = False, load: bool = False) -> None:
    """extract -> quality -> transform -> gold -> load (opcional).

    Con `force` se reprocesa todo, no solo los pedidos que cambiaron.
    """
    run_id = new_run_id()
    extract_task(run_id, force)
    quality_task(run_id)
    transform_task(run_id)
    gold_task(run_id, force)
    if load:
        load_task(run_id, force)
