"""Pruebas de la orquestación: orden de las etapas y qué se reintenta."""

from __future__ import annotations

from pathlib import Path

import psycopg
import pytest

pytest.importorskip("prefect")

from prefect.testing.utilities import prefect_test_harness  # noqa: E402

from olist_etl import flow as flow_mod  # noqa: E402
from olist_etl.config import get_settings  # noqa: E402
from olist_etl.extract import SchemaMismatchError  # noqa: E402
from olist_etl.monitor import read_runs  # noqa: E402
from olist_etl.quality import QualityError  # noqa: E402

TASKS = ("extract_task", "quality_task", "transform_task", "gold_task", "load_task")


@pytest.fixture(autouse=True, scope="module")
def prefect_db():
    with prefect_test_harness(server_startup_timeout=120):
        yield


@pytest.fixture(autouse=True)
def work_dir(raw_dir: Path, tmp_path: Path, monkeypatch) -> Path:
    """Apunta el pipeline a la carpeta temporal y quita la espera entre reintentos."""
    for layer in ("raw", "bronze", "silver", "gold", "reports"):
        monkeypatch.setenv(f"OLIST_{layer.upper()}_DIR", str(tmp_path / layer))
    for name in TASKS:
        fast = getattr(flow_mod, name).with_options(retry_delay_seconds=0)
        monkeypatch.setattr(flow_mod, name, fast)
    get_settings.cache_clear()
    yield tmp_path
    get_settings.cache_clear()


def failing(exc: Exception, times: int, then):
    """Función que falla `times` veces con `exc` y después llama a `then`."""
    calls = []

    def fn(*args, **kwargs):
        calls.append(1)
        if len(calls) <= times:
            raise exc
        return then(*args, **kwargs)

    return fn, calls


def test_flujo_completo_escribe_todas_las_capas(work_dir):
    flow_mod.olist_flow()
    assert len(list((work_dir / "bronze").glob("*.parquet"))) == 9
    assert (work_dir / "silver" / "orders.parquet").exists()
    assert (work_dir / "gold" / "fact_orders.parquet").exists()


def test_error_de_calidad_detiene_el_flujo(work_dir):
    reviews = work_dir / "raw" / "olist_order_reviews_dataset.csv"
    text = reviews.read_text(encoding="utf-8")
    reviews.write_text(text.replace("r1,o2,1,", "r1,o2,9,"), encoding="utf-8")
    with pytest.raises(QualityError):
        flow_mod.olist_flow()
    assert not (work_dir / "silver").exists()


def test_archivo_bloqueado_se_reintenta(work_dir, monkeypatch):
    fn, calls = failing(PermissionError("archivo en uso"), 1, flow_mod.run_extract)
    monkeypatch.setattr(flow_mod, "run_extract", fn)
    flow_mod.olist_flow()
    assert len(calls) == 2
    assert (work_dir / "gold" / "fact_orders.parquet").exists()


@pytest.mark.parametrize("exc", [SchemaMismatchError("falta"), FileNotFoundError("falta")])
def test_error_permanente_no_se_reintenta(monkeypatch, exc):
    fn, calls = failing(exc, 99, None)
    monkeypatch.setattr(flow_mod, "run_extract", fn)
    with pytest.raises(type(exc)):
        flow_mod.olist_flow()
    assert len(calls) == 1


def test_postgres_caido_se_reintenta(monkeypatch):
    fn, calls = failing(psycopg.OperationalError("sin conexión"), 2, lambda *a, **k: [])
    monkeypatch.setattr(flow_mod, "run_load", fn)
    flow_mod.olist_flow(load=True)
    assert len(calls) == 3
    [run] = read_runs(get_settings().reports_dir)
    assert run.status == "ok"
    assert run.attempts == len(run.stages) + 2  # los 2 reintentos quedan registrados


def test_reintentos_se_agotan(monkeypatch):
    fn, calls = failing(psycopg.OperationalError("sin conexión"), 99, None)
    monkeypatch.setattr(flow_mod, "run_load", fn)
    with pytest.raises(psycopg.OperationalError):
        flow_mod.olist_flow(load=True)
    assert len(calls) == 4  # 1 intento + 3 reintentos
